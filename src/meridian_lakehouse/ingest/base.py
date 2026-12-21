"""The ingestion contract every source implements: discover() -> fetch() -> land().

Subclasses implement the three steps. BaseSource.run() owns the ops-logging order, so
no source can forget to open its load_run row first or skip it on failure.
"""

import importlib
import re
import uuid
from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import Any, Literal, Protocol, get_args

import yaml

SourceType = Literal["file", "jdbc", "api"]
TriggeredBy = Literal["manual", "job", "backfill"]
RunStatus = Literal["succeeded", "failed", "partial"]

_THREE_LEVEL = re.compile(r"^\w+\.\w+\.\w+$")
_REQUIRED_KEYS = ("name", "type", "schedule", "landing_path", "bronze_table", "extractor")


class ConfigError(ValueError):
    """conf/sources.yml is malformed. Raised at load time, before any run starts."""


class DataQualityError(RuntimeError):
    """A severity='error' check failed. Its dq_result row is already written; the run fails
    and the target layer is left untouched."""


@dataclass(frozen=True)
class SourceConfig:
    name: str
    type: SourceType
    schedule: str
    landing_path: str
    bronze_table: str
    extractor: str
    options: Mapping[str, Any] = field(default_factory=dict)
    ddl: str | None = None  # CREATE ... IF NOT EXISTS for bronze_table; one statement


@dataclass(frozen=True)
class WorkItem:
    """One unit of work = one load_run row. For a file source, one file / business date.

    problem: discover() found the item but cannot load it, e.g. no business date in a file
    name. run() still gives it a load_run row, marked failed, so it is never silently
    skipped. load_date is then None (ops.load_run.load_date is nullable).
    """

    load_date: date | None
    source_object: str
    problem: str | None = None


@dataclass(frozen=True)
class LandResult:
    rows_read: int
    rows_loaded: int
    rows_rejected: int


class OpsSink(Protocol):
    """Writes to meridian.ops. Implemented against Databricks later; faked in tests."""

    def start_run(
        self,
        run_id: str,
        *,
        source_name: str,
        source_type: str,
        source_object: str,
        target_table: str,
        load_date: date | None,
        triggered_by: str,
    ) -> None: ...

    def finish_run(
        self,
        run_id: str,
        status: RunStatus,
        *,
        rows_read: int | None = None,
        rows_loaded: int | None = None,
        rows_rejected: int | None = None,
        error_message: str | None = None,
    ) -> None: ...

    def record_check(
        self,
        run_id: str,
        check_name: str,
        check_target: str,
        *,
        severity: Literal["error", "warn"],
        passed: bool,
        observed_value: str,
        expected_value: str,
        detail: str | None = None,
    ) -> None: ...


class BaseSource(ABC):
    def __init__(self, config: SourceConfig, ops: OpsSink) -> None:
        self.config = config
        self.ops = ops

    @abstractmethod
    def discover(self) -> Iterable[WorkItem]:
        """What is available to load. Must not move data."""

    @abstractmethod
    def fetch(self, item: WorkItem) -> str:
        """Copy the raw item into config.landing_path unchanged. Returns the landed path."""

    @abstractmethod
    def land(self, run_id: str, item: WorkItem, landed_path: str) -> LandResult:
        """Write the landed item into config.bronze_table, all STRING. Must be idempotent.

        run_id goes into every row's _run_id and into any dq_result rows written here.
        """

    def run(self, triggered_by: TriggeredBy = "manual") -> list[str]:
        """Load every discovered item, one load_run row each. Returns the run_ids.

        A failed item is logged as failed and the remaining items still load: one bad file
        must not block every later day. If any item failed, raises an ExceptionGroup of all
        the failures at the end, so a scheduled job still exits non-zero.

        If an ops write itself fails (e.g. OpsWriteError), the source stops at once: loading
        more data with no record of it is worse than not loading. Raised inside the failure
        handler, the original error is kept as __context__, and the load_run row stays
        'running', which the ops-logging skill treats as crash evidence.
        """
        run_ids: list[str] = []
        failures: list[Exception] = []
        for item in self.discover():
            run_id = str(uuid.uuid4())
            self.ops.start_run(
                run_id,
                source_name=self.config.name,
                source_type=self.config.type,
                source_object=item.source_object,
                target_table=self.config.bronze_table,
                load_date=item.load_date,
                triggered_by=triggered_by,
            )
            run_ids.append(run_id)
            if item.problem:
                self.ops.finish_run(run_id, "failed", error_message=item.problem)
                failures.append(ValueError(f"{item.source_object}: {item.problem}"))
                continue
            try:
                result = self.land(run_id, item, self.fetch(item))
                _check_counts(result)
            except Exception as exc:  # noqa: BLE001 -- logged to ops, re-raised after the loop
                self.ops.finish_run(run_id, "failed", error_message=repr(exc))
                failures.append(exc)
                continue
            self.ops.finish_run(
                run_id,
                "partial" if result.rows_rejected else "succeeded",
                rows_read=result.rows_read,
                rows_loaded=result.rows_loaded,
                rows_rejected=result.rows_rejected,
            )
        if failures:
            raise ExceptionGroup(f"{self.config.name}: {len(failures)} item(s) failed", failures)
        return run_ids


def _check_counts(result: LandResult) -> None:
    if result.rows_read != result.rows_loaded + result.rows_rejected:
        raise ValueError(
            f"row counts do not reconcile: read={result.rows_read} "
            f"loaded={result.rows_loaded} rejected={result.rows_rejected}"
        )


def parse_sources(raw: Mapping[str, Any]) -> list[SourceConfig]:
    """Pure: validate the parsed YAML and build configs. Fails loudly on anything off."""
    entries = raw.get("sources")
    if not isinstance(entries, list) or not entries:
        raise ConfigError("sources.yml must have a non-empty 'sources' list")

    configs: list[SourceConfig] = []
    for entry in entries:
        missing = [k for k in _REQUIRED_KEYS if not entry.get(k)]
        if missing:
            raise ConfigError(f"source {entry.get('name', '?')!r} missing keys: {missing}")
        if entry["type"] not in get_args(SourceType):
            raise ConfigError(f"source {entry['name']!r} has unknown type {entry['type']!r}")
        if not _THREE_LEVEL.match(entry["bronze_table"]):
            raise ConfigError(f"source {entry['name']!r} bronze_table must be catalog.schema.table")
        configs.append(
            SourceConfig(
                **{k: entry[k] for k in _REQUIRED_KEYS},
                options=entry.get("options") or {},
                ddl=entry.get("ddl"),
            )
        )

    names = [c.name for c in configs]
    if len(names) != len(set(names)):
        raise ConfigError(f"duplicate source names: {names}")
    return configs


def load_sources(path: Path = Path("conf/sources.yml")) -> list[SourceConfig]:
    """Parse the file, then resolve each ddl path relative to the YAML file itself.

    A missing ddl file fails here, before any source runs, not halfway through a job.
    """
    with path.open(encoding="utf-8") as f:
        configs = parse_sources(yaml.safe_load(f))
    resolved: list[SourceConfig] = []
    for c in configs:
        if c.ddl is not None:
            ddl_path = (path.parent / c.ddl).resolve()
            if not ddl_path.is_file():
                raise ConfigError(f"source {c.name!r} ddl file not found: {ddl_path}")
            c = replace(c, ddl=ddl_path.as_posix())
        resolved.append(c)
    return resolved


def build_source(config: SourceConfig, ops: OpsSink) -> BaseSource:
    """Import the subclass named in config.extractor. No registry to edit per source."""
    module_name, _, class_name = config.extractor.partition(":")
    cls = getattr(importlib.import_module(module_name), class_name)
    if not (isinstance(cls, type) and issubclass(cls, BaseSource)):
        raise ConfigError(f"{config.extractor} is not a BaseSource subclass")
    return cls(config, ops)
