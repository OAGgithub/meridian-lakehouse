"""Tests for the ingestion contract: config validation and the ops-logging order in run()."""

from collections.abc import Iterable
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from meridian_lakehouse.ingest.base import (
    BaseSource,
    ConfigError,
    LandResult,
    SourceConfig,
    WorkItem,
    build_source,
    load_sources,
    parse_sources,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


class FakeOps:
    def __init__(self) -> None:
        self.events: list[tuple[str, str, dict[str, Any]]] = []

    def start_run(self, run_id: str, **kwargs: Any) -> None:
        self.events.append(("start", run_id, kwargs))

    def finish_run(self, run_id: str, status: str, **kwargs: Any) -> None:
        self.events.append(("finish", run_id, {"status": status, **kwargs}))

    def record_check(self, run_id: str, check_name: str, check_target: str, **kwargs: Any) -> None:
        self.events.append(("check", run_id, {"check_name": check_name, **kwargs}))


class FakeSource(BaseSource):
    """Records calls into the same event log as FakeOps, so ordering is observable."""

    result = LandResult(rows_read=10, rows_loaded=10, rows_rejected=0)
    fail_on_land = False
    fail_items: frozenset[str] = frozenset()  # source_objects whose land() raises

    def discover(self) -> Iterable[WorkItem]:
        return [WorkItem(date(2026, 1, 1), "a.csv"), WorkItem(date(2026, 1, 2), "b.csv")]

    def fetch(self, item: WorkItem) -> str:
        self.ops.events.append(("fetch", "", {"item": item.source_object}))  # type: ignore[attr-defined]
        return f"/landed/{item.source_object}"

    def land(self, run_id: str, item: WorkItem, landed_path: str) -> LandResult:
        if self.fail_on_land or item.source_object in self.fail_items:
            raise RuntimeError(f"boom {item.source_object}")
        return self.result


def make_config(**overrides: Any) -> dict[str, Any]:
    entry = {
        "name": "fake",
        "type": "file",
        "schedule": "0 0 6 * * ?",
        "landing_path": "/Volumes/meridian/bronze/landing/fake/",
        "bronze_table": "meridian.bronze.fake_things",
        "extractor": f"{__name__}:FakeSource",  # this module, as pytest imported it
    }
    entry.update(overrides)
    return entry


def fake_source(**attrs: Any) -> tuple[FakeSource, FakeOps]:
    ops = FakeOps()
    src = FakeSource(parse_sources({"sources": [make_config()]})[0], ops)
    for k, v in attrs.items():
        setattr(src, k, v)
    return src, ops


def test_repo_sources_yml_is_valid() -> None:
    configs = load_sources(REPO_ROOT / "conf" / "sources.yml")
    core = next(c for c in configs if c.name == "core_banking")
    assert core.bronze_table == "meridian.bronze.core_banking_transactions"
    assert core.type == "file"


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ({}, "non-empty 'sources'"),
        ({"sources": [make_config(bronze_table=None)]}, "missing keys"),
        ({"sources": [make_config(type="ftp")]}, "unknown type"),
        ({"sources": [make_config(bronze_table="bronze.x")]}, "catalog.schema.table"),
        ({"sources": [make_config(), make_config()]}, "duplicate"),
    ],
)
def test_bad_config_fails_loudly(raw: dict[str, Any], message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        parse_sources(raw)


def test_build_source_imports_by_name() -> None:
    config = parse_sources({"sources": [make_config()]})[0]
    assert isinstance(build_source(config, FakeOps()), FakeSource)


def test_build_source_rejects_non_subclass() -> None:
    config = SourceConfig(**make_config(extractor="pathlib:Path"))
    with pytest.raises(ConfigError, match="not a BaseSource"):
        build_source(config, FakeOps())


def test_run_opens_load_run_before_any_work() -> None:
    src, ops = fake_source()
    run_ids = src.run()

    assert [e[0] for e in ops.events] == ["start", "fetch", "finish"] * 2
    assert len(set(run_ids)) == 2
    start = ops.events[0][2]
    assert start["source_name"] == "fake"
    assert start["load_date"] == date(2026, 1, 1)
    assert start["triggered_by"] == "manual"
    assert ops.events[2][2]["status"] == "succeeded"


def test_rejected_rows_mean_partial_not_failed() -> None:
    src, ops = fake_source(result=LandResult(rows_read=10, rows_loaded=9, rows_rejected=1))
    src.run()
    assert ops.events[2][2]["status"] == "partial"


def test_failure_is_logged_then_reraised() -> None:
    src, ops = fake_source(fail_on_land=True)
    with pytest.raises(ExceptionGroup) as excinfo:
        src.run()
    assert excinfo.group_contains(RuntimeError, match="boom a.csv")
    assert excinfo.group_contains(RuntimeError, match="boom b.csv")
    assert [e[0] for e in ops.events] == ["start", "fetch", "finish"] * 2
    assert ops.events[2][2]["status"] == "failed"
    assert "boom a.csv" in ops.events[2][2]["error_message"]


def test_one_failed_item_does_not_block_the_next() -> None:
    src, ops = fake_source(fail_items=frozenset({"a.csv"}))
    with pytest.raises(ExceptionGroup) as excinfo:
        src.run()
    assert len(excinfo.value.exceptions) == 1
    finishes = [e[2]["status"] for e in ops.events if e[0] == "finish"]
    assert finishes == ["failed", "succeeded"]



def test_item_with_problem_gets_a_failed_row_and_is_never_fetched() -> None:
    src, ops = fake_source()
    items = [WorkItem(None, "bad.csv", problem="no business date"), WorkItem(date(2026, 1, 2), "b.csv")]
    src.discover = lambda: items  # type: ignore[method-assign]
    with pytest.raises(ExceptionGroup) as excinfo:
        src.run()
    assert excinfo.group_contains(ValueError, match="bad.csv: no business date")
    assert [e[0] for e in ops.events] == ["start", "finish", "start", "fetch", "finish"]
    assert ops.events[0][2]["load_date"] is None
    assert ops.events[1][2] == {"status": "failed", "error_message": "no business date"}
    assert ops.events[4][2]["status"] == "succeeded"

def test_unreconciled_counts_fail_the_run() -> None:
    src, ops = fake_source(result=LandResult(rows_read=10, rows_loaded=8, rows_rejected=1))
    with pytest.raises(ExceptionGroup) as excinfo:
        src.run()
    assert excinfo.group_contains(ValueError, match="do not reconcile")
    assert ops.events[-1][2]["status"] == "failed"


class BrokenFinishOps(FakeOps):
    def finish_run(self, run_id: str, status: str, **kwargs: Any) -> None:
        raise RuntimeError("ops write failed")


def test_ops_failure_while_logging_a_failure_stops_and_keeps_the_original_error() -> None:
    ops = BrokenFinishOps()
    src = FakeSource(parse_sources({"sources": [make_config()]})[0], ops)
    src.fail_on_land = True
    with pytest.raises(RuntimeError, match="ops write failed") as excinfo:
        src.run()
    assert isinstance(excinfo.value.__context__, RuntimeError)
    assert "boom a.csv" in str(excinfo.value.__context__)  # original not lost
    assert [e[0] for e in ops.events] == ["start", "fetch"]  # stopped; row left 'running'
