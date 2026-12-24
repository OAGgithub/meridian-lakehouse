"""Runs one silver Lakeflow pipeline update and reports it to meridian.ops (DECISIONS.md #15).

Lakeflow writes data quality only to its event log, and cannot open a load_run row before
it starts. This wrapper does the ops-logging order around it:

1. open the load_run row ('running')
2. start a full-refresh update and poll *that* update_id until it finishes
3. read the update's flow metrics from the event log and turn them into dq_result rows
4. close the load_run row; raise if the update failed, so the job exits non-zero

Full refresh because silver is a full recompute: an incremental refresh could report
metrics for changed rows only. All datasets are materialized views, so there is no
streaming state for a full refresh to lose. A failed gate leaves silver untouched under
full refresh too (checked 2026-12-24).

parse_flow_events() and assess() are pure; the Databricks calls sit behind the
PipelineClient and EventSource protocols so tests can fake them.
"""

import json
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

from meridian_lakehouse.ingest.base import OpsSink, RunStatus, TriggeredBy

TERMINAL_STATES = ("COMPLETED", "FAILED", "CANCELED")


class MetricsMissing(RuntimeError):
    """The event log lacks a metric this run needs. Never read as 'clean' (#15)."""


class PipelineUpdateFailed(RuntimeError):
    """The pipeline update ended FAILED or CANCELED. Already logged to ops."""


@dataclass(frozen=True)
class ModelSpec:
    """What the runner needs to know about one silver model. Short dataset names, as
    defined in the pipeline source."""

    source_name: str
    source_type: str
    source_object: str  # the bronze table read
    target_table: str
    gate_flow: str
    drop_flow: str  # the dataset whose expect_all_or_drop rejects rows
    target_flow: str
    gate_checks: Mapping[str, str]  # name -> condition (the expected value in dq_result)
    row_checks: tuple[str, ...]
    natural_key: str


@dataclass(frozen=True)
class FlowMetrics:
    name: str  # short dataset name
    status: str
    output_rows: int | None
    dropped: int | None
    expectations: Mapping[str, tuple[int, int]] = field(default_factory=dict)  # passed, failed


@dataclass(frozen=True)
class CheckRow:
    check_name: str
    severity: Literal["error", "warn"]
    passed: bool
    observed_value: str
    expected_value: str
    detail: str | None = None


@dataclass(frozen=True)
class RejectedSample:
    count: int
    sample: tuple[str, ...]


@dataclass(frozen=True)
class Outcome:
    status: RunStatus
    checks: tuple[CheckRow, ...]
    rows_read: int | None = None
    rows_loaded: int | None = None
    rows_rejected: int | None = None
    error_message: str | None = None


class PipelineClient(Protocol):
    def start_update(self, pipeline_id: str, *, full_refresh: bool) -> str: ...

    def update_state(self, pipeline_id: str, update_id: str) -> str: ...


class EventSource(Protocol):
    def flow_rows(self, pipeline_id: str, update_id: str) -> list[Mapping[str, Any]]: ...

    def error_message(self, pipeline_id: str, update_id: str) -> str | None: ...


def _short(flow_name: str) -> str:
    return flow_name.rsplit(".", 1)[-1].strip("`")


def _int(value: Any) -> int | None:
    return None if value is None else int(value)


def parse_flow_events(rows: Iterable[Mapping[str, Any]]) -> dict[str, FlowMetrics]:
    """Terminal flow_progress rows -> metrics by short dataset name. A later row for the
    same flow wins. A failed expectation reports no passed_records, so it defaults to 0."""
    flows: dict[str, FlowMetrics] = {}
    for row in rows:
        expectations = {
            e["name"]: (int(e.get("passed_records", 0)), int(e.get("failed_records", 0)))
            for e in json.loads(row.get("expectations") or "[]")
        }
        name = _short(row["flow_name"])
        flows[name] = FlowMetrics(
            name=name,
            status=row["status"],
            output_rows=_int(row.get("num_output_rows")),
            dropped=_int(row.get("dropped")),
            expectations=expectations,
        )
    return flows


def _require(flows: Mapping[str, FlowMetrics], name: str) -> FlowMetrics:
    if name not in flows:
        raise MetricsMissing(f"no terminal flow_progress event for {name!r}")
    return flows[name]


def _require_expectations(flow: FlowMetrics, names: Iterable[str]) -> None:
    missing = [n for n in names if n not in flow.expectations]
    if missing:
        raise MetricsMissing(f"flow {flow.name!r} reports no metrics for {missing}")


def _sample_detail(key: str, found: RejectedSample | None) -> str | None:
    if found is None:
        return None
    shown = ", ".join(found.sample)
    more = f" (first {len(found.sample)} of {found.count})" if found.count > len(found.sample) else ""
    return f"{key}{more}: {shown}"


def assess(
    spec: ModelSpec,
    update_state: str,
    flows: Mapping[str, FlowMetrics],
    *,
    error_message: str | None = None,
    rejected: Mapping[str, RejectedSample] | None = None,
    duplicates: int | None = None,
) -> Outcome:
    """Pure: decide the run's status, counts and dq rows from what the update reported.

    Raises MetricsMissing if a completed update lacks a metric this needs.
    """
    if update_state != "COMPLETED":
        return _assess_failed(spec, update_state, flows, error_message)

    gate = _require(flows, spec.gate_flow)
    drop = _require(flows, spec.drop_flow)
    target = _require(flows, spec.target_flow)
    _require_expectations(gate, spec.gate_checks)
    _require_expectations(drop, spec.row_checks)
    if drop.output_rows is None or drop.dropped is None or target.output_rows is None:
        raise MetricsMissing(
            f"row counts missing: {spec.drop_flow} output={drop.output_rows} "
            f"dropped={drop.dropped}, {spec.target_flow} output={target.output_rows}"
        )
    if drop.output_rows != target.output_rows:
        raise RuntimeError(
            f"{spec.target_flow} wrote {target.output_rows} rows but {spec.drop_flow} kept "
            f"{drop.output_rows}; the published table must equal the validated rows"
        )
    if duplicates is None:
        raise MetricsMissing("duplicate count was not measured")

    rows_rejected = drop.dropped
    rows_loaded = target.output_rows
    rows_read = rows_loaded + rows_rejected
    counts = f"rows_read={rows_read}, rows_rejected={rows_rejected}"

    checks = [
        CheckRow(name, "error", gate.expectations[name][1] == 0, counts, condition)
        for name, condition in spec.gate_checks.items()
    ]
    for name in spec.row_checks:
        failed = drop.expectations[name][1]
        found = (rejected or {}).get(name)
        checks.append(
            CheckRow(
                name, "warn", failed == 0, str(failed), "0",
                _sample_detail(spec.natural_key + "s", found) if failed else None,
            )
        )
    checks.append(
        CheckRow(
            "duplicates_removed", "warn", duplicates == 0, str(duplicates), "0",
            f"valid rows collapsed on {spec.natural_key}; latest source timestamp kept",
        )
    )
    return Outcome(
        status="partial" if rows_rejected else "succeeded",
        checks=tuple(checks),
        rows_read=rows_read,
        rows_loaded=rows_loaded,
        rows_rejected=rows_rejected,
    )


def _assess_failed(
    spec: ModelSpec,
    update_state: str,
    flows: Mapping[str, FlowMetrics],
    error_message: str | None,
) -> Outcome:
    """A failed update: report the gate if it ran. The row checks never ran (their flow
    was skipped), so they get no rows; the failed run says why (#15)."""
    checks: list[CheckRow] = []
    gate = flows.get(spec.gate_flow)
    if gate is not None:
        for name, condition in spec.gate_checks.items():
            if name in gate.expectations:
                failed = gate.expectations[name][1]
                checks.append(
                    CheckRow(
                        name, "error", failed == 0, f"failed_records={failed}", condition,
                        error_message if failed else None,
                    )
                )
    return Outcome(
        status="failed",
        checks=tuple(checks),
        error_message=error_message or f"pipeline update ended {update_state}",
    )


def wait_for_update(
    pipelines: PipelineClient,
    pipeline_id: str,
    update_id: str,
    *,
    poll_seconds: float,
    timeout_seconds: float,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> str:
    """Poll the update itself, not the pipeline: pipeline state flips back to RUNNING on a
    retry and could hide a FAILED update."""
    deadline = clock() + timeout_seconds
    while True:
        state = pipelines.update_state(pipeline_id, update_id)
        if state in TERMINAL_STATES:
            return state
        if clock() >= deadline:
            raise TimeoutError(f"update {update_id} still {state} after {timeout_seconds}s")
        sleep(poll_seconds)


def run_silver(
    spec: ModelSpec,
    pipeline_id: str,
    ops: OpsSink,
    pipelines: PipelineClient,
    events: EventSource,
    measure: Callable[[], tuple[Mapping[str, RejectedSample], int]],
    *,
    triggered_by: TriggeredBy = "manual",
    poll_seconds: float = 15,
    timeout_seconds: float = 3600,
    sleep: Callable[[float], None] = time.sleep,
) -> str:
    """One silver run = one load_run row. Returns the run_id.

    `measure` returns (rejected samples by check, duplicate count); it runs only after a
    completed update. If an ops write itself fails, the run stops with its row still
    'running': crash evidence, as in BaseSource.run().
    """
    run_id = str(uuid.uuid4())
    ops.start_run(
        run_id,
        source_name=spec.source_name,
        source_type=spec.source_type,
        source_object=spec.source_object,
        target_table=spec.target_table,
        load_date=None,  # a full recompute covers every business date
        triggered_by=triggered_by,
    )
    try:
        update_id = pipelines.start_update(pipeline_id, full_refresh=True)
        state = wait_for_update(
            pipelines, pipeline_id, update_id,
            poll_seconds=poll_seconds, timeout_seconds=timeout_seconds, sleep=sleep,
        )  # fmt: skip
        flows = parse_flow_events(events.flow_rows(pipeline_id, update_id))
        if state == "COMPLETED":
            rejected, duplicates = measure()
            outcome = assess(spec, state, flows, rejected=rejected, duplicates=duplicates)
        else:
            error = events.error_message(pipeline_id, update_id)
            outcome = assess(spec, state, flows, error_message=error)
    except Exception as exc:
        ops.finish_run(run_id, "failed", error_message=repr(exc))
        raise

    for c in outcome.checks:
        ops.record_check(
            run_id, c.check_name, spec.target_table,
            severity=c.severity, passed=c.passed, observed_value=c.observed_value,
            expected_value=c.expected_value, detail=c.detail,
        )  # fmt: skip
    ops.finish_run(
        run_id,
        outcome.status,
        rows_read=outcome.rows_read,
        rows_loaded=outcome.rows_loaded,
        rows_rejected=outcome.rows_rejected,
        error_message=outcome.error_message,
    )
    if outcome.status == "failed":
        raise PipelineUpdateFailed(f"run {run_id}: {outcome.error_message}")
    return run_id
