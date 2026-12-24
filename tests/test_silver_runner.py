"""Tests for the silver runner: the ops-logging order around a pipeline update, and how
event-log metrics become load_run counts and dq_result rows.

Event rows are shaped like the real ones the spike read from event_log() on 2026-12-23.
"""

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from test_ingest_base import FakeOps

from meridian_lakehouse.ingest.base import load_sources
from meridian_lakehouse.silver import transactions_rules as rules
from meridian_lakehouse.silver.cli import find_source, parse_args
from meridian_lakehouse.silver.runner import (
    MetricsMissing,
    PipelineUpdateFailed,
    RejectedSample,
    assess,
    parse_flow_events,
    run_silver,
    wait_for_update,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SPEC = rules.model_spec("core_banking", "file")
ROW_CHECKS = SPEC.row_checks


def flow(name: str, status: str = "COMPLETED", out: int | None = None,
         dropped: int | None = None, expectations: list[dict] | None = None) -> dict[str, Any]:  # fmt: skip
    return {
        "flow_name": f"meridian.silver.{name}",
        "status": status,
        "num_output_rows": None if out is None else str(out),
        "dropped": None if dropped is None else str(dropped),
        "expectations": None if expectations is None else json.dumps(expectations),
    }


def exp(name: str, passed: int | None, failed: int) -> dict[str, Any]:
    e: dict[str, Any] = {"name": name, "dataset": "x", "failed_records": failed}
    if passed is not None:
        e["passed_records"] = passed
    return e


def completed_rows(not_corrupt_failed: int = 3) -> list[dict[str, Any]]:
    kept = 1306
    read = kept + not_corrupt_failed
    return [
        flow("transactions_gate", out=1, dropped=0,
             expectations=[exp(n, 1, 0) for n in rules.GATE_CHECKS]),
        flow("transactions_valid", out=kept, dropped=not_corrupt_failed, expectations=[
            exp(n, read - not_corrupt_failed if n == "not_corrupt" else read,
                not_corrupt_failed if n == "not_corrupt" else 0)
            for n in ROW_CHECKS
        ]),
        flow("transactions", out=kept),
    ]


GATE_FAILED_MSG = (
    "[EXPECTATION_VIOLATION.VERBOSITY_ALL] Flow 'meridian.silver.transactions_gate' failed "
    "to meet the expectation. Violated expectations: 'reject_rate_within_limit'. Output "
    "record: '{\"rows_read\":1319,\"rows_rejected\":30,\"reject_rate\":0.0227}'."
)


def failed_rows() -> list[dict[str, Any]]:
    return [
        flow("transactions_gate", status="FAILED", expectations=[
            exp("eligible_rows_positive", 1, 0), exp("reject_rate_within_limit", None, 1),
        ]),
        flow("transactions_valid", status="SKIPPED"),
        flow("transactions", status="SKIPPED"),
    ]


class FakePipelines:
    def __init__(self, ops: FakeOps, states: list[str]) -> None:
        self.ops, self.states, self.started_with = ops, list(states), None

    def start_update(self, pipeline_id: str, *, full_refresh: bool) -> str:
        self.ops.events.append(("start_update", pipeline_id, {"full_refresh": full_refresh}))
        self.started_with = full_refresh
        return "upd-1"

    def update_state(self, pipeline_id: str, update_id: str) -> str:
        return self.states.pop(0) if len(self.states) > 1 else self.states[0]


class FakeEvents:
    def __init__(self, rows: list[dict[str, Any]], error: str | None = None) -> None:
        self.rows, self.error = rows, error

    def flow_rows(self, pipeline_id: str, update_id: str) -> list[Mapping[str, Any]]:
        assert update_id == "upd-1"  # reads the update it started, not "the latest"
        return self.rows

    def error_message(self, pipeline_id: str, update_id: str) -> str | None:
        return self.error


def measure() -> tuple[dict[str, RejectedSample], int]:
    return {"not_corrupt": RejectedSample(3, ("TXN-1", "TXN-2", "TXN-3"))}, 10


def run(ops: FakeOps, states: list[str], events: FakeEvents) -> str:
    return run_silver(
        SPEC, "pipe-1", ops, FakePipelines(ops, states), events, measure,
        triggered_by="job", sleep=lambda s: None,
    )  # fmt: skip


# --- parsing -----------------------------------------------------------------------------


def test_parse_uses_short_names_and_defaults_missing_passed_records_to_zero() -> None:
    flows = parse_flow_events(failed_rows())
    assert set(flows) == {"transactions_gate", "transactions_valid", "transactions"}
    assert flows["transactions_gate"].expectations["reject_rate_within_limit"] == (0, 1)
    assert flows["transactions_valid"].expectations == {}


# --- assess, completed -------------------------------------------------------------------


def test_completed_update_counts_rows_read_after_dedup_and_is_partial() -> None:
    out = assess(SPEC, "COMPLETED", parse_flow_events(completed_rows()),
                 rejected=measure()[0], duplicates=10)  # fmt: skip
    assert (out.status, out.rows_read, out.rows_loaded, out.rows_rejected) == (
        "partial", 1309, 1306, 3,
    )
    assert out.rows_read == out.rows_loaded + out.rows_rejected


def test_completed_update_writes_every_check_pass_or_fail() -> None:
    out = assess(SPEC, "COMPLETED", parse_flow_events(completed_rows()),
                 rejected=measure()[0], duplicates=10)  # fmt: skip
    by_name = {c.check_name: c for c in out.checks}
    assert set(by_name) == {*rules.GATE_CHECKS, *ROW_CHECKS, "duplicates_removed"}
    assert all(by_name[n].severity == "error" and by_name[n].passed for n in rules.GATE_CHECKS)
    nc = by_name["not_corrupt"]
    assert (nc.severity, nc.passed, nc.observed_value) == ("warn", False, "3")
    assert "TXN-1, TXN-2, TXN-3" in nc.detail
    assert by_name["amount_valid"].passed and by_name["amount_valid"].detail is None
    dup = by_name["duplicates_removed"]
    assert (dup.passed, dup.observed_value) == (False, "10")


def test_clean_load_is_succeeded_not_partial() -> None:
    out = assess(SPEC, "COMPLETED", parse_flow_events(completed_rows(not_corrupt_failed=0)),
                 rejected={}, duplicates=0)  # fmt: skip
    assert (out.status, out.rows_rejected) == ("succeeded", 0)


@pytest.mark.parametrize(
    "breakage",
    ["drop_gate_flow", "drop_row_metric", "drop_dropped_count", "drop_target_count"],
)
def test_missing_metric_is_a_failure_never_a_pass(breakage: str) -> None:
    rows = completed_rows()
    if breakage == "drop_gate_flow":
        rows = rows[1:]
    elif breakage == "drop_row_metric":
        exps = json.loads(rows[1]["expectations"])
        rows[1]["expectations"] = json.dumps([e for e in exps if e["name"] != "amount_valid"])
    elif breakage == "drop_dropped_count":
        rows[1]["dropped"] = None
    else:
        rows[2]["num_output_rows"] = None
    with pytest.raises(MetricsMissing):
        assess(SPEC, "COMPLETED", parse_flow_events(rows), rejected={}, duplicates=0)


def test_unmeasured_duplicates_is_a_failure() -> None:
    with pytest.raises(MetricsMissing):
        assess(SPEC, "COMPLETED", parse_flow_events(completed_rows()), rejected={})


def test_published_table_must_equal_validated_rows() -> None:
    rows = completed_rows()
    rows[2]["num_output_rows"] = "1"
    with pytest.raises(RuntimeError, match="must equal"):
        assess(SPEC, "COMPLETED", parse_flow_events(rows), rejected={}, duplicates=0)


# --- assess, failed ----------------------------------------------------------------------


def test_failed_gate_writes_error_rows_and_no_row_checks() -> None:
    out = assess(SPEC, "FAILED", parse_flow_events(failed_rows()), error_message=GATE_FAILED_MSG)
    assert out.status == "failed" and out.error_message == GATE_FAILED_MSG
    by_name = {c.check_name: c for c in out.checks}
    assert set(by_name) == set(rules.GATE_CHECKS)  # row checks never ran
    bad = by_name["reject_rate_within_limit"]
    assert (bad.severity, bad.passed, bad.detail) == ("error", False, GATE_FAILED_MSG)
    assert by_name["eligible_rows_positive"].passed


def test_failure_without_gate_metrics_still_fails_with_a_message() -> None:
    out = assess(SPEC, "CANCELED", {})
    assert (out.status, out.checks) == ("failed", ())
    assert "CANCELED" in out.error_message


# --- run_silver: the ops order -----------------------------------------------------------


def test_load_run_opens_before_the_update_and_closes_after_the_checks() -> None:
    ops = FakeOps()
    run_id = run(ops, ["RUNNING", "COMPLETED"], FakeEvents(completed_rows()))
    kinds = [e[0] for e in ops.events]
    assert kinds[0] == "start" and kinds[1] == "start_update" and kinds[-1] == "finish"
    assert set(kinds[2:-1]) == {"check"}
    start = ops.events[0][2]
    assert start["source_name"] == "core_banking" and start["load_date"] is None
    assert start["target_table"] == "meridian.silver.transactions"
    finish = ops.events[-1]
    assert finish[1] == run_id
    assert finish[2] == {"status": "partial", "rows_read": 1309, "rows_loaded": 1306,
                         "rows_rejected": 3, "error_message": None}  # fmt: skip


def test_every_update_is_a_full_refresh() -> None:
    ops = FakeOps()
    run(ops, ["COMPLETED"], FakeEvents(completed_rows()))
    assert ops.events[1][2] == {"full_refresh": True}


def test_failed_update_is_logged_then_raised() -> None:
    ops = FakeOps()
    with pytest.raises(PipelineUpdateFailed):
        run(ops, ["FAILED"], FakeEvents(failed_rows(), error=GATE_FAILED_MSG))
    finish = ops.events[-1][2]
    assert finish["status"] == "failed" and finish["error_message"] == GATE_FAILED_MSG
    checks = [e[2]["check_name"] for e in ops.events if e[0] == "check"]
    assert checks == list(rules.GATE_CHECKS)


def test_missing_metrics_fail_the_run_and_reraise() -> None:
    ops = FakeOps()
    with pytest.raises(MetricsMissing):
        run(ops, ["COMPLETED"], FakeEvents(completed_rows()[1:]))
    finish = ops.events[-1][2]
    assert finish["status"] == "failed" and "MetricsMissing" in finish["error_message"]
    assert not [e for e in ops.events if e[0] == "check"]


def test_start_update_error_still_closes_the_run() -> None:
    class Broken(FakePipelines):
        def start_update(self, pipeline_id: str, *, full_refresh: bool) -> str:
            raise PermissionError("not the pipeline owner")

    ops = FakeOps()
    with pytest.raises(PermissionError):
        run_silver(SPEC, "p", ops, Broken(ops, ["COMPLETED"]), FakeEvents([]), measure)
    assert [e[0] for e in ops.events] == ["start", "finish"]
    assert ops.events[-1][2]["status"] == "failed"


def test_wait_times_out_instead_of_polling_forever() -> None:
    ticks = iter(range(100))
    with pytest.raises(TimeoutError):
        wait_for_update(
            FakePipelines(FakeOps(), ["RUNNING"]), "p", "u",
            poll_seconds=1, timeout_seconds=3, sleep=lambda s: None, clock=lambda: next(ticks),
        )  # fmt: skip


# --- cli ---------------------------------------------------------------------------------


def test_cli_finds_the_source_by_its_bronze_table() -> None:
    configs = load_sources(REPO_ROOT / "conf" / "sources.yml")
    source = find_source(configs, rules.BRONZE_TABLE)
    assert (source.name, source.type) == ("core_banking", "file")
    with pytest.raises(SystemExit):
        find_source(configs, "meridian.bronze.nope")


def test_cli_requires_pipeline_id() -> None:
    args = parse_args(["--config", "c.yml", "--pipeline-id", "p", "--triggered-by", "job"])
    assert (args.pipeline_id, args.triggered_by) == ("p", "job")
    with pytest.raises(SystemExit):
        parse_args(["--config", "c.yml"])
