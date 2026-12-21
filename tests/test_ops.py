"""Tests for SqlOpsSink: the SQL it emits against meridian.ops, checked without Spark."""

import re
from collections.abc import Mapping
from datetime import date
from typing import Any

import pytest

from meridian_lakehouse.ingest.base import OpsSink
from meridian_lakehouse.ops import OpsWriteError, SqlOpsSink

# Column lists copied from .claude/skills/ops-logging/reference/schema.md.
LOAD_RUN_COLUMNS = [
    "run_id", "source_name", "source_type", "source_object", "target_table", "load_date",
    "started_at", "finished_at", "status", "rows_read", "rows_loaded", "rows_rejected",
    "error_message", "triggered_by",
]
DQ_RESULT_COLUMNS = [
    "run_id", "check_name", "check_target", "severity", "passed",
    "observed_value", "expected_value", "detail", "checked_at",
]


class RecordingExecutor:
    def __init__(self, affected: int = 1) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.affected = affected

    def __call__(self, query: str, args: Mapping[str, Any]) -> int:
        self.calls.append((query, dict(args)))
        return self.affected


def sink(affected: int = 1) -> tuple[SqlOpsSink, RecordingExecutor]:
    ex = RecordingExecutor(affected)
    return SqlOpsSink(ex), ex


def insert_columns(query: str) -> list[str]:
    cols = re.search(r"INSERT INTO \S+ \((.*?)\)", query, re.DOTALL)
    assert cols, query
    return [c.strip() for c in cols.group(1).split(",")]


def placeholders(query: str) -> set[str]:
    return set(re.findall(r"(?<!:):(\w+)", query))


def test_satisfies_ops_sink_protocol() -> None:
    _: OpsSink = SqlOpsSink(RecordingExecutor())  # a type checker enforces this line


def test_start_run_inserts_running_row_with_every_column() -> None:
    s, ex = sink()
    s.start_run(
        "r1", source_name="core_banking", source_type="file", source_object="/x.csv",
        target_table="meridian.bronze.t", load_date=date(2026, 1, 5), triggered_by="manual",
    )
    [(query, args)] = ex.calls
    assert "INSERT INTO meridian.ops.load_run" in query
    assert insert_columns(query) == LOAD_RUN_COLUMNS
    assert "'running'" in query
    assert args["load_date"] == "2026-01-05"
    assert placeholders(query) == set(args)



def test_start_run_passes_null_load_date_for_an_undated_item() -> None:
    s, ex = sink()
    s.start_run(
        "r1", source_name="core_banking", source_type="file", source_object="/x_corrected.csv",
        target_table="meridian.bronze.t", load_date=None, triggered_by="job",
    )
    [(_, args)] = ex.calls
    assert args["load_date"] is None  # CAST(NULL AS DATE); load_run.load_date is nullable


def test_finish_run_updates_only_a_running_row() -> None:
    s, ex = sink()
    s.finish_run("r1", "partial", rows_read=10, rows_loaded=9, rows_rejected=1)
    [(query, args)] = ex.calls
    assert "UPDATE meridian.ops.load_run" in query
    assert re.search(r"WHERE run_id = :run_id AND status = 'running'", query)
    assert args == {
        "run_id": "r1", "status": "partial", "rows_read": 10, "rows_loaded": 9,
        "rows_rejected": 1, "error_message": None,
    }
    assert placeholders(query) == set(args)


def test_error_message_is_a_parameter_not_spliced_into_sql() -> None:
    s, ex = sink()
    nasty = "ValueError(\"it's broken'; --\")"
    s.finish_run("r1", "failed", error_message=nasty)
    [(query, args)] = ex.calls
    assert nasty not in query
    assert args["error_message"] == nasty


def test_record_check_inserts_every_column() -> None:
    s, ex = sink()
    s.record_check(
        "r1", "source_columns_not_new", "meridian.bronze.t", severity="warn", passed=True,
        observed_value="", expected_value="",
    )
    [(query, args)] = ex.calls
    assert "INSERT INTO meridian.ops.dq_result" in query
    assert insert_columns(query) == DQ_RESULT_COLUMNS
    assert args["passed"] is True and args["detail"] is None
    assert placeholders(query) == set(args)


def test_finish_run_matching_no_running_row_fails_loudly() -> None:
    s, _ = sink(affected=0)  # never started, or already finished
    with pytest.raises(OpsWriteError, match="finish_run for run r1 affected 0 rows"):
        s.finish_run("r1", "succeeded", rows_read=1, rows_loaded=1, rows_rejected=0)


@pytest.mark.parametrize("affected", [0, 2])
def test_inserts_must_write_exactly_one_row(affected: int) -> None:
    s, _ = sink(affected=affected)
    with pytest.raises(OpsWriteError, match="record_check"):
        s.record_check(
            "r1", "x", "meridian.bronze.t", severity="warn", passed=True,
            observed_value="", expected_value="",
        )
