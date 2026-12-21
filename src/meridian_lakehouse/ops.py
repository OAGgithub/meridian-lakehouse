"""Writes run history and data-quality results to meridian.ops (see the ops-logging skill).

SqlOpsSink builds parameterised SQL and hands it to an executor that returns the number of
rows the statement affected. On Databricks the executor wraps spark.sql; in tests it is a
fake that records statements, so the exact SQL and arguments are checked without a cluster.

Every write must affect exactly one row. An UPDATE that matches nothing raises no error on
its own, so without this check a run could stay 'running' forever with its failure lost.

Values go in as named parameters (:name), never string-formatted: error_message holds
arbitrary exception text, quotes included.
"""

from collections.abc import Callable, Mapping
from datetime import date
from typing import Any, Literal

from meridian_lakehouse.ingest.base import RunStatus

SqlExecutor = Callable[[str, Mapping[str, Any]], int]  # returns rows affected


class OpsWriteError(RuntimeError):
    """A write to meridian.ops did not affect exactly one row."""

LOAD_RUN = "meridian.ops.load_run"
DQ_RESULT = "meridian.ops.dq_result"

_START_RUN = f"""
INSERT INTO {LOAD_RUN} (
  run_id, source_name, source_type, source_object, target_table, load_date,
  started_at, finished_at, status, rows_read, rows_loaded, rows_rejected,
  error_message, triggered_by
) VALUES (
  :run_id, :source_name, :source_type, :source_object, :target_table,
  CAST(:load_date AS DATE),
  current_timestamp(), NULL, 'running', NULL, NULL, NULL,
  NULL, :triggered_by
)
"""

# WHERE status = 'running': a run is finished exactly once. A second finish is a bug in
# the caller and must not silently rewrite history.
_FINISH_RUN = f"""
UPDATE {LOAD_RUN}
SET status        = :status,
    finished_at   = current_timestamp(),
    rows_read     = CAST(:rows_read AS BIGINT),
    rows_loaded   = CAST(:rows_loaded AS BIGINT),
    rows_rejected = CAST(:rows_rejected AS BIGINT),
    error_message = CAST(:error_message AS STRING)
WHERE run_id = :run_id AND status = 'running'
"""

_RECORD_CHECK = f"""
INSERT INTO {DQ_RESULT} (
  run_id, check_name, check_target, severity, passed,
  observed_value, expected_value, detail, checked_at
) VALUES (
  :run_id, :check_name, :check_target, :severity, :passed,
  :observed_value, :expected_value, CAST(:detail AS STRING), current_timestamp()
)
"""


class SqlOpsSink:
    """OpsSink backed by SQL. Pass spark.sql as the executor on Databricks."""

    def __init__(self, execute: SqlExecutor) -> None:
        self._execute = execute

    def _write_one(self, what: str, run_id: str, query: str, args: Mapping[str, Any]) -> None:
        affected = self._execute(query, args)
        if affected != 1:
            raise OpsWriteError(f"{what} for run {run_id} affected {affected} rows, expected 1")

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
    ) -> None:
        self._write_one(
            "start_run",
            run_id,
            _START_RUN,
            {
                "run_id": run_id,
                "source_name": source_name,
                "source_type": source_type,
                "source_object": source_object,
                "target_table": target_table,
                "load_date": load_date.isoformat() if load_date else None,
                "triggered_by": triggered_by,
            },
        )

    def finish_run(
        self,
        run_id: str,
        status: RunStatus,
        *,
        rows_read: int | None = None,
        rows_loaded: int | None = None,
        rows_rejected: int | None = None,
        error_message: str | None = None,
    ) -> None:
        # 0 rows means no 'running' row with this run_id: never started, or finished twice.
        self._write_one(
            "finish_run",
            run_id,
            _FINISH_RUN,
            {
                "run_id": run_id,
                "status": status,
                "rows_read": rows_read,
                "rows_loaded": rows_loaded,
                "rows_rejected": rows_rejected,
                "error_message": error_message,
            },
        )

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
    ) -> None:
        self._write_one(
            "record_check",
            run_id,
            _RECORD_CHECK,
            {
                "run_id": run_id,
                "check_name": check_name,
                "check_target": check_target,
                "severity": severity,
                "passed": passed,
                "observed_value": observed_value,
                "expected_value": expected_value,
                "detail": detail,
            },
        )


def spark_ops_sink() -> SqlOpsSink:
    """The real sink, for code running on Databricks."""
    from pyspark.sql import SparkSession  # Databricks only; not installed locally

    spark = SparkSession.builder.getOrCreate()

    def execute(query: str, args: Mapping[str, Any]) -> int:
        # Databricks DML returns one row with num_affected_rows (checked on a SQL warehouse,
        # 2026-12-20). A missing column raises KeyError: loud, not a silent 0.
        row = spark.sql(query, args=dict(args)).first()
        return int(row["num_affected_rows"]) if row is not None else 0

    return SqlOpsSink(execute)
