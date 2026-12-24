"""Entrypoint for the silver job:
`meridian-silver --config <sources.yml> --pipeline-id <id> [--triggered-by job]`.

Runs the silver transactions pipeline through silver.runner, which logs it to meridian.ops.
The source's name and type come from sources.yml, found by its bronze table.
"""

import argparse
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, get_args

from meridian_lakehouse.ingest.base import SourceConfig, TriggeredBy, load_sources
from meridian_lakehouse.silver import transactions_rules as rules
from meridian_lakehouse.silver.runner import RejectedSample, run_silver


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="meridian-silver")
    p.add_argument("--config", type=Path, required=True, help="path to conf/sources.yml")
    p.add_argument("--pipeline-id", required=True, help="the silver Lakeflow pipeline")
    p.add_argument("--triggered-by", choices=get_args(TriggeredBy), default="manual")
    return p.parse_args(argv)


def find_source(configs: list[SourceConfig], bronze_table: str) -> SourceConfig:
    """Pure. The source whose bronze table silver reads; fails before any run starts."""
    matches = [c for c in configs if c.bronze_table == bronze_table]
    if len(matches) != 1:
        raise SystemExit(f"expected one source with bronze_table={bronze_table}, got {matches}")
    return matches[0]


# Event-log queries, parameterised. Checked from a serverless job on 2026-12-23.
_FLOW_ROWS = """
SELECT origin.flow_name AS flow_name,
       details:flow_progress.status::string AS status,
       details:flow_progress.metrics.num_output_rows::string AS num_output_rows,
       details:flow_progress.data_quality.dropped_records::string AS dropped,
       details:flow_progress.data_quality.expectations::string AS expectations
FROM event_log(:pipeline_id)
WHERE origin.update_id = :update_id
  AND event_type = 'flow_progress'
  AND details:flow_progress.status::string IN ('COMPLETED', 'FAILED', 'SKIPPED', 'STOPPED')
ORDER BY timestamp
"""

_ERROR_MESSAGE = """
SELECT coalesce(error.exceptions[0].message, message) AS msg
FROM event_log(:pipeline_id)
WHERE origin.update_id = :update_id AND level = 'ERROR'
ORDER BY CASE WHEN event_type = 'update_progress' THEN 0 ELSE 1 END, timestamp DESC
LIMIT 1
"""


class SdkPipelines:
    """PipelineClient over the Databricks SDK. Auth comes from the job's runtime."""

    def __init__(self) -> None:
        from databricks.sdk import WorkspaceClient  # preinstalled on serverless env 3

        self._w = WorkspaceClient()

    def start_update(self, pipeline_id: str, *, full_refresh: bool) -> str:
        return self._w.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=full_refresh).update_id

    def update_state(self, pipeline_id: str, update_id: str) -> str:
        update = self._w.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id).update
        return update.state.value


class SparkEvents:
    """EventSource over event_log(). The caller must own the pipeline (DECISIONS.md #15)."""

    def __init__(self, spark: Any) -> None:
        self._spark = spark

    def _rows(self, sql: str, pipeline_id: str, update_id: str) -> list[Any]:
        args = {"pipeline_id": pipeline_id, "update_id": update_id}
        return self._spark.sql(sql, args=args).collect()

    def flow_rows(self, pipeline_id: str, update_id: str) -> list[Mapping[str, Any]]:
        return [r.asDict() for r in self._rows(_FLOW_ROWS, pipeline_id, update_id)]

    def error_message(self, pipeline_id: str, update_id: str) -> str | None:
        rows = self._rows(_ERROR_MESSAGE, pipeline_id, update_id)
        return rows[0]["msg"] if rows else None


def spark_measure(spark: Any) -> tuple[dict[str, RejectedSample], int]:
    """Rejected txn_id samples by check, and the duplicate count, using the same rules
    the pipeline ran."""
    rejected = {
        r["check_name"]: RejectedSample(int(r["n"]), tuple(r["sample"]))
        for r in spark.sql(rules.rejected_by_check_sql()).collect()
    }
    duplicates = int(spark.sql(rules.duplicates_sql()).first()["duplicates"])
    return rejected, duplicates


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    source = find_source(load_sources(args.config), rules.BRONZE_TABLE)

    from pyspark.sql import SparkSession  # Databricks only; not installed locally

    from meridian_lakehouse.ops import spark_ops_sink

    spark = SparkSession.builder.getOrCreate()
    run_id = run_silver(
        rules.model_spec(source.name, source.type),
        args.pipeline_id,
        spark_ops_sink(),
        SdkPipelines(),
        SparkEvents(spark),
        lambda: spark_measure(spark),
        triggered_by=args.triggered_by,
    )
    print(f"silver run {run_id} finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
