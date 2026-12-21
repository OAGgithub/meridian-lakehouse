"""Integration checks against the real workspace: bronze and ops agree, however many runs.

Skipped unless DATABRICKS_WAREHOUSE_ID is set. Read-only: SELECTs through the SQL Statement
API, via the Databricks CLI's saved auth. Run after `databricks bundle run ingest_bronze`:

    DATABRICKS_WAREHOUSE_ID=<id> uv run pytest tests/integration -v

These are invariants, so they hold after one run or ten. Re-running the job and checking
again is the idempotency test (ROADMAP session 3).
"""

import json
import os
import subprocess

import pytest

WAREHOUSE = os.environ.get("DATABRICKS_WAREHOUSE_ID")
BRONZE = "meridian.bronze.core_banking_transactions"
pytestmark = pytest.mark.skipif(not WAREHOUSE, reason="DATABRICKS_WAREHOUSE_ID not set")


def query(sql: str) -> list[list[str | None]]:
    body = json.dumps({"warehouse_id": WAREHOUSE, "statement": sql, "wait_timeout": "50s"})
    out = subprocess.run(
        ["databricks", "api", "post", "/api/2.0/sql/statements", "--json", body],
        capture_output=True,
        check=True,
        env={**os.environ, "MSYS_NO_PATHCONV": "1"},  # Git Bash would rewrite the /api path
    )
    result = json.loads(out.stdout.decode("utf-8"))
    assert result["status"]["state"] == "SUCCEEDED", result["status"]
    return result.get("result", {}).get("data_array") or []


def test_each_file_content_landed_by_at_most_one_finished_run() -> None:
    """The idempotency claim itself: no bytes were ever loaded twice by successful runs."""
    rows = query(f"""
        SELECT b._source_file_hash, count(DISTINCT b._run_id) AS runs
        FROM {BRONZE} b
        JOIN meridian.ops.load_run r ON r.run_id = b._run_id
        WHERE r.status IN ('succeeded', 'partial')
        GROUP BY b._source_file_hash
        HAVING count(DISTINCT b._run_id) > 1
    """)
    assert rows == []


def test_rows_loaded_in_ops_matches_rows_in_bronze_per_run() -> None:
    rows = query(f"""
        SELECT r.run_id, r.rows_loaded, count(b._run_id) AS in_bronze
        FROM meridian.ops.load_run r
        LEFT JOIN {BRONZE} b ON b._run_id = r.run_id
        WHERE r.target_table = '{BRONZE}' AND r.status IN ('succeeded', 'partial')
        GROUP BY r.run_id, r.rows_loaded
        HAVING r.rows_loaded <> count(b._run_id)
    """)
    assert rows == []


def test_every_finished_run_reconciles_and_has_dq_rows() -> None:
    rows = query(f"""
        SELECT r.run_id
        FROM meridian.ops.load_run r
        LEFT JOIN meridian.ops.dq_result d ON d.run_id = r.run_id
        WHERE r.target_table = '{BRONZE}' AND r.status IN ('succeeded', 'partial')
        GROUP BY r.run_id, r.rows_read, r.rows_loaded, r.rows_rejected
        HAVING r.rows_read <> r.rows_loaded + r.rows_rejected OR count(d.run_id) = 0
    """)
    assert rows == []


def test_no_bronze_row_without_a_load_run_row() -> None:
    rows = query(f"""
        SELECT b._run_id FROM {BRONZE} b
        LEFT ANTI JOIN meridian.ops.load_run r ON r.run_id = b._run_id
        LIMIT 5
    """)
    assert rows == []
