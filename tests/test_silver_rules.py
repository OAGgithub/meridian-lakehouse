"""Unit tests for the silver transaction rules. Structure only: what the SQL *does* is
checked on the warehouse in tests/integration/test_silver_rules_sql.py.

The parity tests tie silver to the generator, so a new kind of dirt in generate_dirt.py
fails here instead of passing silently into silver.
"""

import re

import pytest

from meridian_lakehouse.generate_dirt import (
    ALT_TS_FORMATS,
    CANONICAL_TS_FORMAT,
    NULL_TOKENS,
    WHITESPACE_FIELDS,
)
from meridian_lakehouse.ingest.core_banking import FINISHED_OK
from meridian_lakehouse.silver import transactions_rules as r
from meridian_lakehouse.transactions import CSV_COLUMNS, Channel, Direction

# strftime -> Spark datetime pattern, for the pieces the generator uses.
_STRFTIME_TO_SPARK = {
    "%Y": "yyyy", "%m": "MM", "%d": "dd", "%H": "HH", "%M": "mm", "%S": "ss",
    "T": "'T'", "Z": "X", "+00:00": "XXX",
}  # fmt: skip


def to_spark(fmt: str) -> str:
    keys = sorted(_STRFTIME_TO_SPARK, key=len, reverse=True)
    pattern = "|".join(re.escape(k) for k in keys)
    return re.sub(pattern, lambda m: _STRFTIME_TO_SPARK[m.group(0)], fmt)


def test_every_fraud_field_reaches_silver_in_order() -> None:
    names = [name for name, _ in r.parsed_columns()]
    expected = [r.TS_COLUMN if c == "timestamp" else c for c in CSV_COLUMNS]
    assert names[: len(CSV_COLUMNS)] == expected


def test_lineage_columns_kept() -> None:
    names = {name for name, _ in r.parsed_columns()}
    assert {"_run_id", "_source_file", "_ingested_at", "_corrupt_record"} <= names


def test_timestamp_formats_match_the_generator_exactly() -> None:
    generator = {to_spark(f) for f in (CANONICAL_TS_FORMAT, *ALT_TS_FORMATS)}
    silver = {f.pattern.removesuffix("X") if f.zoneless else f.pattern for f in r.TS_FORMATS}
    assert silver == generator


def test_every_pattern_parses_an_explicit_offset() -> None:
    # A pattern without an offset letter would depend on the session time zone.
    for f in r.TS_FORMATS:
        assert f.pattern.endswith("X"), f.pattern


def test_null_tokens_cover_the_generator() -> None:
    assert {t.upper() for t in NULL_TOKENS} <= set(r.NULL_TOKENS)


@pytest.mark.parametrize("column", WHITESPACE_FIELDS)
def test_every_padded_field_is_trimmed_with_the_regex(column: str) -> None:
    expr = dict(r.parsed_columns())[column]
    assert f"regexp_replace(`{column}`, '^\\\\s+|\\\\s+$', '')" in expr


def test_valid_channels_and_directions_come_from_the_enums() -> None:
    checks = {c.name: c.condition for c in r.ROW_CHECKS}
    for value in Channel:
        assert f"'{value.value}'" in checks["channel_valid"]
    for value in Direction:
        assert f"'{value.value}'" in checks["direction_valid"]


def test_check_names_unique_and_shared_by_both_consumers() -> None:
    names = [c.name for c in r.ROW_CHECKS]
    assert len(names) == len(set(names))
    assert list(r.expectations()) == names
    predicate = r.reject_predicate()
    failed = r.failed_checks_expr()
    for c in r.ROW_CHECKS:
        assert f"({c.condition})" in predicate
        assert f"'{c.name}'" in failed


def test_eligible_bronze_reads_only_finished_ok_runs_and_names_columns() -> None:
    sql = r.eligible_bronze_sql()
    for status in FINISHED_OK:
        assert f"'{status}'" in sql
    assert "SELECT *" not in sql
    assert "meridian.ops.load_run" in sql


def test_dedup_keeps_latest_source_timestamp_then_latest_landing() -> None:
    # Valid rows compete only with valid rows, so a corrupt copy never wins.
    assert f"PARTITION BY txn_id, {r.REJECTED_FLAG}" in r.DEDUP_RANK
    assert f"ORDER BY {r.TS_COLUMN} DESC, _ingested_at DESC" in r.DEDUP_RANK


def test_candidates_keep_every_rejected_row_and_one_valid_row_per_key() -> None:
    sql = r.candidates_sql("src")
    assert sql.endswith(f"WHERE {r.REJECTED_FLAG} OR _rn = 1")
    assert r.reject_predicate() in sql


def test_published_columns_are_the_fraud_fields_plus_lineage_all_commented() -> None:
    names = [n for n, _, _ in r.SILVER_COLUMNS]
    expected = [r.TS_COLUMN if c == "timestamp" else c for c in CSV_COLUMNS]
    assert names == [*expected, "_run_id", "_source_file", "_ingested_at"]
    assert all(comment.strip() for _, _, comment in r.SILVER_COLUMNS)
    assert set(names) <= {n for n, _ in r.parsed_columns()}


def test_internal_columns_are_not_published() -> None:
    names = {n for n, _, _ in r.SILVER_COLUMNS}
    assert not names & {"_corrupt_record", r.REJECTED_FLAG, "_source_file_hash"}


def test_gate_fails_empty_loads_and_reject_rate_above_one_percent() -> None:
    assert r.GATE_CHECKS["eligible_rows_positive"] == "rows_read > 0"
    assert "<= 0.01" in r.GATE_CHECKS["reject_rate_within_limit"]
    gate_outputs = {c.rsplit(" AS ", 1)[1] for c in r.GATE_COLUMNS}
    assert gate_outputs == {"rows_read", "rows_rejected", "reject_rate"}


@pytest.mark.parametrize(
    ("value", "literal"),
    [("plain", "'plain'"), ("it's", "'it\\'s'"), ("a\\b", "'a\\\\b'")],
)
def test_sql_string_literals_escape_quotes_and_backslashes(value: str, literal: str) -> None:
    assert r._sql_str(value) == literal
