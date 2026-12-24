"""The silver rules' SQL, run on the real warehouse against literal dirty rows.

Read-only: no table is read or written; the rows are a VALUES clause. Skipped unless
DATABRICKS_WAREHOUSE_ID is set (see test_bronze_invariants.py).
"""

from datetime import UTC, datetime

import pytest
from test_bronze_invariants import WAREHOUSE, query  # same folder; pytest prepends it to sys.path

from meridian_lakehouse.ingest.core_banking import METADATA_COLUMNS
from meridian_lakehouse.silver import transactions_rules as r
from meridian_lakehouse.transactions import CSV_COLUMNS

pytestmark = pytest.mark.skipif(not WAREHOUSE, reason="DATABRICKS_WAREHOUSE_ID not set")

EPOCH = int(datetime(2026, 1, 1, 21, 54, 48, tzinfo=UTC).timestamp())
GOOD = {
    "account_id": "ACC-0001", "counterparty_id": "CP-0001", "counterparty_name": "Acme Ltd",
    "amount": "686.70", "currency": "USD", "timestamp": "2026-01-01T21:54:48Z",
    "channel": "card", "direction": "debit", "merchant_category": "5411", "country": "US",
    "branch_id": None, "device_id": "DEV-1", "ip_address": "10.0.0.1",
}  # fmt: skip

# txn_id -> overrides of GOOD. The txn_id names the case.
CASES: dict[str, dict[str, str | None]] = {
    "good": {},
    "ts_space": {"timestamp": "2026-01-01 21:54:48"},
    "ts_slash": {"timestamp": "01/01/2026 21:54:48"},
    "ts_offset": {"timestamp": "2026-01-01T21:54:48+00:00"},
    "ts_day_first": {"timestamp": "13/01/2026 21:54:48"},
    "tab_padded": {"channel": " \tCARD", "currency": "usd \t", "account_id": "  ACC-0001 \t"},
    "name_na": {"counterparty_name": "N/A"},
    "name_null_token": {"counterparty_name": " null "},
    "name_blank": {"counterparty_name": "   "},
    "corrupt": {"_corrupt_record": "TXN-x,ACC-0001,..."},
    "amount_text": {"amount": "abc"},
    "amount_zero": {"amount": "0.00"},
    "channel_unknown": {"channel": "crypto"},
    "no_account": {"account_id": None},
}


def _lit(v: str | None) -> str:
    return "CAST(NULL AS STRING)" if v is None else r._sql_str(v)


def values_source(extra: dict[str, tuple[str, dict[str, str | None]]] | None = None) -> str:
    """CASES as a VALUES subquery. `extra` adds rows: label -> (txn_id, overrides)."""
    cols = [*CSV_COLUMNS, *METADATA_COLUMNS]
    rows = []
    cases = [(t, o) for t, o in CASES.items()] + list((extra or {}).values())
    for txn_id, overrides in cases:
        row = {
            **GOOD, "txn_id": txn_id, "_run_id": "run-1", "_source_file": "f.csv",
            "_source_file_hash": "h", "_corrupt_record": None, **overrides,
        }  # fmt: skip
        items = [
            "TIMESTAMP'2026-01-02 00:00:00'" if c == "_ingested_at" else _lit(row[c]) for c in cols
        ]
        rows.append(f"({', '.join(items)})")
    names = ", ".join(f"`{c}`" for c in cols)
    return f"(SELECT {names} FROM VALUES {', '.join(rows)} AS t({names}))"


@pytest.fixture(scope="module")
def results() -> dict[str, dict[str, str | None]]:
    sql = f"""
        SELECT txn_id, account_id, channel, currency, counterparty_name,
               CAST(to_unix_timestamp({r.TS_COLUMN}) AS STRING) AS epoch,
               CAST(amount AS STRING) AS amount,
               array_join({r.failed_checks_expr()}, ',') AS failed,
               CAST({r.reject_predicate()} AS STRING) AS rejected
        FROM ({r.parsed_sql(values_source())})
    """
    keys = ["txn_id", "account_id", "channel", "currency", "counterparty_name",
            "epoch", "amount", "failed", "rejected"]  # fmt: skip
    return {row[0]: dict(zip(keys, row, strict=True)) for row in query(sql)}


def test_good_row_passes_every_check(results: dict) -> None:
    row = results["good"]
    assert (row["failed"], row["rejected"]) == ("", "false")
    assert (row["epoch"], row["amount"]) == (str(EPOCH), "686.70")


@pytest.mark.parametrize("case", ["ts_space", "ts_slash", "ts_offset"])
def test_every_generator_format_parses_to_the_same_utc_instant(results: dict, case: str) -> None:
    assert results[case]["epoch"] == str(EPOCH)
    assert results[case]["rejected"] == "false"


def test_day_first_slash_date_is_rejected_not_guessed(results: dict) -> None:
    assert results["ts_day_first"]["epoch"] is None
    assert results["ts_day_first"]["failed"] == "timestamp_parseable"


def test_tabs_and_spaces_are_trimmed_and_case_conformed(results: dict) -> None:
    row = results["tab_padded"]
    assert (row["channel"], row["currency"], row["account_id"]) == ("card", "USD", "ACC-0001")
    assert row["rejected"] == "false"


@pytest.mark.parametrize("case", ["name_na", "name_null_token", "name_blank"])
def test_missing_name_tokens_become_null_and_are_not_rejected(results: dict, case: str) -> None:
    assert results[case]["counterparty_name"] is None
    assert results[case]["rejected"] == "false"


@pytest.mark.parametrize(
    ("case", "check"),
    [
        ("corrupt", "not_corrupt"),
        ("amount_text", "amount_valid"),
        ("amount_zero", "amount_valid"),
        ("channel_unknown", "channel_valid"),
        ("no_account", "account_id_present"),
    ],
)
def test_bad_rows_are_rejected_by_the_named_check(results: dict, case: str, check: str) -> None:
    assert results[case]["failed"] == check
    assert results[case]["rejected"] == "true"


def test_dedup_rank_keeps_the_later_landing_of_an_identical_row() -> None:
    sql = f"""
        SELECT _source_file, {r.DEDUP_RANK} AS rn FROM VALUES
          ('t1', false, TIMESTAMP'2026-01-01 00:00:00', TIMESTAMP'2026-01-02', 'first.csv'),
          ('t1', false, TIMESTAMP'2026-01-01 00:00:00', TIMESTAMP'2026-01-03', 'resent.csv')
        AS t(txn_id, {r.REJECTED_FLAG}, {r.TS_COLUMN}, _ingested_at, _source_file)
    """
    ranks = dict(query(sql))
    assert ranks == {"resent.csv": "1", "first.csv": "2"}


def test_candidates_and_gate_count_rows_read_after_dedup() -> None:
    """Double export of 'good', plus a corrupt row sharing its txn_id: one valid row survives
    deduplication and the corrupt row is kept for the drop to count. rows_read for the
    VALUES source = len(CASES) + 1 duplicate + 1 corrupt twin - 1 collapsed = len(CASES) + 1.
    """
    src = values_source(
        extra={"good_dup": ("good", {}), "good_corrupt": ("good", {"_corrupt_record": "x"})}
    )
    sql = f"""
        SELECT {", ".join(r.GATE_COLUMNS)},
               count_if(txn_id = 'good' AND NOT {r.REJECTED_FLAG}) AS good_valid,
               count_if(txn_id = 'good' AND {r.REJECTED_FLAG}) AS good_rejected
        FROM ({r.candidates_sql(src)})
    """
    rows_read, rows_rejected, _, good_valid, good_rejected = query(sql)[0]
    rejected_cases = {
        "ts_day_first", "corrupt", "amount_text", "amount_zero", "channel_unknown", "no_account",
    }  # fmt: skip
    assert (good_valid, good_rejected) == ("1", "1")
    assert rows_read == str(len(CASES) + 1)
    assert rows_rejected == str(len(rejected_cases) + 1)  # + the corrupt twin


def test_rejected_samples_and_duplicate_count_match_the_cases() -> None:
    src = values_source(extra={"good_dup": ("good", {})})
    by_check = {row[0]: row[1] for row in query(r.rejected_by_check_sql(source=src))}
    assert by_check == {
        "timestamp_parseable": "1", "not_corrupt": "1", "amount_valid": "2",
        "channel_valid": "1", "account_id_present": "1",
    }  # fmt: skip
    assert query(r.duplicates_sql(source=src)) == [["1"]]
