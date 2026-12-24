"""Silver rules for core banking transactions, defined once (DECISIONS.md #15).

Two consumers run these rules: the Lakeflow pipeline that builds silver, and the wrapper
task that lists rejected txn_ids for ops.dq_result. Both can run SQL, so every rule is a SQL
expression string. Pure: no Spark import. The unit tests check structure and that the rules
agree with the generator; tests/integration runs the same strings on the warehouse.

Order of work: read bronze rows from finished-OK runs, clean and type them (parsed_sql), flag
rows that fail a ROW_CHECK, deduplicate the valid rows on txn_id (candidates_sql), then drop
the flagged rows. Rejected rows are kept through deduplication so the drop can count them:
the candidates are exactly rows_read (DECISIONS.md #15).
"""

from dataclasses import dataclass

from meridian_lakehouse.ingest.core_banking import FINISHED_OK, METADATA_COLUMNS
from meridian_lakehouse.ops import LOAD_RUN
from meridian_lakehouse.silver.runner import ModelSpec
from meridian_lakehouse.transactions import CSV_COLUMNS, Channel, Direction

BRONZE_TABLE = "meridian.bronze.core_banking_transactions"
SILVER_TABLE = "meridian.silver.transactions"
NATURAL_KEY = "txn_id"
# Bronze's `timestamp` is renamed: .claude/rules/sql.md requires typed timestamps named *_ts.
TS_COLUMN = "txn_ts"

MAX_REJECT_RATE = 0.01  # above this share of eligible rows rejected, the run fails


@dataclass(frozen=True, slots=True)
class TsFormat:
    """A Spark datetime pattern. Zoneless source formats get a 'Z' appended before parsing,
    so every pattern parses an explicit UTC offset and none depends on the session zone."""

    pattern: str
    zoneless: bool


TS_FORMATS: tuple[TsFormat, ...] = (
    TsFormat("yyyy-MM-dd'T'HH:mm:ssX", zoneless=False),  # 2026-01-01T21:54:48Z
    TsFormat("yyyy-MM-dd'T'HH:mm:ssXXX", zoneless=False),  # 2026-01-01T21:54:48+00:00
    TsFormat("yyyy-MM-dd HH:mm:ssX", zoneless=True),  # 2026-01-01 21:54:48
    TsFormat("MM/dd/yyyy HH:mm:ssX", zoneless=True),  # 01/01/2026 21:54:48, month first
)

# Compared after trimming, case-insensitively. Spark's CSV reader already turns an empty
# field into NULL; a whitespace-only field trims to '' and is caught here.
NULL_TOKENS: tuple[str, ...] = ("", "NULL", "N/A")

LOWERCASE_COLUMNS = ("channel", "direction")
UPPERCASE_COLUMNS = ("currency", "country")


@dataclass(frozen=True, slots=True)
class RowCheck:
    """A rule every silver row must pass. `condition` is never NULL, so NOT(condition)
    is exactly the rejected rows, in the pipeline and in the wrapper's query alike."""

    name: str  # becomes the expectation name and the dq_result check_name
    condition: str


def _sql_str(value: str) -> str:
    """A SQL string literal. Backslash-escapes, which Spark SQL supports (checked on the
    warehouse, 2026-12-23)."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _q(column: str) -> str:
    return f"`{column}`"


def _in_list(values: list[str]) -> str:
    return ", ".join(_sql_str(v) for v in values)


ROW_CHECKS: tuple[RowCheck, ...] = (
    RowCheck("not_corrupt", "_corrupt_record IS NULL"),
    RowCheck("txn_id_present", "txn_id IS NOT NULL"),
    RowCheck("account_id_present", "account_id IS NOT NULL"),
    RowCheck("timestamp_parseable", f"{TS_COLUMN} IS NOT NULL"),
    RowCheck("amount_valid", "coalesce(amount > 0, false)"),
    RowCheck("channel_valid", f"coalesce(channel IN ({_in_list([c.value for c in Channel])}), false)"),
    RowCheck(
        "direction_valid",
        f"coalesce(direction IN ({_in_list([d.value for d in Direction])}), false)",
    ),
)

REJECTED_FLAG = "_rejected"

# Keep the latest by source timestamp; for equal timestamps the later landing wins, so a
# resent file beats the original (DECISIONS.md #10). Partitioning by the flag too means
# valid rows compete only with valid rows: a corrupt copy can never beat its valid twin.
DEDUP_RANK = (
    f"row_number() OVER (PARTITION BY {NATURAL_KEY}, {REJECTED_FLAG} "
    f"ORDER BY {TS_COLUMN} DESC, _ingested_at DESC)"
)

# The gate: one row over the candidates, checked with expect_all_or_fail. A failure stops
# the update before silver is written.
GATE_COLUMNS: tuple[str, ...] = (
    "count(*) AS rows_read",
    f"count_if({REJECTED_FLAG}) AS rows_rejected",
    f"try_divide(count_if({REJECTED_FLAG}), count(*)) AS reject_rate",
)
GATE_CHECKS: dict[str, str] = {
    "eligible_rows_positive": "rows_read > 0",
    "reject_rate_within_limit": f"coalesce(reject_rate <= {MAX_REJECT_RATE}, false)",
}


def clean_text(column: str) -> str:
    """Trim all whitespace, then map NULL_TOKENS to NULL. Spark's trim() strips spaces only,
    not tabs, so the generator's ' \\t' padding needs the regex."""
    trimmed = f"regexp_replace({_q(column)}, '^\\\\s+|\\\\s+$', '')"
    tokens = _in_list([t.upper() for t in NULL_TOKENS])
    return f"CASE WHEN upper({trimmed}) IN ({tokens}) THEN NULL ELSE {trimmed} END"


def parse_timestamp(column: str) -> str:
    cleaned = clean_text(column)
    with_zone = f"concat({cleaned}, 'Z')"
    attempts = [
        f"try_to_timestamp({with_zone if f.zoneless else cleaned}, {_sql_str(f.pattern)})"
        for f in TS_FORMATS
    ]
    return f"coalesce({', '.join(attempts)})"


def parsed_columns() -> tuple[tuple[str, str], ...]:
    """(output name, SQL expression over bronze columns), in silver column order."""
    out: list[tuple[str, str]] = []
    for col in CSV_COLUMNS:
        if col == "amount":
            out.append((col, f"try_cast({clean_text(col)} AS DECIMAL(18,2))"))
        elif col == "timestamp":
            out.append((TS_COLUMN, parse_timestamp(col)))
        elif col in LOWERCASE_COLUMNS:
            out.append((col, f"lower({clean_text(col)})"))
        elif col in UPPERCASE_COLUMNS:
            out.append((col, f"upper({clean_text(col)})"))
        else:
            out.append((col, clean_text(col)))
    # Lineage back to bronze. _corrupt_record is needed by not_corrupt and dropped later.
    out.extend((m, _q(m)) for m in METADATA_COLUMNS if m != "_source_file_hash")
    return tuple(out)


def select_list() -> list[str]:
    """parsed_columns() as `expr AS name` items, for selectExpr() or a SELECT."""
    return [f"{expr} AS {_q(name)}" for name, expr in parsed_columns()]


def eligible_bronze_sql(bronze_table: str = BRONZE_TABLE, load_run: str = LOAD_RUN) -> str:
    """Bronze rows whose run finished OK. A failed run's rows never reach silver (#10)."""
    columns = ", ".join(_q(c) for c in (*CSV_COLUMNS, *METADATA_COLUMNS))
    return (
        f"SELECT {columns} FROM {bronze_table} "
        f"WHERE _run_id IN (SELECT run_id FROM {load_run} "
        f"WHERE status IN ({_in_list(list(FINISHED_OK))}))"
    )


def parsed_sql(source: str | None = None) -> str:
    """Cleaned, typed rows. `source` is a table name or a parenthesised subquery; by default
    the eligible bronze rows."""
    src = source if source is not None else f"({eligible_bronze_sql()})"
    return f"SELECT {', '.join(select_list())} FROM {src} AS b"


def expectations() -> dict[str, str]:
    """For @dp.expect_all_or_drop: name -> condition a good row satisfies."""
    return {c.name: c.condition for c in ROW_CHECKS}


def reject_predicate() -> str:
    """True for a row that fails any ROW_CHECK."""
    return "NOT (" + " AND ".join(f"({c.condition})" for c in ROW_CHECKS) + ")"


def failed_checks_expr() -> str:
    """ARRAY<STRING> of the checks a row fails, empty for a good row. For dq_result detail."""
    items = ", ".join(
        f"CASE WHEN NOT ({c.condition}) THEN {_sql_str(c.name)} END" for c in ROW_CHECKS
    )
    return f"array_compact(array({items}))"


def candidates_sql(source: str | None = None) -> str:
    """Parsed rows plus REJECTED_FLAG: every rejected row, and the latest valid row per
    txn_id. Its row count is rows_read."""
    names = [name for name, _ in parsed_columns()]
    cols = ", ".join(_q(n) for n in names)
    flagged = f"SELECT {cols}, {reject_predicate()} AS {REJECTED_FLAG} FROM ({parsed_sql(source)})"
    ranked = f"SELECT {cols}, {REJECTED_FLAG}, {DEDUP_RANK} AS _rn FROM ({flagged})"
    return f"SELECT {cols}, {REJECTED_FLAG} FROM ({ranked}) WHERE {REJECTED_FLAG} OR _rn = 1"


# The published table: (name, type, comment). The table itself is the documentation
# (.claude/rules/sql.md), so every column carries a comment.
SILVER_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("txn_id", "STRING", "Natural key. Unique in this table."),
    ("account_id", "STRING", "Trimmed. Links to account master."),
    ("counterparty_id", "STRING", "Trimmed. The other side; needed for pass-through detection."),
    ("counterparty_name", "STRING", "Trimmed; blank, NULL and N/A tokens become NULL."),
    ("amount", "DECIMAL(18,2)", "Always positive; direction carries the sign."),
    ("currency", "STRING", "Upper-cased ISO 4217 code."),
    (TS_COLUMN, "TIMESTAMP", "Transaction time in UTC, parsed from four source formats."),
    ("channel", "STRING", "Lower-cased: wire / ach / card / atm / branch."),
    ("direction", "STRING", "Lower-cased: debit / credit."),
    ("merchant_category", "STRING", "MCC-style code; NULL where not applicable."),
    ("country", "STRING", "Upper-cased country code of the transaction."),
    ("branch_id", "STRING", "NULL where no branch involved."),
    ("device_id", "STRING", "NULL where no device involved."),
    ("ip_address", "STRING", "NULL where no IP involved."),
    ("_run_id", "STRING", "Bronze load run this row came from; FK to meridian.ops.load_run."),
    ("_source_file", "STRING", "Landed file this row came from."),
    ("_ingested_at", "TIMESTAMP", "UTC time the row was written to bronze."),
)


def silver_schema() -> str:
    """DDL-style schema for the published materialized view, comments included."""
    return ", ".join(f"{_q(n)} {t} COMMENT {_sql_str(c)}" for n, t, c in SILVER_COLUMNS)


def rejected_by_check_sql(sample: int = 20, source: str | None = None) -> str:
    """Per failed check: how many candidate rows fail it, and a sample of their txn_ids.
    For dq_result detail; the counts should equal the pipeline's failed_records."""
    return (
        f"SELECT check_name, count(*) AS n, slice(sort_array(collect_list(txn_id)), 1, {sample}) "
        f"AS sample FROM (SELECT txn_id, explode({failed_checks_expr()}) AS check_name "
        f"FROM ({candidates_sql(source)}) WHERE {REJECTED_FLAG}) GROUP BY check_name"
    )


def duplicates_sql(source: str | None = None) -> str:
    """How many valid rows deduplication collapsed. One row, one column: duplicates."""
    return (
        f"SELECT count(*) - count(DISTINCT {NATURAL_KEY}) AS duplicates "
        f"FROM ({parsed_sql(source)}) WHERE NOT {reject_predicate()}"
    )


def model_spec(source_name: str, source_type: str) -> ModelSpec:
    """What the silver runner needs. Source identity comes from conf/sources.yml, so it is
    a value here, never a hard-coded name (ops-logging: source-agnostic)."""
    return ModelSpec(
        source_name=source_name,
        source_type=source_type,
        source_object=BRONZE_TABLE,
        target_table=SILVER_TABLE,
        gate_flow="transactions_gate",
        drop_flow="transactions_valid",
        target_flow="transactions",
        gate_checks=GATE_CHECKS,
        row_checks=tuple(c.name for c in ROW_CHECKS),
        natural_key=NATURAL_KEY,
    )
