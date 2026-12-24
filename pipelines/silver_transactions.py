"""Lakeflow pipeline: meridian.silver.transactions (DECISIONS.md #15).

Every rule comes from meridian_lakehouse.silver.transactions_rules, installed from the
project wheel. The wrapper task that reports this pipeline to ops imports the same module,
so the two cannot disagree. Runs only on Databricks: pyspark.pipelines is not installed
locally, and no test imports this file.

    transactions_candidates  temp view   parsed rows + _rejected; valid rows deduplicated
    transactions_gate        private MV  one row; fails the update on an empty or bad load
    transactions_valid       private MV  drops rejected rows; its metrics go to dq_result
    transactions             published   meridian.silver.transactions
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from meridian_lakehouse.silver import transactions_rules as rules

spark = SparkSession.builder.getOrCreate()


@dp.temporary_view(name="transactions_candidates")
def transactions_candidates():
    return spark.sql(rules.candidates_sql())


@dp.materialized_view(name="transactions_gate", private=True)
@dp.expect_all_or_fail(rules.GATE_CHECKS)
def transactions_gate():
    return spark.read.table("transactions_candidates").selectExpr(*rules.GATE_COLUMNS)


@dp.materialized_view(name="transactions_valid", private=True)
@dp.expect_all_or_drop(rules.expectations())
def transactions_valid():
    # Reading the gate makes this flow wait for it, so a failed gate skips it and silver
    # keeps its previous contents (spike, 2026-12-23). The gate is one row; the join adds
    # no rows.
    gate = spark.read.table("transactions_gate").select("rows_read")
    return spark.read.table("transactions_candidates").crossJoin(gate).drop("rows_read")


@dp.materialized_view(
    name="transactions",
    comment="Core banking transactions: typed, trimmed, deduplicated on txn_id. "
    "Rejected rows are counted in meridian.ops.dq_result, never kept here.",
    schema=rules.silver_schema(),
)
def transactions():
    return spark.read.table("transactions_valid").select(*(n for n, _, _ in rules.SILVER_COLUMNS))
