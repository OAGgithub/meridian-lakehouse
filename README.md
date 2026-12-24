# meridian-lakehouse

A retail bank data platform built on Databricks. Portfolio project held to
production standards: every load is logged, every transform is tested, and
the transaction schema is wide enough to support fraud and AML detection
without re-ingesting anything.

## Architecture

```
sources            bronze              silver            gold
---------------    ----------------    --------------    ----------------
core banking CSV   as received,        typed, deduped,   business marts
account master     all STRING,         conformed keys    (fraud/AML later)
FRED API           append-only
                        |
                        +--> ops.load_run    every run, win or lose
                             ops.dq_result   every quality check
```

Three sources land in a Unity Catalog volume, move through bronze → silver →
gold, run on a Databricks Job, and report on their own health in `ops`.

## Platform

Databricks Free Edition (serverless) · Unity Catalog · PySpark + SQL ·
Lakeflow Declarative Pipelines · Databricks Jobs · Python 3.12 via `uv`.

Decisions and the reasoning behind them: [DECISIONS.md](DECISIONS.md).
Working agreements for AI-assisted development: [CLAUDE.md](CLAUDE.md).

## Status

| Piece | State |
| --- | --- |
| Catalog `meridian`, schemas `bronze`/`silver`/`gold`/`ops` | done |
| Volume `meridian.bronze.landing` | done |
| `ops.load_run`, `ops.dq_result` | done |
| Synthetic source data generator | done |
| Bronze ingestion: core banking → `bronze.core_banking_transactions` | done |
| Silver: `bronze.core_banking_transactions` → `silver.transactions` (Lakeflow) | done |
| Gold marts | not started |

## Running it

```bash
uv sync
uv run pytest
uv run python -m meridian_lakehouse.generate --seed 42 --days 90
```

The generator writes one deliberately dirty CSV per day to `data/` (gitignored).
The same `--seed` always produces identical files; `--start` (default 2026-01-01)
and `--out` are optional.

### Ingesting to bronze (on Databricks)

Ingestion runs on Databricks serverless, not locally (DECISIONS.md #9). It needs the
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/) logged in to your workspace:

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
databricks bundle deploy                 # build the wheel, create the dev job
databricks fs cp data/core_banking_transactions_2026-01-01.csv \
  dbfs:/Volumes/meridian/bronze/landing/core_banking/inbox/
databricks bundle run ingest_bronze      # every source in conf/sources.yml
```

Each file gets one row in `meridian.ops.load_run`, and its checks go to
`meridian.ops.dq_result`. Running the job again on the same files adds no bronze rows:
each re-run is logged as a `succeeded` run with 0 rows read (DECISIONS.md #10).

To check that bronze and `ops` agree after any number of runs (read-only; the warehouse id
is shown by `databricks warehouses list`):

```bash
DATABRICKS_WAREHOUSE_ID=<id> uv run pytest tests/integration -v
```

Plain `uv run pytest` skips these.

### Building silver (on Databricks)

Silver is a Lakeflow pipeline, started by a job that logs each run to `ops`
(DECISIONS.md #15). After `databricks bundle deploy`:

```bash
databricks bundle run silver             # not: bundle run silver_transactions
```

`silver` is the job. It opens a `meridian.ops.load_run` row, runs a full refresh of the
`silver_transactions` pipeline, and copies the pipeline's quality metrics into
`meridian.ops.dq_result`. Rejected rows are listed there by `txn_id`, never kept in
`meridian.silver.transactions`. If more than 1% of rows are rejected, the run fails and
silver keeps its previous contents. Running the pipeline directly with
`bundle run silver_transactions` builds the same table but writes nothing to `ops`.

The same integration command above also checks the silver rules' SQL on the warehouse.

Secrets live in `.env` (never committed). See `.env.example` for the keys.
