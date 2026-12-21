# Decisions

Short records of choices that would otherwise be invisible later.

## 1. Azure + Databricks over GCP
GCP was chosen first for BigQuery's no-credit-card sandbox — a
convenience argument, not a market one. An analysis of 22,000 data
engineering job ads shows two dominant stacks: Spark+Databricks+Azure
and Spark+Snowflake+dbt+AWS. GCP appears in neither. Databricks also
matches existing PySpark experience.

Cost: roughly two hours of Terraform rewritten. Concepts transferred
unchanged — buckets→volumes, service accounts→service principals,
IAM→RBAC, raw/staging/marts→bronze/silver/gold.

## 2. Unity Catalog volume as the landing zone, not ADLS Gen2
Free Edition supports external locations, so ADLS was possible. It was
deferred because it requires a service principal, RBAC assignment,
storage credential and external location — an hour of plumbing before
any data moves.

Planned as a later migration instead. Moving a landing zone from
managed storage to customer-managed storage is what teams actually do
when they outgrow a default, and doing it as a migration demonstrates
more than doing it on day one.

## 3. Lakeflow Declarative Pipelines, not dbt (yet)
dbt is the stronger résumé keyword but belongs to the Snowflake path.
Lakeflow is native, included in Free Edition, and one tool fewer while
learning the platform.

dbt-databricks is planned as a later migration. 

## 4. Databricks Jobs, not Azure Data Factory
ADF bills per pipeline run and adds nothing this project needs.
Databricks Jobs is included.

## 5. Retail banking over healthcare
Finance was chosen for domain leverage: a year of transactional,
marketing and risk data at a national bank. Synthetic data is credible
because the patterns come from having seen real exports. 

## 6. Bronze is all STRING
Typing happens in silver. A source that gains, loses or retypes a
column can never break a bronze load — the failure surfaces in silver
where it can be reasoned about, instead of killing ingestion.
## 7. Claude Code setup: rules path-scoped, patterns in skills
CLAUDE.md is loaded in full at the start of every session, so everything
in it is paid for on every message whether or not it is relevant. The
docs put the target at under 200 lines.

So the split is by *when the content matters*:

- **CLAUDE.md** — true in every session: what the project is, what
  exists, commands, how to work. ~75 lines.
- **`.claude/rules/*.md`** — `verification.md` loads always; the rest
  carry `paths:` frontmatter and load only when a matching file is
  touched. Python conventions cost nothing while writing SQL.
- **`.claude/skills/*/SKILL.md`** — loaded only when relevant to the
  prompt. Detail goes in `reference/`, loaded only when the skill is.
- **`.claude/hooks/*.py`** — rules are context, not enforcement. The
  destructive-command guard is a PreToolUse hook because "never run
  DROP" in CLAUDE.md is a wish, not a control.

Written in Python rather than bash: this is a Windows machine, and shell
hooks fall back to PowerShell when Git Bash isn't found. Python is
already a hard dependency of the project.

## 8. Synthetic generator: fixed start date, ~500 rows/day, in-file duplicates
- **Start date defaults to 2026-01-01**, overridable with `--start`. Deriving
  it from today's date would make the same `--seed` produce different files
  on different days, which defeats determinism.
- **~500 rows on an average weekday, lighter at weekends.** Enough volume for
  the distributions to look real; small enough to open in a spreadsheet.
- **Duplicate `txn_id`s are exact repeated rows within one file**, simulating
  a double export. Cross-file duplicates belong to bronze idempotency
  (session 3), not to the generator.

## 9. Ingestion runs on Databricks serverless, not locally
Extractors run as Databricks jobs on serverless compute, the same place the
Session 6 orchestration will run them. A local runner would need Databricks
Connect plus a second code path for writing to `ops`, and "works on my laptop"
proves nothing about the scheduled job. Cost: the job cannot see the local
`data/` folder, so source files must already be in the landing volume when
`discover()` runs.

## 10. Idempotency: same bytes + a run that finished OK = already landed
Before reading anything, `land()` hashes the landed file (sha256, stored in bronze as
`_source_file_hash`). The file counts as already landed only if bronze has rows with that
hash whose `_run_id` finished `succeeded` or `partial` in `ops.load_run`. If so, the re-run
reports `rows_read=0, rows_loaded=0, rows_rejected=0` and `succeeded`. It also writes a
`source_file_not_already_landed` warn row naming the earlier run, so a skip is never
silent. `rows_read = rows_loaded + rows_rejected` still holds.

- **Retry after a failure loads again.** A failed run's rows cannot be deleted
  (`delta.appendOnly`), so they stay in bronze. The retry appends a fresh copy under a new
  `_run_id`. **Silver reads only rows from finished-OK runs**, so the failed copy never
  reaches it. A filename-only check would have reported the retry as a clean 0/0/0
  success.
- **A resend with new content loads as a new version.** If the same path landed earlier
  with different bytes, the new file lands too, and a `source_file_not_resent` warn row
  records the old hash. Choosing which version wins is silver's job (session 4).
- **Overlapping runs are prevented by the job, not the table.** The check and the append
  are separate steps, so two simultaneous runs could both land the same file. The job sets
  `max_concurrent_runs: 1`. A hand-run `meridian-ingest` alongside the job is not guarded.

Rejected alternatives:
- Skipping in `discover()` would write no `load_run` row for the re-run.
- A `rows_skipped` column would change the `ops` schema for one edge case.
- An insert-only MERGE on (hash, line number) would be atomic. But it would still treat a
  failed run's rows as landed, and it is unverified whether `delta.appendOnly` permits it.

## 11. Bronze file sources carry `_corrupt_record`
Spark's permissive CSV reader puts the raw text of a line it can't parse into
this column and leaves it NULL otherwise. The generator's truncated row drops
trailing columns (`branch_id`, `device_id`, `ip_address`) that are often
legitimately NULL. Without this flag, silver could not tell a cut-off row from
a valid one. Bronze keeps the row as received; silver rejects it into
`dq_result`. Because bronze keeps them, malformed rows count as loaded, not rejected:
bronze's `rows_rejected` is always 0 and the run is never `partial`. Their count goes into
a `corrupt_records_absent` warn row instead. A `row_count_positive` error check runs
before the append, so an empty or header-only file fails the run and writes nothing to
bronze. Verified on serverless on 2026-12-20: Spark *does* flag a row with too few
columns. It pads the missing columns with NULL and puts the raw line in `_corrupt_record`.
All three of the generator's truncated rows were caught this way.

## 12. Jobs ship as a wheel via a Databricks Asset Bundle
`databricks.yml` builds the package with `uv build --wheel` and defines each job
as a `python_wheel_task` on serverless. `conf/` is synced to the workspace and
passed by path, not packaged into the wheel, so a config change needs no rebuild.
The ingest job runs every source in `sources.yml` unless `--source` narrows it, so
a new source needs no edit to the job definition. Rejected: a notebook in a Git
folder that adds `src/` to `sys.path`, which is a second way of running the code,
one that session 6 would have to throw away.

The job pins serverless `environment_version: "3"`. Version `"2"` is below the project's
`requires-python >=3.12`, and the wheel failed to install with
`ERROR_UNSUPPORTED_PYTHON_VERSION`. Raise both together, never one alone.

## 13. Each source declares its own bronze DDL in `sources.yml`
An optional `ddl:` key points (relative to `sources.yml`) at a one-statement
`CREATE TABLE IF NOT EXISTS` file. The entrypoint runs it before that source's
load, every time, so a new source needs no manual setup step. A missing file fails
at config load, before any source runs. Limits: `IF NOT EXISTS` never alters an
existing table, so adding a column later is a separate migration, not this
mechanism. A DDL failure happens before any `load_run` row exists, so it shows
only in the job's exit code. Rejected: running the DDL by hand once per source,
which would add a manual step outside the "one YAML entry + one subclass" contract.

## 14. A failed item does not stop the rest of its source
`BaseSource.run()` logs a failed item as `failed` and moves on to the next item. At the
end it raises an `ExceptionGroup` of every failure, so the job still exits non-zero. One
bad day must not hold back every later day. Order does not matter, because silver
deduplicates by source timestamp, not by load order. A missing `inbox_path` fails the
source in `discover()`. An empty inbox is a normal "no file today" and loads nothing.

A file that `discover()` finds but can't load gets its own `failed` row with a NULL
`load_date`, and the error says why. The case in mind is a name with no business date,
such as `..._2026-01-05_corrected.csv`. It is never fetched, and the other files still
load. `ops.load_run.load_date` is nullable; I checked this in Unity Catalog on 2026-12-20.
