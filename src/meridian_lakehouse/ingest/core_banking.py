"""Core banking daily CSV export: volume inbox -> dated landing folder -> bronze, all STRING.

discover() and fetch() are plain file operations: on Databricks serverless, /Volumes/...
paths behave like a local filesystem. Only land() needs Spark, so it imports it lazily and
everything else is testable without a cluster.
"""

import csv
import hashlib
import re
import shutil
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import NoReturn

from meridian_lakehouse.ingest.base import BaseSource, DataQualityError, LandResult, WorkItem
from meridian_lakehouse.ops import LOAD_RUN

_DATE_IN_NAME = re.compile(r"(\d{4}-\d{2}-\d{2})\.csv$")
METADATA_COLUMNS = (
    "_run_id",
    "_source_file",
    "_source_file_hash",
    "_ingested_at",
    "_corrupt_record",
)
# A landing only counts if its run finished. Rows from a failed run stay in append-only
# bronze, and silver ignores them (DECISIONS.md #10).
FINISHED_OK = ("succeeded", "partial")


def file_sha256(path: str | Path) -> str:
    """Hex digest of the file's bytes. Streams, so a large export never sits in memory."""
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


@dataclass(frozen=True)
class PriorLanding:
    """One earlier run that finished OK and wrote rows for this file path or this content."""

    run_id: str
    source_file: str
    file_hash: str


@dataclass(frozen=True)
class LandingVerdict:
    already_landed_by: str | None  # run_id of a finished-OK landing of the same bytes
    earlier_versions: list[str]  # hashes previously landed at the same path (a resend)


def landing_verdict(landed_path: str, file_hash: str, prior: list[PriorLanding]) -> LandingVerdict:
    """Pure: decide skip-or-load from the finished-OK landings that match path or hash.

    Same bytes already landed (at any path) -> skip. Same path, different bytes -> load it
    as a new version and flag the resend. Rows from failed runs are never passed in, so a
    retry after a failure loads again instead of reporting a clean 0/0/0.
    """
    same_bytes = sorted(p.run_id for p in prior if p.file_hash == file_hash)
    resent = sorted(
        {p.file_hash for p in prior if p.source_file == landed_path and p.file_hash != file_hash}
    )
    return LandingVerdict(same_bytes[0] if same_bytes else None, resent)


def load_date_from_name(name: str) -> date:
    match = _DATE_IN_NAME.search(name)
    if not match:
        raise ValueError(f"no business date in file name: {name}")
    return date.fromisoformat(match.group(1))


def parse_header(line: str) -> list[str]:
    """Pure: the header line's column names, read the way a CSV reader would.

    Handles quoted names (which may contain commas) and a UTF-8 byte-order mark, which some
    exporters prepend and which would otherwise turn 'txn_id' into a drifted column.
    Case is kept: 'Txn_ID' is a different column, reported as drift, not silently mapped.
    """
    return [c.strip() for c in next(csv.reader([line.removeprefix("\ufeff")]))]


def column_drift(header: list[str], declared: list[str]) -> tuple[list[str], list[str]]:
    """Pure: (new in source, missing from source). Both become warn rows, never failures."""
    return [c for c in header if c not in declared], [c for c in declared if c not in header]


class CoreBankingSource(BaseSource):
    def discover(self) -> Iterable[WorkItem]:
        inbox = Path(self.config.options["inbox_path"])
        # An empty inbox is a normal "no file today". A missing one is a typo or an unmounted
        # volume, and globbing it would quietly find nothing, so it fails the source.
        if not inbox.is_dir():
            raise FileNotFoundError(f"inbox_path is not a directory: {inbox}")
        for path in sorted(inbox.glob(self.config.options["file_glob"])):
            try:
                yield WorkItem(load_date_from_name(path.name), str(path))
            except ValueError as exc:  # e.g. ..._2026-01-05_corrected.csv
                yield WorkItem(None, str(path), problem=str(exc))

    def fetch(self, item: WorkItem) -> str:
        src = Path(item.source_object)
        if item.load_date is None:  # run() never fetches an item with a problem
            raise ValueError(f"cannot fetch an item with no business date: {src}")
        dest = Path(self.config.landing_path) / item.load_date.isoformat() / src.name
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest)  # byte-for-byte; the inbox copy is left alone
        return dest.as_posix()

    def land(self, run_id: str, item: WorkItem, landed_path: str) -> LandResult:
        from pyspark.sql import SparkSession  # Databricks only; not installed locally
        from pyspark.sql import functions as F
        from pyspark.sql import types as T

        spark = SparkSession.builder.getOrCreate()
        table = self.config.bronze_table
        bronze = spark.table(table)

        # Idempotency (DECISIONS.md #10): skip only if a run that finished OK already
        # landed these exact bytes. Small result: one row per earlier landing, not per line.
        file_hash = file_sha256(landed_path)
        finished_ok = (
            spark.table(LOAD_RUN)
            .where(F.col("status").isin(*FINISHED_OK))
            .select(F.col("run_id").alias("_run_id"))
        )
        prior = [
            PriorLanding(r["_run_id"], r["_source_file"], r["_source_file_hash"])
            for r in bronze.where(
                (F.col("_source_file_hash") == file_hash) | (F.col("_source_file") == landed_path)
            )
            .select("_run_id", "_source_file", "_source_file_hash")
            .distinct()
            .join(finished_ok, "_run_id")
            .collect()
        ]
        verdict = landing_verdict(landed_path, file_hash, prior)

        self.ops.record_check(
            run_id, "source_file_not_already_landed", table, severity="warn",
            passed=verdict.already_landed_by is None,
            observed_value=verdict.already_landed_by or "",
            expected_value="no finished-OK run with this file hash",
            detail=f"sha256={file_hash}; skipped, rows_read=0 if not passed",
        )
        if verdict.already_landed_by:
            return LandResult(rows_read=0, rows_loaded=0, rows_rejected=0)

        self.ops.record_check(
            run_id, "source_file_not_resent", table, severity="warn",
            passed=not verdict.earlier_versions,
            observed_value=",".join(verdict.earlier_versions),
            expected_value="",
            detail="same path landed before with different bytes; both versions now in bronze",
        )

        first_line = spark.read.text(landed_path).first()
        if first_line is None:
            self._fail_row_count(run_id, table, "0 (empty file, no header)")
        header = parse_header(first_line[0])
        declared = [c for c in bronze.columns if c not in METADATA_COLUMNS]

        new, missing = column_drift(header, declared)
        self.ops.record_check(
            run_id, "source_columns_not_new", table, severity="warn", passed=not new,
            observed_value=",".join(new), expected_value="",
            detail="present in source, ignored by bronze",
        )
        self.ops.record_check(
            run_id, "source_columns_not_missing", table, severity="warn", passed=not missing,
            observed_value=",".join(missing), expected_value="",
            detail="declared in bronze, absent from source; landed as NULL",
        )

        # Schema built from the file's own header, all STRING: positional mapping matches.
        schema = T.StructType(
            [T.StructField(c, T.StringType()) for c in header]
            + [T.StructField("_corrupt_record", T.StringType())]
        )
        df = (
            spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(schema)
            .csv(landed_path)
            .withColumn("_run_id", F.lit(run_id))
            .withColumn("_source_file", F.lit(landed_path))
            .withColumn("_source_file_hash", F.lit(file_hash))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        for c in missing:
            df = df.withColumn(c, F.lit(None).cast("string"))
        df = df.select(*declared, *METADATA_COLUMNS)

        # No .cache(): serverless does not support it. Count what was read, then count what
        # actually arrived in the table; run() fails the run if they do not reconcile.
        rows_read = df.count()
        # severity='error' must leave bronze untouched, so this check runs before the append.
        if rows_read == 0:
            self._fail_row_count(run_id, table, "0 (header only)")
        self.ops.record_check(
            run_id, "row_count_positive", table, severity="error", passed=True,
            observed_value=str(rows_read), expected_value="> 0",
        )

        df.write.mode("append").saveAsTable(table)

        # Counted from the Delta table, not the CSV: Spark refuses a raw-CSV query whose only
        # referenced column is the corrupt-record column. Unverified on serverless: whether a
        # row with too few columns is flagged at all (DECISIONS.md #11).
        landed = (
            spark.table(table)
            .where(F.col("_run_id") == run_id)
            .agg(F.count(F.lit(1)).alias("n"), F.count("_corrupt_record").alias("corrupt"))
            .first()
        )
        rows_loaded, corrupt = landed["n"], landed["corrupt"]
        # Malformed rows are loaded, not rejected: bronze keeps them and silver rejects them
        # (DECISIONS.md #11). So rows_rejected stays 0, and this warn row is their count.
        self.ops.record_check(
            run_id, "corrupt_records_absent", table, severity="warn", passed=corrupt == 0,
            observed_value=str(corrupt), expected_value="0",
            detail="rows the CSV reader could not parse; kept in bronze, rejected by silver",
        )
        return LandResult(rows_read=rows_read, rows_loaded=rows_loaded, rows_rejected=0)

    def _fail_row_count(self, run_id: str, table: str, observed: str) -> NoReturn:
        self.ops.record_check(
            run_id, "row_count_positive", table, severity="error", passed=False,
            observed_value=observed, expected_value="> 0",
        )
        raise DataQualityError(f"row_count_positive failed for {table}: {observed}")
