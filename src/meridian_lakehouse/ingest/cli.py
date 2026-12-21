"""Entrypoint for the ingestion job: `meridian-ingest --config <sources.yml> [--source NAME]`.

The Asset Bundle runs this as a python_wheel_task. With no --source it runs every source in
sources.yml, so adding a source never means editing the job definition.
"""

import argparse
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import get_args

from meridian_lakehouse.ingest.base import (
    OpsSink,
    SourceConfig,
    TriggeredBy,
    build_source,
    load_sources,
)


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="meridian-ingest")
    p.add_argument("--config", type=Path, required=True, help="path to conf/sources.yml")
    p.add_argument("--source", action="append", help="source name; repeatable; default all")
    p.add_argument("--triggered-by", choices=get_args(TriggeredBy), default="manual")
    return p.parse_args(argv)


def select_sources(configs: list[SourceConfig], names: list[str] | None) -> list[SourceConfig]:
    """Pure. Unknown names fail before any source runs, so a typo is never a silent no-op."""
    if not names:
        return configs
    known = {c.name: c for c in configs}
    unknown = [n for n in names if n not in known]
    if unknown:
        raise SystemExit(f"unknown source(s): {unknown}; known: {sorted(known)}")
    return [known[n] for n in names]


def read_ddl(path: str) -> str:
    """Pure-ish: the file's single statement, trailing ';' removed (spark.sql takes one)."""
    text = Path(path).read_text(encoding="utf-8").strip()
    return text.removesuffix(";").rstrip()


def run_sources(
    configs: list[SourceConfig],
    ops: OpsSink,
    triggered_by: TriggeredBy,
    execute_ddl: Callable[[str], object],
) -> list[str]:
    """Ensure each source's table exists, then run it. Returns the names that failed.

    One failing source does not stop the others. A failure inside run() is already in
    ops.load_run (BaseSource.run logs before re-raising). A DDL failure happens before any
    load_run row exists, so it shows only in the job's exit code and stderr.
    """
    failed: list[str] = []
    for config in configs:
        try:
            if config.ddl:
                execute_ddl(read_ddl(config.ddl))
            build_source(config, ops).run(triggered_by)
        except Exception as exc:  # noqa: BLE001 -- logged to ops by run(); exit code below
            print(f"source {config.name!r} failed: {exc!r}", file=sys.stderr)
            failed.append(config.name)
    return failed


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    configs = select_sources(load_sources(args.config), args.source)

    from pyspark.sql import SparkSession  # Databricks only; not installed locally

    from meridian_lakehouse.ops import spark_ops_sink

    spark = SparkSession.builder.getOrCreate()
    failed = run_sources(configs, spark_ops_sink(), args.triggered_by, spark.sql)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
