"""CLI: write synthetic, deliberately dirty core banking CSVs, one file per day.

    uv run python -m meridian_lakehouse.generate --seed 42 --days 90

Same --seed, --start and --days always produce byte-identical files.
"""

import argparse
import csv
from collections.abc import Iterator, Sequence
from datetime import date, timedelta
from pathlib import Path

from meridian_lakehouse.generate_dirt import DirtyDay, apply_dirt, dirt_rng
from meridian_lakehouse.generate_distributions import build_population, generate_day
from meridian_lakehouse.transactions import CSV_COLUMNS

DEFAULT_START = date(2026, 1, 1)  # fixed, not today: see DECISIONS.md #8
DEFAULT_OUT = Path("data")


def file_name(day: date) -> str:
    return f"core_banking_transactions_{day.isoformat()}.csv"


def generate_files(seed: int, start: date, days: int) -> Iterator[tuple[date, DirtyDay]]:
    """Pure: dirty rows for each calendar day. Weekends included, at lower volume."""
    population = build_population(seed)
    for offset in range(days):
        day = start + timedelta(days=offset)
        yield day, apply_dirt(generate_day(day, seed, population), dirt_rng(seed, day))


def write_csv(path: Path, rows: Sequence[Sequence[str]]) -> None:
    # newline="" hands line endings to the csv module, which always writes \r\n (RFC 4180).
    # Without it, Windows would turn those into \r\r\n.
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(CSV_COLUMNS)
        writer.writerows(rows)


def _positive_int(value: str) -> int:
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {n}")
    return n


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, required=True, help="makes the run reproducible")
    parser.add_argument("--days", type=_positive_int, default=90, help="days to generate")
    parser.add_argument(
        "--start", type=date.fromisoformat, default=DEFAULT_START, help="first day, YYYY-MM-DD"
    )
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help="output directory")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)

    total_rows = total_duplicates = n_files = 0
    for day, dirty in generate_files(args.seed, args.start, args.days):
        write_csv(args.out / file_name(day), dirty.rows)
        n_files += 1
        total_rows += len(dirty.rows)
        total_duplicates += dirty.report.duplicates

    print(
        f"wrote {n_files} files, {total_rows} rows ({total_duplicates} duplicates, "
        f"{n_files} malformed) to {args.out}"
    )


if __name__ == "__main__":
    main()
