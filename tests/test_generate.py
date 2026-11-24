"""Tests for the synthetic core banking generator.

Dirt is checked by reading the written CSVs back, not by trusting DirtReport, so a
regression in rendering or writing is caught as well as one in sampling.
"""

import csv
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from meridian_lakehouse.generate import file_name, generate_files, main
from meridian_lakehouse.generate_dirt import (
    ALT_TS_FORMATS,
    CANONICAL_TS_FORMAT,
    NULL_TOKENS,
    apply_dirt,
    dirt_rng,
)
from meridian_lakehouse.generate_distributions import build_population, generate_day
from meridian_lakehouse.transactions import CSV_COLUMNS, Channel, Direction, Transaction

START = date(2026, 1, 1)
TS = CSV_COLUMNS.index("timestamp")
NAME = CSV_COLUMNS.index("counterparty_name")


def run(out: Path, *args: str) -> dict[str, bytes]:
    main(["--out", str(out), *args])
    return {p.name: p.read_bytes() for p in sorted(out.glob("*.csv"))}


def read_rows(path: Path) -> tuple[list[str], list[list[str]]]:
    with path.open(encoding="utf-8", newline="") as f:
        header, *rows = csv.reader(f)
    return header, rows


@pytest.fixture(scope="module")
def two_weeks(tmp_path_factory: pytest.TempPathFactory) -> list[Path]:
    out = tmp_path_factory.mktemp("two_weeks")
    main(["--out", str(out), "--seed", "42", "--days", "14"])
    return sorted(out.glob("*.csv"))


# --- determinism --------------------------------------------------------------------------


def test_same_seed_writes_identical_files(tmp_path: Path) -> None:
    first = run(tmp_path / "a", "--seed", "42", "--days", "3")
    second = run(tmp_path / "b", "--seed", "42", "--days", "3")
    assert len(first) == 3
    assert first == second


def test_different_seed_writes_different_files(tmp_path: Path) -> None:
    a = run(tmp_path / "a", "--seed", "42", "--days", "1")
    b = run(tmp_path / "b", "--seed", "43", "--days", "1")
    assert a.keys() == b.keys()
    assert a != b


def test_a_day_does_not_depend_on_days_or_start(tmp_path: Path) -> None:
    jan3 = file_name(date(2026, 1, 3))
    short = run(tmp_path / "short", "--seed", "42", "--days", "3")
    long = run(tmp_path / "long", "--seed", "42", "--days", "7")
    alone = run(tmp_path / "alone", "--seed", "42", "--days", "1", "--start", "2026-01-03")
    assert short[jan3] == long[jan3] == alone[jan3]


# --- file shape -----------------------------------------------------------------------------


def test_every_file_has_header_and_exactly_one_malformed_row(two_weeks: list[Path]) -> None:
    assert len(two_weeks) == 14
    for path in two_weeks:
        header, rows = read_rows(path)
        assert tuple(header) == CSV_COLUMNS
        short = [r for r in rows if len(r) != len(CSV_COLUMNS)]
        assert len(short) == 1, path.name
        assert len(short[0]) < len(CSV_COLUMNS)
        assert short[0][0].startswith("TXN-"), "truncation must keep txn_id"


# --- dirt actually appears ------------------------------------------------------------------


def test_duplicates_appear_and_are_exact_repeats(two_weeks: list[Path]) -> None:
    n_duplicated = 0
    for path in two_weeks:
        _, rows = read_rows(path)
        by_id: defaultdict[str, list[list[str]]] = defaultdict(list)
        for row in rows:
            by_id[row[0]].append(row)
        for txn_id, group in by_id.items():
            if len(group) > 1:
                n_duplicated += 1
                assert all(r == group[0] for r in group), txn_id
    assert n_duplicated > 0


def test_mixed_timestamp_formats_appear_and_all_parse_as_utc(two_weeks: list[Path]) -> None:
    formats = (CANONICAL_TS_FORMAT, *ALT_TS_FORMATS)
    seen: Counter[str] = Counter()
    for path in two_weeks:
        file_day = date.fromisoformat(path.stem.rsplit("_", 1)[1])
        _, rows = read_rows(path)
        for row in rows:
            if len(row) <= TS:
                continue
            fmt = next((f for f in formats if _parses(row[TS], f)), None)
            assert fmt is not None, f"unparseable timestamp {row[TS]!r}"
            seen[fmt] += 1
            # Bank-local days start at 05:00 UTC, so a row can fall on the next UTC date.
            parsed = datetime.strptime(row[TS], fmt).replace(tzinfo=UTC).date()
            assert parsed in (file_day, date.fromordinal(file_day.toordinal() + 1))
    assert set(seen) == set(formats), f"missing formats: {set(formats) - set(seen)}"


def test_whitespace_and_missing_names_appear(two_weeks: list[Path]) -> None:
    padded = missing = 0
    for path in two_weeks:
        _, rows = read_rows(path)
        padded += sum(any(v != v.strip() for v in row) for row in rows)
        missing += sum(len(row) > NAME and row[NAME] in NULL_TOKENS for row in rows)
    assert padded > 0
    assert missing > 0


def test_report_agrees_with_rows() -> None:
    for _, dirty in generate_files(7, START, 5):
        assert len(dirty.rows[dirty.report.malformed_index]) < len(CSV_COLUMNS)
        ids = Counter(r[0] for r in dirty.rows)
        assert sum(n - 1 for n in ids.values()) == dirty.report.duplicates


def test_apply_dirt_rejects_empty_day() -> None:
    with pytest.raises(ValueError):
        apply_dirt([], dirt_rng(42, START))


# --- clean records --------------------------------------------------------------------------


def test_clean_day_is_sorted_utc_and_has_unique_ids() -> None:
    txns = generate_day(START, 42, build_population(42))
    assert txns
    assert all(t.timestamp.utcoffset().total_seconds() == 0 for t in txns)
    assert [t.timestamp for t in txns] == sorted(t.timestamp for t in txns)
    assert len({t.txn_id for t in txns}) == len(txns)


VALID_TXN = Transaction(
    txn_id="TXN-1", account_id="ACC-1", counterparty_id="CP-1", counterparty_name="X",
    amount=Decimal("10.00"), currency="USD", timestamp=datetime(2026, 1, 1, tzinfo=UTC),
    channel=Channel.CARD, direction=Direction.DEBIT, merchant_category="5411",
    country="US", branch_id=None, device_id=None, ip_address=None,
)  # fmt: skip


@pytest.mark.parametrize(
    "overrides",
    [
        {"timestamp": datetime(2026, 1, 1)},  # naive
        {"amount": Decimal("0.00")},
        {"amount": Decimal("1.005")},
        {"channel": "card"},  # plain str, not Channel
    ],
)
def test_transaction_rejects_invalid_values(overrides: dict[str, object]) -> None:
    # replace() builds a new instance, so __post_init__ validation runs again.
    with pytest.raises((ValueError, TypeError)):
        replace(VALID_TXN, **overrides)


def _parses(value: str, fmt: str) -> bool:
    try:
        datetime.strptime(value, fmt)
    except ValueError:
        return False
    return True
