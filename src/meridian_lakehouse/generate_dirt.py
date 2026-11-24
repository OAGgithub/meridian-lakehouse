"""Deliberate dirt for the synthetic core banking generator.

Turns one day of clean Transactions into the string rows a messy core banking export
would contain. Pure: no I/O, and all randomness comes from the rng passed in.

Every kind of dirt here is something a later layer must handle:

- timestamp in mixed formats. All are UTC wall-clock time; some formats drop the zone.
- leading/trailing whitespace on text fields
- missing counterparty_name, as an empty string or a null token
- exact duplicate rows, simulating a double export (DECISIONS.md #8)
- exactly one malformed row per file: a truncated line with too few columns
"""

import random
from dataclasses import dataclass
from datetime import date, datetime

from meridian_lakehouse.transactions import CSV_COLUMNS, Transaction

CANONICAL_TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

# Non-canonical timestamp formats and the share of rows that get each. Slashes are always
# month-first, never day-first, so silver can parse them with one unambiguous rule.
ALT_TS_FORMATS = {
    "%Y-%m-%d %H:%M:%S": 0.05,
    "%m/%d/%Y %H:%M:%S": 0.04,
    "%Y-%m-%dT%H:%M:%S+00:00": 0.03,
}

WHITESPACE_SHARE = 0.03
WHITESPACE_FIELDS = (
    "account_id", "counterparty_id", "counterparty_name",
    "currency", "channel", "direction", "country",
)  # fmt: skip
PADDINGS = (" ", "  ", " \t")

MISSING_NAME_SHARE = 0.02
NULL_TOKENS = ("", "", "NULL", "N/A")  # blank is the most common; tokens are the realistic rest

DUPLICATE_SHARE = 0.005
MALFORMED_MAX_DROPPED = 4  # trailing columns cut from the truncated row

_COL = {name: i for i, name in enumerate(CSV_COLUMNS)}


@dataclass(frozen=True, slots=True)
class DirtReport:
    """How much of each kind of dirt was applied. For logging and tests, not for the CSV."""

    alt_timestamps: int
    padded: int
    missing_names: int
    duplicates: int
    malformed_index: int  # position of the truncated row in DirtyDay.rows


@dataclass(frozen=True, slots=True)
class DirtyDay:
    rows: tuple[tuple[str, ...], ...]
    report: DirtReport


def dirt_rng(seed: int, day: date) -> random.Random:
    """A separate stream from the clean data, so tuning dirt never changes the clean rows."""
    return random.Random(f"{seed}:{day.isoformat()}:dirt")


def render_row(txn: Transaction) -> list[str]:
    """Clean CSV rendering: canonical timestamp, None as empty string."""
    return [_render_value(getattr(txn, col)) for col in CSV_COLUMNS]


def _render_value(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime(CANONICAL_TS_FORMAT)
    return str(value)  # StrEnum renders as its value, Decimal as e.g. "686.70"


def _alt_ts_format(rng: random.Random) -> str | None:
    r = rng.random()
    for fmt, share in ALT_TS_FORMATS.items():
        if r < share:
            return fmt
        r -= share
    return None


def apply_dirt(txns: list[Transaction], rng: random.Random) -> DirtyDay:
    if not txns:
        raise ValueError("apply_dirt needs at least one transaction to make a malformed row")

    alt_timestamps = padded = missing_names = 0
    rows: list[list[str]] = []
    for txn in txns:
        row = render_row(txn)

        fmt = _alt_ts_format(rng)
        if fmt is not None:
            row[_COL["timestamp"]] = txn.timestamp.strftime(fmt)
            alt_timestamps += 1

        if rng.random() < MISSING_NAME_SHARE:
            row[_COL["counterparty_name"]] = rng.choice(NULL_TOKENS)
            missing_names += 1

        if rng.random() < WHITESPACE_SHARE:
            i = _COL[rng.choice(WHITESPACE_FIELDS)]
            pad = rng.choice(PADDINGS)
            row[i] = rng.choice((pad + row[i], row[i] + pad, pad + row[i] + pad))
            padded += 1

        rows.append(row)

    # Choose the malformed row first and keep it out of the duplicates, so there is
    # exactly one malformed line per file. Truncating from the end keeps txn_id intact,
    # which lets silver name the bad row in dq_result.
    malformed_src = rng.randrange(len(rows))
    candidates = [i for i in range(len(rows)) if i != malformed_src]
    n_duplicates = min(sum(rng.random() < DUPLICATE_SHARE for _ in rows), len(candidates))
    duplicate_copies = [list(rows[i]) for i in rng.sample(candidates, n_duplicates)]

    malformed = rows[malformed_src][: -rng.randint(1, MALFORMED_MAX_DROPPED)]
    rows[malformed_src] = malformed

    for copy in duplicate_copies:
        rows.insert(rng.randrange(len(rows) + 1), copy)

    malformed_index = next(i for i, row in enumerate(rows) if row is malformed)
    return DirtyDay(
        rows=tuple(tuple(row) for row in rows),
        report=DirtReport(
            alt_timestamps=alt_timestamps,
            padded=padded,
            missing_names=missing_names,
            duplicates=n_duplicates,
            malformed_index=malformed_index,
        ),
    )
