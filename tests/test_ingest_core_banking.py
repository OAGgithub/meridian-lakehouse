"""Local tests for the core banking extractor: discover, fetch and drift logic.

land() needs Spark and runs on Databricks. Its pure parts (hash, verdict, header) are tested
here; its run-twice behaviour is checked in tests/integration against the workspace.
"""

from datetime import date
from pathlib import Path

import pytest

from meridian_lakehouse.ingest.base import SourceConfig, WorkItem
from meridian_lakehouse.ingest.core_banking import (
    CoreBankingSource,
    PriorLanding,
    column_drift,
    file_sha256,
    landing_verdict,
    load_date_from_name,
    parse_header,
)


class NullOps:
    def start_run(self, *args: object, **kwargs: object) -> None: ...
    def finish_run(self, *args: object, **kwargs: object) -> None: ...
    def record_check(self, *args: object, **kwargs: object) -> None: ...


def make_source(tmp_path: Path) -> CoreBankingSource:
    config = SourceConfig(
        name="core_banking",
        type="file",
        schedule="0 0 6 * * ?",
        landing_path=str(tmp_path / "landing"),
        bronze_table="meridian.bronze.core_banking_transactions",
        extractor="meridian_lakehouse.ingest.core_banking:CoreBankingSource",
        options={"inbox_path": str(tmp_path / "inbox"), "file_glob": "core_banking_*.csv"},
    )
    return CoreBankingSource(config, NullOps())


def test_load_date_from_name() -> None:
    assert load_date_from_name("core_banking_transactions_2026-01-31.csv") == date(2026, 1, 31)
    with pytest.raises(ValueError, match="no business date"):
        load_date_from_name("core_banking_transactions.csv")


def test_discover_lists_inbox_in_date_order_and_ignores_other_files(tmp_path: Path) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    for name in ("core_banking_2026-01-02.csv", "core_banking_2026-01-01.csv", "notes.txt"):
        (inbox / name).write_text("x")

    items = list(make_source(tmp_path).discover())

    assert [i.load_date for i in items] == [date(2026, 1, 1), date(2026, 1, 2)]
    assert all(Path(i.source_object).parent == inbox for i in items)



def test_discover_flags_undated_file_instead_of_stopping(tmp_path: Path) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    for name in ("core_banking_2026-01-05_corrected.csv", "core_banking_2026-01-06.csv"):
        (inbox / name).write_text("x")

    items = list(make_source(tmp_path).discover())

    assert [(i.load_date, i.problem is None) for i in items] == [
        (None, False),
        (date(2026, 1, 6), True),
    ]
    assert "no business date" in (items[0].problem or "")

def test_discover_empty_inbox_finds_nothing(tmp_path: Path) -> None:
    (tmp_path / "inbox").mkdir()
    assert list(make_source(tmp_path).discover()) == []


def test_discover_missing_inbox_fails_loudly(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="inbox_path"):
        list(make_source(tmp_path).discover())  # no inbox dir created


def test_fetch_copies_bytes_unchanged_into_dated_folder(tmp_path: Path) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    src = inbox / "core_banking_2026-01-01.csv"
    payload = b"txn_id,amount\r\n  T1 ,10.00\r\nT2\r\n"  # dirt must survive the copy
    src.write_bytes(payload)
    source = make_source(tmp_path)
    item = WorkItem(date(2026, 1, 1), str(src))

    landed = Path(source.fetch(item))
    again = Path(source.fetch(item))  # re-fetch is safe

    assert landed == tmp_path / "landing" / "2026-01-01" / src.name
    assert again == landed
    assert landed.read_bytes() == payload
    assert src.exists()  # inbox copy left alone


def test_column_drift() -> None:
    declared = ["txn_id", "amount", "currency"]
    assert column_drift(["txn_id", "amount", "currency"], declared) == ([], [])
    assert column_drift(["txn_id", "amount", "currency", "memo"], declared) == (["memo"], [])
    assert column_drift(["txn_id", "amount"], declared) == ([], ["currency"])


def test_file_sha256_is_content_not_name(tmp_path: Path) -> None:
    a, b, c = tmp_path / "a.csv", tmp_path / "b.csv", tmp_path / "c.csv"
    a.write_bytes(b"txn_id\r\nT1\r\n")
    b.write_bytes(b"txn_id\r\nT1\r\n")
    c.write_bytes(b"txn_id\r\nT1 \r\n")  # one byte of whitespace dirt is a different file

    assert file_sha256(a) == file_sha256(b)
    assert file_sha256(a) != file_sha256(c)
    assert len(file_sha256(a)) == 64


PATH = "/Volumes/meridian/bronze/landing/core_banking/2026-01-01/x_2026-01-01.csv"


def test_verdict_first_landing_loads() -> None:
    v = landing_verdict(PATH, "h1", [])
    assert v.already_landed_by is None
    assert v.earlier_versions == []


def test_verdict_same_bytes_landed_ok_skips() -> None:
    v = landing_verdict(PATH, "h1", [PriorLanding("run-a", PATH, "h1")])
    assert v.already_landed_by == "run-a"


def test_verdict_same_bytes_at_another_path_still_skips() -> None:
    v = landing_verdict(PATH, "h1", [PriorLanding("run-a", "/elsewhere.csv", "h1")])
    assert v.already_landed_by == "run-a"


def test_verdict_resend_with_new_bytes_loads_and_flags_old_version() -> None:
    v = landing_verdict(PATH, "h2", [PriorLanding("run-a", PATH, "h1")])
    assert v.already_landed_by is None
    assert v.earlier_versions == ["h1"]


def test_verdict_is_deterministic_when_several_runs_match() -> None:
    prior = [PriorLanding("run-b", PATH, "h1"), PriorLanding("run-a", PATH, "h1")]
    assert landing_verdict(PATH, "h1", prior).already_landed_by == "run-a"


def test_parse_header_plain_and_padded() -> None:
    assert parse_header("txn_id, amount ,currency") == ["txn_id", "amount", "currency"]


def test_parse_header_strips_bom() -> None:
    assert parse_header("\ufefftxn_id,amount") == ["txn_id", "amount"]


def test_parse_header_respects_quotes() -> None:
    assert parse_header('txn_id,"amount, gross",currency') == [
        "txn_id",
        "amount, gross",
        "currency",
    ]


def test_parse_header_keeps_case_so_drift_reports_it() -> None:
    header = parse_header("Txn_ID,amount")
    assert column_drift(header, ["txn_id", "amount"]) == (["Txn_ID"], ["txn_id"])
