"""Tests for the ingestion entrypoint: argument handling and per-source failure isolation."""

import re
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import yaml
from test_ingest_base import REPO_ROOT, FakeOps, FakeSource, make_config

from meridian_lakehouse.ingest.base import ConfigError, load_sources, parse_sources
from meridian_lakehouse.ingest.cli import (
    parse_args,
    read_ddl,
    run_sources,
    select_sources,
)


class BrokenSource(FakeSource):
    fail_on_land = True


def configs(*entries: dict[str, Any]) -> list[Any]:
    return parse_sources({"sources": list(entries)})


def test_config_is_required() -> None:
    with pytest.raises(SystemExit):
        parse_args([])


def test_no_source_flag_selects_every_source() -> None:
    cs = configs(make_config(name="a"), make_config(name="b"))
    assert select_sources(cs, None) == cs


def test_source_flag_selects_by_name_in_given_order() -> None:
    cs = configs(make_config(name="a"), make_config(name="b"))
    assert [c.name for c in select_sources(cs, ["b", "a"])] == ["b", "a"]


def test_unknown_source_name_fails_before_anything_runs() -> None:
    with pytest.raises(SystemExit, match="unknown source"):
        select_sources(configs(make_config(name="a")), ["typo"])


def test_one_failing_source_does_not_stop_the_next() -> None:
    cs = configs(
        make_config(name="broken", extractor=f"{__name__}:BrokenSource"),
        make_config(name="ok"),
    )
    ops = FakeOps()
    failed = run_sources(cs, ops, "job", no_ddl)

    assert failed == ["broken"]
    finishes = [e[2]["status"] for e in ops.events if e[0] == "finish"]
    # broken: every item is attempted and fails. ok: both items succeed.
    assert finishes == ["failed", "failed", "succeeded", "succeeded"]


def no_ddl(statement: str) -> None:
    raise AssertionError(f"unexpected DDL: {statement}")


def write_ddl(tmp_path: Path, name: str, body: str) -> str:
    p = tmp_path / name
    p.write_text(body, encoding="utf-8")
    return p.as_posix()


def test_read_ddl_strips_trailing_semicolon_and_whitespace(tmp_path: Path) -> None:
    assert read_ddl(write_ddl(tmp_path, "t.sql", "\nSELECT 'a;b' ;\n\n")) == "SELECT 'a;b'"


def test_repo_ddl_is_one_statement() -> None:
    configs_ = load_sources(REPO_ROOT / "conf" / "sources.yml")
    [core] = [c for c in configs_ if c.name == "core_banking"]
    assert core.ddl and core.ddl.endswith("sql/bronze/core_banking_transactions.sql")
    statement = read_ddl(core.ddl)
    # A ';' ending a line is a statement terminator; ';' inside COMMENT strings is fine.
    assert not re.search(r";\s*$", statement, re.MULTILINE), "spark.sql runs one statement"


def test_missing_ddl_file_fails_at_config_load(tmp_path: Path) -> None:
    entry = make_config(ddl="../sql/nope.sql")
    (tmp_path / "sources.yml").write_text(yaml.safe_dump({"sources": [entry]}), encoding="utf-8")
    with pytest.raises(ConfigError, match="ddl file not found"):
        load_sources(tmp_path / "sources.yml")


def test_ddl_runs_before_the_source_and_is_read_from_file(tmp_path: Path) -> None:
    ddl = write_ddl(tmp_path, "t.sql", "-- note\nCREATE TABLE IF NOT EXISTS x (a STRING);\n")
    [c] = configs(make_config(name="a"))
    ops = FakeOps()
    ran: list[str] = []

    def execute(statement: str) -> None:
        ran.append(statement)
        assert not ops.events, "DDL must run before any load_run row"

    assert run_sources([replace(c, ddl=ddl)], ops, "job", execute) == []
    assert ran == ["-- note\nCREATE TABLE IF NOT EXISTS x (a STRING)"]
    assert ops.events  # the source then ran


def test_failing_ddl_skips_that_source_only(tmp_path: Path) -> None:
    ddl = write_ddl(tmp_path, "bad.sql", "CREATE TABLE nope")
    bad, ok = configs(make_config(name="bad"), make_config(name="ok"))
    ops = FakeOps()

    def execute(statement: str) -> None:
        raise RuntimeError("PARSE_SYNTAX_ERROR")

    assert run_sources([replace(bad, ddl=ddl), ok], ops, "job", execute) == ["bad"]
    assert {e[2]["source_name"] for e in ops.events if e[0] == "start"} == {"ok"}
