"""Tests for the Gold GX quality gate, the BI snapshot and the `etl gold` / `validate --stage gold` CLI.

The good warehouse is built once per module; every failure case tampers with a copy of gold.duckdb.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import duckdb
import pytest

import etl.cli as etl_cli
from etl.cli import main
from etl.quality import run_gold_validation
from etl.transform import GoldTransformResult, publish_bi_snapshot
from tests.etl.conftest import PID

POST_1001 = PID[1001]
HINT = "etl gold --full-refresh"


def _tampered(built, tmp_path: Path, *statements: str):
    """Settings for a copy of the good gold.duckdb with the given SQL applied."""
    world, _ = built
    tmp_path.mkdir(parents=True, exist_ok=True)
    db = tmp_path / "gold.duckdb"
    shutil.copy(world.gold_db, db)
    con = duckdb.connect(str(db))
    try:
        for sql in statements:
            con.execute(sql)
    finally:
        con.close()
    return world.settings(
        gold_duckdb_path=str(db), gold_bi_duckdb_path=str(tmp_path / "gold_bi.duckdb")
    )


def test_good_warehouse_passes_with_all_tables_and_exact_checks(built):
    world, _ = built
    before = world.gold_db.stat()
    gate = run_gold_validation(world.settings())
    assert gate.passed, gate.errors
    assert gate.stage == "gold"
    assert [t.table_name for t in gate.tables] == [
        "dim_time",
        "dim_asset",
        "dim_post",
        "dim_bitcoin_network",
        "fact_market_candles",
        "agg_daily_market_summary",
        "agg_narrative_market_impact",
        "agg_post_event_study",
    ]
    assert all(t.row_count > 0 for t in gate.tables if t.table_name != "agg_post_event_study")
    types = {c.expectation_type for t in gate.tables for c in t.checks}
    assert {"sentinel_row_exists", "referential_integrity", "reconciliation"} <= types
    after = world.gold_db.stat()
    assert (before.st_size, before.st_mtime_ns) == (after.st_size, after.st_mtime_ns)


FAILURES = {
    "orphan_fact_asset": (
        [
            "UPDATE fact_market_candles SET asset_id = 99 WHERE time_id = 202501210000 AND asset_id = 1"
        ],
        "[fact_market_candles] referential_integrity (asset_id",
    ),
    "orphan_fact_post": (
        [
            "UPDATE fact_market_candles SET post_id = 5 WHERE time_id = 202501210000 AND asset_id = 1"
        ],
        "[fact_market_candles] referential_integrity (post_id",
    ),
    "orphan_aggregate_key": (
        ["UPDATE agg_post_event_study SET post_id = 5"],
        "[agg_post_event_study] referential_integrity (post_id",
    ),
    "orphan_aggregate_date": (
        ["UPDATE agg_daily_market_summary SET date_utc = DATE '2030-01-01'"],
        "[agg_daily_market_summary] referential_integrity (date_utc",
    ),
    "missing_post_sentinel": (
        ["DELETE FROM dim_post WHERE post_id = -1"],
        "[dim_post] sentinel_row_exists",
    ),
    "missing_network_sentinel": (
        ["DELETE FROM dim_bitcoin_network WHERE bitcoin_network_id = -1"],
        "[dim_bitcoin_network] sentinel_row_exists",
    ),
    "duplicate_fact_key": (
        [
            "INSERT INTO fact_market_candles SELECT * FROM fact_market_candles WHERE asset_id = 1 LIMIT 1"
        ],
        "[fact_market_candles] expect_compound_columns_to_be_unique",
    ),
    "duplicate_dim_key": (
        ["INSERT INTO dim_asset SELECT * FROM dim_asset WHERE asset_id = 1"],
        "[dim_asset] expect_column_values_to_be_unique",
    ),
    "duplicate_aggregate_key": (
        ["INSERT INTO agg_daily_market_summary SELECT * FROM agg_daily_market_summary LIMIT 1"],
        "[agg_daily_market_summary] expect_compound_columns_to_be_unique",
    ),
    "null_primary_key": (
        ["UPDATE dim_time SET time_id = NULL WHERE time_id = 202501210000"],
        "[dim_time] expect_column_values_to_not_be_null",
    ),
    "fact_count_vs_silver": (
        ["DELETE FROM fact_market_candles WHERE time_id = 202501210000 AND asset_id = 1"],
        "[fact_market_candles] reconciliation",
    ),
    "fact_volume_vs_silver": (
        [
            "UPDATE fact_market_candles SET trading_volume_usd = trading_volume_usd + 1 WHERE time_id = 202501210000 AND asset_id = 1"
        ],
        "[fact_market_candles] reconciliation",
    ),
    "daily_volume_vs_silver": (
        [
            "UPDATE agg_daily_market_summary SET total_trading_volume_usd = total_trading_volume_usd + 1"
        ],
        "[agg_daily_market_summary] reconciliation",
    ),
    "daily_trades_vs_silver": (
        ["UPDATE agg_daily_market_summary SET total_trades_count = total_trades_count + 1"],
        "[agg_daily_market_summary] reconciliation",
    ),
    "fact_trades_vs_silver": (
        [
            "UPDATE fact_market_candles SET trades_count = trades_count + 1 WHERE time_id = 202501210000 AND asset_id = 1"
        ],
        "[fact_market_candles] reconciliation",
    ),
    "slots_with_posts_vs_fact": (
        ["UPDATE agg_daily_market_summary SET slots_with_posts_count = slots_with_posts_count + 1"],
        "[agg_daily_market_summary] reconciliation",
    ),
    "event_study_count_vs_fact": (
        [
            "DELETE FROM agg_post_event_study WHERE rowid = (SELECT min(rowid) FROM agg_post_event_study)"
        ],
        "[agg_post_event_study] reconciliation",
    ),
    "narrative_count_vs_fact": (
        ["UPDATE agg_narrative_market_impact SET candles_count = candles_count + 1"],
        "[agg_narrative_market_impact] reconciliation",
    ),
    "bad_enum_dim_time": (
        ["UPDATE dim_time SET us_market_session = 'Bogus' WHERE time_id = 202501210000"],
        "[dim_time] expect_column_values_to_be_in_set",
    ),
    "bad_enum_dim_post": (
        ["UPDATE dim_post SET topic_category = 'Bogus' WHERE post_id = " + POST_1001],
        "[dim_post] expect_column_values_to_be_in_set",
    ),
    "bad_enum_dim_network": (
        ["UPDATE dim_bitcoin_network SET fee_regime = 'Bogus' WHERE bitcoin_network_id = -1"],
        "[dim_bitcoin_network] expect_column_values_to_be_in_set",
    ),
    "broken_ohlc": (
        [
            "UPDATE fact_market_candles SET high_price = low_price - 1 WHERE time_id = 202501210000 AND asset_id = 1"
        ],
        "[fact_market_candles] expect_column_pair_values_a_to_be_greater_than_b",
    ),
    "negative_volume": (
        [
            "UPDATE fact_market_candles SET volume_base = -1 WHERE time_id = 202501210000 AND asset_id = 1"
        ],
        "[fact_market_candles] expect_column_values_to_be_between",
    ),
    "confidence_out_of_range": (
        ["UPDATE dim_post SET topic_confidence = 1.5 WHERE post_id = " + POST_1001],
        "[dim_post] expect_column_values_to_be_between",
    ),
}


@pytest.mark.parametrize("name", FAILURES)
def test_tampered_warehouse_fails_the_gate(built, tmp_path, name):
    statements, needle = FAILURES[name]
    gate = run_gold_validation(_tampered(built, tmp_path, *statements))
    assert not gate.passed
    assert any(needle in error for error in gate.errors), gate.errors


def test_reconciliation_failure_hints_at_full_refresh(built, tmp_path):
    settings = _tampered(
        built,
        tmp_path,
        "DELETE FROM fact_market_candles WHERE time_id = 202501210000 AND asset_id = 1",
    )
    errors = [e for e in run_gold_validation(settings).errors if "reconciliation" in e]
    assert errors and all(HINT in e for e in errors)


def test_missing_gold_file_is_a_failed_gate_not_a_traceback(built, tmp_path):
    world, _ = built
    gate = run_gold_validation(world.settings(gold_duckdb_path=str(tmp_path / "nope.duckdb")))
    assert not gate.passed
    assert any("nope.duckdb" in e and "etl gold" in e for e in gate.errors)


def test_missing_table_and_missing_silver_are_failed_checks(built, tmp_path):
    gate = run_gold_validation(_tampered(built, tmp_path, "DROP TABLE agg_post_event_study"))
    assert not gate.passed
    assert any("[agg_post_event_study] table_exists" in e for e in gate.errors)

    world, _ = built
    gate = run_gold_validation(world.settings(silver_uri=str(tmp_path / "no_silver")))
    assert not gate.passed
    assert any("silver_binance_candles" in e for e in gate.errors)


def test_snapshot_is_an_atomic_copy_and_survives_a_failed_copy(built, tmp_path, monkeypatch):
    world, _ = built
    settings = world.settings(gold_bi_duckdb_path=str(tmp_path / "bi" / "gold_bi.duckdb"))
    path = publish_bi_snapshot(settings)
    assert path == tmp_path / "bi" / "gold_bi.duckdb"
    assert path.read_bytes() == world.gold_db.read_bytes()
    assert not (tmp_path / "bi" / "gold_bi.duckdb.tmp").exists()

    path.write_bytes(b"old snapshot")

    def broken_copy(src, dst):
        Path(dst).write_bytes(b"half")
        raise OSError("disk full")

    monkeypatch.setattr(shutil, "copyfile", broken_copy)
    with pytest.raises(OSError, match="disk full"):
        publish_bi_snapshot(settings)
    assert path.read_bytes() == b"old snapshot"
    assert not (tmp_path / "bi" / "gold_bi.duckdb.tmp").exists()


def _stub_transform(monkeypatch, calls: list[bool]):
    def fake(settings, run_at_utc=None, *, full_refresh=False):
        calls.append(full_refresh)
        return GoldTransformResult(True, {}, {})

    monkeypatch.setattr(etl_cli, "run_gold_transform", fake)


def test_cli_gold_publishes_snapshot_only_on_pass(built, tmp_path, monkeypatch):
    world, _ = built
    calls: list[bool] = []
    _stub_transform(monkeypatch, calls)

    world.set_env(monkeypatch)
    settings = _tampered(built, tmp_path / "good")
    monkeypatch.setenv("GOLD_DUCKDB_PATH", settings.gold_duckdb_path)
    monkeypatch.setenv("GOLD_BI_DUCKDB_PATH", settings.gold_bi_duckdb_path)

    assert main(["gold"]) == 0
    assert calls == [False]
    bi = Path(settings.gold_bi_duckdb_path)
    assert bi.is_file()
    assert Path(settings.gx_reports_dir, "latest_gold_report.json").is_file()
    assert Path(settings.gx_reports_dir, "latest_gold_report.html").is_file()

    # a failed gate keeps the previous snapshot untouched
    bi.write_bytes(b"old snapshot")
    bad = _tampered(built, tmp_path / "bad", "DELETE FROM dim_post WHERE post_id = -1")
    monkeypatch.setenv("GOLD_DUCKDB_PATH", bad.gold_duckdb_path)
    assert main(["gold", "--full-refresh"]) == 1
    assert calls == [False, True]
    assert bi.read_bytes() == b"old snapshot"
    report = json.loads(Path(settings.gx_reports_dir, "latest_report.json").read_text("utf-8"))
    assert report["overall_passed"] is False and report["gold"]["passed"] is False


def test_cli_gold_stops_when_the_transform_fails(fresh_world, monkeypatch):
    fresh_world.set_env(monkeypatch)
    monkeypatch.setattr(
        etl_cli,
        "run_gold_transform",
        lambda *a, **k: GoldTransformResult(False, {}, {}, "dbt run failed: boom"),
    )
    assert main(["gold"]) == 1
    assert not fresh_world.root.joinpath("gold", "gold_bi.duckdb").exists()
    report = json.loads(
        (fresh_world.root / "reports" / "gx" / "latest_report.json").read_text("utf-8")
    )
    assert report["transform_error"] == "dbt run failed: boom"


def test_cli_validate_gold_only_reports_and_never_writes_the_snapshot(built, monkeypatch):
    world, _ = built
    settings = world.set_env(monkeypatch)
    assert main(["validate", "--stage", "gold"]) == 0
    report = json.loads(Path(settings.gx_reports_dir, "latest_report.json").read_text("utf-8"))
    assert report["gold"]["passed"] is True and report["bronze"] is None
    assert Path(settings.gx_reports_dir, "latest_gold_report.json").is_file()
    assert not Path(settings.gold_bi_duckdb_path).exists()


def test_cli_validate_gold_without_a_warehouse_fails_cleanly(fresh_world, monkeypatch):
    fresh_world.set_env(monkeypatch)
    assert main(["validate", "--stage", "gold"]) == 1
    report = json.loads(
        (fresh_world.root / "reports" / "gx" / "latest_report.json").read_text("utf-8")
    )
    assert report["overall_passed"] is False
    assert any("gold.duckdb" in e for e in report["gold"]["errors"])


def test_iterative_load_appends_rows_without_duplicates_and_keeps_passing(fresh_world, monkeypatch):
    w = fresh_world
    settings = w.set_env(monkeypatch)
    w.write_silver(days=2)
    w.write_predictions("laya_base_v1")
    assert main(["gold"]) == 0
    first = w.one("SELECT count(*) FROM fact_market_candles")

    w.write_silver(days=3)  # a new day of candles is appended to Silver
    assert main(["gold"]) == 0
    assert w.one("SELECT count(*) FROM fact_market_candles") == first + 96
    dupes = "SELECT count(*) - count(DISTINCT (time_id, asset_id)) FROM fact_market_candles"
    assert w.one(dupes) == 0
    assert (
        w.one("SELECT count(*) FROM fact_market_candles")
        == w.q(f"SELECT count(*) FROM read_parquet('{w.silver}/silver_binance_candles.parquet')")[
            0
        ][0]
    )

    snapshot = duckdb.connect(settings.gold_bi_duckdb_path, read_only=True)
    try:
        assert (
            snapshot.execute("SELECT count(*) FROM fact_market_candles").fetchone()[0] == first + 96
        )
    finally:
        snapshot.close()
    report = json.loads(Path(settings.gx_reports_dir, "latest_gold_report.json").read_text("utf-8"))
    assert report["overall_passed"] is True
