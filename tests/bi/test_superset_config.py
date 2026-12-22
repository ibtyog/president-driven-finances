"""Unit tests for the Apache Superset BI configuration and bootstrap helpers."""

from __future__ import annotations

from pathlib import Path

from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

from bi.bootstrap import GOLD_TABLES, _duckdb_uri
from bi.superset_config import DB_CONNECTION_MUTATOR


def test_mutator_enforces_read_only_and_null_pool_for_duckdb() -> None:
    uri = make_url("duckdb:////app/data/gold/gold_bi.duckdb")
    out_uri, out_params = DB_CONNECTION_MUTATOR(uri, {}, "admin", None, None)
    assert out_uri == uri
    assert out_params["connect_args"]["read_only"] is True
    assert out_params["poolclass"] is NullPool


def test_mutator_preserves_existing_connect_args_and_ignores_other_dialects() -> None:
    duck_uri = make_url("duckdb:////app/data/gold/gold_bi.duckdb")
    _, duck_params = DB_CONNECTION_MUTATOR(
        duck_uri,
        {"connect_args": {"config": {"threads": 2}}, "echo": True},
        "admin",
        None,
        None,
    )
    assert duck_params["connect_args"] == {"config": {"threads": 2}, "read_only": True}
    assert duck_params["echo"] is True
    assert duck_params["poolclass"] is NullPool

    sqlite_uri = make_url("sqlite:////app/superset_home/superset.db")
    original = {"echo": False}
    out_uri, out_params = DB_CONNECTION_MUTATOR(sqlite_uri, original, "admin", None, None)
    assert out_uri == sqlite_uri
    assert out_params is original
    assert "poolclass" not in out_params


def test_duckdb_uri_uses_four_slashes_for_absolute_path() -> None:
    assert _duckdb_uri("/app/data/gold/gold_bi.duckdb") == "duckdb:////app/data/gold/gold_bi.duckdb"


def test_gold_tables_cover_all_eight_warehouse_models() -> None:
    assert len(GOLD_TABLES) == 8
    assert set(GOLD_TABLES) == {
        "dim_time",
        "dim_asset",
        "dim_post",
        "dim_bitcoin_network",
        "fact_market_candles",
        "agg_daily_market_summary",
        "agg_narrative_market_impact",
        "agg_post_event_study",
    }


def test_compose_mounts_gold_directory_read_only_not_single_file() -> None:
    compose_text = (Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text(
        encoding="utf-8"
    )
    assert "./data/gold:/app/data/gold:ro" in compose_text
    assert "./data/gold/gold_bi.duckdb:" not in compose_text
