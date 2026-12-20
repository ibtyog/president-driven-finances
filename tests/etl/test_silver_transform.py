"""End-to-end tests for dbt-duckdb Silver & Quarantine models and Python runner."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime, timedelta

import duckdb
import pyarrow.parquet as pq

from etl.config import EtlSettings
from etl.transform import (
    DBT_PROJECT_DIR,
    QUARANTINE_MODELS,
    SILVER_MODELS,
    discover_bronze_sources,
    run_silver_transform,
)
from tests.etl.conftest import _build_mempool_table, _write_parquet


def test_silver_transform_end_to_end_and_quarantine(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = EtlSettings(
        _env_file=None,
        bronze_uri=str(bronze_dir),
        silver_uri=str(tmp_path / "silver"),
        quarantine_uri=str(tmp_path / "quarantine"),
        duckdb_path=str(tmp_path / "pdf.duckdb"),
    )

    res = run_silver_transform(settings, run_at_utc=run_at)
    assert res.success is True, res.error
    assert res.error is None

    expected_silver = {
        "silver_binance_candles",
        "silver_truth_social_posts",
        "silver_mempool_blocks",
        "silver_mempool_buckets",
    }
    expected_quarantine = {
        "quarantine_binance_candles",
        "quarantine_truth_social_posts",
        "quarantine_mempool_blocks",
    }
    assert set(res.silver_files.keys()) == expected_silver
    assert set(res.quarantine_files.keys()) == expected_quarantine
    for path in [*res.silver_files.values(), *res.quarantine_files.values()]:
        assert path.exists()

    assert res.silver_row_counts == {
        "silver_binance_candles": 2,
        "silver_truth_social_posts": 5,
        "silver_mempool_blocks": 4,
        "silver_mempool_buckets": 3,
    }
    assert res.quarantine_row_counts == {
        "quarantine_binance_candles": 2,
        "quarantine_truth_social_posts": 1,
        "quarantine_mempool_blocks": 2,
    }

    # Verify Binance lossless aggregation, dedup, completeness, and trailing cutoff
    candles = pq.read_table(res.silver_files["silver_binance_candles"]).to_pylist()
    by_sym = {row["asset_symbol"]: row for row in candles}
    btc = by_sym["BTC"]
    assert btc["slot_start_utc"] == datetime(2025, 1, 20, 10, 0, tzinfo=UTC)
    assert btc["candle_count"] == 30
    assert btc["expected_candle_count"] == 30
    assert btc["is_complete_bucket"] is True
    assert float(btc["open_price"]) == 100000.00
    assert float(btc["high_price"]) == 100200.00
    assert float(btc["low_price"]) == 99900.00
    assert float(btc["close_price"]) == 100079.00
    assert float(btc["volume"]) == 302.00

    trump = by_sym["TRUMP"]
    assert trump["slot_start_utc"] == datetime(2025, 1, 20, 11, 0, tzinfo=UTC)
    assert trump["candle_count"] == 2
    assert trump["expected_candle_count"] == 30
    assert trump["is_complete_bucket"] is False

    # Verify Truth Social types, formats, domain extraction, dedup, and is_first_in_slot
    posts = pq.read_table(res.silver_files["silver_truth_social_posts"]).to_pylist()
    by_id = {row["truth_post_id"]: row for row in posts}
    assert set(by_id.keys()) == {"1001", "1002", "1003", "1004", "1005"}
    assert by_id["1001"]["favourites_count"] == 200
    assert by_id["1001"]["post_type"] == "Original"
    assert by_id["1001"]["content_format"] == "Text_Only"
    assert by_id["1001"]["is_first_in_slot"] is True
    assert by_id["1002"]["content_format"] == "Media_And_Text"
    assert by_id["1002"]["is_first_in_slot"] is False
    assert by_id["1003"]["post_type"] == "ReTruth"
    assert by_id["1004"]["content_format"] == "Media_Only"
    assert by_id["1004"]["has_media"] is True
    assert by_id["1005"]["content_format"] == "URL_Only"
    assert by_id["1005"]["linked_domain"] == "wsj.com"

    # Exactly 1 first-in-slot per slot
    slot_first_counts: dict[datetime, int] = {}
    for row in posts:
        slot_first_counts[row["slot_start_utc"]] = slot_first_counts.get(
            row["slot_start_utc"], 0
        ) + (1 if row["is_first_in_slot"] else 0)
    assert all(count == 1 for count in slot_first_counts.values())

    # Verify Mempool blocks: dedup, empty block preserved, extras_json=None kept
    blocks = pq.read_table(res.silver_files["silver_mempool_blocks"]).to_pylist()
    by_height = {row["height"]: row for row in blocks}
    assert set(by_height.keys()) == {880001, 880002, 880003, 880004}
    assert by_height[880001]["tx_count"] == 3205
    assert by_height[880003]["is_empty_block"] is True
    assert by_height[880004]["median_fee_sat_vb"] is None
    assert by_height[880004]["block_utilization_pct"] is not None

    # Verify Mempool buckets regime labels
    buckets = pq.read_table(res.silver_files["silver_mempool_buckets"]).to_pylist()
    by_slot = {row["slot_start_utc"]: row for row in buckets}
    assert by_slot[datetime(2025, 1, 20, 11, 0, tzinfo=UTC)]["empty_block_count"] == 1
    unknown_bucket = by_slot[datetime(2025, 1, 20, 11, 30, tzinfo=UTC)]
    assert unknown_bucket["fee_regime"] == "Unknown"
    assert unknown_bucket["congestion_level"] == "Unknown"
    assert unknown_bucket["is_settlement_bottleneck"] is False

    # Verify DuckDB catalog holds views (not duplicated base tables) for Silver/Quarantine
    con = duckdb.connect(str(tmp_path / "pdf.duckdb"), read_only=True)
    try:
        tables = con.execute(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_schema = 'main'"
        ).fetchall()
        table_types = {name: ttype for name, ttype in tables}
        for model in expected_silver | expected_quarantine:
            assert table_types.get(model) == "VIEW"
    finally:
        con.close()


def test_mempool_buckets_discretize_fee_urgency_spread(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    cases = [
        ({"medianFee": 1.0, "feeRange": [1.0, 77.4]}, "Flat_Queue"),
        ({"medianFee": 1.0, "feeRange": [1.0, 77.5]}, "Priority_Premium"),
        ({"medianFee": 1.0, "feeRange": [1.0, 500.0]}, "Priority_Premium"),
        ({"medianFee": 1.0, "feeRange": [1.0, 500.1]}, "Panic_Outbidding"),
        # medianFee rounded down to 0 by the API: spread is NULL but there is no fee pressure
        ({"medianFee": 0.0, "feeRange": [0.0, 120.0]}, "Flat_Queue"),
        # feeRange / medianFee missing: the spread was never measured
        ({"medianFee": 1.0}, "Unknown"),
        ({"feeRange": [1.0, 5.0]}, "Unknown"),
    ]
    first_slot = datetime(2025, 1, 20, 0, 0, tzinfo=UTC)
    slots = [first_slot + timedelta(minutes=30 * i) for i in range(len(cases))]
    blocks = [
        {
            "id": f"{870000 + i:064x}",
            "height": 870000 + i,
            "timestamp": int(slot.timestamp()),
            "tx_count": 3000,
            "size": 1_500_000,
            "weight": 3_993_500,
            "extras_json": json.dumps(extras),
        }
        for i, (slot, (extras, _)) in enumerate(zip(slots, cases, strict=True))
    ]
    _write_parquet(
        bronze_dir / "mempool_space" / "date=2025-01-20" / "blocks_870000_870006.parquet",
        _build_mempool_table(blocks, ingested_at=run_at),
    )
    settings = EtlSettings(
        _env_file=None,
        bronze_uri=str(bronze_dir),
        silver_uri=str(tmp_path / "silver"),
        quarantine_uri=str(tmp_path / "quarantine"),
        duckdb_path=str(tmp_path / "pdf.duckdb"),
    )

    res = run_silver_transform(settings, run_at_utc=run_at)
    assert res.success is True, res.error

    buckets = pq.read_table(res.silver_files["silver_mempool_buckets"]).to_pylist()
    by_slot = {row["slot_start_utc"]: row for row in buckets}
    assert by_slot[slots[0]]["avg_fee_urgency_spread"] == 77.4
    assert [by_slot[slot].get("fee_urgency_spread_band") for slot in slots] == [
        band for _, band in cases
    ]


def test_silver_transform_is_idempotent_on_rerun(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = EtlSettings(
        _env_file=None,
        bronze_uri=str(bronze_dir),
        silver_uri=str(tmp_path / "silver"),
        quarantine_uri=str(tmp_path / "quarantine"),
        duckdb_path=str(tmp_path / "pdf.duckdb"),
    )

    first = run_silver_transform(settings, run_at_utc=run_at)
    second = run_silver_transform(settings, run_at_utc=run_at)

    assert first.success is True and second.success is True
    assert first.silver_row_counts == second.silver_row_counts
    assert first.quarantine_row_counts == second.quarantine_row_counts

    candles = pq.read_table(second.silver_files["silver_binance_candles"]).to_pylist()
    assert len({(r["asset_symbol"], r["slot_start_utc"]) for r in candles}) == len(candles)


def test_silver_transform_supports_custom_env_interval(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = EtlSettings(
        _env_file=None,
        bronze_uri=str(bronze_dir),
        silver_uri=str(tmp_path / "silver"),
        quarantine_uri=str(tmp_path / "quarantine"),
        duckdb_path=str(tmp_path / "pdf.duckdb"),
        silver_candle_interval="5m",
    )

    res = run_silver_transform(settings, run_at_utc=run_at)
    assert res.success is True, res.error

    candles = pq.read_table(res.silver_files["silver_binance_candles"]).to_pylist()
    # With 5m buckets and run_at=14:47:12 UTC, upper_cutoff_utc floors to 13:45:00 UTC,
    # so 10:00..10:29 splits into 6 complete 5m buckets and 13:30..13:31 forms 1 incomplete bucket.
    btc_10_buckets = [
        r
        for r in candles
        if r["asset_symbol"] == "BTC"
        and r["slot_start_utc"] < datetime(2025, 1, 20, 10, 30, tzinfo=UTC)
    ]
    btc_13_buckets = [
        r
        for r in candles
        if r["asset_symbol"] == "BTC"
        and r["slot_start_utc"] >= datetime(2025, 1, 20, 13, 30, tzinfo=UTC)
    ]
    trump_buckets = [r for r in candles if r["asset_symbol"] == "TRUMP"]
    assert len(btc_10_buckets) == 6
    assert all(r["expected_candle_count"] == 5 for r in btc_10_buckets)
    assert all(r["candle_count"] == 5 and r["is_complete_bucket"] is True for r in btc_10_buckets)
    assert len(btc_13_buckets) == 1
    assert btc_13_buckets[0]["candle_count"] == 2
    assert btc_13_buckets[0]["is_complete_bucket"] is False
    assert len(trump_buckets) == 1
    assert trump_buckets[0]["candle_count"] == 2
    assert trump_buckets[0]["expected_candle_count"] == 5
    assert trump_buckets[0]["is_complete_bucket"] is False


def test_silver_transform_handles_missing_bronze_source_gracefully(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    shutil.rmtree(bronze_dir / "mempool_space")

    settings = EtlSettings(
        _env_file=None,
        bronze_uri=str(bronze_dir),
        silver_uri=str(tmp_path / "silver"),
        quarantine_uri=str(tmp_path / "quarantine"),
        duckdb_path=str(tmp_path / "pdf.duckdb"),
    )
    discovered = discover_bronze_sources(settings)
    assert len(discovered["binance"]) == 4
    assert len(discovered["truth_social"]) == 2
    assert discovered["mempool"] == []

    res = run_silver_transform(settings, run_at_utc=run_at)
    assert res.success is True, res.error
    assert res.silver_row_counts["silver_mempool_blocks"] == 0
    assert res.silver_row_counts["silver_mempool_buckets"] == 0
    assert res.quarantine_row_counts["quarantine_mempool_blocks"] == 0

    for name in ("silver_mempool_blocks", "silver_mempool_buckets"):
        path = res.silver_files[name]
        assert path.exists()
        assert pq.read_metadata(path).num_rows == 0
    q_path = res.quarantine_files["quarantine_mempool_blocks"]
    assert q_path.exists()
    assert pq.read_metadata(q_path).num_rows == 0


def test_silver_transform_ignores_models_under_gold_directory(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = EtlSettings(
        _env_file=None,
        bronze_uri=str(bronze_dir),
        silver_uri=str(tmp_path / "silver"),
        quarantine_uri=str(tmp_path / "quarantine"),
        duckdb_path=str(tmp_path / "pdf.duckdb"),
    )

    gold_dir = DBT_PROJECT_DIR / "models" / "gold"
    gold_dir_existed = gold_dir.exists()
    dummy_model = gold_dir / "_dummy_stage3_guard.sql"
    gold_dir.mkdir(parents=True, exist_ok=True)
    dummy_model.write_text("SELECT * FROM nonexistent_table_that_must_not_run\n", encoding="utf-8")

    try:
        res = run_silver_transform(settings, run_at_utc=run_at)
        assert res.success is True, res.error
        assert set(res.silver_files.keys()) == set(SILVER_MODELS)
        assert set(res.quarantine_files.keys()) == set(QUARANTINE_MODELS)
        for path in [*res.silver_files.values(), *res.quarantine_files.values()]:
            assert path.exists()
    finally:
        dummy_model.unlink(missing_ok=True)
        if not gold_dir_existed and gold_dir.exists() and not any(gold_dir.iterdir()):
            gold_dir.rmdir()
