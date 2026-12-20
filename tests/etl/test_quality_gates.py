"""Tests for Great Expectations Bronze/Silver quality gates and HTML/JSON reports."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from etl.config import EtlSettings
from etl.quality import (
    ExpectationCheck,
    GateResult,
    TableGateResult,
    gate_result_from_dict,
    load_run_stage_result,
    run_bronze_validation,
    run_silver_validation,
    save_stage_report,
    write_validation_report,
)
from etl.quality.gates import _binance_ohlc_valid_mask, _truth_content_or_media_mask
from etl.transform import run_silver_transform


def _make_settings(bronze_dir, tmp_path) -> EtlSettings:
    return EtlSettings(
        _env_file=None,
        bronze_uri=str(bronze_dir),
        silver_uri=str(tmp_path / "silver"),
        quarantine_uri=str(tmp_path / "quarantine"),
        gx_reports_dir=str(tmp_path / "reports" / "gx"),
        duckdb_path=str(tmp_path / "pdf.duckdb"),
    )


def test_bronze_and_silver_gx_gates_pass_on_synthetic_data(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = _make_settings(bronze_dir, tmp_path)

    bronze_result = run_bronze_validation(settings, run_at_utc=run_at)
    assert isinstance(bronze_result, GateResult)
    assert bronze_result.stage == "bronze"
    assert bronze_result.passed is True
    assert bronze_result.errors == []
    # Expected row-level anomalies (empty Truth Social post, bad Binance OHLC/symbol, Mempool weight/JSON)
    # should be surfaced as warnings without failing the Bronze gate.
    assert len(bronze_result.warnings) >= 3
    warning_text = "\n".join(bronze_result.warnings).lower()
    assert "truth" in warning_text or "empty" in warning_text
    assert "binance" in warning_text or "ohlc" in warning_text or "symbol" in warning_text
    assert "mempool" in warning_text or "weight" in warning_text

    transform_res = run_silver_transform(settings, run_at_utc=run_at)
    assert transform_res.success is True, transform_res.error

    silver_result = run_silver_validation(settings, run_at_utc=run_at)
    assert silver_result.stage == "silver"
    assert silver_result.passed is True
    assert silver_result.errors == []
    assert {t.table_name for t in silver_result.tables} == {
        "silver_binance_candles",
        "silver_truth_social_posts",
        "silver_mempool_blocks",
        "silver_mempool_buckets",
    }
    assert all(t.passed for t in silver_result.tables)

    latest_json, latest_html = write_validation_report(
        settings.gx_reports_dir,
        bronze_result=bronze_result,
        silver_result=silver_result,
        quarantine_counts=transform_res.quarantine_row_counts,
        run_at_utc=run_at,
    )
    assert latest_json.exists()
    assert latest_html.exists()
    timestamped = list((tmp_path / "reports" / "gx").glob("report_*.json"))
    assert len(timestamped) == 1

    payload = json.loads(latest_json.read_text(encoding="utf-8"))
    assert payload["overall_passed"] is True
    assert payload["quarantine_counts"] == transform_res.quarantine_row_counts

    html_text = latest_html.read_text(encoding="utf-8")
    for name in (
        "silver_binance_candles",
        "silver_truth_social_posts",
        "silver_mempool_blocks",
        "silver_mempool_buckets",
        "quarantine_binance_candles",
        "quarantine_truth_social_posts",
        "quarantine_mempool_blocks",
    ):
        assert name in html_text


def test_bronze_gate_fails_on_missing_source_by_default_and_skips_when_allowed(
    synthetic_bronze_dir, tmp_path
):
    bronze_dir, run_at = synthetic_bronze_dir
    shutil.rmtree(bronze_dir / "mempool_space")
    settings = _make_settings(bronze_dir, tmp_path)

    strict_result = run_bronze_validation(settings, run_at_utc=run_at, allow_missing_sources=False)
    assert strict_result.passed is False
    assert any("mempool" in err.lower() for err in strict_result.errors)

    relaxed_result = run_bronze_validation(settings, run_at_utc=run_at, allow_missing_sources=True)
    assert relaxed_result.passed is True
    assert any("mempool" in warn.lower() for warn in relaxed_result.warnings)

    transform_res = run_silver_transform(settings, run_at_utc=run_at)
    assert transform_res.success is True, transform_res.error

    silver_strict = run_silver_validation(settings, run_at_utc=run_at, allow_missing_sources=False)
    assert silver_strict.passed is False

    silver_relaxed = run_silver_validation(settings, run_at_utc=run_at, allow_missing_sources=True)
    assert silver_relaxed.passed is True


def test_bronze_gate_fails_on_missing_required_column(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = _make_settings(bronze_dir, tmp_path)

    binance_files = list((bronze_dir / "binance").rglob("klines_*.parquet"))
    assert binance_files
    target = binance_files[0]
    table = pq.read_table(target).drop(["open_time_ms"])
    pq.write_table(table, target, compression="zstd")

    bronze_result = run_bronze_validation(settings, run_at_utc=run_at)
    assert bronze_result.passed is False
    assert any("open_time_ms" in err for err in bronze_result.errors)


def test_silver_gate_fails_on_injected_violation(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = _make_settings(bronze_dir, tmp_path)

    transform_res = run_silver_transform(settings, run_at_utc=run_at)
    assert transform_res.success is True, transform_res.error

    blocks_path = transform_res.silver_files["silver_mempool_blocks"]
    blocks_table = pq.read_table(blocks_path)
    bad_weights = pa.array([4_500_000] + blocks_table["weight_wu"].to_pylist()[1:], type=pa.int64())
    idx = blocks_table.schema.get_field_index("weight_wu")
    pq.write_table(blocks_table.set_column(idx, "weight_wu", bad_weights), blocks_path)

    silver_result = run_silver_validation(settings, run_at_utc=run_at)
    assert silver_result.passed is False
    mempool_table_res = next(
        t for t in silver_result.tables if t.table_name == "silver_mempool_blocks"
    )
    assert mempool_table_res.passed is False


@pytest.mark.parametrize("bad_value", ["Not_A_Band", None, "drop_column"])
def test_silver_gate_rejects_invalid_fee_urgency_spread_band(
    synthetic_bronze_dir, tmp_path, bad_value
):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = _make_settings(bronze_dir, tmp_path)
    transform_res = run_silver_transform(settings, run_at_utc=run_at)
    assert transform_res.success is True, transform_res.error

    path = transform_res.silver_files["silver_mempool_buckets"]
    df = pd.read_parquet(path)
    if bad_value == "drop_column":
        df = df.drop(columns="fee_urgency_spread_band")
    else:
        df.loc[0, "fee_urgency_spread_band"] = bad_value
    df.to_parquet(path)

    silver_result = run_silver_validation(settings, run_at_utc=run_at)
    assert silver_result.passed is False
    assert any("fee_urgency_spread_band" in err for err in silver_result.errors)


def test_silver_gate_fails_on_invalid_ohlc(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = _make_settings(bronze_dir, tmp_path)
    transform_res = run_silver_transform(settings, run_at_utc=run_at)
    assert transform_res.success is True, transform_res.error

    candles_path = transform_res.silver_files["silver_binance_candles"]
    candles_table = pq.read_table(candles_path)
    high_idx = candles_table.schema.get_field_index("high_price")
    low_vals = candles_table["low_price"].to_pylist()
    # Set high_price below low_price on row 0
    bad_highs = pa.array(
        [low_vals[0] - 10] + candles_table["high_price"].to_pylist()[1:],
        type=candles_table.schema.field("high_price").type,
    )
    pq.write_table(candles_table.set_column(high_idx, "high_price", bad_highs), candles_path)

    silver_result = run_silver_validation(settings, run_at_utc=run_at)
    assert silver_result.passed is False
    candles_res = next(t for t in silver_result.tables if t.table_name == "silver_binance_candles")
    assert candles_res.passed is False


def test_silver_gate_fails_on_empty_post_and_html_report_escapes_special_chars(
    synthetic_bronze_dir, tmp_path
):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = _make_settings(bronze_dir, tmp_path)
    transform_res = run_silver_transform(settings, run_at_utc=run_at)
    assert transform_res.success is True, transform_res.error

    posts_path = transform_res.silver_files["silver_truth_social_posts"]
    posts_table = pq.read_table(posts_path)
    n = posts_table.num_rows
    posts_table = posts_table.set_column(
        posts_table.schema.get_field_index("content_clean"),
        "content_clean",
        pa.array([""] + posts_table["content_clean"].to_pylist()[1:], type=pa.string()),
    ).set_column(
        posts_table.schema.get_field_index("has_media"),
        "has_media",
        pa.array([False] + posts_table["has_media"].to_pylist()[1:], type=pa.bool_()),
    )
    assert posts_table.num_rows == n
    pq.write_table(posts_table, posts_path)

    silver_result = run_silver_validation(settings, run_at_utc=run_at)
    assert silver_result.passed is False

    silver_result.warnings.append("<script>alert('xss')</script> & warning")
    _, latest_html = write_validation_report(
        settings.gx_reports_dir,
        bronze_result=None,
        silver_result=silver_result,
        quarantine_counts={"quarantine_<bad>": 1},
        run_at_utc=datetime(2025, 1, 20, 14, 47, 12, tzinfo=UTC),
    )
    html_text = latest_html.read_text(encoding="utf-8")
    assert "<script>alert('xss')</script>" not in html_text
    assert "&lt;script&gt;alert(&#x27;xss&#x27;)&lt;/script&gt; &amp; warning" in html_text
    assert "quarantine_&lt;bad&gt;" in html_text


def test_truth_media_null_safety_and_vectorized_binance_ohlc_mask(synthetic_bronze_dir, tmp_path):
    # Null / NaN / pd.NA / scalar media values must not raise TypeError
    truth_df = pd.DataFrame(
        {
            "content": ["", "   ", None, "", "hello", ""],
            "media": [float("nan"), pd.NA, None, [], None, ["https://cdn.example.com/a.png"]],
        }
    )
    mask = _truth_content_or_media_mask(truth_df).tolist()
    assert mask == [False, False, False, False, True, True]

    # Vectorized Binance OHLC mask catches non-numeric, inf, negative, and inverted high/low rows
    ohlc_df = pd.DataFrame(
        {
            "open": ["100.0", "bad", "100.0", "100.0", "100.0", "inf"],
            "high": ["105.0", "105.0", "99.0", "102.0", "105.0", "105.0"],
            "low": ["95.0", "95.0", "101.0", "95.0", "101.0", "95.0"],
            "close": ["102.0", "102.0", "100.0", "103.0", "102.0", "102.0"],
            "volume": ["10.0", "10.0", "10.0", "10.0", "-1.0", "10.0"],
        }
    )
    ohlc_mask = _binance_ohlc_valid_mask(ohlc_df).tolist()
    assert ohlc_mask == [True, False, False, False, False, False]

    # Also verify end-to-end Bronze gate handles a Parquet file containing a null media entry
    bronze_dir, run_at = synthetic_bronze_dir
    ts_files = list((bronze_dir / "truth_social").rglob("posts_*.parquet"))
    assert ts_files
    ts_table = pq.read_table(ts_files[0])
    media_idx = ts_table.schema.get_field_index("media")
    media_vals = ts_table["media"].to_pylist()
    media_vals[0] = None
    pq.write_table(
        ts_table.set_column(
            media_idx, "media", pa.array(media_vals, type=ts_table.schema.field("media").type)
        ),
        ts_files[0],
        compression="zstd",
    )

    settings = _make_settings(bronze_dir, tmp_path)
    bronze_result = run_bronze_validation(settings, run_at_utc=run_at)
    assert bronze_result.passed is True
    assert any("Binance OHLC" in w for w in bronze_result.warnings)


def test_load_asset_metadata_sets_reads_csv_and_validates(tmp_path):
    from etl.quality.gates import _load_asset_metadata_sets

    custom_csv = tmp_path / "asset_metadata.csv"
    custom_csv.write_text(
        "asset_id,asset_symbol,trading_pair\n1,BTC,BTCUSDT\n2, DOGE , DOGEUSDT \n",
        encoding="utf-8",
    )
    symbols, pairs = _load_asset_metadata_sets(custom_csv)
    assert symbols == ("BTC", "DOGE")
    assert pairs == ("BTCUSDT", "DOGEUSDT")

    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("asset_id,asset_symbol\n1,BTC\n", encoding="utf-8")
    with pytest.raises(ValueError, match="trading_pair"):
        _load_asset_metadata_sets(bad_csv)

    empty_val_csv = tmp_path / "empty_val.csv"
    empty_val_csv.write_text("asset_id,asset_symbol,trading_pair\n1,,BTCUSDT\n", encoding="utf-8")
    with pytest.raises(ValueError, match="asset_symbol"):
        _load_asset_metadata_sets(empty_val_csv)

    dup_csv = tmp_path / "dup.csv"
    dup_csv.write_text(
        "asset_id,asset_symbol,trading_pair\n1,BTC,BTCUSDT\n2,ETH,BTCUSDT\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate 'trading_pair'"):
        _load_asset_metadata_sets(dup_csv)

    with pytest.raises(FileNotFoundError):
        _load_asset_metadata_sets(tmp_path / "missing.csv")


@pytest.mark.parametrize(
    ("column", "bad_value"),
    [
        ("taker_buy_base_asset_volume", 999999.0),
        ("taker_buy_quote_asset_volume", 999999999999.0),
        ("candle_count", 999),
        ("asset_symbol", "DOGE"),
    ],
)
def test_silver_gate_fails_on_binance_invariants_and_unknown_asset(
    synthetic_bronze_dir, tmp_path, column, bad_value
):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = _make_settings(bronze_dir, tmp_path)
    transform_res = run_silver_transform(settings, run_at_utc=run_at)
    assert transform_res.success is True, transform_res.error

    candles_path = transform_res.silver_files["silver_binance_candles"]
    table = pq.read_table(candles_path)
    idx = table.schema.get_field_index(column)
    col_type = table.schema.field(column).type
    vals = table[column].to_pylist()
    if pa.types.is_decimal(col_type):
        vals[0] = Decimal(str(bad_value))
    else:
        vals[0] = bad_value
    table = table.set_column(idx, column, pa.array(vals, type=col_type))
    pq.write_table(table, candles_path)

    silver_result = run_silver_validation(settings, run_at_utc=run_at)
    assert silver_result.passed is False
    assert any(column in err for err in silver_result.errors)


def test_save_stage_report_does_not_overwrite_other_stages_and_merges_by_run_id(
    synthetic_bronze_dir, tmp_path
):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = _make_settings(bronze_dir, tmp_path)
    reports_dir = tmp_path / "reports" / "gx"

    bronze_gate = run_bronze_validation(settings, run_at_utc=run_at)
    assert bronze_gate.passed is True

    bronze_json, bronze_html = save_stage_report(
        reports_dir,
        stage="bronze",
        result=bronze_gate,
        run_at_utc=run_at,
        run_id="run-1",
    )
    assert bronze_json == reports_dir / "latest_bronze_report.json"
    assert bronze_html == reports_dir / "latest_bronze_report.html"
    assert bronze_json.is_file()
    assert bronze_html.is_file()
    assert not (reports_dir / "latest_silver_report.json").exists()

    loaded_bronze = load_run_stage_result(reports_dir, run_id="run-1", stage="bronze")
    assert loaded_bronze == bronze_gate
    assert load_run_stage_result(reports_dir, run_id="run-2", stage="bronze") is None

    transform_res = run_silver_transform(settings, run_at_utc=run_at)
    assert transform_res.success is True, transform_res.error
    silver_gate = run_silver_validation(settings, run_at_utc=run_at)
    assert silver_gate.passed is True

    latest_json, latest_html = write_validation_report(
        reports_dir,
        bronze_result=loaded_bronze,
        silver_result=silver_gate,
        quarantine_counts=transform_res.quarantine_row_counts,
        run_at_utc=run_at,
    )

    combined_payload = json.loads(latest_json.read_text(encoding="utf-8"))
    assert combined_payload["overall_passed"] is True
    assert combined_payload["bronze"]["passed"] is True
    assert combined_payload["silver"]["passed"] is True
    assert "gold" not in combined_payload

    combined_html = latest_html.read_text(encoding="utf-8")
    assert "Bronze Quality Gate" in combined_html
    assert "Silver Quality Gate" in combined_html
    assert "Gold Quality Gate" not in combined_html
    assert "silver_binance_candles" in combined_html
    assert "bronze_binance" in combined_html

    latest_bronze_payload = json.loads(
        (reports_dir / "latest_bronze_report.json").read_text(encoding="utf-8")
    )
    latest_silver_payload = json.loads(
        (reports_dir / "latest_silver_report.json").read_text(encoding="utf-8")
    )
    assert latest_bronze_payload["bronze"]["passed"] is True
    assert latest_silver_payload["silver"]["passed"] is True

    bronze_snapshot_before = (reports_dir / "latest_bronze_report.json").read_text(encoding="utf-8")
    silver_json, silver_html = save_stage_report(
        reports_dir,
        stage="silver",
        result=silver_gate,
        run_at_utc=run_at,
        run_id="run-1",
        quarantine_counts=transform_res.quarantine_row_counts,
    )
    assert silver_json == reports_dir / "latest_silver_report.json"
    assert silver_html.is_file()
    assert (reports_dir / "latest_bronze_report.json").read_text(encoding="utf-8") == bronze_snapshot_before
    assert load_run_stage_result(reports_dir, run_id="run-1", stage="silver") == silver_gate


def test_stage_report_guards_corrupt_json_and_optional_gold(tmp_path):
    reports_dir = tmp_path / "reports" / "gx"
    run_at = datetime(2025, 1, 20, 14, 47, 12, tzinfo=UTC)

    bronze_gate = GateResult(
        stage="bronze",
        passed=True,
        tables=[
            TableGateResult(
                table_name="bronze_binance",
                row_count=5,
                passed=True,
                checks=[
                    ExpectationCheck(
                        expectation_type="expect_column_to_exist",
                        column="symbol",
                        success=True,
                        severity="critical",
                        details="passed",
                    )
                ],
            )
        ],
        warnings=["minor warning"],
        errors=[],
    )
    gold_gate = GateResult(
        stage="gold",
        passed=False,
        tables=[
            TableGateResult(
                table_name="gold_event_market_impact",
                row_count=0,
                passed=False,
                checks=[
                    ExpectationCheck(
                        expectation_type="expect_table_row_count_to_be_between",
                        column=None,
                        success=False,
                        severity="critical",
                        details="failed",
                    )
                ],
            )
        ],
        warnings=[],
        errors=["gold_event_market_impact: empty table"],
    )

    with pytest.raises(ValueError, match="Unsupported validation stage"):
        save_stage_report(reports_dir, stage="platinum", result=bronze_gate, run_at_utc=run_at)  # type: ignore[arg-type]

    for bad_run_id in ("../escape", "a/b", r"a\b", "..", "."):
        with pytest.raises(ValueError, match="Invalid run_id"):
            save_stage_report(
                reports_dir,
                stage="bronze",
                result=bronze_gate,
                run_at_utc=run_at,
                run_id=bad_run_id,
            )
        with pytest.raises(ValueError, match="Invalid run_id"):
            load_run_stage_result(reports_dir, run_id=bad_run_id, stage="bronze")

    with pytest.raises(ValueError, match="Unsupported validation stage"):
        load_run_stage_result(reports_dir, run_id="run-1", stage="platinum")  # type: ignore[arg-type]

    # Corrupt / malformed / stage-mismatched run snapshots return None cleanly
    corrupt_dir = reports_dir / "runs" / "corrupt-run"
    corrupt_dir.mkdir(parents=True)
    (corrupt_dir / "bronze.json").write_text("{not valid json", encoding="utf-8")
    assert load_run_stage_result(reports_dir, run_id="corrupt-run", stage="bronze") is None

    (corrupt_dir / "silver.json").write_text(json.dumps({"stage": "silver"}), encoding="utf-8")
    assert load_run_stage_result(reports_dir, run_id="corrupt-run", stage="silver") is None

    (corrupt_dir / "gold.json").write_text(
        json.dumps({"stage": "bronze", "passed": True, "tables": [], "warnings": [], "errors": []}),
        encoding="utf-8",
    )
    assert load_run_stage_result(reports_dir, run_id="corrupt-run", stage="gold") is None

    # Round-trip deserialization via gate_result_from_dict
    assert gate_result_from_dict(
        {
            "stage": "gold",
            "passed": False,
            "tables": [
                {
                    "table_name": "gold_event_market_impact",
                    "row_count": 0,
                    "passed": False,
                    "checks": [
                        {
                            "expectation_type": "expect_table_row_count_to_be_between",
                            "column": None,
                            "success": False,
                            "severity": "critical",
                            "details": "failed",
                        }
                    ],
                }
            ],
            "warnings": [],
            "errors": ["gold_event_market_impact: empty table"],
        }
    ) == gold_gate

    # Optional gold_result in write_validation_report
    latest_json, latest_html = write_validation_report(
        reports_dir,
        bronze_result=bronze_gate,
        silver_result=None,
        gold_result=gold_gate,
        quarantine_counts={},
        run_at_utc=run_at,
    )
    payload = json.loads(latest_json.read_text(encoding="utf-8"))
    assert payload["overall_passed"] is False
    assert payload["bronze"]["passed"] is True
    assert payload["gold"]["passed"] is False

    html_text = latest_html.read_text(encoding="utf-8")
    assert "Gold Quality Gate" in html_text
    assert "gold_event_market_impact" in html_text
    assert (reports_dir / "latest_gold_report.json").is_file()
    assert (reports_dir / "latest_gold_report.html").is_file()


def test_write_validation_report_respects_write_stage_reports_and_validates_stage_atomically(
    tmp_path,
):
    reports_dir = tmp_path / "reports" / "gx"
    run_at = datetime(2025, 1, 20, 14, 47, 12, tzinfo=UTC)

    bronze_gate = GateResult(stage="bronze", passed=True, tables=[], warnings=[], errors=[])
    silver_gate = GateResult(stage="silver", passed=True, tables=[], warnings=[], errors=[])

    # Pre-seed latest_bronze_report.* with run_id so we can verify write_stage_reports=False leaves it intact
    bronze_json, bronze_html = save_stage_report(
        reports_dir,
        stage="bronze",
        result=bronze_gate,
        run_at_utc=run_at,
        run_id="run-keep",
    )
    bronze_json_before = bronze_json.read_text(encoding="utf-8")
    bronze_html_before = bronze_html.read_text(encoding="utf-8")

    latest_json, latest_html = write_validation_report(
        reports_dir,
        bronze_result=bronze_gate,
        silver_result=silver_gate,
        quarantine_counts={},
        run_at_utc=run_at,
        write_stage_reports=False,
    )
    assert latest_json.is_file()
    assert latest_html.is_file()
    assert bronze_json.read_text(encoding="utf-8") == bronze_json_before
    assert bronze_html.read_text(encoding="utf-8") == bronze_html_before
    assert not (reports_dir / "latest_silver_report.json").exists()
    assert not (reports_dir / "latest_silver_report.html").exists()

    # Mismatched GateResult.stage must fail atomically before touching latest_report.json
    latest_before = latest_json.read_text(encoding="utf-8")
    mismatched_silver = GateResult(stage="bronze", passed=False, tables=[], warnings=[], errors=["bad"])
    with pytest.raises(ValueError, match="does not match target stage"):
        write_validation_report(
            reports_dir,
            bronze_result=bronze_gate,
            silver_result=mismatched_silver,
            quarantine_counts={},
            run_at_utc=run_at,
            write_stage_reports=False,
        )
    assert latest_json.read_text(encoding="utf-8") == latest_before

    fresh_dir = tmp_path / "fresh_reports"
    mismatched_bronze = GateResult(stage="silver", passed=False, tables=[], warnings=[], errors=["bad"])
    with pytest.raises(ValueError, match="does not match target stage"):
        write_validation_report(
            fresh_dir,
            bronze_result=mismatched_bronze,
            silver_result=None,
            quarantine_counts={},
            run_at_utc=run_at,
        )
    assert not (fresh_dir / "latest_report.json").exists()
