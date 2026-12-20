from datetime import UTC, date, datetime

import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from etl.config import SUPPORTED_SILVER_INTERVALS, EtlSettings
from ingestion.sources.binance import BINANCE_KLINE_ARROW_SCHEMA
from ingestion.sources.mempool_space import MEMPOOL_BLOCK_ARROW_SCHEMA
from ingestion.sources.truth_social import TRUTH_SOCIAL_ARROW_SCHEMA


def test_etl_settings_defaults_and_storage_uri_fallback(monkeypatch):
    monkeypatch.delenv("BRONZE_URI", raising=False)
    monkeypatch.delenv("STORAGE_URI", raising=False)
    default_settings = EtlSettings(_env_file=None)
    assert default_settings.bronze_posix() == "./data/bronze"
    assert default_settings.silver_posix() == "./data/silver"
    assert default_settings.quarantine_posix() == "./data/quarantine"
    assert default_settings.duckdb_posix() == "./data/pdf.duckdb"
    assert default_settings.gx_reports_dir == "./data/reports/gx"
    assert default_settings.binance_interval == "1m"
    assert default_settings.silver_candle_interval == "30m"
    assert default_settings.backfill_start_date == date(2025, 1, 18)
    assert default_settings.backfill_start_utc() == datetime(2025, 1, 18, 0, 0, 0, tzinfo=UTC)
    assert default_settings.ingestion_lag_minutes == 60
    assert default_settings.expected_candles_per_bucket() == 30

    monkeypatch.setenv("STORAGE_URI", r".\custom\bronze")
    fallback_settings = EtlSettings(_env_file=None)
    assert fallback_settings.bronze_posix() == "./custom/bronze"

    monkeypatch.setenv("BRONZE_URI", r".\explicit\bronze")
    explicit_env_settings = EtlSettings(_env_file=None)
    assert explicit_env_settings.bronze_posix() == "./explicit/bronze"

    ctor_override = EtlSettings(_env_file=None, bronze_uri=r".\ctor\bronze")
    assert ctor_override.bronze_posix() == "./ctor/bronze"


def test_etl_settings_rejects_non_divisible_or_smaller_silver_interval():
    assert SUPPORTED_SILVER_INTERVALS == ("1m", "5m", "15m", "30m", "1h", "4h", "1d")

    with pytest.raises(ValidationError):
        EtlSettings(_env_file=None, binance_interval="15m", silver_candle_interval="5m")
    with pytest.raises(ValidationError):
        EtlSettings(_env_file=None, binance_interval="15m", silver_candle_interval="20m")
    with pytest.raises(ValidationError):
        EtlSettings(_env_file=None, binance_interval="1m", silver_candle_interval="2h")
    with pytest.raises(ValidationError):
        EtlSettings(_env_file=None, binance_interval="3m", silver_candle_interval="5m")


def test_etl_settings_validates_15m_to_1h_and_backfill_start_date():
    # 15m -> 1h is divisible (4 candles per bucket)
    s = EtlSettings(_env_file=None, binance_interval="15m", silver_candle_interval="1h")
    assert s.expected_candles_per_bucket() == 4

    with pytest.raises(ValidationError):
        EtlSettings(_env_file=None, backfill_start_date="2025-01-18T00:00:00Z")
    with pytest.raises(ValidationError):
        EtlSettings(_env_file=None, ingestion_lag_minutes=-1)


def test_upper_cutoff_floors_to_silver_interval_utc():
    s = EtlSettings(_env_file=None, silver_candle_interval="30m", ingestion_lag_minutes=60)
    run_at = datetime(2025, 1, 20, 14, 47, 12, tzinfo=UTC)
    assert s.upper_cutoff_utc(run_at) == datetime(2025, 1, 20, 13, 30, 0, tzinfo=UTC)


def test_windows_backslash_paths_normalize_to_posix():
    s = EtlSettings(
        _env_file=None,
        bronze_uri=r"C:\data\bronze\\",
        silver_uri=r".\data\silver",
        quarantine_uri=r".\data\quarantine",
        duckdb_path=r".\data\pdf.duckdb",
    )
    assert "\\" not in s.bronze_posix() and not s.bronze_posix().endswith("/")
    assert s.bronze_posix() == "C:/data/bronze"
    assert s.silver_posix() == "./data/silver"
    assert s.quarantine_posix() == "./data/quarantine"
    assert s.duckdb_posix() == "./data/pdf.duckdb"


def test_dbt_vars_output_and_flags():
    s = EtlSettings(
        _env_file=None,
        bronze_uri=r".\tmp\bronze",
        silver_uri=r".\tmp\silver",
        quarantine_uri=r".\tmp\quarantine",
        duckdb_path=r".\tmp\pdf.duckdb",
        binance_interval="1m",
        silver_candle_interval="30m",
        backfill_start_date=date(2025, 1, 18),
        ingestion_lag_minutes=60,
    )
    run_at = datetime(2025, 1, 20, 14, 47, 12, tzinfo=UTC)
    vars_dict = s.dbt_vars(
        run_at,
        has_binance=True,
        has_truth_social=False,
        has_mempool=True,
    )
    assert vars_dict["bronze_uri"] == "./tmp/bronze"
    assert vars_dict["silver_uri"] == "./tmp/silver"
    assert vars_dict["quarantine_uri"] == "./tmp/quarantine"
    assert vars_dict["binance_interval"] == "1m"
    assert vars_dict["silver_candle_interval"] == "30m"
    assert vars_dict["bronze_interval_ms"] == 60_000
    assert vars_dict["silver_interval_ms"] == 1_800_000
    assert vars_dict["expected_candles_per_bucket"] == 30
    assert vars_dict["backfill_start_utc"] == "2025-01-18T00:00:00+00:00"
    assert vars_dict["upper_cutoff_utc"] == "2025-01-20T13:30:00+00:00"
    assert vars_dict["has_binance"] is True
    assert vars_dict["has_truth_social"] is False
    assert vars_dict["has_mempool"] is True


def test_synthetic_bronze_fixture_writes_expected_schemas(synthetic_bronze_dir):
    bronze_dir, run_at = synthetic_bronze_dir
    assert run_at == datetime(2025, 1, 20, 14, 47, 12, tzinfo=UTC)

    binance_files = list((bronze_dir / "binance").rglob("*.parquet"))
    ts_files = list((bronze_dir / "truth_social").rglob("*.parquet"))
    mempool_files = list((bronze_dir / "mempool_space").rglob("*.parquet"))

    assert len(binance_files) == 4
    assert len(ts_files) == 2
    assert len(mempool_files) == 2

    for path in binance_files:
        assert pq.read_schema(path).equals(BINANCE_KLINE_ARROW_SCHEMA)
    for path in ts_files:
        assert pq.read_schema(path).equals(TRUTH_SOCIAL_ARROW_SCHEMA)
    for path in mempool_files:
        assert pq.read_schema(path).equals(MEMPOOL_BLOCK_ARROW_SCHEMA)


def test_gold_and_ai_settings_defaults_blank_validation_and_dbt_vars(monkeypatch):
    for name in (
        "GOLD_DUCKDB_PATH",
        "GOLD_BI_DUCKDB_PATH",
        "GOLD_PARQUET_URI",
        "AI_DATA_DIR",
        "AI_MODEL_VERSION",
    ):
        monkeypatch.delenv(name, raising=False)
    s = EtlSettings(_env_file=None)
    assert s.gold_duckdb_posix() == "./data/gold/gold.duckdb"
    assert s.gold_bi_duckdb_posix() == "./data/gold/gold_bi.duckdb"
    assert s.gold_parquet_posix() == "./data/gold/parquet"
    assert s.ai_data_posix() == "./data/ai"
    assert s.ai_model_version == "laya_base_v1"

    for field in ("gold_duckdb_path", "gold_bi_duckdb_path", "gold_parquet_uri", "ai_data_dir"):
        with pytest.raises(ValidationError):
            EtlSettings(_env_file=None, **{field: "  "})

    custom = EtlSettings(
        _env_file=None,
        gold_duckdb_path=r".\g\gold.duckdb",
        gold_bi_duckdb_path=r".\g\gold_bi.duckdb",
        ai_data_dir=r".\ai\\",
        ai_model_version="laya_ft_v1",
    )
    assert custom.gold_duckdb_posix() == "./g/gold.duckdb"
    assert custom.gold_bi_duckdb_posix() == "./g/gold_bi.duckdb"
    assert custom.ai_data_posix() == "./ai"

    gold_vars = custom.dbt_vars(has_predictions=False)
    assert gold_vars["ai_model_version"] == "laya_ft_v1"
    assert gold_vars["predictions_path"] == "./ai/classifications/laya_ft_v1/predictions.parquet"
    assert gold_vars["has_predictions"] is False
