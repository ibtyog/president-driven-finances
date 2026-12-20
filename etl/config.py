"""Configuration schema and time-window helpers for the ETL / Silver layer."""

from __future__ import annotations

import math
import os
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from ingestion.config import IngestionSettings, interval_to_ms

SUPPORTED_SILVER_INTERVALS: tuple[str, ...] = ("1m", "5m", "15m", "30m", "1h", "4h", "1d")


def _normalize_posix(raw: str) -> str:
    """Normalize a local path or URI to forward slashes without trailing slash."""
    normalized = raw.strip().replace("\\", "/").rstrip("/")
    return normalized or "/"


class EtlSettings(BaseSettings):
    """Runtime settings for Bronze validation, dbt-duckdb transforms, and Silver gates."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    bronze_uri: str = Field(default="", validate_default=True)
    silver_uri: str = "./data/silver"
    quarantine_uri: str = "./data/quarantine"
    gx_reports_dir: str = "./data/reports/gx"
    duckdb_path: str = "./data/pdf.duckdb"
    gold_duckdb_path: str = "./data/gold/gold.duckdb"
    gold_parquet_uri: str = "./data/gold/parquet"
    gold_bi_duckdb_path: str = "./data/gold/gold_bi.duckdb"
    ai_data_dir: str = "./data/ai"
    ai_model_version: str = "laya_base_v1"

    binance_interval: str = "1m"
    silver_candle_interval: str = "30m"

    backfill_start_date: date = date(2025, 1, 18)
    ingestion_lag_minutes: int = Field(default=60, ge=0)

    @field_validator("bronze_uri", mode="before")
    @classmethod
    def _resolve_bronze_uri(cls, value: object) -> str:
        if isinstance(value, str) and value.strip():
            return value.strip()
        # Fall back to ingestion's STORAGE_URI when BRONZE_URI is unset or blank.
        return os.environ.get("STORAGE_URI", "").strip() or "./data/bronze"

    @field_validator(
        "silver_uri",
        "quarantine_uri",
        "gx_reports_dir",
        "duckdb_path",
        "gold_duckdb_path",
        "gold_parquet_uri",
        "gold_bi_duckdb_path",
        "ai_data_dir",
    )
    @classmethod
    def _require_non_blank_path(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Path setting must not be blank")
        return stripped

    @field_validator("backfill_start_date", mode="before")
    @classmethod
    def _parse_backfill_start_date(cls, value: object) -> date:
        return IngestionSettings._parse_backfill_start_date(value)

    @field_validator("binance_interval")
    @classmethod
    def _validate_binance_interval(cls, value: str) -> str:
        interval_to_ms(value)
        return value

    @field_validator("silver_candle_interval")
    @classmethod
    def _validate_silver_interval(cls, value: str) -> str:
        if value not in SUPPORTED_SILVER_INTERVALS:
            supported = ", ".join(SUPPORTED_SILVER_INTERVALS)
            raise ValueError(f"Unsupported Silver interval {value!r}; expected one of: {supported}")
        interval_to_ms(value)
        return value

    @model_validator(mode="after")
    def _validate_interval_divisibility(self) -> EtlSettings:
        bronze_ms = interval_to_ms(self.binance_interval)
        silver_ms = interval_to_ms(self.silver_candle_interval)
        if silver_ms < bronze_ms or silver_ms % bronze_ms != 0:
            raise ValueError(
                f"silver_candle_interval ({self.silver_candle_interval}) must be >= and evenly "
                f"divisible by binance_interval ({self.binance_interval})"
            )
        return self

    def backfill_start_utc(self) -> datetime:
        """Return BACKFILL_START_DATE as midnight UTC."""
        return datetime.combine(self.backfill_start_date, time.min, tzinfo=UTC)

    def upper_cutoff_utc(self, run_at_utc: datetime | None = None) -> datetime:
        """Floor (run_at_utc - ingestion_lag_minutes) to silver_candle_interval in UTC."""
        if run_at_utc is None:
            base = datetime.now(UTC)
        elif run_at_utc.tzinfo is None:
            base = run_at_utc.replace(tzinfo=UTC)
        else:
            base = run_at_utc.astimezone(UTC)

        effective = base - timedelta(minutes=self.ingestion_lag_minutes)
        interval_sec = interval_to_ms(self.silver_candle_interval) // 1000
        floored_sec = (math.floor(effective.timestamp()) // interval_sec) * interval_sec
        return datetime.fromtimestamp(floored_sec, tz=UTC)

    def expected_candles_per_bucket(self) -> int:
        """Return expected number of Bronze candles in one Silver candle bucket."""
        return interval_to_ms(self.silver_candle_interval) // interval_to_ms(self.binance_interval)

    def bronze_posix(self) -> str:
        """Return bronze_uri normalized with forward slashes."""
        return _normalize_posix(self.bronze_uri)

    def silver_posix(self) -> str:
        """Return silver_uri normalized with forward slashes."""
        return _normalize_posix(self.silver_uri)

    def quarantine_posix(self) -> str:
        """Return quarantine_uri normalized with forward slashes."""
        return _normalize_posix(self.quarantine_uri)

    def duckdb_posix(self) -> str:
        """Return duckdb_path normalized with forward slashes."""
        return _normalize_posix(self.duckdb_path)

    def gold_duckdb_posix(self) -> str:
        """Return gold_duckdb_path normalized with forward slashes."""
        return _normalize_posix(self.gold_duckdb_path)

    def gold_bi_duckdb_posix(self) -> str:
        """Return gold_bi_duckdb_path normalized with forward slashes."""
        return _normalize_posix(self.gold_bi_duckdb_path)

    def gold_parquet_posix(self) -> str:
        """Return gold_parquet_uri normalized with forward slashes."""
        return _normalize_posix(self.gold_parquet_uri)

    def ai_data_posix(self) -> str:
        """Return ai_data_dir normalized with forward slashes."""
        return _normalize_posix(self.ai_data_dir)

    def predictions_posix(self) -> str:
        """Return the predictions.parquet path of the configured AI model version."""
        return f"{self.ai_data_posix()}/classifications/{self.ai_model_version}/predictions.parquet"

    def dbt_vars(
        self,
        run_at_utc: datetime | None = None,
        *,
        has_binance: bool = True,
        has_truth_social: bool = True,
        has_mempool: bool = True,
        has_predictions: bool = True,
    ) -> dict[str, Any]:
        """Build the --vars dictionary passed to dbt seed/run."""
        return {
            "bronze_uri": self.bronze_posix(),
            "silver_uri": self.silver_posix(),
            "quarantine_uri": self.quarantine_posix(),
            "binance_interval": self.binance_interval,
            "silver_candle_interval": self.silver_candle_interval,
            "bronze_interval_ms": interval_to_ms(self.binance_interval),
            "silver_interval_ms": interval_to_ms(self.silver_candle_interval),
            "expected_candles_per_bucket": self.expected_candles_per_bucket(),
            "backfill_start_utc": self.backfill_start_utc().isoformat(),
            "upper_cutoff_utc": self.upper_cutoff_utc(run_at_utc).isoformat(),
            "has_binance": has_binance,
            "has_truth_social": has_truth_social,
            "has_mempool": has_mempool,
            "ai_model_version": self.ai_model_version,
            "predictions_path": self.predictions_posix(),
            "has_predictions": has_predictions,
        }
