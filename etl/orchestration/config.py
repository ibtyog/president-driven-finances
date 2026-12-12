"""Configuration schema for Dagster orchestration, scheduling, and failure alerting."""

from __future__ import annotations

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class OrchestrationSettings(BaseSettings):
    """Runtime settings for Dagster schedule, failure alerts, and validation gates."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    dagster_cron_schedule: str = "0 * * * *"
    alert_webhook_url: str | None = None
    allow_missing_sources: bool = False

    @field_validator("dagster_cron_schedule")
    @classmethod
    def _require_non_blank_cron(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("DAGSTER_CRON_SCHEDULE must not be blank")
        return stripped

    @field_validator("alert_webhook_url", mode="before")
    @classmethod
    def _normalize_webhook_url(cls, value: object) -> str | None:
        if value is None:
            return None
        if isinstance(value, str):
            stripped = value.strip()
            return stripped or None
        return str(value)
