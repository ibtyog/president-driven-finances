"""Runtime settings for the AI classification layer."""

from __future__ import annotations

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AISettings(BaseSettings):
    """Settings read from ``AI_*`` environment variables (and ``SILVER_URI``)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    ai_data_dir: str = "./data/ai"
    silver_uri: str = "./data/silver"
    ai_model_version: str = "laya_base_v1"
    ai_model_path: str = ""  # optional override of the laya_ft_v1 checkpoint path
    ai_device: str = "auto"
    ai_batch_size: int = Field(default=32, ge=1)
    ai_max_length: int = Field(default=1024, ge=1)
    ai_auto_infer: bool = True

    @field_validator("ai_data_dir", "silver_uri")
    @classmethod
    def _require_non_blank_path(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Path setting must not be blank")
        return stripped
