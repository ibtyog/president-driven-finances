"""Model versions and the versioned prompt (question) schema."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import PurePath
from typing import Any

from ai.config import AISettings

PROMPT_SCHEMA_VERSION = "v1"

QUESTIONS: dict[str, dict[str, Any]] = {
    "topic": {
        "type": "choice",
        "instructions": "What is the main topic of this post?",
        "criteria": {
            "Crypto": "cryptocurrency, Bitcoin, stablecoins, digital assets",
            "Tariffs_And_Trade": "tariffs, trade deals, imports, exports",
            "Fed_And_Economy": "Federal Reserve, interest rates, inflation, jobs, economy, stock market",
            "General_Politics": "any other politics, elections, people, foreign policy or personal statements",
        },
    },
    "sentiment": {
        "type": "choice",
        "instructions": "What tone does this post set for financial markets and risk assets?",
        "criteria": {
            "Positive": "good news or optimism for markets",
            "Neutral": "no clear market signal",
            "Negative": "bad news, threats or uncertainty for markets",
        },
    },
}

_BASE_MODEL = "convaiinnovations/laya"
_BASE_REVISION = "ed6524f5ce8961e6b8dbd25004fa9b8ac8e80ec5"
_KNOWN_VERSIONS = ("laya_base_v1", "laya_ft_v1")


@dataclass(frozen=True)
class ModelSpec:
    """A model version: HF repo id or local path, optional pinned revision, temperature."""

    version: str
    model: str
    revision: str | None
    temperature: float = 1.0


def get_model_spec(version: str, settings: AISettings) -> ModelSpec:
    """Resolve a model version to its spec; unknown versions raise ValueError."""
    if version == "laya_base_v1":
        return ModelSpec(version, _BASE_MODEL, _BASE_REVISION)
    if version == "laya_ft_v1":
        path = (
            settings.ai_model_path.strip()
            or (PurePath(settings.ai_data_dir) / "models" / "laya_ft_v1").as_posix()
        )
        return ModelSpec(version, path, None)
    raise ValueError(
        f"Unknown model version {version!r}; known versions: {', '.join(_KNOWN_VERSIONS)}"
    )
