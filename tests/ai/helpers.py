"""Shared test doubles and Silver fixtures for the ai package tests."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ai.config import AISettings
from ai.models.base import Prediction

TOPICS = ("Crypto", "Tariffs_And_Trade", "Fed_And_Economy", "General_Politics")
SENTIMENTS = ("Positive", "Neutral", "Negative")


class FakePostClassifier:
    """Deterministic classifier: 'btc' -> Crypto/Positive, anything else -> General_Politics/Neutral."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def predict_batch(self, texts: list[str]) -> list[Prediction]:
        self.calls.append(list(texts))
        out = []
        for text in texts:
            hit = "btc" in text
            topic = {t: 0.1 for t in TOPICS}
            topic["Crypto" if hit else "General_Politics"] = 0.7
            sent = {s: 0.2 for s in SENTIMENTS}
            sent["Positive" if hit else "Neutral"] = 0.6
            out.append(Prediction(topic_probs=topic, sentiment_probs=sent))
        return out


class FactorySpy:
    """Classifier factory that records how often it was called."""

    def __init__(self) -> None:
        self.classifier = FakePostClassifier()
        self.calls = 0

    def __call__(self, spec, settings) -> FakePostClassifier:
        self.calls += 1
        return self.classifier


def post(post_id: str, text: str, fmt: str = "Text_Only", first: bool = True) -> dict:
    return {
        "truth_post_id": post_id,
        "published_at_utc": datetime(2025, 3, 1, tzinfo=UTC),
        "content_clean": text,
        "content_format": fmt,
        "is_first_in_slot": first,
    }


def write_silver(silver_dir: Path, rows: list[dict]) -> None:
    silver_dir.mkdir(parents=True, exist_ok=True)
    schema = pa.schema(
        [
            ("truth_post_id", pa.string()),
            ("published_at_utc", pa.timestamp("us", tz="UTC")),
            ("content_clean", pa.string()),
            ("content_format", pa.string()),
            ("is_first_in_slot", pa.bool_()),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, silver_dir / "silver_truth_social_posts.parquet")


def make_settings(tmp_path: Path, **overrides) -> AISettings:
    return AISettings(
        _env_file=None,
        ai_data_dir=str(tmp_path / "ai"),
        silver_uri=str(tmp_path / "silver"),
        **overrides,
    )
