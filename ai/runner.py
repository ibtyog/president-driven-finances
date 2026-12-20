"""Incremental classification of Silver posts into versioned Parquet files.

One prediction per post, ever: posts are skipped by ``truth_post_id`` only, so an edited post keeps
its original prediction (the study is about the price reaction at publication time).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from importlib import metadata
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from ai.config import AISettings
from ai.models.base import PostClassifier
from ai.registry import PROMPT_SCHEMA_VERSION, ModelSpec, get_model_spec

logger = logging.getLogger(__name__)

CHUNK_SIZE = 512
SCHEMA = pa.schema(
    [
        ("truth_post_id", pa.string()),
        ("content_hash", pa.string()),
        ("model_version", pa.string()),
        ("topic_pred", pa.string()),
        ("topic_confidence", pa.float64()),
        ("topic_probs_json", pa.string()),
        ("sentiment_pred", pa.string()),
        ("sentiment_confidence", pa.float64()),
        ("sentiment_probs_json", pa.string()),
        ("min_confidence", pa.float64()),
        ("classified_at_utc", pa.timestamp("us", tz="UTC")),
    ]
)

ClassifierFactory = Callable[[ModelSpec, AISettings], PostClassifier]


@dataclass(frozen=True)
class ClassifyResult:
    new: int
    total: int
    path: Path


@dataclass(frozen=True)
class ValidationResult:
    classified: int
    unclassified: int
    path: Path


def laya_factory(spec: ModelSpec, settings: AISettings) -> PostClassifier:
    from ai.models.laya import LayaClassifier  # keeps torch/laya out of plain imports

    return LayaClassifier(spec, settings.ai_device, settings.ai_batch_size, settings.ai_max_length)


def predictions_path(settings: AISettings, version: str) -> Path:
    return Path(settings.ai_data_dir) / "classifications" / version / "predictions.parquet"


def _check_schema(path: Path) -> None:
    if pq.read_schema(path) != SCHEMA:
        raise ValueError(f"{path} has an unexpected schema; expected columns {SCHEMA.names}")


def _pending(settings: AISettings, version: str, first_in_slot_only: bool) -> list[tuple[str, str]]:
    """Return (truth_post_id, content_clean) of text posts that have no prediction yet."""
    silver = Path(settings.silver_uri) / "silver_truth_social_posts.parquet"
    if not silver.is_file():
        raise FileNotFoundError(f"Silver file not found: {silver}")
    sql = (
        "SELECT truth_post_id, content_clean FROM read_parquet(?) "
        "WHERE content_format IN ('Text_Only', 'Media_And_Text')"
    )
    params: list[str] = [str(silver)]
    if first_in_slot_only:
        sql += " AND is_first_in_slot"
    path = predictions_path(settings, version)
    if path.is_file():
        _check_schema(path)
        sql += " AND truth_post_id NOT IN (SELECT truth_post_id FROM read_parquet(?))"
        params.append(str(path))
    sql += " ORDER BY published_at_utc, truth_post_id"
    return duckdb.connect().execute(sql, params).fetchall()


def _atomic_write(path: Path, write: Callable[[Path], None]) -> None:
    tmp = path.with_name(path.name + ".tmp")
    write(tmp)
    os.replace(tmp, path)


def _laya_version() -> str:
    try:
        return metadata.version("laya")
    except metadata.PackageNotFoundError:
        return "unknown"


def _rows(version: str, posts: list[tuple[str, str]], classifier: PostClassifier) -> pa.Table:
    predictions = classifier.predict_batch([text for _, text in posts])
    now = datetime.now(UTC)
    rows = [
        {
            "truth_post_id": post_id,
            "content_hash": hashlib.sha256(text.encode("utf-8")).hexdigest(),
            "model_version": version,
            "topic_pred": p.topic_pred,
            "topic_confidence": p.topic_confidence,
            "topic_probs_json": json.dumps(p.topic_probs),
            "sentiment_pred": p.sentiment_pred,
            "sentiment_confidence": p.sentiment_confidence,
            "sentiment_probs_json": json.dumps(p.sentiment_probs),
            "min_confidence": min(p.topic_confidence, p.sentiment_confidence),
            "classified_at_utc": now,
        }
        for (post_id, text), p in zip(posts, predictions, strict=True)
    ]
    return pa.Table.from_pylist(rows, schema=SCHEMA)


def run_classification(
    settings: AISettings,
    classifier_factory: ClassifierFactory | None = None,
    *,
    model_version: str | None = None,
    first_in_slot_only: bool = False,
) -> ClassifyResult:
    """Classify posts without a prediction yet; a no-op never builds the classifier."""
    version = model_version or settings.ai_model_version
    spec = get_model_spec(version, settings)
    path = predictions_path(settings, version)
    pending = _pending(settings, version, first_in_slot_only)
    done = pq.read_table(path) if path.is_file() else SCHEMA.empty_table()
    if not pending:
        logger.info("No new posts to classify for %s (%d classified)", version, done.num_rows)
        return ClassifyResult(0, done.num_rows, path)

    classifier = (classifier_factory or laya_factory)(spec, settings)
    path.parent.mkdir(parents=True, exist_ok=True)
    for start in range(0, len(pending), CHUNK_SIZE):
        done = pa.concat_tables(
            [done, _rows(version, pending[start : start + CHUNK_SIZE], classifier)]
        )
        _atomic_write(path, partial(pq.write_table, done))
        meta = {
            "model_version": version,
            "model_id": spec.model,
            "revision": spec.revision,
            "laya_version": _laya_version(),
            "prompt_schema_version": PROMPT_SCHEMA_VERSION,
            "max_length": settings.ai_max_length,
            "temperature": spec.temperature,
            "row_count": done.num_rows,
            "updated_at_utc": datetime.now(UTC).isoformat(),
        }
        _atomic_write(
            path.with_name("metadata.json"),
            lambda tmp, meta=meta: tmp.write_text(json.dumps(meta, indent=2), encoding="utf-8"),
        )
        logger.info(
            "Classified %d/%d new posts for %s",
            min(start + CHUNK_SIZE, len(pending)),
            len(pending),
            version,
        )
    return ClassifyResult(len(pending), done.num_rows, path)


def validate_predictions(
    settings: AISettings, model_version: str | None = None
) -> ValidationResult:
    """Check a precomputed predictions file (no inference) and count unclassified posts."""
    version = model_version or settings.ai_model_version
    path = predictions_path(settings, version)
    if not path.is_file():
        raise FileNotFoundError(
            f"predictions.parquet not found at {path}; run `ai classify` or copy a precomputed file there"
        )
    unclassified = len(_pending(settings, version, False))
    return ValidationResult(pq.read_metadata(path).num_rows, unclassified, path)
