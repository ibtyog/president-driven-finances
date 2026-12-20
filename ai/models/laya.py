"""Laya-backed classifier. The only module that imports ``laya`` (lazily, on first use)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from ai.models.base import Prediction
from ai.registry import QUESTIONS, ModelSpec

logger = logging.getLogger(__name__)


def _rescale(probs: dict[str, float], temperature: float) -> dict[str, float]:
    if temperature == 1.0:
        return probs
    scaled = {k: p ** (1.0 / temperature) for k, p in probs.items()}
    total = sum(scaled.values())
    return {k: v / total for k, v in scaled.items()}


class LayaClassifier:
    def __init__(self, spec: ModelSpec, device: str, batch_size: int, max_length: int) -> None:
        self._spec = spec
        self._device = None if device == "auto" else device
        self._batch_size = batch_size
        self._max_length = max_length
        self._agent: Any = None

    def _load(self) -> Any:
        try:
            import laya
        except ImportError as exc:
            raise ImportError("Laya is not installed; run `uv sync --extra ai`.") from exc
        kwargs: dict[str, Any] = {"device": self._device}
        if self._spec.revision is None:
            if not Path(self._spec.model).is_dir():
                raise FileNotFoundError(f"Model directory not found: {self._spec.model}")
        else:
            kwargs["revision"] = self._spec.revision
        return laya.load(self._spec.model, **kwargs)

    def predict_batch(self, texts: list[str]) -> list[Prediction]:
        if self._agent is None:
            self._agent = self._load()
            logger.info("Laya %s running on %s", self._spec.version, self._agent.device)
        results = self._agent.predict_batch(
            texts,
            QUESTIONS,
            batch_size=self._batch_size,
            max_len=self._max_length,  # the checkpoint default (512) truncates silently
            sort_by_length=True,
        )
        if len(results) != len(texts):
            raise ValueError(f"Laya returned {len(results)} results for {len(texts)} texts")
        t = self._spec.temperature
        # answer_confidence == probability of the chosen class; Laya's `confidence` is a different metric.
        return [
            Prediction(
                topic_probs=_rescale(r["answers"]["topic"]["probabilities"], t),
                sentiment_probs=_rescale(r["answers"]["sentiment"]["probabilities"], t),
            )
            for r in results
        ]
