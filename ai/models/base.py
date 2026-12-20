"""Classifier protocol and the prediction value type."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class Prediction:
    """Probability distributions for both tasks; label and confidence derive from them."""

    topic_probs: dict[str, float]
    sentiment_probs: dict[str, float]

    @property
    def topic_pred(self) -> str:
        return max(self.topic_probs, key=self.topic_probs.__getitem__)

    @property
    def topic_confidence(self) -> float:
        return max(self.topic_probs.values())

    @property
    def sentiment_pred(self) -> str:
        return max(self.sentiment_probs, key=self.sentiment_probs.__getitem__)

    @property
    def sentiment_confidence(self) -> float:
        return max(self.sentiment_probs.values())


class PostClassifier(Protocol):
    def predict_batch(self, texts: list[str]) -> list[Prediction]: ...
