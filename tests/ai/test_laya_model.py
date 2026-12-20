from __future__ import annotations

import sys
import types

import pytest

from ai.models.laya import LayaClassifier
from ai.registry import QUESTIONS, ModelSpec

SPEC = ModelSpec("laya_base_v1", "convaiinnovations/laya", "abc123")


def _answer(topic_p, sent_p, conf=0.01):
    def one(probs, ans):
        return {
            "choice": max(probs, key=probs.get),
            "probabilities": probs,
            "answer_confidence": ans,
            "confidence": conf,
        }

    return {
        "answers": {
            "topic": one(topic_p, max(topic_p.values())),
            "sentiment": one(sent_p, max(sent_p.values())),
        }
    }


@pytest.fixture
def stub(monkeypatch):
    mod = types.ModuleType("laya")
    mod.loads, mod.batches = [], []
    topic = {
        "Crypto": 0.7,
        "Tariffs_And_Trade": 0.1,
        "Fed_And_Economy": 0.1,
        "General_Politics": 0.1,
    }
    sent = {"Positive": 0.2, "Neutral": 0.3, "Negative": 0.5}
    mod.reply = lambda n: [_answer(topic, sent) for _ in range(n)]

    class Agent:
        device = "mps"

        def predict_batch(self, texts, questions, **kw):
            mod.batches.append((list(texts), questions, kw))
            return mod.reply(len(texts))

    def load(model_id, **kw):
        mod.loads.append((model_id, kw))
        return Agent()

    mod.load = load
    monkeypatch.setitem(sys.modules, "laya", mod)
    return mod


def test_loads_lazily_with_pinned_revision(stub):
    clf = LayaClassifier(SPEC, device="auto", batch_size=8, max_length=256)
    assert stub.loads == []
    clf.predict_batch(["a"])
    clf.predict_batch(["b"])
    assert stub.loads == [("convaiinnovations/laya", {"device": None, "revision": "abc123"})]


def test_logs_the_device_laya_picked(stub, caplog):
    with caplog.at_level("INFO", logger="ai"):
        LayaClassifier(SPEC, device="auto", batch_size=8, max_length=256).predict_batch(["a"])
    assert "running on mps" in caplog.text


def test_passes_max_len_batch_size_and_questions(stub):
    LayaClassifier(SPEC, device="mps", batch_size=8, max_length=256).predict_batch(["a", "b"])
    texts, questions, kw = stub.batches[0]
    assert texts == ["a", "b"]
    assert questions == QUESTIONS
    assert kw == {"batch_size": 8, "max_len": 256, "sort_by_length": True}
    assert stub.loads[0][1]["device"] == "mps"


def test_confidence_is_answer_confidence_not_laya_confidence(stub):
    (pred,) = LayaClassifier(SPEC, "auto", 8, 256).predict_batch(["a"])
    # the stub's `confidence` field is 0.01 for every answer
    assert pred.topic_confidence == pytest.approx(0.7)
    assert pred.sentiment_confidence == pytest.approx(0.5)
    assert pred.topic_pred == "Crypto"
    assert pred.sentiment_pred == "Negative"


def test_temperature_rescales_and_renormalises(stub):
    spec = ModelSpec("v", "m", "r", temperature=2.0)
    (pred,) = LayaClassifier(spec, "auto", 8, 256).predict_batch(["a"])
    assert sum(pred.topic_probs.values()) == pytest.approx(1.0)
    assert pred.topic_probs["Crypto"] == pytest.approx(0.7**0.5 / (0.7**0.5 + 3 * 0.1**0.5))


def test_local_path_has_no_revision_and_must_exist(stub, tmp_path):
    with pytest.raises(FileNotFoundError, match="missing"):
        LayaClassifier(
            ModelSpec("v", str(tmp_path / "missing"), None), "auto", 8, 256
        ).predict_batch(["a"])
    ckpt = tmp_path / "ckpt"
    ckpt.mkdir()
    LayaClassifier(ModelSpec("v", str(ckpt), None), "cpu", 8, 256).predict_batch(["a"])
    assert stub.loads[0] == (str(ckpt), {"device": "cpu"})


def test_missing_extra_gives_clear_error(monkeypatch):
    monkeypatch.setitem(sys.modules, "laya", None)  # makes `import laya` raise ImportError
    with pytest.raises(ImportError, match="--extra ai"):
        LayaClassifier(SPEC, "auto", 8, 256).predict_batch(["a"])


def test_wrong_result_count_is_an_error(stub):
    stub.reply = lambda n: []
    with pytest.raises(ValueError, match="1"):
        LayaClassifier(SPEC, "auto", 8, 256).predict_batch(["a"])
