from __future__ import annotations

import hashlib
import json
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ai import runner
from ai.runner import run_classification, validate_predictions
from tests.ai.helpers import FactorySpy, make_settings, post, write_silver

EXPECTED_SCHEMA = pa.schema(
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


def _pred_path(settings, version="laya_base_v1"):
    return runner.predictions_path(settings, version)


@pytest.fixture
def env(tmp_path):
    settings = make_settings(tmp_path)
    write_silver(
        tmp_path / "silver",
        [
            post("1", "btc to the moon"),
            post("2", "tariffs!", "Media_And_Text", first=False),
            post("3", "", "Media_Only"),
            post("4", "http://x", "URL_Only"),
        ],
    )
    return settings, tmp_path


def test_classifies_only_text_posts_with_exact_schema(env):
    settings, _ = env
    spy = FactorySpy()
    result = run_classification(settings, spy)
    assert (result.new, result.total) == (2, 2)

    table = pq.read_table(_pred_path(settings))
    assert table.schema == EXPECTED_SCHEMA
    rows = {r["truth_post_id"]: r for r in table.to_pylist()}
    assert set(rows) == {"1", "2"}
    r = rows["1"]
    assert r["content_hash"] == hashlib.sha256(b"btc to the moon").hexdigest()
    assert r["model_version"] == "laya_base_v1"
    assert (r["topic_pred"], r["topic_confidence"]) == ("Crypto", pytest.approx(0.7))
    assert (r["sentiment_pred"], r["sentiment_confidence"]) == ("Positive", pytest.approx(0.6))
    assert r["min_confidence"] == pytest.approx(0.6)
    assert sum(json.loads(r["topic_probs_json"]).values()) == pytest.approx(1.0)
    assert set(json.loads(r["sentiment_probs_json"])) == {"Positive", "Neutral", "Negative"}
    assert r["classified_at_utc"].tzinfo is not None


def test_metadata_written(env):
    settings, _ = env
    run_classification(settings, FactorySpy())
    meta = json.loads((_pred_path(settings).parent / "metadata.json").read_text())
    assert meta["model_id"] == "convaiinnovations/laya"
    assert meta["revision"] == "ed6524f5ce8961e6b8dbd25004fa9b8ac8e80ec5"
    assert meta["prompt_schema_version"] == "v1"
    assert meta["max_length"] == 1024
    assert meta["temperature"] == 1.0
    assert meta["row_count"] == 2
    assert "laya_version" in meta and "updated_at_utc" in meta


def test_second_run_is_a_noop_without_classifier_or_writes(env):
    settings, _ = env
    run_classification(settings, FactorySpy())
    path = _pred_path(settings)
    meta = path.parent / "metadata.json"
    before = (path.stat().st_mtime_ns, meta.stat().st_mtime_ns)

    spy = FactorySpy()
    result = run_classification(settings, spy)
    assert spy.calls == 0
    assert (result.new, result.total) == (0, 2)
    assert (path.stat().st_mtime_ns, meta.stat().st_mtime_ns) == before


def test_nothing_new_on_first_run_creates_no_files(tmp_path):
    settings = make_settings(tmp_path)
    write_silver(tmp_path / "silver", [post("3", "", "Media_Only")])
    spy = FactorySpy()
    assert run_classification(settings, spy).new == 0
    assert spy.calls == 0
    assert not (tmp_path / "ai").exists()


def test_only_new_posts_are_classified_and_edits_do_not_repredict(env):
    settings, tmp_path = env
    run_classification(settings, FactorySpy())
    original = pq.read_table(_pred_path(settings)).to_pylist()

    write_silver(
        tmp_path / "silver",
        [post("1", "EDITED, no longer about crypto"), post("2", "tariffs!"), post("5", "new btc")],
    )
    spy = FactorySpy()
    result = run_classification(settings, spy)
    assert spy.classifier.calls == [["new btc"]]
    assert (result.new, result.total) == (1, 3)
    rows = {r["truth_post_id"]: r for r in pq.read_table(_pred_path(settings)).to_pylist()}
    assert {k: rows[k] for k in ("1", "2")} == {r["truth_post_id"]: r for r in original}


def test_first_in_slot_only(env):
    settings, _ = env
    spy = FactorySpy()
    run_classification(settings, spy, first_in_slot_only=True)
    assert spy.classifier.calls == [["btc to the moon"]]


def test_versions_are_stored_separately(env):
    settings, _ = env
    run_classification(settings, FactorySpy())
    result = run_classification(settings, FactorySpy(), model_version="laya_ft_v1")
    assert result.new == 2
    ft = pq.read_table(_pred_path(settings, "laya_ft_v1"))
    assert set(ft["model_version"].to_pylist()) == {"laya_ft_v1"}
    assert pq.read_table(_pred_path(settings)).num_rows == 2


def test_crash_keeps_finished_chunks_and_leaves_no_tmp(env, monkeypatch):
    settings, tmp_path = env
    write_silver(tmp_path / "silver", [post(str(i), f"text {i}") for i in range(5)])
    monkeypatch.setattr(runner, "CHUNK_SIZE", 2)

    class Crashy(FactorySpy):
        def __call__(self, spec, settings):
            clf = super().__call__(spec, settings)
            original = clf.predict_batch

            def predict(texts):
                if len(self.classifier.calls) == 2:
                    raise RuntimeError("boom")
                return original(texts)

            clf.predict_batch = predict
            return clf

    with pytest.raises(RuntimeError):
        run_classification(settings, Crashy())
    assert pq.read_table(_pred_path(settings)).num_rows == 4
    assert list(_pred_path(settings).parent.glob("*.tmp")) == []

    spy = FactorySpy()
    assert run_classification(settings, spy).new == 1


def test_wrong_schema_is_a_clear_error(env):
    settings, _ = env
    path = _pred_path(settings)
    path.parent.mkdir(parents=True)
    pq.write_table(pa.table({"truth_post_id": ["1"]}), path)
    with pytest.raises(ValueError, match="schema"):
        run_classification(settings, FactorySpy())


def test_missing_silver_is_a_clear_error(tmp_path):
    with pytest.raises(FileNotFoundError, match="silver_truth_social_posts"):
        run_classification(make_settings(tmp_path), FactorySpy())


def test_validate_predictions(env):
    settings, tmp_path = env
    with pytest.raises(FileNotFoundError, match="predictions.parquet"):
        validate_predictions(settings)
    run_classification(settings, FactorySpy())
    write_silver(tmp_path / "silver", [post("1", "a"), post("2", "b"), post("9", "c")])
    res = validate_predictions(settings)
    assert (res.classified, res.unclassified) == (2, 1)

    path = _pred_path(settings)
    pq.write_table(pa.table({"truth_post_id": ["1"]}), path)
    with pytest.raises(ValueError, match="schema"):
        validate_predictions(settings)


def test_importing_runner_and_orchestration_does_not_load_torch_or_laya():
    code = (
        "import sys, etl.orchestration, ai.runner, ai.cli;"
        "bad = {m for m in ('torch', 'laya') if m in sys.modules};"
        "sys.exit(1 if bad else 0)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0
