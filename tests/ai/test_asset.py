from __future__ import annotations

import dagster as dg
import pytest

from ai import runner
from etl.orchestration import defs
from etl.orchestration.definitions import ai_post_classifications
from tests.ai.helpers import FactorySpy, make_settings, post, write_silver


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("AI_DATA_DIR", str(tmp_path / "ai"))
    monkeypatch.setenv("SILVER_URI", str(tmp_path / "silver"))
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path / "dagster_home"))
    (tmp_path / "dagster_home").mkdir()
    write_silver(tmp_path / "silver", [post("1", "btc"), post("2", "other")])
    spy = FactorySpy()
    monkeypatch.setattr(runner, "laya_factory", spy)
    return tmp_path, spy


def _meta(result):
    event = result.get_asset_materialization_events()[0]
    return {k: v.value for k, v in event.materialization.metadata.items()}


def test_asset_is_registered_after_silver_gate_and_part_of_the_ai_jobs():
    node = defs.resolve_asset_graph().get(dg.AssetKey("ai_post_classifications"))
    assert {k.to_user_string() for k in node.parent_keys} == {"silver_quality_gate"}
    assert node.group_name == "ai"
    for job, included in (
        ("full_pipeline_job", True),
        ("ai_and_gold_job", True),
        ("silver_only_job", False),
        ("gold_only_job", False),
    ):
        keys = {
            k.to_user_string() for k in defs.resolve_job_def(job).asset_layer.executable_asset_keys
        }
        assert ("ai_post_classifications" in keys) is included


def test_auto_infer_runs_incrementally(env):
    _, spy = env
    first = dg.materialize([ai_post_classifications])
    assert first.success
    meta = _meta(first)
    assert (meta["newly_classified"], meta["total"], meta["unclassified"]) == (2, 2, 0)
    assert meta["model_version"] == "laya_base_v1"

    second = dg.materialize([ai_post_classifications])
    assert _meta(second)["newly_classified"] == 0
    assert spy.calls == 1


def test_progress_is_visible_in_dagster_logs(env):
    with dg.instance_for_test() as instance:
        result = dg.materialize([ai_post_classifications], instance=instance)
        records = instance.event_log_storage.get_records_for_run(result.run_id).records
    messages = [r.event_log_entry.user_message for r in records]
    assert any("Classified 2/2 new posts" in m for m in messages)


def test_auto_infer_off_validates_without_inference(env, monkeypatch):
    tmp_path, spy = env
    runner.run_classification(make_settings(tmp_path), spy)
    write_silver(tmp_path / "silver", [post("1", "btc"), post("2", "other"), post("3", "new")])
    monkeypatch.setenv("AI_AUTO_INFER", "false")
    result = dg.materialize([ai_post_classifications])
    meta = _meta(result)
    assert (meta["newly_classified"], meta["total"], meta["unclassified"]) == (0, 2, 1)
    assert spy.calls == 1


def test_auto_infer_off_missing_file_fails_with_hint(env, monkeypatch):
    monkeypatch.setenv("AI_AUTO_INFER", "false")
    with pytest.raises(dg.Failure, match="predictions.parquet"):
        ai_post_classifications(dg.build_asset_context())


def test_missing_extra_fails_with_hint(env, monkeypatch):
    def broken(spec, settings):
        raise ImportError("Laya is not installed; run `uv sync --extra ai`.")

    monkeypatch.setattr(runner, "laya_factory", broken)
    with pytest.raises(dg.Failure, match="--extra ai"):
        ai_post_classifications(dg.build_asset_context())
