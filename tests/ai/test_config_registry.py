from __future__ import annotations

import pytest
from pydantic import ValidationError

from ai.config import AISettings
from ai.registry import PROMPT_SCHEMA_VERSION, QUESTIONS, get_model_spec


def test_defaults():
    s = AISettings(_env_file=None)
    assert s.ai_data_dir == "./data/ai"
    assert s.silver_uri == "./data/silver"
    assert s.ai_model_version == "laya_base_v1"
    assert s.ai_model_path == ""
    assert s.ai_device == "auto"
    assert s.ai_batch_size == 32
    assert s.ai_max_length == 1024
    assert s.ai_auto_infer is True


@pytest.mark.parametrize("field", ["ai_data_dir", "silver_uri"])
def test_blank_paths_rejected(field):
    with pytest.raises(ValidationError):
        AISettings(_env_file=None, **{field: "  "})


@pytest.mark.parametrize("field", ["ai_batch_size", "ai_max_length"])
def test_sizes_must_be_positive(field):
    with pytest.raises(ValidationError):
        AISettings(_env_file=None, **{field: 0})


def test_base_spec_is_pinned():
    spec = get_model_spec("laya_base_v1", AISettings(_env_file=None))
    assert spec.model == "convaiinnovations/laya"
    assert spec.revision == "ed6524f5ce8961e6b8dbd25004fa9b8ac8e80ec5"
    assert spec.temperature == 1.0


def test_ft_spec_uses_data_dir_and_path_override():
    spec = get_model_spec("laya_ft_v1", AISettings(_env_file=None, ai_data_dir="/x/ai"))
    assert spec.model == "/x/ai/models/laya_ft_v1"
    assert spec.revision is None
    over = get_model_spec("laya_ft_v1", AISettings(_env_file=None, ai_model_path="/y/ckpt"))
    assert over.model == "/y/ckpt"
    base = get_model_spec("laya_base_v1", AISettings(_env_file=None, ai_model_path="/y/ckpt"))
    assert base.model == "convaiinnovations/laya"


def test_unknown_version_lists_known():
    with pytest.raises(ValueError, match="laya_base_v1.*laya_ft_v1"):
        get_model_spec("nope", AISettings(_env_file=None))


def test_questions():
    assert PROMPT_SCHEMA_VERSION == "v1"
    assert set(QUESTIONS["topic"]["criteria"]) == {
        "Crypto",
        "Tariffs_And_Trade",
        "Fed_And_Economy",
        "General_Politics",
    }
    assert set(QUESTIONS["sentiment"]["criteria"]) == {"Positive", "Neutral", "Negative"}
    assert all(q["type"] == "choice" for q in QUESTIONS.values())
