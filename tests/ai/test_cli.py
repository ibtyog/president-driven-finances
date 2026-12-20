from __future__ import annotations

import logging

import pyarrow.parquet as pq
import pytest

from ai import cli, runner
from ai.cli import main
from tests.ai.helpers import FactorySpy, make_settings, post, write_silver


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("AI_DATA_DIR", str(tmp_path / "ai"))
    monkeypatch.setenv("SILVER_URI", str(tmp_path / "silver"))
    write_silver(
        tmp_path / "silver",
        [post("1", "btc up"), post("2", "tariffs", first=False), post("3", "btc again")],
    )
    spy = FactorySpy()
    monkeypatch.setattr(runner, "laya_factory", spy)
    return tmp_path, spy


def test_classify_default_and_model_flag(env):
    tmp_path, _ = env
    assert main(["classify"]) == 0
    assert main(["classify", "--model", "laya_ft_v1", "--first-in-slot-only"]) == 0
    settings = make_settings(tmp_path)
    assert pq.read_table(runner.predictions_path(settings, "laya_base_v1")).num_rows == 3
    assert pq.read_table(runner.predictions_path(settings, "laya_ft_v1")).num_rows == 2


def test_expected_errors_are_one_log_line_and_exit_1(env, caplog):
    with caplog.at_level(logging.ERROR):
        assert main(["classify", "--model", "nope"]) == 1
    assert len(caplog.records) == 1
    assert "laya_base_v1" in caplog.records[0].getMessage()
    assert caplog.records[0].exc_info is None


def test_compare(env, caplog):
    main(["classify"])
    main(["classify", "--model", "laya_ft_v1", "--first-in-slot-only"])
    with caplog.at_level(logging.INFO):
        assert main(["compare", "laya_base_v1", "laya_ft_v1"]) == 0
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "2 shared posts" in text
    assert "topic agreement: 100.0%" in text
    assert "sentiment agreement: 100.0%" in text
    assert "Crypto=2" in text


def test_compare_missing_version_fails_cleanly(env, caplog):
    with caplog.at_level(logging.ERROR):
        assert main(["compare", "laya_base_v1", "laya_ft_v1"]) == 1
    assert "predictions.parquet" in caplog.text


def test_module_has_main():
    assert callable(cli.main)
