"""Tests for the ETL CLI entrypoint and end-to-end pipeline runner."""

from __future__ import annotations

import json
import shutil

import pytest

import etl.cli as etl_cli
from etl.cli import PipelineResult, main, run_etl_pipeline
from etl.config import EtlSettings
from etl.transform import TransformResult


def _set_etl_env(monkeypatch, bronze_dir, tmp_path) -> dict[str, object]:
    paths = {
        "bronze": bronze_dir,
        "silver": tmp_path / "silver",
        "quarantine": tmp_path / "quarantine",
        "reports": tmp_path / "reports" / "gx",
        "duckdb": tmp_path / "pdf.duckdb",
    }
    monkeypatch.setenv("BRONZE_URI", str(paths["bronze"]))
    monkeypatch.setenv("SILVER_URI", str(paths["silver"]))
    monkeypatch.setenv("QUARANTINE_URI", str(paths["quarantine"]))
    monkeypatch.setenv("GX_REPORTS_DIR", str(paths["reports"]))
    monkeypatch.setenv("DUCKDB_PATH", str(paths["duckdb"]))
    monkeypatch.setenv("GOLD_DUCKDB_PATH", str(tmp_path / "gold" / "gold.duckdb"))
    monkeypatch.setenv("GOLD_BI_DUCKDB_PATH", str(tmp_path / "gold" / "gold_bi.duckdb"))
    monkeypatch.setenv("GOLD_PARQUET_URI", str(tmp_path / "gold" / "parquet"))
    monkeypatch.setenv("AI_DATA_DIR", str(tmp_path / "ai"))
    return paths


def test_cli_run_end_to_end_returns_zero_and_writes_reports(
    synthetic_bronze_dir, tmp_path, monkeypatch
):
    bronze_dir, run_at = synthetic_bronze_dir
    paths = _set_etl_env(monkeypatch, bronze_dir, tmp_path)
    monkeypatch.setattr(etl_cli, "_utcnow", lambda: run_at)

    exit_code = main(["run"])
    assert exit_code == 0

    for name in (
        "silver_binance_candles.parquet",
        "silver_truth_social_posts.parquet",
        "silver_mempool_blocks.parquet",
        "silver_mempool_buckets.parquet",
    ):
        assert (paths["silver"] / name).is_file()

    latest_html = paths["reports"] / "latest_report.html"
    latest_json = paths["reports"] / "latest_report.json"
    assert latest_html.is_file()
    assert latest_json.is_file()

    payload = json.loads(latest_json.read_text(encoding="utf-8"))
    assert payload["overall_passed"] is True
    assert payload["bronze"]["passed"] is True
    assert payload["silver"]["passed"] is True
    assert payload["quarantine_counts"] == {
        "quarantine_binance_candles": 2,
        "quarantine_truth_social_posts": 1,
        "quarantine_mempool_blocks": 2,
    }


def test_cli_run_aborts_before_transform_when_bronze_gate_fails(
    synthetic_bronze_dir, tmp_path, monkeypatch
):
    bronze_dir, run_at = synthetic_bronze_dir
    shutil.rmtree(bronze_dir / "mempool_space")
    paths = _set_etl_env(monkeypatch, bronze_dir, tmp_path)
    monkeypatch.setattr(etl_cli, "_utcnow", lambda: run_at)

    exit_code = main(["run"])
    assert exit_code == 1

    assert not paths["silver"].exists() or list(paths["silver"].iterdir()) == []
    latest_json = paths["reports"] / "latest_report.json"
    assert latest_json.is_file()

    payload = json.loads(latest_json.read_text(encoding="utf-8"))
    assert payload["overall_passed"] is False
    assert payload["bronze"]["passed"] is False
    assert payload["silver"] is None
    assert payload["quarantine_counts"] == {}

    # With --allow-missing-sources, Bronze gate emits a warning instead of failing.
    assert main(["validate", "--stage", "bronze", "--allow-missing-sources"]) == 0


def test_cli_validate_and_transform_subcommands(synthetic_bronze_dir, tmp_path, monkeypatch):
    bronze_dir, run_at = synthetic_bronze_dir
    paths = _set_etl_env(monkeypatch, bronze_dir, tmp_path)
    monkeypatch.setattr(etl_cli, "_utcnow", lambda: run_at)

    assert main(["transform"]) == 0
    assert (paths["silver"] / "silver_binance_candles.parquet").is_file()

    assert main(["validate", "--stage", "silver"]) == 0
    silver_only = json.loads((paths["reports"] / "latest_report.json").read_text(encoding="utf-8"))
    assert silver_only["overall_passed"] is True
    assert silver_only["bronze"] is None
    assert silver_only["silver"]["passed"] is True

    assert main(["validate", "--stage", "all"]) == 1  # no Gold warehouse built yet
    both = json.loads((paths["reports"] / "latest_report.json").read_text(encoding="utf-8"))
    assert both["overall_passed"] is False
    assert both["bronze"]["passed"] is True
    assert both["silver"]["passed"] is True
    assert both["gold"]["passed"] is False

    assert main(["gold"]) == 0  # builds Gold from the Silver Parquet
    assert main(["validate", "--stage", "all"]) == 0
    everything = json.loads((paths["reports"] / "latest_report.json").read_text(encoding="utf-8"))
    assert everything["overall_passed"] is True
    assert everything["gold"]["passed"] is True

    with pytest.raises(SystemExit) as exc:
        main(["--help"])
    assert exc.value.code == 0


def test_pipeline_returns_failure_when_transform_fails(synthetic_bronze_dir, tmp_path, monkeypatch):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = EtlSettings(
        _env_file=None,
        bronze_uri=str(bronze_dir),
        silver_uri=str(tmp_path / "silver"),
        quarantine_uri=str(tmp_path / "quarantine"),
        gx_reports_dir=str(tmp_path / "reports" / "gx"),
        duckdb_path=str(tmp_path / "pdf.duckdb"),
    )

    def _failed_transform(*_args, **_kwargs) -> TransformResult:
        return TransformResult(
            success=False,
            silver_files={},
            quarantine_files={},
            silver_row_counts={},
            quarantine_row_counts={"quarantine_binance_candles": 1},
            error="dbt run failed: <bad> & error",
        )

    monkeypatch.setattr(etl_cli, "run_silver_transform", _failed_transform)

    result = run_etl_pipeline(settings, run_at_utc=run_at)
    assert isinstance(result, PipelineResult)
    assert result.success is False
    assert result.bronze_gate.passed is True
    assert result.transform is not None and result.transform.success is False
    assert result.silver_gate is None
    assert result.report_json.is_file()
    assert result.report_html.is_file()

    payload = json.loads(result.report_json.read_text(encoding="utf-8"))
    assert payload["overall_passed"] is False
    assert payload["transform_error"] == "dbt run failed: <bad> & error"

    html_text = result.report_html.read_text(encoding="utf-8")
    assert "FAIL" in html_text
    assert "<bad>" not in html_text
    assert "dbt run failed: &lt;bad&gt; &amp; error" in html_text
