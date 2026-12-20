"""Tests for Dagster orchestration assets, jobs, schedule, and failure sensor."""

from __future__ import annotations

import json
import logging
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import dagster as dg
import duckdb
import httpx
import pyarrow.parquet as pq
from dagster._core.events import DagsterEvent, RunFailureReason
from dagster._core.storage.dagster_run import DagsterRun, DagsterRunStatus
from dagster._utils.error import SerializableErrorInfo

from ai import runner as ai_runner
from etl.config import EtlSettings
from etl.orchestration import defs
from etl.orchestration.definitions import (
    ai_post_classifications,
    bronze_binance,
    bronze_mempool_space,
    bronze_quality_gate,
    bronze_truth_social,
    gold_dbt_models,
    gold_quality_gate,
    pipeline_failure_sensor,
    silver_dbt_models,
    silver_quality_gate,
)
from etl.quality import GateResult, save_stage_report
from etl.transform import (
    GOLD_MODELS,
    QUARANTINE_MODELS,
    SILVER_MODELS,
    GoldTransformResult,
    run_silver_transform,
)
from tests.etl.conftest import World


def _set_orchestration_env(
    monkeypatch: Any,
    *,
    bronze_dir: Path,
    tmp_path: Path,
    backfill_start_date: str = "2025-01-18",
    binance_symbols: str = "BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,TRUMPUSDT",
    alert_webhook_url: str = "",
) -> dict[str, Path]:
    paths = {
        "bronze": bronze_dir,
        "silver": tmp_path / "silver",
        "quarantine": tmp_path / "quarantine",
        "reports": tmp_path / "reports" / "gx",
        "duckdb": tmp_path / "pdf.duckdb",
        "dagster_home": tmp_path / "dagster_home",
    }
    monkeypatch.setenv("STORAGE_URI", str(paths["bronze"]))
    monkeypatch.setenv("BRONZE_URI", str(paths["bronze"]))
    monkeypatch.setenv("SILVER_URI", str(paths["silver"]))
    monkeypatch.setenv("QUARANTINE_URI", str(paths["quarantine"]))
    monkeypatch.setenv("GX_REPORTS_DIR", str(paths["reports"]))
    monkeypatch.setenv("DUCKDB_PATH", str(paths["duckdb"]))
    monkeypatch.setenv("DAGSTER_HOME", str(paths["dagster_home"]))
    monkeypatch.setenv("BACKFILL_START_DATE", backfill_start_date)
    monkeypatch.setenv("INGESTION_LAG_MINUTES", "60")
    monkeypatch.setenv("BINANCE_INTERVAL", "1m")
    monkeypatch.setenv("SILVER_CANDLE_INTERVAL", "30m")
    monkeypatch.setenv("BINANCE_SYMBOLS", binance_symbols)
    monkeypatch.setenv("MEMPOOL_REQUEST_DELAY_SECONDS", "0")
    monkeypatch.setenv("DAGSTER_CRON_SCHEDULE", "0 * * * *")
    monkeypatch.setenv("ALERT_WEBHOOK_URL", alert_webhook_url)
    return paths


def test_definitions_loadable_and_contains_expected_graph() -> None:
    dg.Definitions.validate_loadable(defs)

    asset_keys = {key.to_user_string() for key in defs.resolve_all_asset_keys()}
    expected_assets = {
        "bronze_truth_social",
        "bronze_binance",
        "bronze_mempool_space",
        "bronze_quality_gate",
        "silver_binance_candles",
        "silver_truth_social_posts",
        "silver_mempool_blocks",
        "silver_mempool_buckets",
        "quarantine_binance_candles",
        "quarantine_truth_social_posts",
        "quarantine_mempool_blocks",
        "silver_quality_gate",
        "ai_post_classifications",
        "gold_quality_gate",
        *GOLD_MODELS,
    }
    assert expected_assets.issubset(asset_keys)

    for job in ("full_pipeline_job", "silver_only_job", "ai_and_gold_job", "gold_only_job"):
        assert defs.resolve_job_def(job) is not None

    schedule = defs.resolve_schedule_def("pipeline_schedule")
    assert schedule.cron_schedule == "0 * * * *"
    assert schedule.execution_timezone == "UTC"
    assert schedule.job_name == "full_pipeline_job"

    sensor = defs.resolve_sensor_def("pipeline_failure_sensor")
    assert sensor.name == "pipeline_failure_sensor"


def test_silver_only_job_materializes_end_to_end_on_synthetic_bronze(
    synthetic_bronze_dir: tuple[Path, datetime],
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import etl.orchestration.definitions as orch_defs

    bronze_dir, fixed_run_at = synthetic_bronze_dir
    paths = _set_orchestration_env(monkeypatch, bronze_dir=bronze_dir, tmp_path=tmp_path)
    monkeypatch.setattr(orch_defs, "_utcnow", lambda: fixed_run_at)

    job = defs.resolve_job_def("silver_only_job")
    result = job.execute_in_process()
    assert result.success is True

    for name in (
        "silver_binance_candles.parquet",
        "silver_truth_social_posts.parquet",
        "silver_mempool_blocks.parquet",
        "silver_mempool_buckets.parquet",
    ):
        assert (paths["silver"] / name).is_file()

    for name in (
        "quarantine_binance_candles.parquet",
        "quarantine_truth_social_posts.parquet",
        "quarantine_mempool_blocks.parquet",
    ):
        assert (paths["quarantine"] / name).is_file()

    latest_json = paths["reports"] / "latest_report.json"
    latest_html = paths["reports"] / "latest_report.html"
    assert latest_json.is_file()
    assert latest_html.is_file()

    payload = json.loads(latest_json.read_text(encoding="utf-8"))
    assert payload["overall_passed"] is True
    assert payload["silver"]["passed"] is True
    assert payload["quarantine_counts"] == {
        "quarantine_binance_candles": 2,
        "quarantine_truth_social_posts": 1,
        "quarantine_mempool_blocks": 2,
    }


def test_bronze_gate_failure_stops_silver_and_writes_failure_report(
    synthetic_bronze_dir: tuple[Path, datetime],
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import etl.orchestration.definitions as orch_defs

    bronze_dir, fixed_run_at = synthetic_bronze_dir
    shutil.rmtree(bronze_dir / "mempool_space")
    paths = _set_orchestration_env(monkeypatch, bronze_dir=bronze_dir, tmp_path=tmp_path)
    monkeypatch.setattr(orch_defs, "_utcnow", lambda: fixed_run_at)

    job = defs.resolve_job_def("silver_only_job")
    result = job.execute_in_process(raise_on_error=False)
    assert result.success is False

    assert not paths["silver"].exists() or list(paths["silver"].glob("*.parquet")) == []

    latest_json = paths["reports"] / "latest_report.json"
    assert latest_json.is_file()
    payload = json.loads(latest_json.read_text(encoding="utf-8"))
    assert payload["overall_passed"] is False
    assert payload["bronze"]["passed"] is False
    assert payload["silver"] is None


def test_bronze_assets_materialize_with_mocked_http(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    bronze_dir = tmp_path / "bronze"
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    start_date = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    start_dt = datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=UTC)
    kline_open_ms = int((start_dt + timedelta(hours=1)).timestamp() * 1000)
    kline_close_ms = kline_open_ms + 59_999

    _set_orchestration_env(
        monkeypatch,
        bronze_dir=bronze_dir,
        tmp_path=tmp_path,
        backfill_start_date=start_date,
        binance_symbols="BTCUSDT",
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "truth_archive.json" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "9001",
                        "created_at": (start_dt + timedelta(hours=2)).isoformat(),
                        "content": "Synthetic post for Dagster test",
                        "url": "https://truthsocial.com/@realDonaldTrump/9001",
                        "media": [],
                        "replies_count": 1,
                        "reblogs_count": 2,
                        "favourites_count": 3,
                    }
                ],
                headers={"ETag": '"test-etag"'},
            )
        if "/api/v3/klines" in url:
            return httpx.Response(
                200,
                json=[
                    [
                        kline_open_ms,
                        "100000.00",
                        "100100.00",
                        "99900.00",
                        "100050.00",
                        "5.00",
                        kline_close_ms,
                        "500000.00",
                        42,
                        "2.50",
                        "250000.00",
                        "0",
                    ]
                ],
            )
        if "/api/v1/mining/blocks/timestamp/" in url:
            ts_str = url.rsplit("/", 1)[-1]
            ts_val = int(ts_str)
            # Distinguish start_dt lookup vs cutoff lookup by timestamp value.
            if ts_val <= int(start_dt.timestamp()) + 60:
                return httpx.Response(
                    200,
                    json={"height": 880000, "timestamp": start_dt.isoformat()},
                )
            return httpx.Response(
                200,
                json={"height": 880001, "timestamp": (now - timedelta(hours=1)).isoformat()},
            )
        if "/api/v1/blocks/" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "id": f"{880001:064x}",
                        "height": 880001,
                        "timestamp": int((start_dt + timedelta(hours=3)).timestamp()),
                        "tx_count": 2500,
                        "size": 1_500_000,
                        "weight": 3_990_000,
                        "extras": {"medianFee": 2.0, "totalFees": 10_000_000},
                    },
                    {
                        "id": f"{880000:064x}",
                        "height": 880000,
                        "timestamp": int((start_dt + timedelta(hours=2)).timestamp()),
                        "tx_count": 2400,
                        "size": 1_450_000,
                        "weight": 3_980_000,
                        "extras": {"medianFee": 1.5, "totalFees": 8_000_000},
                    },
                ],
            )
        return httpx.Response(404, json={"error": f"unhandled URL {url}"})

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    try:
        result = dg.materialize(
            [bronze_truth_social, bronze_binance, bronze_mempool_space],
            resources={"http_client": client},
        )
    finally:
        client.close()

    assert result.success is True
    assert list((bronze_dir / "truth_social").rglob("*.parquet"))
    assert list((bronze_dir / "binance").rglob("*.parquet"))
    assert list((bronze_dir / "mempool_space").rglob("*.parquet"))

    for node_name, expected_min_records in (
        ("bronze_truth_social", 1),
        ("bronze_binance", 1),
        ("bronze_mempool_space", 2),
    ):
        mats = result.asset_materializations_for_node(node_name)
        assert len(mats) == 1
        meta = mats[0].metadata
        assert meta["status"].value == "success"
        assert meta["records_written"].value >= expected_min_records
        assert len(meta["files_written"].value) >= 1


def test_failure_sensor_posts_webhook_and_swallows_delivery_errors(
    tmp_path: Path,
    monkeypatch: Any,
    caplog: Any,
) -> None:
    _set_orchestration_env(
        monkeypatch,
        bronze_dir=tmp_path / "bronze",
        tmp_path=tmp_path,
        alert_webhook_url="https://alerts.example.test/webhook",
    )

    posted: list[tuple[str, dict[str, Any]]] = []

    def _ok_post(url: str, *, json: dict[str, Any], timeout: float) -> httpx.Response:
        posted.append((url, json))
        return httpx.Response(200, request=httpx.Request("POST", url))

    monkeypatch.setattr(httpx, "post", _ok_post)

    with dg.instance_for_test() as instance:
        run = DagsterRun(
            job_name="full_pipeline_job",
            run_id="run-failure-001",
            status=DagsterRunStatus.FAILURE,
        )
        event = DagsterEvent.job_failure(
            "full_pipeline_job",
            "bronze_quality_gate failed",
            RunFailureReason.STEP_FAILURE,
            error_info=SerializableErrorInfo(
                "dagster._core.errors.Failure: missing mempool_space",
                [],
                "Failure",
            ),
        )
        ctx = dg.build_run_status_sensor_context(
            sensor_name="pipeline_failure_sensor",
            dagster_event=event,
            dagster_instance=instance,
            dagster_run=run,
        )

        with caplog.at_level(logging.CRITICAL):
            pipeline_failure_sensor(ctx)

        assert len(posted) == 1
        url, payload = posted[0]
        assert url == "https://alerts.example.test/webhook"
        assert payload["job_name"] == "full_pipeline_job"
        assert payload["run_id"] == "run-failure-001"
        assert "mempool_space" in payload["error"]

        def _failing_post(url: str, *, json: dict[str, Any], timeout: float) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=httpx.Request("POST", url))

        monkeypatch.setattr(httpx, "post", _failing_post)
        pipeline_failure_sensor(ctx)


def test_bronze_asset_forwards_rate_limit_warnings_and_checkpoints_to_dagster_log(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import etl.orchestration.definitions as orch_defs
    from ingestion.sources.binance import BinanceConnector as RealBinanceConnector

    bronze_dir = tmp_path / "bronze"
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    start_date = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    start_dt = datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=UTC)
    kline_1_open_ms = int((start_dt + timedelta(hours=1)).timestamp() * 1000)
    kline_2_open_ms = kline_1_open_ms + 60_000

    _set_orchestration_env(
        monkeypatch,
        bronze_dir=bronze_dir,
        tmp_path=tmp_path,
        backfill_start_date=start_date,
        binance_symbols="BTCUSDT",
    )
    monkeypatch.setattr(
        orch_defs,
        "BinanceConnector",
        lambda: RealBinanceConnector(sleep_fn=lambda _seconds: None),
    )

    def _kline_row(open_ms: int) -> list[Any]:
        return [
            open_ms,
            "100000.00",
            "100100.00",
            "99900.00",
            "100050.00",
            "5.00",
            open_ms + 59_999,
            "500000.00",
            42,
            "2.50",
            "250000.00",
            "0",
        ]

    state = {"phase": 0, "calls": 0}

    def _handler(request: httpx.Request) -> httpx.Response:
        state["calls"] += 1
        if state["phase"] == 2:
            return httpx.Response(400, json={"code": -1100, "msg": "simulated failure"})
        if state["calls"] == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "0"},
                json={"code": -1003, "msg": "Too many requests"},
            )
        row = _kline_row(kline_1_open_ms if state["phase"] == 0 else kline_2_open_ms)
        return httpx.Response(200, json=[row])

    ingestion_logger = logging.getLogger("ingestion")
    prev_level = ingestion_logger.level
    ingestion_logger.setLevel(logging.WARNING)

    def _dagster_log_entries(instance: dg.DagsterInstance, run_id: str) -> list[tuple[int, str]]:
        records = instance.event_log_storage.get_records_for_run(run_id).records
        return [
            (r.event_log_entry.level, r.event_log_entry.user_message)
            for r in records
            if r.event_log_entry.dagster_event_type is None
        ]

    try:
        with dg.instance_for_test() as instance:
            client = httpx.Client(transport=httpx.MockTransport(_handler))
            try:
                res1 = dg.materialize(
                    [bronze_binance],
                    resources={"http_client": client},
                    instance=instance,
                )
            finally:
                client.close()

            assert res1.success is True
            entries1 = _dagster_log_entries(instance, res1.run_id)
            warn1 = [
                msg
                for lvl, msg in entries1
                if lvl == logging.WARNING and "429" in msg and "rate-limit" in msg
            ]
            ckpt1 = [
                msg
                for lvl, msg in entries1
                if lvl == logging.INFO and "binance checkpoint:" in msg
            ]
            assert len(warn1) == 1
            assert len(ckpt1) == 1
            assert not any(
                type(h).__name__ == "_DagsterForwardingHandler" for h in ingestion_logger.handlers
            )
            assert ingestion_logger.level == logging.WARNING

            # Second materialization: verify no handler leak and no duplicate log lines.
            state["phase"] = 1
            state["calls"] = 0
            client2 = httpx.Client(transport=httpx.MockTransport(_handler))
            try:
                res2 = dg.materialize(
                    [bronze_binance],
                    resources={"http_client": client2},
                    instance=instance,
                )
            finally:
                client2.close()

            assert res2.success is True
            entries2 = _dagster_log_entries(instance, res2.run_id)
            warn2 = [
                msg
                for lvl, msg in entries2
                if lvl == logging.WARNING and "429" in msg and "rate-limit" in msg
            ]
            ckpt2 = [
                msg
                for lvl, msg in entries2
                if lvl == logging.INFO and "binance checkpoint:" in msg
            ]
            assert len(warn2) == 1
            assert len(ckpt2) == 1
            assert not any(
                type(h).__name__ == "_DagsterForwardingHandler" for h in ingestion_logger.handlers
            )
            assert ingestion_logger.level == logging.WARNING

            # Simulated failure: verify handler and level are still cleaned up.
            monkeypatch.setattr(bronze_binance.op, "_retry_policy", dg.RetryPolicy(max_retries=0))
            state["phase"] = 2
            state["calls"] = 0
            client3 = httpx.Client(transport=httpx.MockTransport(_handler))
            try:
                res_fail = dg.materialize(
                    [bronze_binance],
                    resources={"http_client": client3},
                    instance=instance,
                    raise_on_error=False,
                )
            finally:
                client3.close()

            assert res_fail.success is False
            assert not any(
                type(h).__name__ == "_DagsterForwardingHandler" for h in ingestion_logger.handlers
            )
            assert ingestion_logger.level == logging.WARNING
    finally:
        ingestion_logger.setLevel(prev_level)


def test_bronze_truth_social_exposes_latest_post_created_at_metadata_and_log(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    bronze_dir = tmp_path / "bronze"
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    start_date = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    start_dt = datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=UTC)
    expected_latest_dt = start_dt + timedelta(hours=2)
    expected_latest_iso = expected_latest_dt.isoformat()

    _set_orchestration_env(
        monkeypatch,
        bronze_dir=bronze_dir,
        tmp_path=tmp_path,
        backfill_start_date=start_date,
    )

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                {
                    "id": "9001",
                    "created_at": expected_latest_iso,
                    "content": "Synthetic post for freshness metadata test",
                    "url": "https://truthsocial.com/@realDonaldTrump/9001",
                    "media": [],
                    "replies_count": 1,
                    "reblogs_count": 2,
                    "favourites_count": 3,
                }
            ],
            headers={"ETag": '"fresh-etag"'},
        )

    with dg.instance_for_test() as instance:
        client = httpx.Client(transport=httpx.MockTransport(_handler))
        try:
            result = dg.materialize(
                [bronze_truth_social],
                resources={"http_client": client},
                instance=instance,
            )
        finally:
            client.close()

        assert result.success is True
        mats = result.asset_materializations_for_node("bronze_truth_social")
        assert len(mats) == 1
        assert "latest_post_created_at" in mats[0].metadata
        assert mats[0].metadata["latest_post_created_at"].value == expected_latest_iso

        records = instance.event_log_storage.get_records_for_run(result.run_id).records
        info_messages = [
            r.event_log_entry.user_message
            for r in records
            if r.event_log_entry.dagster_event_type is None
            and r.event_log_entry.level == logging.INFO
        ]
        assert any(
            "latest_post_created_at=" in msg and expected_latest_iso in msg
            for msg in info_messages
        )


def test_silver_only_job_preserves_bronze_and_silver_reports_without_overwriting(
    synthetic_bronze_dir: tuple[Path, datetime],
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import etl.orchestration.definitions as orch_defs

    bronze_dir, fixed_run_at = synthetic_bronze_dir
    paths = _set_orchestration_env(monkeypatch, bronze_dir=bronze_dir, tmp_path=tmp_path)
    monkeypatch.setattr(orch_defs, "_utcnow", lambda: fixed_run_at)

    job = defs.resolve_job_def("silver_only_job")
    result = job.execute_in_process()
    assert result.success is True

    expected_files = (
        "latest_bronze_report.json",
        "latest_bronze_report.html",
        "latest_silver_report.json",
        "latest_silver_report.html",
        "latest_report.json",
        "latest_report.html",
    )
    for filename in expected_files:
        assert (paths["reports"] / filename).is_file(), f"Missing {filename}"

    payload = json.loads((paths["reports"] / "latest_report.json").read_text(encoding="utf-8"))
    assert payload["overall_passed"] is True
    assert payload["bronze"] is not None
    assert payload["bronze"]["passed"] is True
    assert payload["silver"] is not None
    assert payload["silver"]["passed"] is True

    bronze_mats = result.asset_materializations_for_node("bronze_quality_gate")
    assert len(bronze_mats) == 1
    bronze_meta = bronze_mats[0].metadata
    assert "report_json" in bronze_meta
    assert "report_html" in bronze_meta
    assert Path(bronze_meta["report_json"].value) == paths["reports"] / "latest_bronze_report.json"
    assert Path(bronze_meta["report_html"].value) == paths["reports"] / "latest_bronze_report.html"

    bronze_stage_payload = json.loads(
        (paths["reports"] / "latest_bronze_report.json").read_text(encoding="utf-8")
    )
    silver_stage_payload = json.loads(
        (paths["reports"] / "latest_silver_report.json").read_text(encoding="utf-8")
    )
    assert bronze_stage_payload.get("run_id") == result.run_id
    assert silver_stage_payload.get("run_id") == result.run_id


def test_dagster_run_uses_consistent_cutoff_across_30m_boundary(
    synthetic_bronze_dir: tuple[Path, datetime],
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import etl.orchestration.definitions as orch_defs

    bronze_dir, _ = synthetic_bronze_dir
    _set_orchestration_env(monkeypatch, bronze_dir=bronze_dir, tmp_path=tmp_path)

    first_ts = datetime(2025, 1, 20, 12, 29, 55, tzinfo=UTC)
    later_ts = datetime(2025, 1, 20, 12, 30, 5, tzinfo=UTC)
    clock_calls = 0

    def _advancing_utcnow() -> datetime:
        nonlocal clock_calls
        clock_calls += 1
        return first_ts if clock_calls == 1 else later_ts

    monkeypatch.setattr(orch_defs, "_utcnow", _advancing_utcnow)

    observed: dict[str, list[datetime]] = {
        "bronze_validation": [],
        "silver_transform": [],
        "silver_validation": [],
    }
    orig_bronze_val = orch_defs.run_bronze_validation
    orig_silver_tx = orch_defs.run_silver_transform
    orig_silver_val = orch_defs.run_silver_validation

    def _spy_bronze_val(settings: EtlSettings, *, run_at_utc: datetime, **kwargs: Any) -> Any:
        observed["bronze_validation"].append(run_at_utc)
        return orig_bronze_val(settings, run_at_utc=run_at_utc, **kwargs)

    def _spy_silver_tx(settings: EtlSettings, *, run_at_utc: datetime, **kwargs: Any) -> Any:
        observed["silver_transform"].append(run_at_utc)
        return orig_silver_tx(settings, run_at_utc=run_at_utc, **kwargs)

    def _spy_silver_val(settings: EtlSettings, *, run_at_utc: datetime, **kwargs: Any) -> Any:
        observed["silver_validation"].append(run_at_utc)
        return orig_silver_val(settings, run_at_utc=run_at_utc, **kwargs)

    monkeypatch.setattr(orch_defs, "run_bronze_validation", _spy_bronze_val)
    monkeypatch.setattr(orch_defs, "run_silver_transform", _spy_silver_tx)
    monkeypatch.setattr(orch_defs, "run_silver_validation", _spy_silver_val)

    job = defs.resolve_job_def("silver_only_job")
    result = job.execute_in_process()
    assert result.success is True

    assert observed["bronze_validation"] == [first_ts]
    assert observed["silver_transform"] == [first_ts]
    assert observed["silver_validation"] == [first_ts]

    settings = EtlSettings()
    cutoffs = {
        settings.upper_cutoff_utc(observed["bronze_validation"][0]),
        settings.upper_cutoff_utc(observed["silver_transform"][0]),
        settings.upper_cutoff_utc(observed["silver_validation"][0]),
    }
    assert cutoffs == {datetime(2025, 1, 20, 11, 0, 0, tzinfo=UTC)}


def test_standalone_silver_gate_does_not_contaminate_or_delete_bronze_report(
    synthetic_bronze_dir: tuple[Path, datetime],
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import etl.orchestration.definitions as orch_defs

    bronze_dir, fixed_run_at = synthetic_bronze_dir
    paths = _set_orchestration_env(monkeypatch, bronze_dir=bronze_dir, tmp_path=tmp_path)
    monkeypatch.setattr(orch_defs, "_utcnow", lambda: fixed_run_at)

    transform = run_silver_transform(EtlSettings(), run_at_utc=fixed_run_at)
    assert transform.success is True

    old_bronze_gate = GateResult(
        stage="bronze",
        passed=True,
        tables=[],
        warnings=["seeded-old-run-warning"],
        errors=[],
    )
    bronze_json, bronze_html = save_stage_report(
        paths["reports"],
        stage="bronze",
        result=old_bronze_gate,
        run_at_utc=fixed_run_at - timedelta(hours=1),
        run_id="old-run",
    )
    original_bronze_text = bronze_json.read_text(encoding="utf-8")

    result = dg.materialize([silver_quality_gate])
    assert result.success is True
    assert result.run_id != "old-run"

    assert bronze_json.is_file()
    assert bronze_html.is_file()
    assert bronze_json.read_text(encoding="utf-8") == original_bronze_text

    latest_silver_json = paths["reports"] / "latest_silver_report.json"
    assert latest_silver_json.is_file()
    silver_payload = json.loads(latest_silver_json.read_text(encoding="utf-8"))
    assert silver_payload["silver"]["passed"] is True
    assert silver_payload.get("run_id") == result.run_id
    assert (paths["reports"] / "runs" / result.run_id / "silver.json").is_file()

    latest_json = paths["reports"] / "latest_report.json"
    assert latest_json.is_file()
    payload = json.loads(latest_json.read_text(encoding="utf-8"))
    assert payload["bronze"] is None
    assert payload["silver"] is not None
    assert payload["silver"]["passed"] is True
    assert payload["overall_passed"] is True


def test_silver_transform_failure_preserves_bronze_pass_in_failure_report(
    synthetic_bronze_dir: tuple[Path, datetime],
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import etl.orchestration.definitions as orch_defs
    from etl.transform import TransformResult

    bronze_dir, fixed_run_at = synthetic_bronze_dir
    paths = _set_orchestration_env(monkeypatch, bronze_dir=bronze_dir, tmp_path=tmp_path)
    monkeypatch.setattr(orch_defs, "_utcnow", lambda: fixed_run_at)
    monkeypatch.setattr(orch_defs.silver_dbt_models.op, "_retry_policy", dg.RetryPolicy(max_retries=0))
    monkeypatch.setattr(
        orch_defs,
        "run_silver_transform",
        lambda _settings, *, run_at_utc: TransformResult(
            success=False,
            silver_files={},
            quarantine_files={},
            silver_row_counts={},
            quarantine_row_counts={},
            error="simulated dbt failure",
        ),
    )

    job = defs.resolve_job_def("silver_only_job")
    result = job.execute_in_process(raise_on_error=False)
    assert result.success is False

    latest_json = paths["reports"] / "latest_report.json"
    assert latest_json.is_file()
    payload = json.loads(latest_json.read_text(encoding="utf-8"))
    assert payload["overall_passed"] is False
    assert payload["transform_error"] == "simulated dbt failure"
    assert payload["bronze"] is not None
    assert payload["bronze"]["passed"] is True
    assert payload["silver"] is None


def test_resolve_run_at_utc_reads_persisted_run_tag_across_processes(
    synthetic_bronze_dir: tuple[Path, datetime],
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import etl.orchestration.definitions as orch_defs

    bronze_dir, _ = synthetic_bronze_dir
    _set_orchestration_env(monkeypatch, bronze_dir=bronze_dir, tmp_path=tmp_path)

    first_ts = datetime(2025, 1, 20, 12, 29, 55, tzinfo=UTC)
    later_ts = datetime(2025, 1, 20, 12, 30, 5, tzinfo=UTC)
    clock_calls = 0

    def _advancing_utcnow() -> datetime:
        nonlocal clock_calls
        clock_calls += 1
        return first_ts if clock_calls == 1 else later_ts

    monkeypatch.setattr(orch_defs, "_utcnow", _advancing_utcnow)

    observed: dict[str, list[datetime]] = {
        "bronze_validation": [],
        "silver_transform": [],
        "silver_validation": [],
    }
    orig_bronze_val = orch_defs.run_bronze_validation
    orig_silver_tx = orch_defs.run_silver_transform
    orig_silver_val = orch_defs.run_silver_validation

    def _spy_bronze_val(settings: EtlSettings, *, run_at_utc: datetime, **kwargs: Any) -> Any:
        observed["bronze_validation"].append(run_at_utc)
        return orig_bronze_val(settings, run_at_utc=run_at_utc, **kwargs)

    def _spy_silver_tx(settings: EtlSettings, *, run_at_utc: datetime, **kwargs: Any) -> Any:
        observed["silver_transform"].append(run_at_utc)
        # Simulate fresh subprocess between steps: clear in-memory cache
        orch_defs._RUN_CLOCK_CACHE.clear()
        return orig_silver_tx(settings, run_at_utc=run_at_utc, **kwargs)

    def _spy_silver_val(settings: EtlSettings, *, run_at_utc: datetime, **kwargs: Any) -> Any:
        observed["silver_validation"].append(run_at_utc)
        return orig_silver_val(settings, run_at_utc=run_at_utc, **kwargs)

    monkeypatch.setattr(orch_defs, "run_bronze_validation", _spy_bronze_val)
    monkeypatch.setattr(orch_defs, "run_silver_transform", _spy_silver_tx)
    monkeypatch.setattr(orch_defs, "run_silver_validation", _spy_silver_val)

    job = defs.resolve_job_def("silver_only_job")
    result = job.execute_in_process()
    assert result.success is True
    assert observed["bronze_validation"] == [first_ts]
    assert observed["silver_transform"] == [first_ts]
    assert observed["silver_validation"] == [first_ts]


def test_dagster_forwarding_handler_and_context_access_guards() -> None:
    import etl.orchestration.definitions as orch_defs

    class _FailingLog:
        def info(self, _msg: str) -> None:
            raise RuntimeError("boom")

    class _BrokenContext:
        log = _FailingLog()

        @property
        def run(self) -> Any:
            raise dg.DagsterError("no run")

        @property
        def run_id(self) -> str:
            raise dg.DagsterError("no run_id")

        @property
        def instance(self) -> Any:
            raise dg.DagsterError("no instance")

    ctx: Any = _BrokenContext()
    assert orch_defs._effective_run_id(ctx) is None

    class _RunIdOnlyContext:
        @property
        def run(self) -> Any:
            raise dg.DagsterError("no run")

        run_id = "run-guard-1"

        @property
        def instance(self) -> Any:
            raise dg.DagsterError("no instance")

    orch_defs._RUN_CLOCK_CACHE.clear()
    resolved = orch_defs._resolve_run_at_utc(_RunIdOnlyContext())  # type: ignore[arg-type]
    assert resolved.tzinfo == UTC

    handled: list[logging.LogRecord] = []
    handler = orch_defs._DagsterForwardingHandler(ctx)
    handler.handleError = lambda record: handled.append(record)  # type: ignore[method-assign]
    rec = logging.LogRecord("ingestion.test", logging.INFO, __file__, 1, "hello", (), None)
    handler.emit(rec)
    assert handled == [rec]


def _job_keys(job: str) -> set[str]:
    layer = defs.resolve_job_def(job).asset_layer
    return {k.to_user_string() for k in layer.executable_asset_keys}


def test_four_jobs_select_the_documented_assets() -> None:
    bronze = {"bronze_truth_social", "bronze_binance", "bronze_mempool_space"}
    silver = {"bronze_quality_gate", "silver_quality_gate", *SILVER_MODELS, *QUARANTINE_MODELS}
    ai = {"ai_post_classifications"}
    gold = {"gold_quality_gate", *GOLD_MODELS}
    assert _job_keys("full_pipeline_job") == bronze | silver | ai | gold
    assert _job_keys("silver_only_job") == silver
    assert _job_keys("ai_and_gold_job") == ai | gold
    assert _job_keys("gold_only_job") == gold


def test_gold_lineage_and_groups() -> None:
    graph = defs.resolve_asset_graph()

    def parents(name: str) -> set[str]:
        return {k.to_user_string() for k in graph.get(dg.AssetKey(name)).parent_keys}

    for name in GOLD_MODELS:
        assert parents(name) == {"silver_quality_gate", "ai_post_classifications"}
        assert graph.get(dg.AssetKey(name)).group_name == "gold"
    assert parents("gold_quality_gate") == set(GOLD_MODELS)
    assert graph.get(dg.AssetKey("gold_quality_gate")).group_name == "quality"


def _gold_env(monkeypatch: Any, world: World) -> Path:
    """Point the orchestration at a Gold world with precomputed predictions (no Laya, no network)."""
    world.set_env(monkeypatch)
    monkeypatch.setenv("AI_AUTO_INFER", "false")
    home = world.root / "dagster_home"
    home.mkdir()
    monkeypatch.setenv("DAGSTER_HOME", str(home))
    return world.root / "reports" / "gx"


def _meta(result: Any, asset: str) -> dict[str, Any]:
    for event in result.get_asset_materialization_events():
        if event.materialization.asset_key.to_user_string() == asset:
            return {k: v.value for k, v in event.materialization.metadata.items()}
    raise AssertionError(f"{asset} was not materialized")


def _built_gold_world(world: World) -> None:
    world.write_silver()
    world.write_predictions("laya_base_v1")
    world.run()


def test_gold_only_job_builds_validates_and_publishes_the_snapshot(
    fresh_world: World, monkeypatch: Any
) -> None:
    w = fresh_world
    w.write_silver()
    w.write_predictions("laya_base_v1")
    reports = _gold_env(monkeypatch, w)

    result = defs.resolve_job_def("gold_only_job").execute_in_process()
    assert result.success

    models = _meta(result, "fact_market_candles")
    assert models["row_count"] == w.one("SELECT count(*) FROM fact_market_candles")
    assert models["parquet_path"].endswith("fact_market_candles.parquet")
    gate = _meta(result, "gold_quality_gate")
    snapshot = Path(gate["bi_snapshot_path"])
    assert snapshot == w.root / "gold" / "gold_bi.duckdb" and snapshot.is_file()
    assert (reports / "latest_gold_report.json").is_file()
    payload = json.loads((reports / "latest_report.json").read_text("utf-8"))
    assert payload["overall_passed"] is True and payload["gold"]["passed"] is True


def test_failed_gold_gate_blocks_the_snapshot_and_keeps_the_old_one(
    fresh_world: World, monkeypatch: Any
) -> None:
    w = fresh_world
    _built_gold_world(w)
    reports = _gold_env(monkeypatch, w)
    snapshot = w.root / "gold" / "gold_bi.duckdb"
    snapshot.write_bytes(b"old snapshot")
    con = duckdb.connect(str(w.gold_db))
    try:
        con.execute("DELETE FROM dim_post WHERE post_id = -1")
    finally:
        con.close()

    result = dg.materialize([gold_quality_gate], raise_on_error=False)
    assert not result.success
    assert snapshot.read_bytes() == b"old snapshot"
    payload = json.loads((reports / "latest_report.json").read_text("utf-8"))
    assert payload["overall_passed"] is False and payload["gold"]["passed"] is False
    stage = json.loads((reports / "latest_gold_report.json").read_text("utf-8"))
    assert stage["overall_passed"] is False


def test_gold_transform_failure_writes_the_failure_report(
    fresh_world: World, monkeypatch: Any
) -> None:
    import etl.orchestration.definitions as orch_defs

    reports = _gold_env(monkeypatch, fresh_world)
    monkeypatch.setattr(
        orch_defs,
        "run_gold_transform",
        lambda *a, **k: GoldTransformResult(False, {}, {}, "dbt run failed: boom"),
    )
    result = dg.materialize([gold_dbt_models], raise_on_error=False)
    assert not result.success
    payload = json.loads((reports / "latest_report.json").read_text("utf-8"))
    assert payload["transform_error"] == "dbt run failed: boom"


def test_combined_report_keeps_bronze_silver_and_gold_sections(
    synthetic_bronze_dir: tuple[Path, datetime],
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    import etl.orchestration.definitions as orch_defs

    bronze_dir, fixed_run_at = synthetic_bronze_dir
    world = World(tmp_path)  # same layout as _set_orchestration_env
    # a precomputed (empty) predictions file, so Laya is never loaded
    predictions = world.ai / "classifications" / "laya_base_v1" / "predictions.parquet"
    predictions.parent.mkdir(parents=True)
    pq.write_table(ai_runner.SCHEMA.empty_table(), predictions)
    world.set_env(monkeypatch)
    paths = _set_orchestration_env(monkeypatch, bronze_dir=bronze_dir, tmp_path=tmp_path)
    monkeypatch.setenv("AI_AUTO_INFER", "false")
    monkeypatch.setattr(orch_defs, "_utcnow", lambda: fixed_run_at)

    result = dg.materialize(
        [
            bronze_quality_gate,
            silver_dbt_models,
            silver_quality_gate,
            ai_post_classifications,
            gold_dbt_models,
            gold_quality_gate,
        ]
    )
    assert result.success

    payload = json.loads((paths["reports"] / "latest_report.json").read_text("utf-8"))
    assert payload["overall_passed"] is True
    for stage in ("bronze", "silver", "gold"):
        assert payload[stage]["passed"] is True
    assert payload["quarantine_counts"]
    for stage in ("bronze", "silver", "gold"):
        assert (paths["reports"] / f"latest_{stage}_report.json").is_file()
    assert (tmp_path / "gold" / "gold_bi.duckdb").is_file()
