"""Dagster asset graph, jobs, schedule, and failure sensor for Bronze -> Silver ETL."""

import logging
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import dagster as dg
import httpx
import pyarrow.parquet as pq
from dagster import AssetExecutionContext, RunFailureSensorContext

from etl.config import EtlSettings
from etl.orchestration.config import OrchestrationSettings
from etl.quality import (
    GateResult,
    run_bronze_validation,
    run_silver_validation,
    write_validation_report,
)
from etl.transform import QUARANTINE_MODELS, SILVER_MODELS, run_silver_transform
from ingestion.config import IngestionSettings
from ingestion.sources.base import SourceConnector
from ingestion.sources.binance import BinanceConnector
from ingestion.sources.mempool_space import MempoolSpaceConnector
from ingestion.sources.truth_social import TruthSocialConnector
from ingestion.state import StateStore
from ingestion.storage import BronzeStorage

logger = logging.getLogger(__name__)

_BRONZE_RETRY_POLICY = dg.RetryPolicy(
    max_retries=2,
    delay=30,
    backoff=dg.Backoff.EXPONENTIAL,
)
_SILVER_RETRY_POLICY = dg.RetryPolicy(max_retries=1, delay=15)


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _log_gate(context: AssetExecutionContext, gate: GateResult) -> None:
    for warning in gate.warnings:
        context.log.warning(warning)
    for error in gate.errors:
        context.log.error(error)


class _DagsterForwardingHandler(logging.Handler):
    """Forward Python stdlib logging records into a Dagster AssetExecutionContext log."""

    def __init__(self, context: AssetExecutionContext, level: int = logging.INFO) -> None:
        super().__init__(level=level)
        self._context = context
        self.setFormatter(logging.Formatter("[%(name)s] %(message)s"))

    def emit(self, record: logging.LogRecord) -> None:
        msg = self.format(record)
        if record.levelno >= logging.CRITICAL:
            self._context.log.critical(msg)
        elif record.levelno >= logging.ERROR:
            self._context.log.error(msg)
        elif record.levelno >= logging.WARNING:
            self._context.log.warning(msg)
        elif record.levelno >= logging.INFO:
            self._context.log.info(msg)
        else:
            self._context.log.debug(msg)


@contextmanager
def _forward_ingestion_logs(
    context: AssetExecutionContext,
    level: int = logging.INFO,
) -> Iterator[None]:
    """Attach a temporary handler to ``ingestion`` logger to forward logs to Dagster UI."""
    ingestion_logger = logging.getLogger("ingestion")
    prev_level = ingestion_logger.level
    handler = _DagsterForwardingHandler(context, level=level)
    if ingestion_logger.getEffectiveLevel() > level:
        ingestion_logger.setLevel(level)
    ingestion_logger.addHandler(handler)
    try:
        yield
    finally:
        ingestion_logger.removeHandler(handler)
        ingestion_logger.setLevel(prev_level)


def _run_bronze_connector(
    connector: SourceConnector,
    context: AssetExecutionContext,
    client: httpx.Client | None = None,
) -> dg.MaterializeResult:
    settings = IngestionSettings()
    storage = BronzeStorage(settings.storage_uri)
    state = StateStore(storage)

    client_ctx = (
        nullcontext(client)
        if client is not None
        else httpx.Client(
            timeout=settings.http_timeout_seconds,
            headers={"User-Agent": "pdf-ingestion/0.1"},
        )
    )
    with client_ctx as active_client, _forward_ingestion_logs(context):
        result = connector.run(storage, state, settings, active_client)

    context.log.info(
        "Bronze connector %s finished: status=%s records_written=%d files_written=%d",
        result.source,
        result.status,
        result.records_written,
        len(result.files_written),
    )

    if result.status in ("failed", "partial_failure"):
        raise dg.Failure(
            description=f"Bronze connector '{result.source}' finished with status={result.status}",
            metadata={
                "source": result.source,
                "status": result.status,
                "records_written": result.records_written,
                "files_written": result.files_written,
                "details": result.details,
            },
        )

    metadata: dict[str, Any] = {
        "status": result.status,
        "records_written": result.records_written,
        "files_written": result.files_written,
    }
    latest_post_created_at = result.details.get("latest_post_created_at")
    if latest_post_created_at is not None:
        metadata["latest_post_created_at"] = latest_post_created_at

    return dg.MaterializeResult(metadata=metadata)


@dg.asset(group_name="bronze", retry_policy=_BRONZE_RETRY_POLICY)
def bronze_truth_social(
    context: AssetExecutionContext,
    http_client: dg.ResourceParam[httpx.Client | None],
) -> dg.MaterializeResult:
    """Ingest Truth Social posts into Bronze Parquet."""
    return _run_bronze_connector(TruthSocialConnector(), context, client=http_client)


@dg.asset(group_name="bronze", retry_policy=_BRONZE_RETRY_POLICY)
def bronze_binance(
    context: AssetExecutionContext,
    http_client: dg.ResourceParam[httpx.Client | None],
) -> dg.MaterializeResult:
    """Ingest Binance 1m klines into Bronze Parquet."""
    return _run_bronze_connector(BinanceConnector(), context, client=http_client)


@dg.asset(group_name="bronze", retry_policy=_BRONZE_RETRY_POLICY)
def bronze_mempool_space(
    context: AssetExecutionContext,
    http_client: dg.ResourceParam[httpx.Client | None],
) -> dg.MaterializeResult:
    """Ingest Mempool.space Bitcoin blocks into Bronze Parquet."""
    return _run_bronze_connector(MempoolSpaceConnector(), context, client=http_client)


@dg.asset(
    deps=[bronze_truth_social, bronze_binance, bronze_mempool_space],
    group_name="quality",
)
def bronze_quality_gate(context: AssetExecutionContext) -> dg.MaterializeResult:
    """Run Great Expectations Bronze validation gate before Silver transforms."""
    etl_settings = EtlSettings()
    orch_settings = OrchestrationSettings()
    run_at = _utcnow()

    gate = run_bronze_validation(
        etl_settings,
        run_at_utc=run_at,
        allow_missing_sources=orch_settings.allow_missing_sources,
    )
    _log_gate(context, gate)

    if not gate.passed:
        report_json, report_html = write_validation_report(
            etl_settings.gx_reports_dir,
            bronze_result=gate,
            silver_result=None,
            quarantine_counts={},
            run_at_utc=run_at,
        )
        raise dg.Failure(
            description="Bronze quality gate failed: " + "; ".join(gate.errors),
            metadata={
                "errors": gate.errors,
                "warnings": gate.warnings,
                "report_json": str(report_json),
                "report_html": str(report_html),
            },
        )

    return dg.MaterializeResult(
        metadata={
            "passed": True,
            "tables_checked": len(gate.tables),
            "warnings": len(gate.warnings),
        }
    )


@dg.multi_asset(
    specs=[
        *(
            dg.AssetSpec(name, group_name="silver", deps=[bronze_quality_gate])
            for name in SILVER_MODELS
        ),
        *(
            dg.AssetSpec(name, group_name="quarantine", deps=[bronze_quality_gate])
            for name in QUARANTINE_MODELS
        ),
    ],
    retry_policy=_SILVER_RETRY_POLICY,
)
def silver_dbt_models(context: AssetExecutionContext):
    """Run dbt-duckdb seed/run to materialize all Silver and Quarantine Parquet tables."""
    etl_settings = EtlSettings()
    run_at = _utcnow()
    transform = run_silver_transform(etl_settings, run_at_utc=run_at)

    if not transform.success:
        error_msg = transform.error or "Silver dbt transform failed"
        report_json, report_html = write_validation_report(
            etl_settings.gx_reports_dir,
            bronze_result=None,
            silver_result=None,
            quarantine_counts=transform.quarantine_row_counts,
            run_at_utc=run_at,
            transform_error=error_msg,
        )
        raise dg.Failure(
            description=error_msg,
            metadata={
                "report_json": str(report_json),
                "report_html": str(report_html),
            },
        )

    context.log.info(
        "Silver dbt transform succeeded (silver=%s, quarantine=%s)",
        transform.silver_row_counts,
        transform.quarantine_row_counts,
    )

    for name in SILVER_MODELS:
        yield dg.MaterializeResult(
            asset_key=name,
            metadata={
                "row_count": transform.silver_row_counts.get(name, 0),
                "parquet_path": str(transform.silver_files.get(name, "")),
            },
        )
    for name in QUARANTINE_MODELS:
        yield dg.MaterializeResult(
            asset_key=name,
            metadata={
                "row_count": transform.quarantine_row_counts.get(name, 0),
                "parquet_path": str(transform.quarantine_files.get(name, "")),
            },
        )


def _read_quarantine_counts(quarantine_uri: str) -> dict[str, int]:
    quarantine_dir = Path(quarantine_uri)
    counts: dict[str, int] = {}
    for model in QUARANTINE_MODELS:
        path = quarantine_dir / f"{model}.parquet"
        if path.exists():
            counts[model] = pq.read_metadata(path).num_rows
    return counts


@dg.asset(
    deps=[*SILVER_MODELS, *QUARANTINE_MODELS],
    group_name="quality",
)
def silver_quality_gate(context: AssetExecutionContext) -> dg.MaterializeResult:
    """Run Great Expectations Silver validation gate and write JSON/HTML reports."""
    etl_settings = EtlSettings()
    orch_settings = OrchestrationSettings()
    run_at = _utcnow()

    silver_gate = run_silver_validation(
        etl_settings,
        run_at_utc=run_at,
        allow_missing_sources=orch_settings.allow_missing_sources,
    )
    _log_gate(context, silver_gate)
    quarantine_counts = _read_quarantine_counts(etl_settings.quarantine_uri)

    report_json, report_html = write_validation_report(
        etl_settings.gx_reports_dir,
        bronze_result=None,
        silver_result=silver_gate,
        quarantine_counts=quarantine_counts,
        run_at_utc=run_at,
    )

    if not silver_gate.passed:
        raise dg.Failure(
            description="Silver quality gate failed: " + "; ".join(silver_gate.errors),
            metadata={
                "overall_passed": False,
                "errors": silver_gate.errors,
                "warnings": silver_gate.warnings,
                "report_json": str(report_json),
                "report_html": str(report_html),
                "quarantine_counts": quarantine_counts,
            },
        )

    return dg.MaterializeResult(
        metadata={
            "overall_passed": True,
            "report_json": str(report_json),
            "report_html": str(report_html),
            "quarantine_counts": quarantine_counts,
        }
    )


full_pipeline_job = dg.define_asset_job(
    name="full_pipeline_job",
    selection=dg.AssetSelection.assets(
        bronze_truth_social,
        bronze_binance,
        bronze_mempool_space,
        bronze_quality_gate,
        silver_dbt_models,
        silver_quality_gate,
    ),
    description="End-to-end Bronze ingestion -> Bronze GX gate -> Silver dbt -> Silver GX gate.",
)

silver_only_job = dg.define_asset_job(
    name="silver_only_job",
    selection=dg.AssetSelection.assets(
        bronze_quality_gate,
        silver_dbt_models,
        silver_quality_gate,
    ),
    description="Re-run Bronze GX gate, Silver dbt transforms, and Silver GX gate on existing Bronze.",
)

pipeline_schedule = dg.ScheduleDefinition(
    name="pipeline_schedule",
    job=full_pipeline_job,
    cron_schedule=OrchestrationSettings().dagster_cron_schedule,
    execution_timezone="UTC",
)


@dg.run_failure_sensor(
    name="pipeline_failure_sensor",
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def pipeline_failure_sensor(context: RunFailureSensorContext) -> None:
    """Log CRITICAL failure alert and POST JSON payload to ALERT_WEBHOOK_URL if configured."""
    job_name = context.dagster_run.job_name
    run_id = context.dagster_run.run_id
    failure_data = getattr(context.failure_event, "job_failure_data", None)
    if failure_data is not None and getattr(failure_data, "error", None) is not None:
        error_text = failure_data.error.to_string()
    else:
        error_text = context.failure_event.message or "Unknown Dagster run failure"

    logger.critical(
        "Dagster run failed: job_name=%s run_id=%s error=%s",
        job_name,
        run_id,
        error_text,
    )
    context.log.critical(f"Dagster run failed: job_name={job_name} run_id={run_id}")

    webhook_url = OrchestrationSettings().alert_webhook_url
    if not webhook_url:
        return

    payload = {
        "job_name": job_name,
        "run_id": run_id,
        "error": error_text,
    }
    try:
        response = httpx.post(webhook_url, json=payload, timeout=10.0)
        response.raise_for_status()
    except (httpx.HTTPError, httpx.InvalidURL) as exc:
        logger.error("Failed to deliver alert webhook to %s: %s", webhook_url, exc)
        context.log.error(f"Failed to deliver alert webhook: {exc}")


defs = dg.Definitions(
    assets=[
        bronze_truth_social,
        bronze_binance,
        bronze_mempool_space,
        bronze_quality_gate,
        silver_dbt_models,
        silver_quality_gate,
    ],
    jobs=[full_pipeline_job, silver_only_job],
    schedules=[pipeline_schedule],
    sensors=[pipeline_failure_sensor],
    resources={"http_client": dg.ResourceDefinition.none_resource()},
)
