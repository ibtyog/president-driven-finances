"""Dagster asset graph, jobs, schedule, and failure sensor for the Bronze -> Silver -> AI -> Gold pipeline."""

import logging
import threading
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import dagster as dg
import httpx
import pyarrow.parquet as pq
from dagster import AssetExecutionContext, RunFailureSensorContext

from ai import runner as ai_runner
from ai.config import AISettings
from etl.config import EtlSettings
from etl.orchestration.config import OrchestrationSettings
from etl.quality import (
    GateResult,
    load_run_stage_result,
    run_bronze_validation,
    run_gold_validation,
    run_silver_validation,
    save_stage_report,
    write_validation_report,
)
from etl.transform import (
    GOLD_MODELS,
    QUARANTINE_MODELS,
    SILVER_MODELS,
    publish_bi_snapshot,
    run_gold_transform,
    run_silver_transform,
)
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


_RUN_CLOCK_TAG = "pdf/run_at_utc"
_RUN_CLOCK_CACHE_MAX_SIZE = 256
_RUN_CLOCK_CACHE: dict[str, datetime] = {}
_RUN_CLOCK_LOCK = threading.Lock()


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _normalize_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _effective_run_id(context: AssetExecutionContext) -> str | None:
    try:
        run = context.run
    except (dg.DagsterError, AttributeError):
        run = None
    if run is not None and getattr(run, "run_id", None):
        run_id = str(run.run_id)
    else:
        try:
            raw_run_id = getattr(context, "run_id", None)
        except (dg.DagsterError, AttributeError):
            raw_run_id = None
        run_id = str(raw_run_id) if raw_run_id else ""
    if not run_id or run_id == "EPHEMERAL":
        return None
    return run_id


def _cache_run_clock(run_id: str, run_at: datetime) -> None:
    with _RUN_CLOCK_LOCK:
        if run_id in _RUN_CLOCK_CACHE:
            _RUN_CLOCK_CACHE.pop(run_id)
        elif len(_RUN_CLOCK_CACHE) >= _RUN_CLOCK_CACHE_MAX_SIZE:
            _RUN_CLOCK_CACHE.pop(next(iter(_RUN_CLOCK_CACHE)))
        _RUN_CLOCK_CACHE[run_id] = run_at


def _resolve_run_at_utc(context: AssetExecutionContext) -> datetime:
    """Return a single UTC timestamp shared by all steps in the same Dagster run."""
    run_id = _effective_run_id(context)
    if run_id is None:
        return _normalize_utc(_utcnow())

    with _RUN_CLOCK_LOCK:
        cached = _RUN_CLOCK_CACHE.get(run_id)
    if cached is not None:
        return cached

    try:
        instance = getattr(context, "instance", None)
    except (dg.DagsterError, AttributeError):
        instance = None
    if instance is not None:
        try:
            dagster_run = instance.get_run_by_id(run_id)
        except (dg.DagsterError, AttributeError, RuntimeError, OSError):
            dagster_run = None
        if dagster_run is not None:
            raw_tag = (getattr(dagster_run, "tags", None) or {}).get(_RUN_CLOCK_TAG)
            if isinstance(raw_tag, str) and raw_tag:
                try:
                    parsed = _normalize_utc(datetime.fromisoformat(raw_tag))
                    _cache_run_clock(run_id, parsed)
                    return parsed
                except ValueError:
                    pass

    run_at = _normalize_utc(_utcnow())
    _cache_run_clock(run_id, run_at)
    if instance is not None:
        try:
            instance.add_run_tags(run_id, {_RUN_CLOCK_TAG: run_at.isoformat()})
        except (dg.DagsterError, AttributeError, RuntimeError, OSError):
            logger.debug(
                "Unable to persist %s tag for run_id=%s",
                _RUN_CLOCK_TAG,
                run_id,
                exc_info=True,
            )
    return run_at


def _load_bronze_result_for_run(
    reports_dir: Path | str,
    run_id: str | None,
) -> GateResult | None:
    if run_id is None:
        return None
    return load_run_stage_result(reports_dir, run_id=run_id, stage="bronze")


def _load_silver_result_for_run(
    reports_dir: Path | str,
    run_id: str | None,
) -> GateResult | None:
    if run_id is None:
        return None
    return load_run_stage_result(reports_dir, run_id=run_id, stage="silver")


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
        try:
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
        except Exception:  # noqa: BLE001 — stdlib logging.Handler.emit delegates failures to handleError
            self.handleError(record)


@contextmanager
def _forward_logs(
    context: AssetExecutionContext,
    logger_name: str,
    level: int = logging.INFO,
) -> Iterator[None]:
    """Attach a temporary handler to ``logger_name`` to forward logs to Dagster UI."""
    source_logger = logging.getLogger(logger_name)
    prev_level = source_logger.level
    handler = _DagsterForwardingHandler(context, level=level)
    if source_logger.getEffectiveLevel() > level:
        source_logger.setLevel(level)
    source_logger.addHandler(handler)
    try:
        yield
    finally:
        source_logger.removeHandler(handler)
        source_logger.setLevel(prev_level)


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
    with client_ctx as active_client, _forward_logs(context, "ingestion"):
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
    run_id = _effective_run_id(context)
    run_at = _resolve_run_at_utc(context)

    gate = run_bronze_validation(
        etl_settings,
        run_at_utc=run_at,
        allow_missing_sources=orch_settings.allow_missing_sources,
    )
    _log_gate(context, gate)

    stage_json, stage_html = save_stage_report(
        etl_settings.gx_reports_dir,
        stage="bronze",
        result=gate,
        run_at_utc=run_at,
        run_id=run_id,
    )

    if not gate.passed:
        report_json, report_html = write_validation_report(
            etl_settings.gx_reports_dir,
            bronze_result=gate,
            silver_result=None,
            quarantine_counts={},
            run_at_utc=run_at,
            write_stage_reports=False,
        )
        raise dg.Failure(
            description="Bronze quality gate failed: " + "; ".join(gate.errors),
            metadata={
                "errors": gate.errors,
                "warnings": gate.warnings,
                "report_json": str(report_json),
                "report_html": str(report_html),
                "stage_report_json": str(stage_json),
                "stage_report_html": str(stage_html),
            },
        )

    return dg.MaterializeResult(
        metadata={
            "passed": True,
            "tables_checked": len(gate.tables),
            "warnings": len(gate.warnings),
            "report_json": str(stage_json),
            "report_html": str(stage_html),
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
    run_id = _effective_run_id(context)
    run_at = _resolve_run_at_utc(context)
    transform = run_silver_transform(etl_settings, run_at_utc=run_at)

    if not transform.success:
        error_msg = transform.error or "Silver dbt transform failed"
        bronze_result = _load_bronze_result_for_run(etl_settings.gx_reports_dir, run_id)
        report_json, report_html = write_validation_report(
            etl_settings.gx_reports_dir,
            bronze_result=bronze_result,
            silver_result=None,
            quarantine_counts=transform.quarantine_row_counts,
            run_at_utc=run_at,
            transform_error=error_msg,
            write_stage_reports=False,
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
    run_id = _effective_run_id(context)
    run_at = _resolve_run_at_utc(context)

    silver_gate = run_silver_validation(
        etl_settings,
        run_at_utc=run_at,
        allow_missing_sources=orch_settings.allow_missing_sources,
    )
    _log_gate(context, silver_gate)
    quarantine_counts = _read_quarantine_counts(etl_settings.quarantine_uri)
    bronze_result = _load_bronze_result_for_run(etl_settings.gx_reports_dir, run_id)

    report_json, report_html = write_validation_report(
        etl_settings.gx_reports_dir,
        bronze_result=bronze_result,
        silver_result=silver_gate,
        quarantine_counts=quarantine_counts,
        run_at_utc=run_at,
        write_stage_reports=False,
    )
    stage_json, stage_html = save_stage_report(
        etl_settings.gx_reports_dir,
        stage="silver",
        result=silver_gate,
        run_at_utc=run_at,
        run_id=run_id,
        quarantine_counts=quarantine_counts,
    )
    overall_passed = silver_gate.passed and (
        bronze_result.passed if bronze_result is not None else True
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
                "stage_report_json": str(stage_json),
                "stage_report_html": str(stage_html),
                "quarantine_counts": quarantine_counts,
            },
        )

    return dg.MaterializeResult(
        metadata={
            "overall_passed": overall_passed,
            "report_json": str(report_json),
            "report_html": str(report_html),
            "stage_report_json": str(stage_json),
            "stage_report_html": str(stage_html),
            "quarantine_counts": quarantine_counts,
        }
    )


@dg.asset(deps=[silver_quality_gate], group_name="ai")
def ai_post_classifications(context: AssetExecutionContext) -> dg.MaterializeResult:
    """Classify Silver text posts with the configured model version (or validate precomputed ones)."""
    settings = AISettings()
    version = settings.ai_model_version
    try:
        with _forward_logs(context, "ai"):
            new = ai_runner.run_classification(settings).new if settings.ai_auto_infer else 0
        check = ai_runner.validate_predictions(settings)
    except ImportError as exc:
        raise dg.Failure(
            description=f"{exc} Install the AI extra (`uv sync --extra ai`) or set AI_AUTO_INFER=false."
        ) from exc
    except (ValueError, FileNotFoundError) as exc:
        raise dg.Failure(
            description=f"AI classification failed: {exc}. Run `uv run ai classify` or provide a valid "
            "predictions.parquet (see ai/README.md)."
        ) from exc

    return dg.MaterializeResult(
        metadata={
            "model_version": version,
            "newly_classified": new,
            "total": check.classified,
            "unclassified": check.unclassified,
            "path": str(check.path),
        }
    )


@dg.multi_asset(
    specs=[
        dg.AssetSpec(name, group_name="gold", deps=[silver_quality_gate, ai_post_classifications])
        for name in GOLD_MODELS
    ],
    retry_policy=_SILVER_RETRY_POLICY,
)
def gold_dbt_models(context: AssetExecutionContext):
    """Run dbt-duckdb seed/run to build the 8 Gold star-schema tables and export their Parquet."""
    etl_settings = EtlSettings()
    run_id = _effective_run_id(context)
    run_at = _resolve_run_at_utc(context)
    transform = run_gold_transform(etl_settings, run_at_utc=run_at)

    if not transform.success:
        error_msg = transform.error or "Gold dbt transform failed"
        report_json, report_html = write_validation_report(
            etl_settings.gx_reports_dir,
            bronze_result=_load_bronze_result_for_run(etl_settings.gx_reports_dir, run_id),
            silver_result=_load_silver_result_for_run(etl_settings.gx_reports_dir, run_id),
            quarantine_counts={},
            run_at_utc=run_at,
            transform_error=error_msg,
            write_stage_reports=False,
        )
        raise dg.Failure(
            description=error_msg,
            metadata={"report_json": str(report_json), "report_html": str(report_html)},
        )

    context.log.info("Gold dbt transform succeeded (%s)", transform.row_counts)
    for name in GOLD_MODELS:
        yield dg.MaterializeResult(
            asset_key=name,
            metadata={
                "row_count": transform.row_counts.get(name, 0),
                "parquet_path": str(transform.parquet_files.get(name, "")),
            },
        )


@dg.asset(deps=[*GOLD_MODELS], group_name="quality")
def gold_quality_gate(context: AssetExecutionContext) -> dg.MaterializeResult:
    """Run the Gold GX gate, write the reports and publish the BI snapshot only on PASS."""
    etl_settings = EtlSettings()
    run_id = _effective_run_id(context)
    run_at = _resolve_run_at_utc(context)

    gold_gate = run_gold_validation(etl_settings, run_at_utc=run_at)
    _log_gate(context, gold_gate)
    bronze_result = _load_bronze_result_for_run(etl_settings.gx_reports_dir, run_id)
    silver_result = _load_silver_result_for_run(etl_settings.gx_reports_dir, run_id)
    quarantine_counts = (
        _read_quarantine_counts(etl_settings.quarantine_uri) if silver_result is not None else {}
    )

    report_json, report_html = write_validation_report(
        etl_settings.gx_reports_dir,
        bronze_result=bronze_result,
        silver_result=silver_result,
        quarantine_counts=quarantine_counts,
        run_at_utc=run_at,
        gold_result=gold_gate,
        write_stage_reports=False,
    )
    stage_json, stage_html = save_stage_report(
        etl_settings.gx_reports_dir,
        stage="gold",
        result=gold_gate,
        run_at_utc=run_at,
        run_id=run_id,
    )
    metadata: dict[str, Any] = {
        "report_json": str(report_json),
        "report_html": str(report_html),
        "stage_report_json": str(stage_json),
        "stage_report_html": str(stage_html),
    }

    if not gold_gate.passed:
        raise dg.Failure(
            description="Gold quality gate failed: " + "; ".join(gold_gate.errors),
            metadata={**metadata, "errors": gold_gate.errors, "warnings": gold_gate.warnings},
        )

    snapshot = publish_bi_snapshot(etl_settings)
    return dg.MaterializeResult(
        metadata={
            **metadata,
            "passed": True,
            "tables_checked": len(gold_gate.tables),
            "warnings": len(gold_gate.warnings),
            "bi_snapshot_path": str(snapshot),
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
        ai_post_classifications,
        gold_dbt_models,
        gold_quality_gate,
    ),
    description=(
        "End-to-end Bronze ingestion -> Bronze GX gate -> Silver dbt -> Silver GX gate -> AI "
        "classification -> Gold dbt -> Gold GX gate (+ BI snapshot)."
    ),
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

ai_and_gold_job = dg.define_asset_job(
    name="ai_and_gold_job",
    selection=dg.AssetSelection.assets(ai_post_classifications, gold_dbt_models, gold_quality_gate),
    description="AI classification -> Gold dbt -> Gold GX gate, for model swaps and AI updates.",
)

gold_only_job = dg.define_asset_job(
    name="gold_only_job",
    selection=dg.AssetSelection.assets(gold_dbt_models, gold_quality_gate),
    description="Gold dbt -> Gold GX gate on existing Silver and predictions (fast Gold SQL iteration).",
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
        ai_post_classifications,
        gold_dbt_models,
        gold_quality_gate,
    ],
    jobs=[full_pipeline_job, silver_only_job, ai_and_gold_job, gold_only_job],
    schedules=[pipeline_schedule],
    sensors=[pipeline_failure_sensor],
    resources={"http_client": dg.ResourceDefinition.none_resource()},
)
