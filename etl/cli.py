"""CLI entrypoint and end-to-end runner for Bronze validation, Silver and Gold dbt transforms, and quality gates."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from etl.config import EtlSettings
from etl.quality import (
    GateResult,
    run_bronze_validation,
    run_gold_validation,
    run_silver_validation,
    write_validation_report,
)
from etl.transform import (
    TransformResult,
    publish_bi_snapshot,
    run_gold_transform,
    run_silver_transform,
)

logger = logging.getLogger(__name__)

_LOG_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"


@dataclass
class PipelineResult:
    """Combined outcome of Bronze validation, dbt Silver transform, Silver validation, and reports."""

    success: bool
    bronze_gate: GateResult
    transform: TransformResult | None
    silver_gate: GateResult | None
    report_json: Path
    report_html: Path


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _configure_logging() -> logging.Logger:
    pkg_logger = logging.getLogger("etl")
    for handler in list(pkg_logger.handlers):
        pkg_logger.removeHandler(handler)
        handler.close()

    pkg_logger.setLevel(logging.INFO)
    pkg_logger.propagate = True
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(logging.Formatter(_LOG_FORMAT))
    pkg_logger.addHandler(stream_handler)
    return pkg_logger


def _log_gate_result(gate: GateResult) -> None:
    status = "PASSED" if gate.passed else "FAILED"
    logger.info(
        "%s quality gate %s (tables=%d, warnings=%d, errors=%d)",
        gate.stage.capitalize(),
        status,
        len(gate.tables),
        len(gate.warnings),
        len(gate.errors),
    )
    for warning in gate.warnings:
        logger.warning("%s", warning)
    for error in gate.errors:
        logger.error("%s", error)


def run_etl_pipeline(
    settings: EtlSettings,
    run_at_utc: datetime | None = None,
    *,
    allow_missing_sources: bool = False,
) -> PipelineResult:
    """Execute Bronze GX gate -> dbt Silver transform -> Silver GX gate -> JSON/HTML report."""
    run_at = run_at_utc if run_at_utc is not None else _utcnow()

    bronze_gate = run_bronze_validation(
        settings,
        run_at_utc=run_at,
        allow_missing_sources=allow_missing_sources,
    )
    _log_gate_result(bronze_gate)
    if not bronze_gate.passed:
        report_json, report_html = write_validation_report(
            settings.gx_reports_dir,
            bronze_result=bronze_gate,
            silver_result=None,
            quarantine_counts={},
            run_at_utc=run_at,
        )
        logger.error("Aborting before Silver transform; report written to %s", report_html)
        return PipelineResult(
            success=False,
            bronze_gate=bronze_gate,
            transform=None,
            silver_gate=None,
            report_json=report_json,
            report_html=report_html,
        )

    transform = run_silver_transform(settings, run_at_utc=run_at)
    if not transform.success:
        logger.error("Silver dbt transform failed: %s", transform.error)
        report_json, report_html = write_validation_report(
            settings.gx_reports_dir,
            bronze_result=bronze_gate,
            silver_result=None,
            quarantine_counts=transform.quarantine_row_counts,
            run_at_utc=run_at,
            transform_error=transform.error or "Silver dbt transform failed",
        )
        return PipelineResult(
            success=False,
            bronze_gate=bronze_gate,
            transform=transform,
            silver_gate=None,
            report_json=report_json,
            report_html=report_html,
        )

    logger.info(
        "Silver dbt transform succeeded (silver=%s, quarantine=%s)",
        transform.silver_row_counts,
        transform.quarantine_row_counts,
    )

    silver_gate = run_silver_validation(
        settings,
        run_at_utc=run_at,
        allow_missing_sources=allow_missing_sources,
    )
    _log_gate_result(silver_gate)
    report_json, report_html = write_validation_report(
        settings.gx_reports_dir,
        bronze_result=bronze_gate,
        silver_result=silver_gate,
        quarantine_counts=transform.quarantine_row_counts,
        run_at_utc=run_at,
    )
    logger.info("Validation reports written to %s and %s", report_json, report_html)
    return PipelineResult(
        success=silver_gate.passed,
        bronze_gate=bronze_gate,
        transform=transform,
        silver_gate=silver_gate,
        report_json=report_json,
        report_html=report_html,
    )


def _run_validate(settings: EtlSettings, stage: str, *, allow_missing_sources: bool) -> int:
    run_at = _utcnow()
    bronze_result = (
        run_bronze_validation(
            settings,
            run_at_utc=run_at,
            allow_missing_sources=allow_missing_sources,
        )
        if stage in ("bronze", "all")
        else None
    )
    silver_result = (
        run_silver_validation(
            settings,
            run_at_utc=run_at,
            allow_missing_sources=allow_missing_sources,
        )
        if stage in ("silver", "all")
        else None
    )
    gold_result = (
        run_gold_validation(settings, run_at_utc=run_at) if stage in ("gold", "all") else None
    )
    results = [gate for gate in (bronze_result, silver_result, gold_result) if gate is not None]
    for gate in results:
        _log_gate_result(gate)

    report_json, report_html = write_validation_report(
        settings.gx_reports_dir,
        bronze_result=bronze_result,
        silver_result=silver_result,
        quarantine_counts={},
        run_at_utc=run_at,
        gold_result=gold_result,
    )
    logger.info("Validation reports written to %s and %s", report_json, report_html)
    return 0 if all(gate.passed for gate in results) else 1


def _run_gold(settings: EtlSettings, *, full_refresh: bool) -> int:
    """Gold dbt transform -> Gold GX gate -> report -> BI snapshot (only when the gate passes)."""
    run_at = _utcnow()
    transform = run_gold_transform(settings, run_at_utc=run_at, full_refresh=full_refresh)
    gate = run_gold_validation(settings, run_at_utc=run_at) if transform.success else None
    if gate is None:
        logger.error("Gold dbt transform failed: %s", transform.error)
    else:
        _log_gate_result(gate)
    report_json, report_html = write_validation_report(
        settings.gx_reports_dir,
        bronze_result=None,
        silver_result=None,
        quarantine_counts={},
        run_at_utc=run_at,
        transform_error=None
        if transform.success
        else transform.error or "Gold dbt transform failed",
        gold_result=gate,
    )
    logger.info("Validation reports written to %s and %s", report_json, report_html)
    if gate is None or not gate.passed:
        return 1
    logger.info("BI snapshot published to %s", publish_bi_snapshot(settings))
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="etl",
        description="Validate Bronze Parquet, run dbt-duckdb Silver and Gold transforms, and validate their outputs.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_cmd = subparsers.add_parser(
        "run",
        help="Run Bronze GX gate -> Silver dbt transform -> Silver GX gate -> report",
    )
    run_cmd.add_argument(
        "--allow-missing-sources",
        action="store_true",
        help="Treat missing Bronze sources (and empty Silver tables from missing sources) as warnings instead of failures.",
    )

    subparsers.add_parser(
        "transform",
        help="Run dbt seed and dbt run to materialize Silver and Quarantine Parquets",
    )

    gold_cmd = subparsers.add_parser(
        "gold",
        help="Run Gold dbt transform -> Gold GX gate -> report -> BI snapshot (on PASS)",
    )
    gold_cmd.add_argument(
        "--full-refresh",
        action="store_true",
        help="Rebuild the incremental fact from scratch (after changed thresholds or older Silver corrections).",
    )

    validate_cmd = subparsers.add_parser(
        "validate",
        help="Run Great Expectations quality gates and write JSON/HTML reports",
    )
    validate_cmd.add_argument(
        "--stage",
        required=True,
        choices=["bronze", "silver", "gold", "all"],
        help="Validation stage to execute",
    )
    validate_cmd.add_argument(
        "--allow-missing-sources",
        action="store_true",
        help="Treat missing Bronze sources (and empty Silver tables from missing sources) as warnings instead of failures.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    args = _build_parser().parse_args(argv)
    _configure_logging()
    settings = EtlSettings()

    if args.command == "run":
        result = run_etl_pipeline(
            settings,
            allow_missing_sources=args.allow_missing_sources,
        )
        return 0 if result.success else 1

    if args.command == "transform":
        res = run_silver_transform(settings, run_at_utc=_utcnow())
        if not res.success:
            logger.error("Silver dbt transform failed: %s", res.error)
            return 1
        logger.info(
            "Silver dbt transform succeeded (silver=%s, quarantine=%s)",
            res.silver_row_counts,
            res.quarantine_row_counts,
        )
        return 0

    if args.command == "gold":
        return _run_gold(settings, full_refresh=args.full_refresh)

    return _run_validate(
        settings,
        args.stage,
        allow_missing_sources=args.allow_missing_sources,
    )


if __name__ == "__main__":
    raise SystemExit(main())
