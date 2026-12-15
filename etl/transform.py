"""Python runner for the dbt-duckdb Silver and Quarantine transformations."""

from __future__ import annotations

import json
import os
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.cli.main import dbtRunner, dbtRunnerResult

from etl.config import EtlSettings

DBT_PROJECT_DIR = Path(__file__).resolve().parent / "dbt"

SILVER_MODELS: tuple[str, ...] = (
    "silver_binance_candles",
    "silver_truth_social_posts",
    "silver_mempool_blocks",
    "silver_mempool_buckets",
)

QUARANTINE_MODELS: tuple[str, ...] = (
    "quarantine_binance_candles",
    "quarantine_truth_social_posts",
    "quarantine_mempool_blocks",
)

SILVER_DBT_SEEDS: tuple[str, ...] = ("asset_metadata",)

SILVER_DBT_SELECTORS: tuple[str, ...] = (
    "path:models/staging",
    "path:models/silver",
    "path:models/quarantine",
)


@dataclass
class TransformResult:
    """Outcome summary and Parquet artifact paths from a Silver dbt run."""

    success: bool
    silver_files: dict[str, Path]
    quarantine_files: dict[str, Path]
    silver_row_counts: dict[str, int]
    quarantine_row_counts: dict[str, int]
    error: str | None = None


def discover_bronze_sources(settings: EtlSettings) -> dict[str, list[Path]]:
    """Glob PR #1 Bronze Parquet partitions per operational source."""
    bronze_root = Path(settings.bronze_uri)
    return {
        "binance": sorted(
            bronze_root.glob(
                f"binance/interval={settings.binance_interval}/symbol=*/date=*/klines_*.parquet"
            )
        ),
        "truth_social": sorted(bronze_root.glob("truth_social/date=*/posts_*.parquet")),
        "mempool": sorted(bronze_root.glob("mempool_space/date=*/blocks_*.parquet")),
    }


def _extract_dbt_error(command: str, res: dbtRunnerResult) -> str:
    if res.exception is not None:
        return f"dbt {command} failed: {res.exception}"
    node_results = getattr(res.result, "results", None) or []
    failures = [
        f"{getattr(node, 'node', None) and node.node.name or 'node'}: {node.message}"
        for node in node_results
        if str(getattr(node, "status", "")).lower() in {"error", "fail"}
    ]
    if failures:
        return f"dbt {command} failed: " + "; ".join(failures)
    return f"dbt {command} failed"


def _collect_row_counts(
    base_dir: Path, models: tuple[str, ...]
) -> tuple[dict[str, Path], dict[str, int]]:
    files: dict[str, Path] = {}
    counts: dict[str, int] = {}
    for model in models:
        path = base_dir / f"{model}.parquet"
        files[model] = path
        if path.exists():
            counts[model] = pq.read_metadata(path).num_rows
    return files, counts


def _invoke_dbt(
    runner: dbtRunner,
    command: str,
    common_args: list[str],
    select: Sequence[str] = (),
) -> dbtRunnerResult:
    """Invoke a dbt CLI command with optional --select targets."""
    args = [command, *common_args]
    if select:
        args.extend(["--select", *select])
    return runner.invoke(args)


def run_silver_transform(
    settings: EtlSettings,
    run_at_utc: datetime | None = None,
) -> TransformResult:
    """Execute dbt seed and dbt run against the Bronze Parquet lake."""
    silver_dir = Path(settings.silver_uri)
    quarantine_dir = Path(settings.quarantine_uri)
    duckdb_file = Path(settings.duckdb_path)

    silver_dir.mkdir(parents=True, exist_ok=True)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    duckdb_file.parent.mkdir(parents=True, exist_ok=True)

    discovered = discover_bronze_sources(settings)
    vars_json = json.dumps(
        settings.dbt_vars(
            run_at_utc,
            has_binance=bool(discovered["binance"]),
            has_truth_social=bool(discovered["truth_social"]),
            has_mempool=bool(discovered["mempool"]),
        )
    )

    common_args = [
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        "--log-path",
        str(DBT_PROJECT_DIR / "logs"),
        "--vars",
        vars_json,
    ]

    runner = dbtRunner()
    prev_duckdb_env = os.environ.get("PDF_DUCKDB_PATH")
    os.environ["PDF_DUCKDB_PATH"] = settings.duckdb_posix()
    try:
        for cmd, select in (
            ("seed", SILVER_DBT_SEEDS),
            ("run", SILVER_DBT_SELECTORS),
        ):
            res = _invoke_dbt(runner, cmd, common_args, select=select)
            if not res.success:
                silver_files, silver_counts = _collect_row_counts(silver_dir, SILVER_MODELS)
                quarantine_files, quarantine_counts = _collect_row_counts(
                    quarantine_dir, QUARANTINE_MODELS
                )
                return TransformResult(
                    success=False,
                    silver_files=silver_files,
                    quarantine_files=quarantine_files,
                    silver_row_counts=silver_counts,
                    quarantine_row_counts=quarantine_counts,
                    error=_extract_dbt_error(cmd, res),
                )
    finally:
        DuckDBConnectionManager.close_all_connections()
        if prev_duckdb_env is None:
            os.environ.pop("PDF_DUCKDB_PATH", None)
        else:
            os.environ["PDF_DUCKDB_PATH"] = prev_duckdb_env

    silver_files, silver_counts = _collect_row_counts(silver_dir, SILVER_MODELS)
    quarantine_files, quarantine_counts = _collect_row_counts(quarantine_dir, QUARANTINE_MODELS)

    return TransformResult(
        success=True,
        silver_files=silver_files,
        quarantine_files=quarantine_files,
        silver_row_counts=silver_counts,
        quarantine_row_counts=quarantine_counts,
        error=None,
    )
