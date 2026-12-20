"""Python runner for the dbt-duckdb Silver, Quarantine and Gold transformations."""

from __future__ import annotations

import json
import logging
import os
import shutil
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.cli.main import dbtRunner, dbtRunnerResult

from etl.config import EtlSettings

logger = logging.getLogger(__name__)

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

GOLD_MODELS: tuple[str, ...] = (
    "dim_time",
    "dim_asset",
    "dim_post",
    "dim_bitcoin_network",
    "fact_market_candles",
    "agg_daily_market_summary",
    "agg_narrative_market_impact",
    "agg_post_event_study",
)

SILVER_DBT_SEEDS: tuple[str, ...] = ("asset_metadata",)

GOLD_DBT_SEEDS: tuple[str, ...] = ("asset_metadata", "nyse_holidays")

GOLD_DBT_SELECTORS: tuple[str, ...] = ("path:models/gold",)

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


@dataclass
class GoldTransformResult:
    """Outcome of a Gold dbt run: table row counts and exported Parquet files."""

    success: bool
    row_counts: dict[str, int]
    parquet_files: dict[str, Path]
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


def _dbt_common_args(vars_dict: dict, *extra: str) -> list[str]:
    return [
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        "--log-path",
        str(DBT_PROJECT_DIR / "logs"),
        "--vars",
        json.dumps(vars_dict),
        *extra,
    ]


@contextmanager
def _dbt_database(env_var: str, db_posix: str) -> Iterator[None]:
    """Point the dbt profile at one DuckDB file and always release its connections."""
    prev = os.environ.get(env_var)
    os.environ[env_var] = db_posix
    try:
        yield
    finally:
        DuckDBConnectionManager.close_all_connections()
        if prev is None:
            os.environ.pop(env_var, None)
        else:
            os.environ[env_var] = prev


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
    common_args = _dbt_common_args(
        settings.dbt_vars(
            run_at_utc,
            has_binance=bool(discovered["binance"]),
            has_truth_social=bool(discovered["truth_social"]),
            has_mempool=bool(discovered["mempool"]),
        )
    )

    runner = dbtRunner()
    with _dbt_database("PDF_DUCKDB_PATH", settings.duckdb_posix()):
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


def run_gold_transform(
    settings: EtlSettings,
    run_at_utc: datetime | None = None,
    *,
    full_refresh: bool = False,
) -> GoldTransformResult:
    """Build the Gold star schema in gold.duckdb from Silver and AI predictions, then export Parquet.

    ``full_refresh`` rebuilds the incremental fact from scratch (needed after changed thresholds or
    Silver corrections older than the ``gold_lookback_hours`` window).
    """
    if settings.silver_candle_interval != "30m":
        raise ValueError(
            f"Gold requires silver_candle_interval='30m', got {settings.silver_candle_interval!r}"
        )

    gold_db = Path(settings.gold_duckdb_path)
    parquet_dir = Path(settings.gold_parquet_uri)
    gold_db.parent.mkdir(parents=True, exist_ok=True)
    parquet_dir.mkdir(parents=True, exist_ok=True)

    has_predictions = Path(settings.predictions_posix()).exists()
    if not has_predictions:
        logger.warning(
            "No predictions file at %s: text posts stay 'Pending AI' in dim_post",
            settings.predictions_posix(),
        )

    common_args = _dbt_common_args(
        settings.dbt_vars(run_at_utc, has_predictions=has_predictions), "--target", "gold"
    )
    runner = dbtRunner()
    with _dbt_database("PDF_GOLD_DUCKDB_PATH", settings.gold_duckdb_posix()):
        for cmd, select, args in (
            ("seed", GOLD_DBT_SEEDS, common_args),
            (
                "run",
                GOLD_DBT_SELECTORS,
                [*common_args, *(["--full-refresh"] if full_refresh else [])],
            ),
        ):
            res = _invoke_dbt(runner, cmd, args, select=select)
            if not res.success:
                return GoldTransformResult(False, {}, {}, _extract_dbt_error(cmd, res))

    row_counts: dict[str, int] = {}
    parquet_files: dict[str, Path] = {}
    con = duckdb.connect(str(gold_db))
    try:
        # seeds only feed the models: gold.duckdb keeps just the 8 tables
        for seed in GOLD_DBT_SEEDS:
            con.execute(f'DROP TABLE IF EXISTS "{seed}"')
        for model in GOLD_MODELS:
            row_counts[model] = con.execute(f'SELECT count(*) FROM "{model}"').fetchone()[0]
            final = parquet_dir / f"{model}.parquet"
            tmp = final.with_suffix(".parquet.tmp")
            con.execute(
                f"COPY (SELECT * FROM \"{model}\") TO '{tmp.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            os.replace(tmp, final)
            parquet_files[model] = final
    finally:
        con.close()

    return GoldTransformResult(True, row_counts, parquet_files)


def publish_bi_snapshot(settings: EtlSettings) -> Path:
    """Atomically copy the validated gold.duckdb to the lock-free BI snapshot (e.g. for Metabase)."""
    snapshot = Path(settings.gold_bi_duckdb_path)
    tmp = snapshot.with_name(snapshot.name + ".tmp")
    snapshot.parent.mkdir(parents=True, exist_ok=True)
    try:
        shutil.copyfile(settings.gold_duckdb_path, tmp)
        os.replace(tmp, snapshot)
    finally:
        tmp.unlink(missing_ok=True)
    return snapshot
