"""Great Expectations Bronze and Silver quality gates."""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import great_expectations as gx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from great_expectations.expectations.conditions import Column

from etl.config import EtlSettings
from etl.transform import DBT_PROJECT_DIR, discover_bronze_sources

Severity = Literal["critical", "warning"]

ASSET_METADATA_SEED_PATH: Path = DBT_PROJECT_DIR / "seeds" / "asset_metadata.csv"
POST_TYPES: tuple[str, ...] = ("Original", "ReTruth")
CONTENT_FORMATS: tuple[str, ...] = ("Text_Only", "Media_And_Text", "Media_Only", "URL_Only")
FEE_REGIMES: tuple[str, ...] = ("Unknown", "Cheap", "Normal", "Elevated", "Spike")
UTILIZATION_BANDS: tuple[str, ...] = ("Unknown", "Under_P25", "Normal_IQR", "Near_Full_Cap")
CONGESTION_LEVELS: tuple[str, ...] = ("Unknown", "Low", "Moderate", "High", "Critical")
SPREAD_BANDS: tuple[str, ...] = ("Unknown", "Flat_Queue", "Priority_Premium", "Panic_Outbidding")


def _load_asset_metadata_sets(
    seed_path: Path = ASSET_METADATA_SEED_PATH,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Load allowed (asset_symbols, trading_pairs) from the dbt asset_metadata seed CSV."""
    with seed_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        fieldnames = set(reader.fieldnames or ())
        for required_col in ("asset_symbol", "trading_pair"):
            if required_col not in fieldnames:
                raise ValueError(
                    f"Missing required column '{required_col}' in asset metadata seed: {seed_path}"
                )

        symbols: list[str] = []
        pairs: list[str] = []
        for idx, row in enumerate(reader, start=2):
            sym = (row.get("asset_symbol") or "").strip()
            pair = (row.get("trading_pair") or "").strip()
            if not sym:
                raise ValueError(
                    f"Empty 'asset_symbol' on row {idx} in asset metadata seed: {seed_path}"
                )
            if not pair:
                raise ValueError(
                    f"Empty 'trading_pair' on row {idx} in asset metadata seed: {seed_path}"
                )
            if sym in symbols:
                raise ValueError(
                    f"Duplicate 'asset_symbol' {sym!r} on row {idx} in asset metadata seed: {seed_path}"
                )
            if pair in pairs:
                raise ValueError(
                    f"Duplicate 'trading_pair' {pair!r} on row {idx} in asset metadata seed: {seed_path}"
                )
            symbols.append(sym)
            pairs.append(pair)

    if not symbols:
        raise ValueError(f"Asset metadata seed has no rows: {seed_path}")
    return tuple(symbols), tuple(pairs)

BRONZE_REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "binance": (
        "symbol",
        "interval",
        "open_time_ms",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "close_time_ms",
        "quote_asset_volume",
        "number_of_trades",
        "taker_buy_base_asset_volume",
        "taker_buy_quote_asset_volume",
        "ingested_at",
    ),
    "truth_social": (
        "id",
        "created_at",
        "content",
        "url",
        "media",
        "replies_count",
        "reblogs_count",
        "favourites_count",
        "ingested_at",
    ),
    "mempool": (
        "id",
        "height",
        "timestamp",
        "tx_count",
        "size",
        "weight",
        "extras_json",
        "ingested_at",
    ),
}


@dataclass
class ExpectationCheck:
    """Single GX or structural check outcome."""

    expectation_type: str
    column: str | None
    success: bool
    severity: Severity
    details: str


@dataclass
class TableGateResult:
    """Validation outcome for a single Bronze source or Silver table."""

    table_name: str
    row_count: int
    passed: bool
    checks: list[ExpectationCheck] = field(default_factory=list)


@dataclass
class GateResult:
    """Aggregated validation outcome for a Bronze, Silver, or Gold gate run."""

    stage: Literal["bronze", "silver", "gold"]
    passed: bool
    tables: list[TableGateResult] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def _format_gx_details(result: Any) -> str:
    cfg = result.expectation_config
    label = (cfg.meta or {}).get("label")
    prefix = f"{label}: " if label else ""
    if result.success:
        count = (result.result or {}).get("element_count")
        return f"{prefix}passed" + (f" ({count} rows)" if count is not None else "")

    res = result.result or {}
    unexpected_count = res.get("unexpected_count")
    unexpected_pct = res.get("unexpected_percent")
    sample = res.get("partial_unexpected_list")
    parts = [f"{prefix}failed"]
    if unexpected_count is not None:
        parts.append(f"unexpected={unexpected_count}")
    if unexpected_pct is not None:
        parts.append(f"({unexpected_pct:.2f}%)")
    if sample:
        parts.append(f"sample={sample[:3]!r}")
    return " ".join(parts)


def _run_gx_suite(
    context: Any,
    datasource: Any,
    asset_name: str,
    df: pd.DataFrame,
    expectations: list[Any],
) -> list[ExpectationCheck]:
    if not expectations:
        return []
    asset = datasource.add_dataframe_asset(name=asset_name)
    batch_def = asset.add_batch_definition_whole_dataframe(name="whole")
    suite = gx.ExpectationSuite(name=f"{asset_name}_suite")
    for exp in expectations:
        suite.add_expectation(exp)
    context.suites.add(suite)
    validation_def = gx.ValidationDefinition(
        name=f"{asset_name}_validation",
        data=batch_def,
        suite=suite,
    )
    validation_result = validation_def.run(batch_parameters={"dataframe": df})
    checks: list[ExpectationCheck] = []
    for res in validation_result.results:
        cfg = res.expectation_config
        severity: Severity = (cfg.meta or {}).get("severity", "critical")
        column = cfg.kwargs.get("column")
        if column is None and "column_list" in cfg.kwargs:
            column = ", ".join(cfg.kwargs["column_list"])
        elif column is None and "column_A" in cfg.kwargs and "column_B" in cfg.kwargs:
            column = f"{cfg.kwargs['column_A']}, {cfg.kwargs['column_B']}"
        checks.append(
            ExpectationCheck(
                expectation_type=cfg.type,
                column=column,
                success=bool(res.success),
                severity=severity,
                details=_format_gx_details(res),
            )
        )
    return checks


def _binance_ohlc_valid_mask(df: pd.DataFrame) -> pd.Series:
    if df.empty:
        return pd.Series([], dtype=bool, index=df.index)
    open_s = pd.to_numeric(df["open"], errors="coerce")
    high_s = pd.to_numeric(df["high"], errors="coerce")
    low_s = pd.to_numeric(df["low"], errors="coerce")
    close_s = pd.to_numeric(df["close"], errors="coerce")
    vol_s = pd.to_numeric(df["volume"], errors="coerce")
    inf = float("inf")
    return (
        (open_s > 0)
        & (open_s < inf)
        & (high_s > 0)
        & (high_s < inf)
        & (low_s > 0)
        & (low_s < inf)
        & (close_s > 0)
        & (close_s < inf)
        & (vol_s >= 0)
        & (vol_s < inf)
        & (high_s >= low_s)
        & (high_s >= open_s)
        & (high_s >= close_s)
        & (low_s <= open_s)
        & (low_s <= close_s)
    )


def _has_media_items(media: Any) -> bool:
    if media is None or isinstance(media, (str, bytes)):
        return False
    if hasattr(media, "__len__"):
        return len(media) > 0
    return False


def _truth_content_or_media_mask(df: pd.DataFrame) -> pd.Series:
    if df.empty:
        return pd.Series([], dtype=bool, index=df.index)
    has_text = df["content"].fillna("").astype(str).str.strip().ne("")
    has_media = df["media"].map(_has_media_items)
    return has_text | has_media


def _read_bronze_files(
    source: str,
    files: list[Path],
    required_columns: tuple[str, ...],
) -> tuple[pd.DataFrame | None, list[ExpectationCheck]]:
    checks: list[ExpectationCheck] = []
    frames: list[pd.DataFrame] = []
    missing_cols_seen: set[str] = set()

    for path in files:
        try:
            table = pq.read_table(path)
        except (OSError, pa.ArrowInvalid, ValueError) as exc:
            checks.append(
                ExpectationCheck(
                    expectation_type="readable_parquet",
                    column=None,
                    success=False,
                    severity="critical",
                    details=f"Failed to read Bronze {source} Parquet {path.name}: {exc}",
                )
            )
            continue

        col_set = set(table.column_names)
        for col in required_columns:
            if col not in col_set and col not in missing_cols_seen:
                missing_cols_seen.add(col)
                checks.append(
                    ExpectationCheck(
                        expectation_type="expect_column_to_exist",
                        column=col,
                        success=False,
                        severity="critical",
                        details=f"Missing required column '{col}' in {path.name}",
                    )
                )
        frames.append(table.to_pandas())

    if any(not c.success for c in checks):
        return None, checks

    checks.append(
        ExpectationCheck(
            expectation_type="readable_parquet",
            column=None,
            success=True,
            severity="critical",
            details=f"Read {len(files)} Parquet file(s) for Bronze source '{source}'",
        )
    )
    combined = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    return combined, checks


def _build_bronze_expectations(source: str, df: pd.DataFrame) -> tuple[pd.DataFrame, list[Any]]:
    critical_meta = {"severity": "critical"}
    warning_meta = {"severity": "warning"}
    exps: list[Any] = [
        gx.expectations.ExpectColumnToExist(column=col, meta=critical_meta)
        for col in BRONZE_REQUIRED_COLUMNS[source]
    ]

    if source == "binance":
        for col in ("symbol", "open_time_ms", "close_time_ms", "ingested_at"):
            exps.append(
                gx.expectations.ExpectColumnValuesToNotBeNull(column=col, meta=critical_meta)
            )
        val_df = df.copy()
        val_df["_ohlc_valid"] = _binance_ohlc_valid_mask(val_df)
        _, trading_pairs = _load_asset_metadata_sets()
        exps.extend(
            [
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column="symbol",
                    value_set=list(trading_pairs),
                    meta={**warning_meta, "label": "Binance known trading_pair"},
                ),
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column="_ohlc_valid",
                    value_set=[True],
                    meta={**warning_meta, "label": "Binance OHLC & numeric validity"},
                ),
            ]
        )
        return val_df, exps

    if source == "truth_social":
        for col in ("id", "created_at", "ingested_at"):
            exps.append(
                gx.expectations.ExpectColumnValuesToNotBeNull(column=col, meta=critical_meta)
            )
        val_df = df.copy()
        val_df["_has_content_or_media"] = _truth_content_or_media_mask(val_df)
        exps.append(
            gx.expectations.ExpectColumnValuesToBeInSet(
                column="_has_content_or_media",
                value_set=[True],
                meta={**warning_meta, "label": "Truth Social non-empty post"},
            )
        )
        return val_df, exps

    # mempool
    for col in ("id", "height", "timestamp", "tx_count", "ingested_at"):
        exps.append(gx.expectations.ExpectColumnValuesToNotBeNull(column=col, meta=critical_meta))
    exps.extend(
        [
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="weight",
                min_value=1,
                max_value=4_000_000,
                meta={**warning_meta, "label": "Mempool block weight <= 4,000,000 WU"},
            ),
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="tx_count",
                min_value=1,
                meta={**warning_meta, "label": "Mempool tx_count >= 1"},
            ),
            gx.expectations.ExpectColumnValuesToBeJsonParseable(
                column="extras_json",
                meta={**warning_meta, "label": "Mempool extras_json valid JSON"},
            ),
        ]
    )
    return df, exps


def _collect_messages(
    table_name: str,
    checks: list[ExpectationCheck],
    warnings: list[str],
    errors: list[str],
) -> bool:
    table_passed = True
    for check in checks:
        if check.success:
            continue
        msg = (
            f"[{table_name}] {check.expectation_type} ({check.column or 'table'}): {check.details}"
        )
        if check.severity == "critical":
            table_passed = False
            errors.append(msg)
        else:
            warnings.append(msg)
    return table_passed


def run_bronze_validation(
    settings: EtlSettings,
    run_at_utc: datetime | None = None,
    *,
    allow_missing_sources: bool = False,
) -> GateResult:
    """Validate Bronze Parquet partitions before running Silver dbt transforms."""
    _ = settings.upper_cutoff_utc(run_at_utc)
    discovered = discover_bronze_sources(settings)
    context = gx.get_context(mode="ephemeral")
    datasource = context.data_sources.add_pandas(name="bronze_pandas")

    table_names = {
        "binance": "bronze_binance_klines",
        "truth_social": "bronze_truth_social_posts",
        "mempool": "bronze_mempool_blocks",
    }

    tables: list[TableGateResult] = []
    warnings: list[str] = []
    errors: list[str] = []

    for source, files in discovered.items():
        table_name = table_names[source]
        if not files:
            severity: Severity = "warning" if allow_missing_sources else "critical"
            msg = f"Bronze source '{source}' has no Parquet files under {settings.bronze_uri}" + (
                " (skipped via allow_missing_sources)" if allow_missing_sources else ""
            )
            check = ExpectationCheck(
                expectation_type="source_presence",
                column=None,
                success=False,
                severity=severity,
                details=msg,
            )
            passed = _collect_messages(table_name, [check], warnings, errors)
            tables.append(
                TableGateResult(table_name=table_name, row_count=0, passed=passed, checks=[check])
            )
            continue

        df, pre_checks = _read_bronze_files(source, files, BRONZE_REQUIRED_COLUMNS[source])
        checks = list(pre_checks)
        row_count = len(df) if df is not None else 0
        if df is not None:
            val_df, expectations = _build_bronze_expectations(source, df)
            checks.extend(_run_gx_suite(context, datasource, table_name, val_df, expectations))

        passed = _collect_messages(table_name, checks, warnings, errors)
        tables.append(
            TableGateResult(
                table_name=table_name, row_count=row_count, passed=passed, checks=checks
            )
        )

    return GateResult(
        stage="bronze",
        passed=all(t.passed for t in tables),
        tables=tables,
        warnings=warnings,
        errors=errors,
    )


def _silver_specs() -> dict[str, tuple[tuple[str, ...], list[Any]]]:
    crit = {"severity": "critical"}
    asset_symbols, _ = _load_asset_metadata_sets()
    return {
        "silver_binance_candles": (
            (
                "asset_symbol",
                "slot_start_utc",
                "open_price",
                "high_price",
                "low_price",
                "close_price",
                "volume",
                "quote_asset_volume",
                "number_of_trades",
                "taker_buy_base_asset_volume",
                "taker_buy_quote_asset_volume",
                "candle_count",
                "expected_candle_count",
                "is_complete_bucket",
            ),
            [
                gx.expectations.ExpectCompoundColumnsToBeUnique(
                    column_list=["asset_symbol", "slot_start_utc"], meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column="asset_symbol", value_set=list(asset_symbols), meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="open_price", min_value=0, strict_min=True, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="high_price", min_value=0, strict_min=True, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="low_price", min_value=0, strict_min=True, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="close_price", min_value=0, strict_min=True, meta=crit
                ),
                gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                    column_A="high_price", column_B="low_price", or_equal=True, meta=crit
                ),
                gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                    column_A="high_price", column_B="open_price", or_equal=True, meta=crit
                ),
                gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                    column_A="high_price", column_B="close_price", or_equal=True, meta=crit
                ),
                gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                    column_A="open_price", column_B="low_price", or_equal=True, meta=crit
                ),
                gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                    column_A="close_price", column_B="low_price", or_equal=True, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="volume", min_value=0, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="quote_asset_volume", min_value=0, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="number_of_trades", min_value=0, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="taker_buy_base_asset_volume", min_value=0, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="taker_buy_quote_asset_volume", min_value=0, meta=crit
                ),
                gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                    column_A="volume",
                    column_B="taker_buy_base_asset_volume",
                    or_equal=True,
                    meta=crit,
                ),
                gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                    column_A="quote_asset_volume",
                    column_B="taker_buy_quote_asset_volume",
                    or_equal=True,
                    meta=crit,
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="candle_count", min_value=1, meta=crit
                ),
                gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
                    column_A="expected_candle_count",
                    column_B="candle_count",
                    or_equal=True,
                    meta=crit,
                ),
            ],
        ),
        "silver_truth_social_posts": (
            (
                "truth_post_id",
                "published_at_utc",
                "slot_start_utc",
                "content_clean",
                "post_type",
                "has_media",
                "linked_domain",
                "content_format",
                "is_first_in_slot",
            ),
            [
                gx.expectations.ExpectColumnValuesToBeUnique(column="truth_post_id", meta=crit),
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column="post_type", value_set=list(POST_TYPES), meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column="content_format", value_set=list(CONTENT_FORMATS), meta=crit
                ),
                gx.expectations.ExpectColumnValuesToNotMatchRegex(
                    column="content_clean",
                    regex=r"^\s*$",
                    row_condition=(Column("has_media") == False),
                    meta={**crit, "label": "No empty posts without media"},
                ),
            ],
        ),
        "silver_mempool_blocks": (
            (
                "block_id",
                "height",
                "block_timestamp_utc",
                "slot_start_utc",
                "tx_count",
                "is_empty_block",
                "size_bytes",
                "weight_wu",
                "block_utilization_pct",
            ),
            [
                gx.expectations.ExpectColumnValuesToBeUnique(column="height", meta=crit),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="tx_count", min_value=1, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="size_bytes", min_value=1, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="weight_wu", min_value=1, max_value=4_000_000, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="median_fee_sat_vb", min_value=0, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="total_fees_sat", min_value=0, meta=crit
                ),
            ],
        ),
        "silver_mempool_buckets": (
            (
                "slot_start_utc",
                "block_count",
                "empty_block_count",
                "tx_count_sum",
                "avg_weight_wu",
                "max_weight_wu",
                "avg_block_utilization_pct",
                "fee_regime",
                "block_utilization_band",
                "congestion_level",
                "fee_urgency_spread_band",
                "is_settlement_bottleneck",
            ),
            [
                gx.expectations.ExpectColumnValuesToBeUnique(column="slot_start_utc", meta=crit),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="block_count", min_value=1, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="empty_block_count", min_value=0, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="tx_count_sum", min_value=1, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column="max_weight_wu", min_value=1, max_value=4_000_000, meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column="fee_regime", value_set=list(FEE_REGIMES), meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column="block_utilization_band", value_set=list(UTILIZATION_BANDS), meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column="congestion_level", value_set=list(CONGESTION_LEVELS), meta=crit
                ),
                gx.expectations.ExpectColumnValuesToBeInSet(
                    column="fee_urgency_spread_band", value_set=list(SPREAD_BANDS), meta=crit
                ),
            ],
        ),
    }


def run_silver_validation(
    settings: EtlSettings,
    run_at_utc: datetime | None = None,
    *,
    allow_missing_sources: bool = False,
) -> GateResult:
    """Validate Silver Parquet outputs after dbt transformation."""
    _ = settings.upper_cutoff_utc(run_at_utc)
    silver_dir = Path(settings.silver_uri)
    context = gx.get_context(mode="ephemeral")
    datasource = context.data_sources.add_pandas(name="silver_pandas")

    tables: list[TableGateResult] = []
    warnings: list[str] = []
    errors: list[str] = []
    crit = {"severity": "critical"}

    for table_name, (required_cols, domain_exps) in _silver_specs().items():
        parquet_path = silver_dir / f"{table_name}.parquet"
        if not parquet_path.exists():
            check = ExpectationCheck(
                expectation_type="file_exists",
                column=None,
                success=False,
                severity="critical",
                details=f"Missing Silver Parquet output: {parquet_path}",
            )
            _collect_messages(table_name, [check], warnings, errors)
            tables.append(
                TableGateResult(table_name=table_name, row_count=0, passed=False, checks=[check])
            )
            continue

        try:
            df = pq.read_table(parquet_path).to_pandas()
        except (OSError, pa.ArrowInvalid, ValueError) as exc:
            check = ExpectationCheck(
                expectation_type="readable_parquet",
                column=None,
                success=False,
                severity="critical",
                details=f"Failed to read Silver Parquet {parquet_path.name}: {exc}",
            )
            _collect_messages(table_name, [check], warnings, errors)
            tables.append(
                TableGateResult(table_name=table_name, row_count=0, passed=False, checks=[check])
            )
            continue

        row_count = len(df)
        exps: list[Any] = [
            gx.expectations.ExpectColumnToExist(column=col, meta=crit) for col in required_cols
        ]
        if row_count == 0 and allow_missing_sources:
            warnings.append(
                f"[{table_name}] 0 rows in Silver Parquet (allowed via allow_missing_sources=True)"
            )
        else:
            exps.append(gx.expectations.ExpectTableRowCountToBeBetween(min_value=1, meta=crit))

        # Only run column value checks for columns that exist so missing columns don't crash GX.
        existing = set(df.columns)
        for col in required_cols:
            if col in existing:
                exps.append(gx.expectations.ExpectColumnValuesToNotBeNull(column=col, meta=crit))
        if all(col in existing for col in required_cols):
            exps.extend(domain_exps)

        checks = _run_gx_suite(context, datasource, table_name, df, exps)
        passed = _collect_messages(table_name, checks, warnings, errors)
        tables.append(
            TableGateResult(
                table_name=table_name, row_count=row_count, passed=passed, checks=checks
            )
        )

    return GateResult(
        stage="silver",
        passed=all(t.passed for t in tables),
        tables=tables,
        warnings=warnings,
        errors=errors,
    )
