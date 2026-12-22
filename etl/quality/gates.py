"""Great Expectations Bronze, Silver and Gold quality gates."""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import great_expectations as gx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from great_expectations.expectations.conditions import Column

from etl.config import EtlSettings
from etl.transform import DBT_PROJECT_DIR, GOLD_MODELS, discover_bronze_sources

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


# Gold labels mirror the dbt models; confidence_tier labels use the default dbt thresholds
# (gold_uncertain_below=0.70, gold_high_confidence_from=0.85), so changing those vars needs a change here.
GOLD_POST_TYPES: tuple[str, ...] = (*POST_TYPES, "No Post")
GOLD_CONTENT_FORMATS: tuple[str, ...] = (
    "Text Only",
    "Media & Text",
    "Media Only",
    "URL Only",
    "No Post",
)
GOLD_TOPICS: tuple[str, ...] = (
    "Crypto",
    "Tariffs & Trade",
    "Fed & Economy",
    "General Politics",
    "Uncertain",
    "Media Only",
    "URL Only",
    "Pending AI",
    "No Post",
)
GOLD_SENTIMENTS: tuple[str, ...] = (
    "Positive",
    "Neutral",
    "Negative",
    "Uncertain",
    "Pending AI",
    "Not Applicable",
)
GOLD_CONFIDENCE_TIERS: tuple[str, ...] = (
    "High (85%+)",
    "Moderate (70\u201385%)",
    "Low (<70%)",
    "Pending AI",
    "Not Applicable",
)
GOLD_US_SESSIONS: tuple[str, ...] = (
    "Pre-Market",
    "Regular Session",
    "After-Hours",
    "Overnight (Closed)",
    "Weekend / Holiday",
)
GOLD_FX_SESSIONS: tuple[str, ...] = ("Asia", "London", "London\u2013New York Overlap", "New York")
GOLD_NETWORK_ENUMS: dict[str, tuple[str, ...]] = {
    "network_congestion": ("Low", "Moderate", "High", "Critical", "Unknown", "No Block"),
    "fee_regime": ("Cheap", "Normal", "Elevated", "Spike", "Unknown", "No Block"),
    "fee_pressure_level": (
        "Flat Queue",
        "Priority Premium",
        "Panic Outbidding",
        "Unknown",
        "No Block",
    ),
    "block_fill_level": ("Low Fill", "Normal Fill", "Near Full Capacity", "Unknown", "No Block"),
    "settlement_status": ("Normal Flow", "Settlement Bottleneck", "No Block"),
    "empty_block_status": ("No Empty Blocks", "Contains Empty Block", "No Block"),
}

# (child table, child column, parent table, parent column); NULL or unknown keys are orphans.
GOLD_FOREIGN_KEYS: tuple[tuple[str, str, str, str], ...] = (
    ("fact_market_candles", "time_id", "dim_time", "time_id"),
    ("fact_market_candles", "asset_id", "dim_asset", "asset_id"),
    ("fact_market_candles", "post_id", "dim_post", "post_id"),
    ("fact_market_candles", "bitcoin_network_id", "dim_bitcoin_network", "bitcoin_network_id"),
    ("agg_daily_market_summary", "date_utc", "dim_time", "date_utc"),
    ("agg_daily_market_summary", "asset_id", "dim_asset", "asset_id"),
    ("agg_narrative_market_impact", "asset_id", "dim_asset", "asset_id"),
    ("agg_narrative_market_impact", "us_market_session", "dim_time", "us_market_session"),
    ("agg_narrative_market_impact", "topic_category", "dim_post", "topic_category"),
    ("agg_narrative_market_impact", "sentiment_label", "dim_post", "sentiment_label"),
    ("agg_post_event_study", "time_id", "dim_time", "time_id"),
    ("agg_post_event_study", "asset_id", "dim_asset", "asset_id"),
    ("agg_post_event_study", "post_id", "dim_post", "post_id"),
    ("agg_post_event_study", "bitcoin_network_id", "dim_bitcoin_network", "bitcoin_network_id"),
)

GOLD_FULL_REFRESH_HINT = (
    "Silver corrections older than the 48 h lookback are the usual cause; "
    "run `uv run etl gold --full-refresh`."
)

_CRIT: dict[str, str] = {"severity": "critical"}


def _in_set(column: str, values: Any) -> Any:
    return gx.expectations.ExpectColumnValuesToBeInSet(
        column=column, value_set=list(values), meta=_CRIT
    )


def _between(column: str, min_value: float | None = None, max_value: float | None = None) -> Any:
    return gx.expectations.ExpectColumnValuesToBeBetween(
        column=column, min_value=min_value, max_value=max_value, meta=_CRIT
    )


def _not_null(*columns: str) -> list[Any]:
    return [
        gx.expectations.ExpectColumnValuesToNotBeNull(column=col, meta=_CRIT) for col in columns
    ]


def _primary_key(*columns: str) -> list[Any]:
    unique = (
        gx.expectations.ExpectColumnValuesToBeUnique(column=columns[0], meta=_CRIT)
        if len(columns) == 1
        else gx.expectations.ExpectCompoundColumnsToBeUnique(column_list=list(columns), meta=_CRIT)
    )
    return [unique, *_not_null(*columns)]


def _at_least(high: str, *lows: str) -> list[Any]:
    return [
        gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
            column_A=high, column_B=low, or_equal=True, meta=_CRIT
        )
        for low in lows
    ]


def _ohlc() -> list[Any]:
    return [
        *(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column=col, min_value=0, strict_min=True, meta=_CRIT
            )
            for col in ("open_price", "high_price", "low_price", "close_price")
        ),
        *_at_least("high_price", "low_price", "open_price", "close_price"),
        *_at_least("open_price", "low_price"),
        *_at_least("close_price", "low_price"),
    ]


def _gold_specs() -> dict[str, list[Any]]:
    asset_symbols, trading_pairs = _load_asset_metadata_sets()
    return {
        "dim_time": [
            *_primary_key("time_id"),
            _in_set("day_type", ("Weekday", "Weekend")),
            _in_set("us_holiday_status", ("NYSE Holiday", "Regular Day")),
            _in_set("us_market_status", ("Market Open", "Market Closed")),
            _in_set("us_market_session", GOLD_US_SESSIONS),
            _in_set("global_fx_session", GOLD_FX_SESSIONS),
            _between("quarter", 1, 4),
            _between("month", 1, 12),
            _between("day_of_week_num", 1, 7),
            _between("hour_us_eastern", 0, 23),
            _between("us_market_session_order", 1, 5),
            _between("global_fx_session_order", 1, 4),
        ],
        "dim_asset": [
            *_primary_key("asset_id"),
            _in_set("symbol", asset_symbols),
            _in_set("trading_pair", trading_pairs),
            _in_set("asset_category", ("Layer 1", "Payment Token", "Memecoin")),
            _in_set(
                "market_cap_tier",
                ("Mega Cap (>$200B)", "Large Cap ($10B\u2013$200B)", "Small/Mid Cap (<$10B)"),
            ),
            _in_set("volatility_profile", ("Low", "Medium", "High")),
        ],
        "dim_post": [
            *_primary_key("post_id"),
            *_not_null("topic_sentiment_key"),
            _in_set("post_type", GOLD_POST_TYPES),
            _in_set("content_format", GOLD_CONTENT_FORMATS),
            _in_set("media_presence", ("Has Media", "No Media", "No Post")),
            _in_set("slot_rank_role", ("First Post in Slot", "Subsequent Post in Slot", "No Post")),
            _in_set("topic_category", GOLD_TOPICS),
            _in_set("sentiment_label", GOLD_SENTIMENTS),
            _in_set("confidence_tier", GOLD_CONFIDENCE_TIERS),
            _between("confidence_tier_order", 1, 5),
            _between("topic_confidence", 0, 1),
            _between("sentiment_confidence", 0, 1),
            _between("min_confidence", 0, 1),
        ],
        "dim_bitcoin_network": [
            *_primary_key("bitcoin_network_id"),
            *(_in_set(col, values) for col, values in GOLD_NETWORK_ENUMS.items()),
            _between("network_congestion_order", 1, 5),
            _between("fee_regime_order", 1, 5),
            _between("fee_pressure_order", 1, 4),
            _between("block_fill_order", 1, 4),
        ],
        "fact_market_candles": [
            *_primary_key("time_id", "asset_id"),
            *_not_null("post_id", "bitcoin_network_id", "trading_volume_usd", "trades_count"),
            *_ohlc(),
            *(
                _between(col, 0)
                for col in (
                    "volume_base",
                    "trading_volume_usd",
                    "aggressive_buy_volume_usd",
                    "trades_count",
                    "price_volatility_pct",
                    "bitcoin_median_fee",
                )
            ),
            *_at_least("trading_volume_usd", "aggressive_buy_volume_usd"),
        ],
        "agg_daily_market_summary": [
            *_primary_key("date_utc", "asset_id"),
            *_ohlc(),
            *(
                _between(col, 0)
                for col in (
                    "total_trading_volume_usd",
                    "total_trades_count",
                    "total_aggressive_buy_volume_usd",
                    "posts_count",
                    "slots_with_posts_count",
                    "bottleneck_slots_count",
                )
            ),
            _between("buyer_volume_ratio", 0, 1),
        ],
        "agg_narrative_market_impact": [
            *_primary_key("topic_category", "sentiment_label", "asset_id", "us_market_session"),
            _in_set("topic_category", GOLD_TOPICS),
            _in_set("sentiment_label", GOLD_SENTIMENTS),
            _in_set("us_market_session", GOLD_US_SESSIONS),
            _between("candles_count", 1),
            _between("distinct_posts_count", 0),
            _between("total_trading_volume_usd", 0),
            _between("avg_trades_count", 0),
            _between("avg_buyer_volume_ratio", 0, 1),
        ],
        "agg_post_event_study": [
            *_primary_key("post_id", "asset_id"),
            *_not_null("time_id", "bitcoin_network_id"),
            gx.expectations.ExpectColumnValuesToBeBetween(
                column="post_id",
                min_value=1,
                meta={**_CRIT, "label": "No sentinel post in the event study"},
            ),
            _between("baseline_volatility_t_minus_30m", 0),
            _between("abnormal_volume_ratio", 0),
            _between("buyer_volume_ratio_t0", 0, 1),
        ],
    }


def _expectation_columns(exp: Any) -> list[str]:
    kwargs = exp.configuration.kwargs
    cols = [kwargs[key] for key in ("column", "column_A", "column_B") if key in kwargs]
    return [*cols, *kwargs.get("column_list", [])]


def _gold_exact_checks(
    con: duckdb.DuckDBPyConnection, silver_candles: Path
) -> dict[str, list[ExpectationCheck]]:
    """Sentinels, orphans and reconciliation computed exactly in SQL (Decimal and integer sums)."""
    out: dict[str, list[ExpectationCheck]] = {table: [] for table in GOLD_MODELS}

    def add(table: str, kind: str, column: str | None, success: bool, details: str) -> None:
        out[table].append(ExpectationCheck(kind, column, success, "critical", details))

    def scalar(sql: str) -> Any:
        return con.execute(sql).fetchone()[0]

    for table, pk, label in (
        ("dim_post", "post_id", "No Post"),
        ("dim_bitcoin_network", "bitcoin_network_id", "No Block"),
    ):
        n = scalar(f"SELECT count(*) FROM {table} WHERE {pk} = -1")
        add(table, "sentinel_row_exists", pk, n == 1, f"sentinel {pk} = -1 ('{label}'): {n} row(s)")

    for child, col, parent, parent_col in GOLD_FOREIGN_KEYS:
        orphans = scalar(
            f"SELECT count(*) FROM {child} c WHERE NOT EXISTS "
            f"(SELECT 1 FROM {parent} p WHERE p.{parent_col} = c.{col})"
        )
        add(
            child,
            "referential_integrity",
            col,
            orphans == 0,
            f"{orphans} orphan value(s) missing from {parent}.{parent_col}",
        )

    with_post = "SELECT count(*) FROM fact_market_candles WHERE post_id <> -1"
    reconciliations = [
        (
            "agg_daily_market_summary",
            "slots_with_posts_count vs fact rows with a post",
            with_post,
            "SELECT COALESCE(SUM(slots_with_posts_count), 0) FROM agg_daily_market_summary",
        ),
        (
            "agg_post_event_study",
            "row count vs fact rows with a post",
            with_post,
            "SELECT count(*) FROM agg_post_event_study",
        ),
        (
            "agg_narrative_market_impact",
            "candles_count sum vs fact rows",
            "SELECT count(*) FROM fact_market_candles",
            "SELECT COALESCE(SUM(candles_count), 0) FROM agg_narrative_market_impact",
        ),
    ]
    if silver_candles.is_file():
        silver_path = silver_candles.as_posix().replace("'", "''")
        silver = f"read_parquet('{silver_path}')"
        volume = f"SELECT COALESCE(SUM(quote_asset_volume), 0) FROM {silver}"
        trades = f"SELECT COALESCE(SUM(number_of_trades), 0) FROM {silver}"
        reconciliations = [
            (
                "fact_market_candles",
                "row count vs Silver",
                f"SELECT count(*) FROM {silver}",
                "SELECT count(*) FROM fact_market_candles",
            ),
            (
                "fact_market_candles",
                "trading_volume_usd vs Silver quote_asset_volume",
                volume,
                "SELECT COALESCE(SUM(trading_volume_usd), 0) FROM fact_market_candles",
            ),
            (
                "fact_market_candles",
                "trades_count vs Silver number_of_trades",
                trades,
                "SELECT COALESCE(SUM(trades_count), 0) FROM fact_market_candles",
            ),
            (
                "agg_daily_market_summary",
                "total_trading_volume_usd vs Silver quote_asset_volume",
                volume,
                "SELECT COALESCE(SUM(total_trading_volume_usd), 0) FROM agg_daily_market_summary",
            ),
            (
                "agg_daily_market_summary",
                "total_trades_count vs Silver number_of_trades",
                trades,
                "SELECT COALESCE(SUM(total_trades_count), 0) FROM agg_daily_market_summary",
            ),
            *reconciliations,
        ]
    else:
        add(
            "fact_market_candles",
            "file_exists",
            None,
            False,
            f"Missing Silver Parquet output for reconciliation: {silver_candles}",
        )
    for table, label, expected_sql, actual_sql in reconciliations:
        expected, actual = scalar(expected_sql), scalar(actual_sql)
        ok = expected == actual
        add(
            table,
            "reconciliation",
            None,
            ok,
            f"{label}: expected {expected}, got {actual}"
            + ("" if ok else f". {GOLD_FULL_REFRESH_HINT}"),
        )
    return out


def run_gold_validation(
    settings: EtlSettings,
    run_at_utc: datetime | None = None,
) -> GateResult:
    """Validate the Gold star schema in gold.duckdb (opened read-only) against Silver."""
    _ = settings.upper_cutoff_utc(run_at_utc)
    gold_db = Path(settings.gold_duckdb_path)
    tables: list[TableGateResult] = []
    warnings: list[str] = []
    errors: list[str] = []

    def fail(table_name: str, kind: str, details: str) -> GateResult:
        check = ExpectationCheck(kind, None, False, "critical", details)
        _collect_messages(table_name, [check], warnings, errors)
        tables.append(TableGateResult(table_name, 0, False, [check]))
        return GateResult("gold", False, tables, warnings, errors)

    if not gold_db.is_file():
        return fail(
            gold_db.name,
            "file_exists",
            f"Missing Gold DuckDB: {gold_db}. Run `uv run etl gold` first.",
        )
    try:
        con = duckdb.connect(str(gold_db), read_only=True)
    except duckdb.Error as exc:
        return fail(gold_db.name, "readable_duckdb", f"Failed to open {gold_db}: {exc}")

    try:
        present = {
            r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()
        }
        missing = [t for t in GOLD_MODELS if t not in present]
        exact: dict[str, list[ExpectationCheck]] = {table: [] for table in GOLD_MODELS}
        if not missing:
            try:
                exact = _gold_exact_checks(
                    con, Path(settings.silver_uri) / "silver_binance_candles.parquet"
                )
            except duckdb.Error as exc:
                exact["fact_market_candles"].append(
                    ExpectationCheck(
                        "reconciliation", None, False, "critical", f"SQL checks failed: {exc}"
                    )
                )

        context = gx.get_context(mode="ephemeral")
        datasource = context.data_sources.add_pandas(name="gold_pandas")
        specs = _gold_specs()
        for table in GOLD_MODELS:
            if table in missing:
                check = ExpectationCheck(
                    "table_exists", None, False, "critical", f"Missing Gold table: {table}"
                )
                _collect_messages(table, [check], warnings, errors)
                tables.append(TableGateResult(table, 0, False, [check]))
                continue

            with con.cursor() as read_cur:
                df = read_cur.sql(f'SELECT * FROM "{table}"').to_arrow_table().to_pandas()
            exps = list(specs[table])
            if table != "agg_post_event_study":  # no posts attached to a candle is a valid state
                exps.append(gx.expectations.ExpectTableRowCountToBeBetween(min_value=1, meta=_CRIT))
            absent = sorted({c for e in exps for c in _expectation_columns(e)} - set(df.columns))
            if absent:
                checks = [
                    ExpectationCheck(
                        "expect_column_to_exist", col, False, "critical", f"Missing column '{col}'"
                    )
                    for col in absent
                ]
            else:
                checks = _run_gx_suite(context, datasource, table, df, exps)
            checks.extend(exact[table])
            passed = _collect_messages(table, checks, warnings, errors)
            tables.append(TableGateResult(table, len(df), passed, checks))
    finally:
        con.close()

    return GateResult("gold", all(t.passed for t in tables), tables, warnings, errors)
