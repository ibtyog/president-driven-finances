# Design: Silver Layer (`dbt-duckdb`), Quarantine & Great Expectations Gates (PR #2)

**Date:** 2026-12-12  
**Scope:** PR #2 of Stage II (PR #2: Silver Parquet + Quarantine + Great Expectations + `dbt test` → PR #3: Dagster orchestration & live demo)  
**Target Branch:** `feat/silver-layer`

---

## 1. Intent and Why

Stage II of **PDF (President Driven Finances)** requires an automated, idempotent **Bronze → Validation → Silver** pipeline over the three operational sources collected in PR #1 (`Binance`, `Truth Social`, `Mempool.space`), with explicit **Quarantine/Dead-letter** handling for anomalous records and automated **Data Quality Gates** (`Great Expectations` + `dbt test`) that produce a validation report for the Stage II Live Demo.

Silver is kept strictly in **Parquet** (`data/silver/` and `data/quarantine/`), powered by `dbt-core` + `dbt-duckdb` as the embedded SQL engine, with a lightweight DuckDB catalog file (`data/pdf.duckdb`) holding views over those Parquet files (no PostgreSQL, no duplicate data storage). Orchestration (`Dagster` DAG, schedules, retries) is separated into **PR #3**, which will wrap the clean Python/CLI entrypoints exposed by PR #2.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. **Unified `ENV`-driven ETL configuration (`etl/config.py` + `.env.example`):**
   - `BRONZE_URI` (defaults to `STORAGE_URI` or `./data/bronze`)
   - `SILVER_URI` (default `./data/silver`)
   - `QUARANTINE_URI` (default `./data/quarantine`)
   - `GX_REPORTS_DIR` (default `./data/reports/gx`)
   - `DUCKDB_PATH` (default `./data/pdf.duckdb`)
   - `SILVER_CANDLE_INTERVAL` (default `30m`; supported: `1m`, `5m`, `15m`, `30m`, `1h`, `4h`, `1d`) — validated at startup to be an exact positive integer multiple of `BINANCE_INTERVAL` (`>= BINANCE_INTERVAL`).
   - Reuses `BINANCE_INTERVAL` (default `1m`), `BACKFILL_START_DATE` (default `2025-01-18`), and `INGESTION_LAG_MINUTES` (default `60`).
2. **Parquet-first Silver & Quarantine layer via `dbt-core` + `dbt-duckdb` (`etl/dbt/`):**
   - Every Silver and Quarantine model materializes as `external` Parquet (`materialized='external'`, `format='parquet'`) under `SILVER_URI` / `QUARANTINE_URI`, with views in `DUCKDB_PATH`.
   - Full idempotent rebuild per run (at ~400k rows over 2022–2026, DuckDB rebuilds Silver in seconds), eliminating duplicate rows on re-runs and automatically absorbing late-arriving Truth Social posts into their historical buckets.
   - Reads Bronze Parquet layouts (`binance/interval=<BINANCE_INTERVAL>/symbol=*/date=*/klines_*.parquet`, `truth_social/date=*/posts_*.parquet`, `mempool_space/date=*/blocks_*.parquet`).
   - Handles missing/empty source folders gracefully (e.g., if only 1–2 sources have been ingested locally during dev, or when quarantine has 0 rows — an empty typed Parquet file is still written).
3. **Domain-specific cleaning, standardization, and quarantine for all 3 sources:**
   - **Master data seed (`asset_metadata`):** 5 rows with canonical Stage I asset attributes:
     - Columns: `asset_id` (`SMALLINT`, `1..5`), `asset_symbol` (`VARCHAR`, PK: `BTC`, `ETH`, `SOL`, `XRP`, `TRUMP`), `trading_pair` (`VARCHAR`: `BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `XRPUSDT`, `TRUMPUSDT`), `asset_name`, `asset_category` (`Layer_1` for BTC/ETH/SOL, `Payment_Token` for XRP, `Memecoin` for TRUMP), `market_cap_tier` (`Mega_Cap` for BTC/ETH, `Large_Cap` for SOL/XRP, `Small_Mid_Cap` for TRUMP), `launch_year` (`2009`, `2015`, `2020`, `2012`, `2025`), `volatility_profile` (`Low` for BTC, `Medium` for ETH/SOL/XRP, `High` for TRUMP).
   - **Unified Time Window (all 3 sources):**
     - All three sources filter to the exact same half-open UTC window `[backfill_start_utc, upper_cutoff_utc)`, where `backfill_start_utc = BACKFILL_START_DATE 00:00:00 UTC` and `upper_cutoff_utc = floor(run_at_utc - INGESTION_LAG_MINUTES, SILVER_CANDLE_INTERVAL)`. This eliminates partial trailing buckets in `silver_binance_candles` and `silver_mempool_buckets` and ensures no trailing Truth Social post falls outside the closed candle grid.
   - **Binance (`silver_binance_candles`, `quarantine_binance_candles`):**
     - Deduplicate Bronze by `(symbol, open_time_ms)` keeping latest `ingested_at`.
     - Cast string decimals to `DECIMAL(18,8)` / `DECIMAL(24,8)` / `DECIMAL(18,2)`.
     - Quarantine invalid raw candles (unparseable numerics, `open_time_ms >= close_time_ms`, price `<= 0`, `high < low`, `high < GREATEST(open, close)`, `low > LEAST(open, close)`, volume/trades `< 0`, `taker_buy_base > volume`, `taker_buy_quote > quote_asset_volume`, or unknown `symbol` not in `asset_metadata.trading_pair`), recording `quarantine_reason`.
     - Filter valid candles to `[backfill_start_utc, upper_cutoff_utc)`.
     - Aggregate valid candles losslessly to `SILVER_CANDLE_INTERVAL` UTC buckets (`slot_start_utc`): `open_price` (`arg_min` by `open_time_ms`), `high_price` (`MAX`), `low_price` (`MIN`), `close_price` (`arg_max` by `open_time_ms`), `SUM` of volumes/trades/taker_buy, plus `candle_count`, `expected_candle_count`, `is_complete_bucket`, `range_pct = (high_price - low_price) / open_price`, and `asset_symbol` joined from `asset_metadata` (`relationships` tested in `dbt test`).
     - Primary key: `(asset_symbol, slot_start_utc)`.
   - **Truth Social (`silver_truth_social_posts`, `quarantine_truth_social_posts`):**
     - Deduplicate Bronze by `id` keeping latest `ingested_at`.
     - Parse `created_at` to `TIMESTAMPTZ` (UTC) and apply the unified `[backfill_start_utc, upper_cutoff_utc)` horizon (Bronze Truth Social intentionally does not apply lag).
     - Quarantine rows with missing/invalid `id`, unparseable `created_at`, or completely empty posts (`TRIM(COALESCE(content, '')) = ''` AND `COALESCE(len(media), 0) = 0`), recording `quarantine_reason`.
     - Standardize valid posts: `truth_post_id` (PK), `published_at_utc`, `slot_start_utc` (floored to `SILVER_CANDLE_INTERVAL` UTC), `content_clean` (trimmed/normalized text), `post_type` (`Original` / `ReTruth` via leading `RT @`), `has_media`, `linked_domain` (lowercased host from first URL in `content_clean` without `www.`, or `'none'`), `content_format` (`Text_Only`, `Media_And_Text`, `Media_Only`, `URL_Only`), nullable `BIGINT` engagement counts, and `is_first_in_slot` (`ROW_NUMBER() OVER (PARTITION BY slot_start_utc ORDER BY published_at_utc ASC, CAST(truth_post_id AS HUGEINT) ASC) = 1`). All valid posts remain in Silver for Stage III AI Laya.
   - **Mempool.space (`silver_mempool_blocks`, `silver_mempool_buckets`, `quarantine_mempool_blocks`):**
     - Deduplicate Bronze by `height` keeping latest `ingested_at`.
     - Convert `timestamp` (Unix seconds) to `block_timestamp_utc` (`TIMESTAMPTZ`) and filter to `[backfill_start_utc, upper_cutoff_utc)`.
     - Quarantine protocol/schema violations (`id` blank, `height < 0`, `timestamp <= 0`, `tx_count < 1`, `weight <= 0` or `weight > 4_000_000`, `size <= 0`, or syntactically malformed JSON in `extras_json` when non-null), recording `quarantine_reason`.
     - **Preserve empty Bitcoin blocks (`tx_count = 1`)** in Silver with `is_empty_block = (tx_count = 1)`.
     - **Nullable `extras_json` / optional keys:** blocks with `extras_json IS NULL` or valid JSON missing optional keys (`medianFee`, `feeRange`, `avgFeeRate`, `totalFees`) are kept in `silver_mempool_blocks` with `NULL` in those derived fee columns (not quarantined).
     - Parse `extras_json` into typed nullable columns: `median_fee_sat_vb`, `avg_fee_rate_sat_vb`, `total_fees_sat`, `fee_range_min_sat_vb`, `fee_range_max_sat_vb`, `fee_urgency_spread` (`fee_range_max_sat_vb / NULLIF(median_fee_sat_vb, 0)`), and `block_utilization_pct` (`weight_wu / 4_000_000.0`).
     - Aggregate blocks to `SILVER_CANDLE_INTERVAL` UTC slots in `silver_mempool_buckets` (`slot_start_utc` PK): `block_count`, `empty_block_count`, `tx_count_sum`, `avg_weight_wu`, `max_weight_wu`, `avg_block_utilization_pct`, `median_fee_sat_vb`, `avg_fee_urgency_spread`, plus discrete regime labels (`fee_regime`, `block_utilization_band`, `congestion_level`, `is_settlement_bottleneck`) derived strictly from mined block metrics (see Section 4 for exact rules; no `observation_source` or live mempool queue).
4. **Data Quality Gates (`Great Expectations` + `dbt test`) and Validation Report:**
   - **Bronze GX Gate (`bronze`):** validates Bronze Parquet before transformation. Critical structural checks (required columns exist, readable Parquet, non-null partition/key types, and presence of all 3 Bronze sources by default) fail the gate; expected row-level anomalies handled by Quarantine (e.g., empty Truth Social posts) are recorded as warnings/metrics without blocking Silver. An explicit `--allow-missing-sources` CLI flag (default `False`) permits partial local dev runs by warning-and-skipping missing Bronze sources and allowing 0-row Silver tables for those sources.
   - **`dbt test`:** enforces uniqueness, non-nulls, accepted enum values, referential integrity to `asset_metadata`, OHLC invariants, and `weight_wu <= 4_000_000` on all Silver models.
   - **Silver GX Gate (`silver`):** validates Silver Parquet outputs after `dbt` (0 duplicate PKs, 0 NULL required columns, OHLC bounds, non-negative volumes/fees, `weight_wu <= 4_000_000`, 0 empty Truth Social posts, valid enum sets) and fails hard on any violation (respecting `--allow-missing-sources` for 0-row tables).
   - **Report output:** saves a timestamped + `latest_report.json` and a self-contained `latest_report.html` under `GX_REPORTS_DIR` summarizing passed/failed expectations, row counts, and quarantine counts per source for the Stage II Live Demo.
5. **CLI & Python API (`etl/cli.py` + `pyproject.toml` `etl` script):**
   - `uv run etl run [--allow-missing-sources]` (Bronze GX gate → `dbt seed` + `dbt run` + `dbt test` → Silver GX gate + report).
   - `uv run etl transform` (`dbt seed` + `dbt run` + `dbt test`).
   - `uv run etl validate --stage bronze|silver|all [--allow-missing-sources]`.
   - Clean callable Python functions (`run_bronze_validation`, `run_silver_transform`, `run_silver_validation`, `run_etl_pipeline`) ready for PR #3 Dagster assets.

### Non-Goals
- `Dagster` assets, schedules, retries, sensors, and Docker compose service for Dagster (PR #3).
- AI Laya (`ModernBERT-large`) topic/sentiment classification (`ai/`, Stage III).
- Gold OLAP Star Schema (`fact_crypto_candles`, `dim_time` with NYSE holidays, `dim_post`, `dim_btc_mempool`, Metabase — Stage IV/V).
- Live `/api/mempool` or `/api/v1/fees/recommended` data (dropped in PR #1).

### Anti-Goals
- Storing full Silver table copies inside both `data/pdf.duckdb` and `data/silver/*.parquet` (no data duplication).
- Hard-failing the pipeline on known, documented data quirks (the 2 empty Truth Social posts must be quarantined; `tx_count = 1` empty BTC blocks must be kept).

---

## 3. Approaches Considered

1. **Selected — `dbt-core` + `dbt-duckdb` with `materialized='external'` Parquet (`data/silver/`, `data/quarantine/`) + lightweight `data/pdf.duckdb` view catalog + `Great Expectations` Python gates:**
   - Keeps all data physically in Parquet (`data/bronze` → `data/silver` + `data/quarantine`) with zero duplication, aligns 100% with the Stage I technology stack (`dbt + dbt-duckdb`, `Great Expectations`, `dbt test`, no PostgreSQL), and plugs directly into `dagster-dbt` in PR #3 and Gold Star Schema models in Stage IV.
2. **Rejected — Storing Silver tables directly inside `data/warehouse/pdf.duckdb` without Silver Parquet files:**
   - Diverges from the team's Parquet-first Medallion layout (`data/bronze` → `data/silver`) and hides Silver artifacts inside a binary `.duckdb` file during Stage II inspection.
3. **Rejected — Pure Python (`duckdb`/`pyarrow`) Silver scripts without `dbt`:**
   - Contradicts the committed Stage I stack (`dbt + dbt-duckdb` + `dbt test`) and would force duplicating or rewriting transformations when adding `dbt` for Gold and `dagster-dbt` in PR #3.

---

## 4. Constraints & Decisions

- **Windows & Linux compatibility:** All paths passed into DuckDB/dbt (`BRONZE_URI`, `SILVER_URI`, `QUARANTINE_URI`, `DUCKDB_PATH`) must be normalized to forward slashes (`/`) so `read_parquet` and `COPY TO` work identically on Windows and Linux/Docker.
- **No Carbon subagents:** Implementation uses `flash` (Hydrogen) and review uses `inherit` (Neon).
- **Thresholds for `silver_mempool_buckets` regime bands (derived from Stage I profiling, all configurable via `dbt_project.yml` vars):**
  - `fee_regime` (using bucket `median_fee_sat_vb`; vars `mempool_fee_p25=1.0`, `mempool_fee_p75=2.0`, `mempool_fee_p95=4.0`):
    - `'Unknown'` if `median_fee_sat_vb IS NULL`
    - `'Cheap'` if `median_fee_sat_vb < mempool_fee_p25` (`< 1.0 sat/vB`)
    - `'Normal'` if `median_fee_sat_vb <= mempool_fee_p75` (`1.0–2.0 sat/vB`)
    - `'Elevated'` if `median_fee_sat_vb <= mempool_fee_p95` (`> 2.0–4.0 sat/vB`)
    - `'Spike'` if `median_fee_sat_vb > mempool_fee_p95` (`> 4.0 sat/vB`)
  - `block_utilization_band` (using bucket `avg_weight_wu`; vars `mempool_weight_p25=3993039`, `mempool_weight_p75=3994080`):
    - `'Unknown'` if `avg_weight_wu IS NULL`
    - `'Under_P25'` if `avg_weight_wu < mempool_weight_p25`
    - `'Normal_IQR'` if `avg_weight_wu <= mempool_weight_p75`
    - `'Near_Full_Cap'` if `avg_weight_wu > mempool_weight_p75`
  - `congestion_level` (derived purely from mined block metrics, no live queue):
    - `'Unknown'` if `median_fee_sat_vb IS NULL OR avg_block_utilization_pct IS NULL`
    - `'Critical'` if `median_fee_sat_vb > mempool_fee_p95 AND avg_block_utilization_pct >= 0.95`
    - `'High'` if `median_fee_sat_vb > mempool_fee_p75 AND avg_block_utilization_pct >= 0.90`
    - `'Moderate'` if `median_fee_sat_vb >= mempool_fee_p25 OR avg_block_utilization_pct >= 0.90`
    - `'Low'` otherwise
  - `is_settlement_bottleneck`: `TRUE` when `congestion_level IN ('High', 'Critical') AND fee_regime IN ('Elevated', 'Spike')`, else `FALSE`.
- **Upper time cutoff determinism:** `etl/cli.py` passes an explicit UTC `run_at_utc` (default `datetime.now(UTC)`) into both `dbt` vars and GX validation so tests can inject a fixed clock and both stages evaluate the exact same `[backfill_start_utc, upper_cutoff_utc)` window.

---

## 5. What Is Left to the Builder

- Exact `pyproject.toml` `[project.optional-dependencies] etl` version pins (`duckdb`, `dbt-core`, `dbt-duckdb`, `great-expectations`, `pandas` if needed by GX) verified to resolve cleanly with `uv sync --extra ingestion --extra etl` on Python 3.12/3.13.
- Exact `etl/` package layout (`etl/config.py`, `etl/cli.py`, `etl/dbt/`, `etl/quality/`, `tests/etl/`).
- Exact HTML template styling for `data/reports/gx/latest_report.html` (must clearly show timestamp, Bronze & Silver gate pass/fail status, per-table expectation pass counts, failed details if any, and quarantine row counts).
- Handling of zero-file Bronze sources in DuckDB/dbt (e.g., pre-flight check or empty-schema macro so a partial local Bronze directory doesn't crash `read_parquet` with glob-not-found).
