# ETL & Silver Warehouse Layer (`etl/`)

Silver transformations (`dbt-duckdb`), quarantine routing, and Great Expectations (GX) quality gates for the Bronze Parquet lake.

## Pipeline Flow (`etl run`)

1. **Bronze Quality Gate (`run_bronze_validation`)** — validates Parquet readability, required columns, non-null keys, and row-level anomaly warnings under `BRONZE_URI`. Aborts before transformation on critical failures and writes a failure report.
2. **Silver & Quarantine Transforms (`run_silver_transform`)** — runs `dbt seed` and `dbt run` (`etl/dbt/`) using DuckDB (`DUCKDB_PATH`), deduplicating Bronze records, enforcing the `upper_cutoff_utc` lag boundary, and writing Parquet outputs to `SILVER_URI` and `QUARANTINE_URI`:
   - Silver: `silver_binance_candles`, `silver_truth_social_posts`, `silver_mempool_blocks`, `silver_mempool_buckets`
   - Quarantine: `quarantine_binance_candles`, `quarantine_truth_social_posts`, `quarantine_mempool_blocks`
3. **Silver Quality Gate (`run_silver_validation`)** — validates schemas, row counts, uniqueness, OHLC invariants, and domain values on the materialized Silver Parquets.
4. **Reports (`write_validation_report`)** — writes `report_<timestamp>.json`, `latest_report.json`, and `latest_report.html` into `GX_REPORTS_DIR`.

## CLI Usage

```bash
uv sync --extra ingestion --extra etl --extra orchestration

# Run the full Bronze gate -> dbt Silver transform -> Silver gate -> GX report pipeline
uv run etl run
uv run etl run --allow-missing-sources

# Run only the dbt seed/run Silver transformation
uv run etl transform

# Build Gold, validate it, and publish the BI snapshot when the Gold gate passes
uv run etl gold
uv run etl gold --full-refresh   # rebuild the incremental fact from scratch

# Run only Great Expectations gates and write reports (validate never writes the BI snapshot)
uv run etl validate --stage bronze
uv run etl validate --stage silver
uv run etl validate --stage gold
uv run etl validate --stage all --allow-missing-sources
```

## Dagster Orchestration (`etl/orchestration/`)

`etl.orchestration` defines the end-to-end asset graph, jobs, schedule, and failure sensor:

- **`full_pipeline_job`** — ingests Bronze sources (`bronze_truth_social`, `bronze_binance`, `bronze_mempool_space`) → `bronze_quality_gate` → `silver_dbt_models` (Silver & Quarantine tables) → `silver_quality_gate` → `ai_post_classifications` → `gold_dbt_models` (8 Gold tables) → `gold_quality_gate` (publishes the BI snapshot on PASS).
- **`silver_only_job`** — re-runs `bronze_quality_gate` → `silver_dbt_models` → `silver_quality_gate` against existing Bronze data.
- **`ai_and_gold_job`** — `ai_post_classifications` → `gold_dbt_models` → `gold_quality_gate`, for model swaps and AI updates.
- **`gold_only_job`** — `gold_dbt_models` → `gold_quality_gate`, for fast Gold SQL iteration or a swapped precomputed `predictions.parquet`.
- **`pipeline_schedule`** — schedules `full_pipeline_job` using `DAGSTER_CRON_SCHEDULE` (UTC).
- **`pipeline_failure_sensor`** — enabled by default; logs a `CRITICAL` error and sends a JSON `POST` (`job_name`, `run_id`, `error`) to `ALERT_WEBHOOK_URL` if configured.

```bash
# Start local Dagster UI & daemon at http://127.0.0.1:3000
uv run dagster dev -m etl.orchestration

# Or run Dagster in Docker (UI at http://localhost:3000)
docker compose up -d --build dagster
```

> **Concurrency warning:** Do not run the `dagster` service and the standalone `ingestion` service concurrently against the same `./data/bronze` directory, because `full_pipeline_job` already executes Bronze ingestion. Note also that Dagster requires `DAGSTER_HOME` to be an absolute path when set locally (or left unset for a temporary instance).

## Environment Settings

- `BRONZE_URI=./data/bronze` — Bronze Parquet root (falls back to `STORAGE_URI` when unset or blank).
- `SILVER_URI=./data/silver` — Output directory for Silver Parquet files.
- `QUARANTINE_URI=./data/quarantine` — Output directory for quarantined Bronze records.
- `GX_REPORTS_DIR=./data/reports/gx` — Output directory for GX JSON and HTML reports.
- `DUCKDB_PATH=./data/pdf.duckdb` — DuckDB catalog file holding views over the Parquet outputs and `asset_metadata` seed.
- `SILVER_CANDLE_INTERVAL=30m` — Target Silver candle bucket size (`1m`, `5m`, `15m`, `30m`, `1h`, `4h`, `1d`), evenly divisible by `BINANCE_INTERVAL`.
- `BACKFILL_START_DATE=2025-01-18`, `INGESTION_LAG_MINUTES=60`, `BINANCE_INTERVAL=1m` — Shared windowing and source interval settings.
- `DAGSTER_HOME=/app/data/dagster` — Dagster instance directory (must be an absolute path when set; defaults to `/app/data/dagster` in Docker).
- `DAGSTER_CRON_SCHEDULE=0 * * * *` — UTC cron expression for `pipeline_schedule` (`full_pipeline_job`).
- `ALERT_WEBHOOK_URL=` — Optional webhook URL receiving a JSON `POST` payload from `pipeline_failure_sensor` when a run fails.
- `ALLOW_MISSING_SOURCES=false` — When `true`, allows missing Bronze sources in `bronze_quality_gate` and `silver_quality_gate`.
- `GOLD_DUCKDB_PATH=./data/gold/gold.duckdb` — DuckDB file holding the Gold star schema (physical tables only, no views).
- `GOLD_PARQUET_URI=./data/gold/parquet` — Parquet export of the 8 Gold tables, rewritten after every Gold build.
- `GOLD_BI_DUCKDB_PATH=./data/gold/gold_bi.duckdb` — Read-only copy of `gold.duckdb`, published atomically after the Gold gate passes (see below).
- `AI_DATA_DIR=./data/ai` and `AI_MODEL_VERSION=laya_base_v1` — Gold reads `<AI_DATA_DIR>/classifications/<AI_MODEL_VERSION>/predictions.parquet`.

## Gold Star Schema (`etl/dbt/models/gold/`)

`run_gold_transform(settings, run_at_utc=None, *, full_refresh=False)` in `etl/transform.py` builds `data/gold/gold.duckdb` from the Silver Parquet files and the AI predictions
(`dbt seed` + `dbt run --target gold`). It needs `SILVER_CANDLE_INTERVAL=30m`. Silver runs never build Gold. After a successful run the seed tables are dropped, so the
file holds exactly these 8 tables, and each one is exported to `data/gold/parquet/<table>.parquet`.

| Table | Grain / role |
| --- | --- |
| `dim_time` | Static calendar, one row per 30 min UTC slot, 2025-01-18 .. 2027-12-31 (51,744 rows) |
| `dim_asset` | 5 assets |
| `dim_post` | All Silver posts plus sentinel `post_id = -1` (`No Post`); AI labels of `AI_MODEL_VERSION` |
| `dim_bitcoin_network` | Mempool regime combinations plus sentinel `-1` (`No Block`); the id is a stable arithmetic code |
| `fact_market_candles` | 1 candle x 1 asset, incremental (`delete+insert` on `time_id`, `asset_id`) |
| `agg_daily_market_summary` | `date_utc x asset_id` |
| `agg_narrative_market_impact` | `topic x sentiment x asset x US session`, includes `No Post` baseline rows |
| `agg_post_event_study` | `post x asset` for posts attached to a candle |

Rules worth knowing:

- US sessions use New York local time (EST/EDT); weekends and full NYSE closures are `Weekend / Holiday` (`seeds/nyse_holidays.csv`, early closes ignored). `day_type` and calendar columns use the UTC date.
- Confidence thresholds apply per field: topic (sentiment) is `Uncertain` below `gold_uncertain_below` (0.70) of its own confidence; `confidence_tier` uses `min_confidence` (`gold_high_confidence_from` = 0.85). Both are dbt vars.
- Posts without a prediction are `Pending AI`; a missing `predictions.parquet` is not an error (one warning, all text posts `Pending AI`). Predictions join on `truth_post_id` only.
- Only the first post of each slot is attached to a candle. In `agg_daily_market_summary`, `posts_count` counts all posts of the UTC date (repeated for every asset) and `slots_with_posts_count` counts the asset's candles with a post.
- All `*_pct` columns and ratios are fractions.

**Incremental load.** Each run reprocesses candles from the newest loaded slot minus `gold_lookback_hours` (48 h), so late corrections inside that window are picked up. Dimensions and aggregates are rebuilt every run.
Switching `AI_MODEL_VERSION` only changes `dim_post` and the aggregates; the fact keeps its keys.

**Full refresh** (`run_gold_transform(settings, full_refresh=True)`, or `uv run etl gold --full-refresh`) is needed after changed thresholds or label rules, and after Silver corrections older than the lookback window, because the fact keeps its old rows.

## Gold Quality Gate and BI Snapshot

`run_gold_validation(settings, run_at_utc=None)` (`etl/quality/gates.py`) opens `gold.duckdb` **read-only** and checks all 8 tables (stage `gold` in `latest_gold_report.{json,html}` and the combined `latest_report.{json,html}`):

- **Keys:** unique and non-null primary keys (composite `(time_id, asset_id)` on the fact, natural keys on the 3 aggregates).
- **Domain:** label sets of every dimension (they mirror the labels built in the Gold models; the `confidence_tier` labels assume the default dbt thresholds 0.70 / 0.85), ranges, OHLC bounds, non-negative measures, confidences in `[0, 1]`, ratios in `[0, 1]`.
- **Exact SQL checks** (Decimal and integers, no floats), listed as checks of the report: sentinels `post_id = -1` and `bitcoin_network_id = -1`; zero orphans for every foreign key of the fact and of the aggregates; reconciliation of the fact and the daily aggregate with `silver_binance_candles` (row count, volume, trades), of `slots_with_posts_count` and the event study with the fact rows that have a post, and of `candles_count` of the narrative aggregate with the fact rows.
- A missing `gold.duckdb` (or table, or Silver file) is a failed gate with a clear error, not a traceback. A failed reconciliation hints at `uv run etl gold --full-refresh` (Silver corrections older than the 48 h lookback are the usual cause).

`publish_bi_snapshot(settings)` copies `gold.duckdb` to `<GOLD_BI_DUCKDB_PATH>.tmp` and `os.replace`s it onto `GOLD_BI_DUCKDB_PATH`, so a BI tool (Metabase) reads a validated warehouse without write-lock contention. It runs only after the gate passes (`etl gold`, asset `gold_quality_gate`); a failed gate or a failed copy leaves the previous snapshot untouched. `etl validate --stage gold|all` only validates and reports. `etl run` stays Silver-only.
