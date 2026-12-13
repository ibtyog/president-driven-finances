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

# Run only Great Expectations gates and write reports
uv run etl validate --stage bronze
uv run etl validate --stage silver
uv run etl validate --stage all --allow-missing-sources
```

## Dagster Orchestration (`etl/orchestration/`)

`etl.orchestration` defines the end-to-end asset graph, jobs, schedule, and failure sensor:

- **`full_pipeline_job`** — ingests Bronze sources (`bronze_truth_social`, `bronze_binance`, `bronze_mempool_space`) → `bronze_quality_gate` → `silver_dbt_models` (Silver & Quarantine tables) → `silver_quality_gate`.
- **`silver_only_job`** — re-runs `bronze_quality_gate` → `silver_dbt_models` → `silver_quality_gate` against existing Bronze data.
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
