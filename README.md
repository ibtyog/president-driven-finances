# PDF (President Driven Finances)

Event-study BI pipeline analyzing Donald Trump's Truth Social activity and cryptocurrency market reactions.

## Repository Layout

- `ingestion/` — Part 1 data collection (Truth Social archive, Binance 1m klines, and Mempool.space Bitcoin blocks → Bronze Parquet)
- `etl/` — DuckDB/dbt Silver & Quarantine transformations, Great Expectations quality gates, `etl` CLI runner, and Dagster orchestration (`etl/orchestration/`)
- `ai/` — Laya post classification (topic + market sentiment) into versioned Parquet; see [`ai/README.md`](ai/README.md) (`uv sync --extra ai`, `uv run ai classify`)
- `tests/` — Automated test suite
- `docs/` — Architecture decision records and implementation plans

## Local Usage (`uv`)

```bash
uv sync --extra ingestion --extra etl --extra orchestration
cp .env.example .env  # optional, edit to customize backfill start date, lag, symbols, or storage

# Bronze ingestion: run once for all sources (or pick --source truth_social | binance | mempool_space)
uv run ingest run
uv run ingest run --source binance
uv run ingest run --source mempool_space

# Bronze ingestion: run continuously on POLL_INTERVAL_SECONDS (default 300s)
uv run ingest loop

# Silver ETL & Data Quality: Bronze GX gate -> dbt-duckdb Silver transform -> Silver GX gate -> HTML/JSON report
uv run etl run
uv run etl run --allow-missing-sources
uv run etl transform
uv run etl validate --stage all

# Dagster orchestration UI & daemon (http://127.0.0.1:3000)
# Exposes full_pipeline_job (Bronze -> Silver + GX) and silver_only_job (Silver + GX on existing Bronze)
uv run dagster dev -m etl.orchestration
```

Bronze Parquet files land under `data/bronze/`, persistent rotating ingestion logs write to `data/logs/ingestion.log`, Silver & Quarantine Parquets land under `data/silver/` and `data/quarantine/`, and Great Expectations reports write to `data/reports/gx/latest_report.html`.

### Key Environment Settings

- `BACKFILL_START_DATE=2025-01-18` — Unified `YYYY-MM-DD` start date (`00:00:00 UTC`) used across all sources on clean initial runs (when `_state/` has no watermark).
- `INGESTION_LAG_MINUTES=60` — Trailing safety lag applied to Binance closed candles, Mempool.space blocks, and Silver `upper_cutoff_utc` (`now - lag`).
- `BINANCE_INTERVAL=1m` — Binance kline interval (default `1m` for lossless Silver re-aggregation; state watermarks are keyed per `(symbol, interval)`).
- `MEMPOOL_REQUEST_DELAY_SECONDS=0.3` — Pacing delay between Mempool.space block-page requests.
- `BRONZE_URI=./data/bronze` — Bronze Parquet root for ETL (falls back to `STORAGE_URI` when unset).
- `SILVER_URI=./data/silver` — Silver Parquet output directory.
- `QUARANTINE_URI=./data/quarantine` — Quarantined Bronze records output directory.
- `GX_REPORTS_DIR=./data/reports/gx` — Great Expectations JSON/HTML report output directory.
- `DUCKDB_PATH=./data/pdf.duckdb` — DuckDB catalog file used by `dbt-duckdb`.
- `SILVER_CANDLE_INTERVAL=30m` — Target Silver candle bucket size (`1m`, `5m`, `15m`, `30m`, `1h`, `4h`, `1d`).
- `GOLD_DUCKDB_PATH=./data/gold/gold.duckdb` — DuckDB file with the Gold star schema (8 physical tables).
- `GOLD_PARQUET_URI=./data/gold/parquet` — Parquet export of the Gold tables.
- `AI_DATA_DIR=./data/ai`, `AI_MODEL_VERSION=laya_base_v1` — Laya predictions that Gold reads (`classifications/<version>/predictions.parquet`).
- `DAGSTER_HOME=./data/dagster` — Dagster instance state directory (must be an absolute path when set for `dagster dev`; leave unset locally to use a temporary instance, or set to `/app/data/dagster` in Docker).
- `DAGSTER_CRON_SCHEDULE=0 * * * *` — UTC cron schedule for `pipeline_schedule` (`full_pipeline_job`).
- `ALERT_WEBHOOK_URL=` — Optional webhook URL that receives a JSON `POST` (`job_name`, `run_id`, `error`) from `pipeline_failure_sensor` on failed runs.

## Docker Usage

Run either the Dagster orchestrator (full Bronze + Silver pipeline) or the standalone `ingestion` loop — **do not run both `dagster` and `ingestion` concurrently against the same `./data/bronze` directory**, because `dagster`'s `full_pipeline_job` already runs Bronze ingestion.

```bash
# Start Dagster UI & daemon (http://localhost:3000)
docker compose up -d --build dagster
docker compose logs -f dagster

# Or run standalone Bronze ingestion only
docker compose up -d --build ingestion
docker compose logs -f ingestion
```

Persistent Bronze, Silver, Quarantine, GX reports, DuckDB, Dagster state, and rotating logs stay mapped to `./data` on the host.

## Adding Another Data Source

1. Create a new connector file in `ingestion/sources/` implementing `SourceConnector` (`ingestion/sources/base.py`).
2. Register it in `build_registry()` and the `--source` CLI choices in `ingestion/cli.py`.
