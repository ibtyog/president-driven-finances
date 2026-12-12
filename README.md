# PDF (President Driven Finances)

Event-study BI pipeline analyzing Donald Trump's Truth Social activity and cryptocurrency market reactions.

## Repository Layout

- `ingestion/` — Part 1 data collection (Truth Social archive, Binance 1m klines, and Mempool.space Bitcoin blocks → Bronze Parquet)
- `etl/` — DuckDB/dbt Silver & Quarantine transformations, Great Expectations quality gates, and `etl` CLI runner
- `ai/` — Skeleton reserved for 1–2 future NLP/ML modules
- `tests/` — Automated test suite
- `docs/` — Architecture decision records and implementation plans

## Local Usage (`uv`)

```bash
uv sync --extra ingestion --extra etl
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

## Docker Usage

```bash
docker compose up -d --build
docker compose logs -f ingestion
```

Persistent Bronze data and rotating logs stay mapped to `./data` on the host.

## Adding Another Data Source

1. Create a new connector file in `ingestion/sources/` implementing `SourceConnector` (`ingestion/sources/base.py`).
2. Register it in `build_registry()` and the `--source` CLI choices in `ingestion/cli.py`.
