# PDF (President Driven Finances)

Event-study BI pipeline analyzing Donald Trump's Truth Social activity and cryptocurrency market reactions.

## Repository Layout

- `ingestion/` — Part 1 data collection (Truth Social archive, Binance 1m klines, and Mempool.space Bitcoin blocks → Bronze Parquet)
- `etl/` — Skeleton for future DuckDB/dbt transformations, Great Expectations checks, and Dagster orchestration
- `ai/` — Skeleton reserved for 1–2 future NLP/ML modules
- `tests/` — Automated test suite
- `docs/` — Architecture decision records and implementation plans

## Local Usage (`uv`)

```bash
uv sync --extra ingestion
cp .env.example .env  # optional, edit to customize backfill start date, lag, symbols, or storage

# Run once for all sources (or pick --source truth_social | binance | mempool_space)
uv run ingest run
uv run ingest run --source binance
uv run ingest run --source mempool_space

# Run continuously on POLL_INTERVAL_SECONDS (default 300s)
uv run ingest loop
```

Parquet files land under `data/bronze/` and persistent rotating logs write to `data/logs/ingestion.log`.

### Key Environment Settings

- `BACKFILL_START_DATE=2025-01-18` — Unified `YYYY-MM-DD` start date (`00:00:00 UTC`) used across all sources on clean initial runs (when `_state/` has no watermark).
- `INGESTION_LAG_MINUTES=60` — Trailing safety lag applied to Binance closed candles and Mempool.space blocks (`now - lag`).
- `BINANCE_INTERVAL=1m` — Binance kline interval (default `1m` for lossless Silver re-aggregation; state watermarks are keyed per `(symbol, interval)`).
- `MEMPOOL_REQUEST_DELAY_SECONDS=0.3` — Pacing delay between Mempool.space block-page requests.

## Docker Usage

```bash
docker compose up -d --build
docker compose logs -f ingestion
```

Persistent Bronze data and rotating logs stay mapped to `./data` on the host.

## Adding Another Data Source

1. Create a new connector file in `ingestion/sources/` implementing `SourceConnector` (`ingestion/sources/base.py`).
2. Register it in `build_registry()` and the `--source` CLI choices in `ingestion/cli.py`.
