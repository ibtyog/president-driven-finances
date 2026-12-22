# BI Layer (`bi/`) — Apache Superset over DuckDB

Provides an **Apache Superset** (`6.1.0-py312`) container connected read-only to the validated Gold BI snapshot (`data/gold/gold_bi.duckdb`) via `duckdb==2.0.1` + `duckdb-sqlalchemy`.

## Why Apache Superset (instead of Metabase)

- **Native DuckDB 2.0.1 + `NullPool` read-only control:** `bi/superset_config.py` forces `connect_args={"read_only": True}` and SQLAlchemy `NullPool` on every `duckdb://` connection so queries never hold a stale inode after Dagster's atomic `publish_bi_snapshot()` (`os.replace`) and never block ETL writes.
- **Git-friendly dashboard export/import in OSS:** `superset export-dashboards` / `superset import-dashboards` works out of the box without a paid license.
- **Rich ECharts visualizations & sorting:** Direct support for heatmaps, dual-axis event studies, pivot tables, and sorting by the 8 Gold ordering helper columns (`day_of_week_num`, `*_order`).

## Quick Start

1. Make sure `data/gold/gold_bi.duckdb` exists (produced by `uv run etl gold` or Dagster's `gold_only_job` / `full_pipeline_job`).
2. Start Superset:
   ```bash
   docker compose up -d --build superset
   docker compose logs -f superset
   ```
3. Open **http://localhost:8088** and sign in with the credentials from `.env` (defaults: `admin` / `admin`).

On startup, `bi/entrypoint.sh` + `bi/bootstrap.py` automatically:
- Initialize/upgrade Superset's SQLite metadata DB inside the persistent `superset_home` Docker volume (dashboards survive `docker compose down/up`).
- Create the admin user (idempotently).
- Register the read-only **`PDF Gold (DuckDB)`** connection (`duckdb:////app/data/gold/gold_bi.duckdb`).
- Register all 8 Gold tables as Superset datasets:
  - Dimensions: `dim_time`, `dim_asset`, `dim_post`, `dim_bitcoin_network`
  - Fact: `fact_market_candles`
  - ROLAP aggregates: `agg_daily_market_summary`, `agg_narrative_market_impact`, `agg_post_event_study`

## Refreshing Data Without Downtime

- `docker-compose.yml` mounts the **directory** `./data/gold:/app/data/gold:ro` (never the single file `gold_bi.duckdb`), so atomic `os.replace` swaps published by `gold_quality_gate` replace the file atomically and `NullPool` reads the new snapshot on the next query with zero container restarts or lock errors.
- If `gold_bi.duckdb` did not exist when Superset first started, run `uv run etl gold` and restart the container once (`docker compose restart superset`) so `bootstrap.py` registers the 8 datasets.

## Gold Modeling Notes for Charts (Q1–Q4)

- **Categorical axis sorting (8 helper columns):**
  - `dim_time`: `day_of_week_num`, `us_market_session_order`, `global_fx_session_order`
  - `dim_bitcoin_network`: `network_congestion_order`, `fee_regime_order`, `fee_pressure_order`, `block_fill_order`
  - `dim_post`: `confidence_tier_order`
- **Strict `1:N` drill-down hierarchies:**
  - `dim_time`: `year → year_quarter → year_month → date_utc → time_id` and `us_market_status → us_market_session → time_id`
  - `dim_asset`: `asset_category → asset_id` and `market_cap_tier → asset_id`
  - `dim_post`: `topic_category → topic_sentiment_key → post_id`
  - `dim_bitcoin_network`: `settlement_status → network_congestion → bitcoin_network_id`
- **`agg_daily_market_summary` caveat:** `posts_count` counts all Truth Social posts published on `date_utc` and is repeated for each asset row — **do not `SUM(posts_count)` across multiple assets**. Use `MAX(posts_count)` per date or `slots_with_posts_count` per asset.
- **`agg_post_event_study` columns:** `return_t0_30m`, `baseline_volatility_t_minus_30m`, `abnormal_volume_ratio`, `buyer_volume_ratio_t0` (only `post_id <> -1`).

## Exporting & Importing Dashboards (Team Workflow)

```bash
# Export all dashboards from the running container to a versioned zip
docker compose exec superset superset export-dashboards -f /app/superset_home/dashboards.zip
docker compose cp superset:/app/superset_home/dashboards.zip bi/dashboards.zip

# Import dashboards on another machine
docker compose cp bi/dashboards.zip superset:/app/superset_home/dashboards.zip
docker compose exec superset superset import-dashboards -p /app/superset_home/dashboards.zip -u admin
```
