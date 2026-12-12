# Short Design: Dagster Orchestration, Scheduling & Docker Setup (PR #3)

**Date:** 2026-12-12  
**Scope:** Dagster DAG wrapping Bronze ingestion, GX gates, and dbt Silver  
**Target Branch:** `feat/dagster-orchestration`

---

## 1. Intent and Why

The **Bronze → Validation → Silver** pipeline needs orchestration with an explicit dependency graph (DAG), configurable schedule, retry policies, structured failure alerting, and a local/containerized UI for operating incremental runs.

PR #1 (`ingestion/`) and PR #2 (`etl/`) already expose clean, tested Python entrypoints (`TruthSocialConnector`, `BinanceConnector`, `MempoolSpaceConnector`, `run_bronze_validation`, `run_silver_transform`, `run_silver_validation`, `write_validation_report`). PR #3 wraps them directly in core **Dagster** (`dagster` + `dagster-webserver`) without adding `dagster-dbt`, avoiding duplicate dbt manifest compilation while still surfacing every Bronze source, Silver table, Quarantine table, and GX gate as individual nodes in the Dagster UI.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
1. **Dependencies & Config (`pyproject.toml`, `.env.example`, `etl/orchestration/config.py`):**
   - Add `[project.optional-dependencies] orchestration = ["dagster>=1.9", "dagster-webserver>=1.9"]`.
   - Add `DAGSTER_HOME=./data/dagster`, `DAGSTER_CRON_SCHEDULE=0 * * * *`, and `ALERT_WEBHOOK_URL=` to `.env.example`.
2. **Dagster Asset Graph (`etl/orchestration/definitions.py`):**
   - **3 Bronze assets** (`bronze_truth_social`, `bronze_binance`, `bronze_mempool_space`) with `RetryPolicy(max_retries=2, delay=30, backoff=Backoff.EXPONENTIAL)`, calling PR #1 connectors and reporting `status`, `records_written`, `files_written` in UI metadata.
   - **Bronze GX gate** (`bronze_quality_gate`, depends on all 3 Bronze assets): runs `run_bronze_validation`; on failure writes the failure report (`latest_report.json` + `latest_report.html`) and raises `dg.Failure` to stop downstream Silver execution.
   - **Silver & Quarantine `@multi_asset`** (`silver_dbt_models`, depends on `bronze_quality_gate`, `RetryPolicy(max_retries=1, delay=15)`): calls `run_silver_transform` and emits 7 individual `AssetSpec` outputs (`silver_binance_candles`, `silver_truth_social_posts`, `silver_mempool_blocks`, `silver_mempool_buckets`, `quarantine_binance_candles`, `quarantine_truth_social_posts`, `quarantine_mempool_blocks`) with per-table `row_count` and `parquet_path` metadata. On dbt failure writes the failure report with `transform_error` and raises `dg.Failure`.
   - **Silver GX gate** (`silver_quality_gate`, depends on all 7 Silver/Quarantine assets): runs `run_silver_validation`, writes `latest_report.json` + `latest_report.html` (with quarantine row counts), attaches `overall_passed` and report paths in UI metadata, and raises `dg.Failure` on any violation.
3. **Jobs, Schedule & Failure Alerting:**
   - `full_pipeline_job` (all assets) and `silver_only_job` (`bronze_quality_gate` → `silver_dbt_models` → `silver_quality_gate`, convenient for re-running validation and Silver transforms on existing Bronze).
   - `pipeline_schedule` (`ScheduleDefinition` targeting `full_pipeline_job` on `DAGSTER_CRON_SCHEDULE`, UTC timezone).
   - `pipeline_failure_sensor` (`@dg.run_failure_sensor`): logs a structured `CRITICAL` alert (`job_name`, `run_id`, `error`) and sends a JSON webhook POST to `ALERT_WEBHOOK_URL` if configured (swallowing & logging webhook delivery errors so the sensor never crashes).
4. **Local UI & Docker (`etl/Dockerfile`, `docker-compose.yml`, `README.md`, `etl/README.md`):**
   - Local UI command: `uv run dagster dev -m etl.orchestration` (`http://127.0.0.1:3000`).
   - `etl/Dockerfile` + `dagster` service in `docker-compose.yml` (port `3000`, shared `./data:/app/data`, persistent `DAGSTER_HOME=/app/data/dagster`), keeping existing `ingestion` service intact and documenting not to run both concurrently against the same `data/bronze/`.
5. **Automated Tests (`tests/etl/test_orchestration.py`):**
   - Verify `Definitions` loads cleanly, `silver_only_job` materializes end-to-end on `synthetic_bronze_dir`, Bronze gate failure aborts before `silver_dbt_models` and writes a failure report, Bronze assets materialize cleanly with mocked HTTP (`httpx.MockTransport`), schedule cron matches config, and `pipeline_failure_sensor` logs and dispatches webhook payload.

### Non-Goals
- `dagster-dbt` (`@dbt_assets` / `manifest.json` compilation).
- AI Laya assets (Stage III) or Gold/Metabase services (Stage IV/V).
- External Postgres/Redis Dagster storage (SQLite under `DAGSTER_HOME=./data/dagster` is persistent and zero-server).

---

## 3. Approaches Considered

1. **Selected — Core `dagster` + `dagster-webserver` with `@multi_asset` wrapping `etl/transform.py`:**
   - Reuses PR #1 and PR #2 entrypoints directly, exposes all 3 Bronze sources, 4 Silver tables, 3 Quarantine tables, and 2 GX gates as visible UI nodes, requires zero `manifest.json` build step, and resolves cleanly on Python 3.13.
2. **Rejected — `dagster-dbt` (`@dbt_assets`):**
   - Duplicates `etl/transform.py`'s Windows DuckDB cleanup and dynamic `dbt_vars` (`run_at_utc`, `has_*_files`) and adds a mandatory `dbt parse` manifest build step before starting Dagster.
