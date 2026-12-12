# Dagster Orchestration & Docker Setup Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Orchestrate the `Bronze -> GX -> Silver -> GX` pipeline in Dagster with retries, UTC cron scheduling, failure alerting, Docker support, and automated tests.

**Architecture:** `etl/orchestration/definitions.py` defines 3 Bronze ingestion assets, a Bronze GX gate asset, a 7-output `@multi_asset` wrapping `run_silver_transform`, and a Silver GX gate asset writing HTML/JSON reports, wired into `full_pipeline_job`, `silver_only_job`, `pipeline_schedule`, and `pipeline_failure_sensor`. `etl/Dockerfile` and `docker-compose.yml` expose the Dagster UI on port `3000` with persistent `DAGSTER_HOME=/app/data/dagster`.

**Tech Stack:** Python 3.12+ (`uv`), `dagster`, `dagster-webserver`, `httpx`, `pydantic-settings`, `pytest`, `ruff`, Docker.

**Spec:** `docs/superpowers/specs/2026-12-12-dagster-orchestration-design.md`

## Global Constraints

- Use core `dagster` + `dagster-webserver` only (no `dagster-dbt`, no PostgreSQL).
- Keep `ingestion/` and existing PR #2 `etl/` CLI/transform/quality behavior untouched and passing (`uv run --no-sync pytest -v -k "not sigint"`, `ruff check`, `ruff format --check`).
- All paths passed to DuckDB/dbt remain POSIX-normalized; tests must be hermetic (no live network calls, no writing into repo `./data/`).
- Do not break existing `ingestion` service in `docker-compose.yml`.

## Review Focus

1. **Bronze GX gate failure inside Dagster:** must write `latest_report.json` + `latest_report.html` and raise `dg.Failure` so `silver_dbt_models` never runs (pinned in Task 1 tests).
2. **Webhook delivery failure inside `pipeline_failure_sensor`:** an unreachable `ALERT_WEBHOOK_URL` must be logged and swallowed so the sensor never crashes Dagster's daemon (pinned in Task 1 tests).
3. **Concurrent Bronze writers in Docker:** `docker-compose.yml` and `README.md` must clearly prevent accidental simultaneous runs of `ingestion` (`ingest loop`) and `dagster` against the same `data/bronze/` directory (pinned in Task 2).
4. **Windows `DAGSTER_HOME` & DuckDB file locks:** tests must use `tmp_path` for `BRONZE_URI`/`SILVER_URI`/`QUARANTINE_URI`/`GX_REPORTS_DIR`/`DUCKDB_PATH` and pass cleanly on Windows PowerShell 5.1 (pinned in Task 1 tests).

---

### Task 1: Dagster Dependencies, Assets (`@multi_asset`), Jobs, Schedule & Failure Sensor

**Files:**
- Modify: `pyproject.toml:9-24`
- Modify: `.env.example`
- Create: `etl/orchestration/__init__.py`
- Create: `etl/orchestration/config.py`
- Create: `etl/orchestration/definitions.py`
- Test: `tests/etl/test_orchestration.py`

**Interfaces:**
- Consumes:
  - `IngestionSettings` (`ingestion/config.py`), `BronzeStorage` (`ingestion/storage.py`), `StateStore` (`ingestion/state.py`), `TruthSocialConnector`, `BinanceConnector`, `MempoolSpaceConnector` (`ingestion/sources/`)
  - `EtlSettings` (`etl/config.py`), `run_silver_transform` (`etl/transform.py`), `run_bronze_validation`, `run_silver_validation`, `write_validation_report` (`etl/quality/`)
- Produces:
  - `OrchestrationSettings(BaseSettings)` in `etl/orchestration/config.py`: `dagster_cron_schedule: str = "0 * * * *"`, `alert_webhook_url: str | None = None`, `allow_missing_sources: bool = False`
  - `defs: dg.Definitions` exported from `etl/orchestration/definitions.py` and re-exported from `etl/orchestration/__init__.py` (so `dagster dev -m etl.orchestration` discovers `defs` directly)
  - Assets: `bronze_truth_social`, `bronze_binance`, `bronze_mempool_space`, `bronze_quality_gate`, `silver_dbt_models` (7 `AssetSpec` outputs: `silver_binance_candles`, `silver_truth_social_posts`, `silver_mempool_blocks`, `silver_mempool_buckets`, `quarantine_binance_candles`, `quarantine_truth_social_posts`, `quarantine_mempool_blocks`), `silver_quality_gate`
  - Jobs: `full_pipeline_job`, `silver_only_job`
  - Schedule: `pipeline_schedule`
  - Sensor: `pipeline_failure_sensor`

- [ ] **Step 1: Add `[project.optional-dependencies] orchestration` to `pyproject.toml`, sync with `uv`, and update `.env.example`**

- Add `orchestration = ["dagster>=1.9", "dagster-webserver>=1.9"]` to `pyproject.toml`.
- Run `uv sync --extra ingestion --extra etl --extra orchestration`.
- Append `DAGSTER_HOME=./data/dagster`, `DAGSTER_CRON_SCHEDULE=0 * * * *`, and `ALERT_WEBHOOK_URL=` to `.env.example`.

- [ ] **Step 2: Write failing orchestration tests in `tests/etl/test_orchestration.py`**

```python
def test_definitions_loadable_and_contains_expected_graph():
    dg.Definitions.validate_loadable(defs)
    # Asserts all 3 bronze assets, bronze_quality_gate, 7 silver/quarantine specs, silver_quality_gate, both jobs, pipeline_schedule (UTC cron), and pipeline_failure_sensor exist.

def test_silver_only_job_materializes_end_to_end_on_synthetic_bronze(synthetic_bronze_dir, tmp_path, monkeypatch):
    # Executes silver_only_job.execute_in_process() with env pointing to synthetic_bronze_dir and tmp_path outputs; verifies success, all 7 Parquet outputs exist, and latest_report.html/json exist with overall_passed=True.

def test_bronze_gate_failure_stops_silver_and_writes_failure_report(synthetic_bronze_dir, tmp_path, monkeypatch):
    # Deletes mempool_space/ from Bronze, executes silver_only_job.execute_in_process(raise_on_error=False) -> result.success is False, silver_dir has no parquet files, latest_report.json has overall_passed=False.

def test_bronze_assets_materialize_with_mocked_http(tmp_path, monkeypatch):
    # Materializes bronze_truth_social, bronze_binance, bronze_mempool_space with injected httpx.Client (MockTransport) -> writes Bronze Parquets and returns records_written metadata.

def test_failure_sensor_posts_webhook_and_swallows_delivery_errors(monkeypatch):
    # Invokes pipeline_failure_sensor with dg.build_run_status_sensor_context(...) against a monkeypatched httpx.post (both 200 OK and httpx.ConnectError) -> verifies JSON payload contains job_name/run_id/error and delivery error does not raise.
```

- [ ] **Step 3: Run test to verify it fails**

Run: `uv run --no-sync pytest tests/etl/test_orchestration.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'etl.orchestration'`.

- [ ] **Step 4: Implement `etl/orchestration/config.py`, `etl/orchestration/definitions.py`, and `etl/orchestration/__init__.py`**

- Implement `OrchestrationSettings` in `etl/orchestration/config.py` (`SettingsConfigDict(env_file=".env", extra="ignore")`).
- Implement `etl/orchestration/definitions.py`:
  - Helper `_run_bronze_connector(connector, context, client=None)` so Bronze assets accept an optional `httpx.Client` (via a lightweight resource or helper hook for tests) and raise `dg.Failure` if `result.status in ("failed", "partial_failure")`, otherwise return `dg.MaterializeResult(metadata={"status": ..., "records_written": ..., "files_written": ...})`.
  - `bronze_truth_social`, `bronze_binance`, `bronze_mempool_space` with `retry_policy=dg.RetryPolicy(max_retries=2, delay=30, backoff=dg.Backoff.EXPONENTIAL)` and `group_name="bronze"`.
  - `bronze_quality_gate` (`deps=[bronze_truth_social, bronze_binance, bronze_mempool_space]`, `group_name="quality"`): calls `run_bronze_validation`; if `not gate.passed`, calls `write_validation_report(..., bronze_result=gate, silver_result=None, quarantine_counts={})` and raises `dg.Failure`.
  - `@dg.multi_asset(specs=[...7 AssetSpecs...], deps=[bronze_quality_gate], retry_policy=dg.RetryPolicy(max_retries=1, delay=15))` `silver_dbt_models`: calls `run_silver_transform`; if `not transform.success`, calls `write_validation_report(..., transform_error=...)` and raises `dg.Failure`; otherwise yields `dg.MaterializeResult(asset_key=name, metadata={"row_count": ..., "parquet_path": ...})` for each of the 4 Silver and 3 Quarantine tables.
  - `silver_quality_gate` (`deps=[...all 7 Silver/Quarantine asset keys...]`, `group_name="quality"`): calls `run_silver_validation`, reads quarantine Parquet row counts, calls `write_validation_report`, raises `dg.Failure` if `not gate.passed`, else returns `dg.MaterializeResult` with `overall_passed`, `report_json`, `report_html`, and `quarantine_counts`.
  - `full_pipeline_job`, `silver_only_job`, `pipeline_schedule` (`execution_timezone="UTC"`), `pipeline_failure_sensor` (`@dg.run_failure_sensor`), and `defs = dg.Definitions(...)`.
- Re-export `defs` in `etl/orchestration/__init__.py`.

- [ ] **Step 5: Run tests and lint**

Run: `uv run --no-sync pytest tests/etl/test_orchestration.py -v`
Run: `uv run --no-sync ruff check ingestion etl tests`
Run: `uv run --no-sync ruff format --check ingestion etl tests`
Expected: PASS (0 warnings/errors).

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml uv.lock .env.example etl/orchestration tests/etl/test_orchestration.py
git commit -m "feat(etl): add Dagster asset graph, schedule, retries, and failure sensor"
```

---

### Task 2: Docker Setup & Documentation

**Files:**
- Create: `etl/Dockerfile`
- Modify: `docker-compose.yml`
- Modify: `README.md`
- Modify: `etl/README.md`

**Interfaces:**
- Consumes: `etl.orchestration` (`defs`) from Task 1, `ingestion/Dockerfile` pattern
- Produces:
  - `etl/Dockerfile` (Python 3.13-slim + `uv`, installs `--extra ingestion --extra etl --extra orchestration`, runs `uv run --no-sync dagster dev -m etl.orchestration -h 0.0.0.0 -p 3000`)
  - `dagster` service in `docker-compose.yml` (port `3000:3000`, shared `./data:/app/data`, persistent `DAGSTER_HOME=/app/data/dagster`, `STORAGE_URI`/`BRONZE_URI`/`SILVER_URI`/`QUARANTINE_URI`/`GX_REPORTS_DIR`/`DUCKDB_PATH` under `/app/data`)
  - Updated `README.md` and `etl/README.md` with local Dagster UI & Docker instructions and concurrency warning (run either `dagster` or standalone `ingestion`, not both at once)

- [ ] **Step 1: Create `etl/Dockerfile` and add `dagster` service to `docker-compose.yml`**

- Mirror `ingestion/Dockerfile` (`python:3.13-slim`, `uv` binary, `uv sync --frozen --no-dev --extra ingestion --extra etl --extra orchestration`), expose `3000`, set `DAGSTER_HOME=/app/data/dagster`, `CMD ["uv", "run", "--no-sync", "dagster", "dev", "-m", "etl.orchestration", "-h", "0.0.0.0", "-p", "3000"]`.
- Add `dagster` service to `docker-compose.yml` alongside `ingestion` (keeping `ingestion` unchanged, with a clear comment that `dagster` and standalone `ingestion` should not be run simultaneously against `./data/bronze`).

- [ ] **Step 2: Update `README.md` and `etl/README.md`**

- Document `uv sync --extra ingestion --extra etl --extra orchestration`, `uv run dagster dev -m etl.orchestration` (`http://127.0.0.1:3000`), `docker compose up -d --build dagster`, the `full_pipeline_job` / `silver_only_job` jobs, `DAGSTER_CRON_SCHEDULE`, and `ALERT_WEBHOOK_URL`.

- [ ] **Step 3: Run full verification**

Run: `uv run --no-sync dagster definitions validate -m etl.orchestration`
Run: `uv run --no-sync ruff format --check ingestion etl tests`
Run: `uv run --no-sync ruff check ingestion etl tests`
Run: `uv run --no-sync pytest -v -k "not sigint"`
Expected: `dagster definitions validate` exits `0`, ruff clean, all tests PASS.

- [ ] **Step 4: Commit**

```bash
git add etl/Dockerfile docker-compose.yml README.md etl/README.md
git commit -m "feat(etl): add Dagster Docker service and orchestration documentation"
```
