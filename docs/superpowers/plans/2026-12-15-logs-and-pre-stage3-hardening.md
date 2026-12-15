# Ingestion Log Forwarding & Pre-Stage III Hardening Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Forward `ingestion.*` rate-limit warnings, backfill checkpoints, and Truth Social latest-post freshness to Dagster UI Events (#6), and harden `dbt` scoping, run-level clock consistency, and non-destructive GX reporting ahead of Stage III Gold (#9).

**Architecture:** Connector-level progress/freshness logs emit via standard Python `logging` (`ingestion.*`) and are bridged cleanly into Dagster's `context.log` per asset execution via a `try/finally` handler context manager. On the ETL side, `run_silver_transform()` scopes `dbt` invocations to Silver/Quarantine paths, Dagster resolves a single run-level `run_at_utc` per run, and `etl/quality/report.py` persists both per-stage latest reports (`latest_bronze_report.*`, `latest_silver_report.*`) and a `run_id`-merged combined `latest_report.*` without cross-stage overwrites.

**Tech Stack:** Python 3.12, `logging`, `httpx`, `dbt-core` / `dbt-duckdb`, `dagster`, `pytest`, `ruff`.

**Spec:** GitHub issues `#6` (`feat(orchestration): forward ingestion rate-limit logs to Dagster UI Events`) and `#9` (`refactor(etl): prepare dbt selection, run clock, and GX reports for Stage III Gold layer`), plus user refinements approved in chat (checkpoint logs, Truth Social `latest_post_created_at` freshness metric, non-overwriting per-stage + combined GX reports).

## Global Constraints

- Do not break existing CLI (`uv run etl run`, `uv run ingest`) or existing Dagster asset/job names.
- All paths passed to DuckDB/dbt must remain forward-slash POSIX normalized (Windows + Linux/macOS compatible).
- Keep `silver_only_job` and `full_pipeline_job` fast and deterministic; no network calls in tests.
- Every task follows strict RED -> GREEN -> REFACTOR TDD and passes both `uv run pytest` and `uv run ruff check .`.
- Preserve `latest_report.json` / `latest_report.html` backwards compatibility while adding per-stage reports and optional `gold` support.

## Review Focus

1. **Log handler leak on failure or repeated runs:** If `_run_bronze_connector` raises `dg.Failure` or an unhandled exception, the temporary handler attached to `logging.getLogger("ingestion")` must still detach in `finally` so subsequent runs never emit duplicated log lines.
2. **Legacy `_state/truth_social.json` without `last_post_created_at`:** An HTTP `304 Not Modified` against a legacy state file lacking `last_post_created_at` must succeed without `KeyError`, logging `latest_post_created_at=unknown`; a `200 OK` with zero new posts must backfill `last_post_created_at` from the archive payload.
3. **Broken Gold model isolation:** A syntactically valid or deliberately failing model placed under `etl/dbt/models/gold/` must never be executed by `run_silver_transform()`.
4. **30-minute boundary clock drift:** When `_utcnow()` advances across a `:30` boundary between `bronze_quality_gate`, `silver_dbt_models`, and `silver_quality_gate` within a single Dagster run, all three steps must compute the identical `upper_cutoff_utc`.
5. **Cross-run report contamination vs preservation:** Running `silver_quality_gate` under a new `run_id` where `bronze_quality_gate` did not run must NOT merge a stale Bronze result from an older `run_id` into `latest_report.json`, while preserving `latest_bronze_report.{json,html}` untouched on disk.

---

### Task 1: Connector Checkpoint Progress Logs & Truth Social Latest Post Freshness (#6 Part A)

**Files:**
- Modify: `ingestion/sources/truth_social.py:155-255`
- Modify: `ingestion/sources/binance.py:165-190`
- Modify: `ingestion/sources/mempool_space.py:283-317`
- Test: `tests/ingestion/test_truth_social.py`, `tests/ingestion/test_binance.py`, `tests/ingestion/test_mempool_space.py`

**Interfaces:**
- Produces:
  - `TruthSocialConnector.run(...) -> IngestionResult`: persists `"last_post_created_at"` (ISO-8601 UTC string) in `_state/truth_social.json`, sets `result.details["latest_post_created_at"]` (ISO string or `None`), and emits `INFO` log containing `latest_post_created_at=...` on all 3 paths (`304`, `200` no-new-posts, `200` new-posts).
  - `BinanceConnector._ingest_symbol(...)`: emits `INFO` checkpoint log `"binance checkpoint: symbol=%s date=%s records=%d"` inside `_flush_day`.
  - `MempoolSpaceConnector.run(...)`: emits `INFO` checkpoint log `"mempool_space checkpoint: blocks=%d/%d last_block_height=%d"` inside `_flush_buffer`.

- [ ] **Step 1: Write failing tests for Truth Social freshness + Binance/Mempool checkpoint logs**

Add tests:
1. In `tests/ingestion/test_truth_social.py`:
   - `test_truth_social_logs_and_persists_latest_post_created_at`: verify initial `200 OK` writes `last_post_created_at` to state, sets `result.details["latest_post_created_at"]`, and logs `latest_post_created_at=` at `INFO`; subsequent `304 Not Modified` logs the persisted timestamp and returns it in `details["latest_post_created_at"]`; a `304` with legacy state (missing `last_post_created_at`) logs `latest_post_created_at=unknown` and returns `details["latest_post_created_at"] is None`; a `200 OK` with no new posts backfills `last_post_created_at` from payload into state and logs it.
2. In `tests/ingestion/test_binance.py`:
   - `test_binance_logs_checkpoint_on_day_flush`: assert `caplog` at `INFO` contains `"binance checkpoint: symbol=BTCUSDT date="` when a day is flushed.
3. In `tests/ingestion/test_mempool_space.py`:
   - `test_mempool_logs_checkpoint_on_buffer_flush`: assert `caplog` at `INFO` contains `"mempool_space checkpoint: blocks="` with `last_block_height=` when `_flush_buffer` executes.

- [ ] **Step 2: Run targeted tests to verify RED**

Run: `uv run pytest tests/ingestion/test_truth_social.py::test_truth_social_logs_and_persists_latest_post_created_at tests/ingestion/test_binance.py::test_binance_logs_checkpoint_on_day_flush tests/ingestion/test_mempool_space.py::test_mempool_logs_checkpoint_on_buffer_flush -v`
Expected: FAIL (missing `last_post_created_at` / checkpoint log messages).

- [ ] **Step 3: Implement freshness tracking and checkpoint logs**

- In `ingestion/sources/truth_social.py`:
  - Add helper `_format_age(latest_iso: str | None, now: datetime) -> str` returning human-readable age (e.g. `"3.5h"` or `"2.1d"`, or `"unknown"` if `None`/unparseable).
  - Compute `latest_post_iso` from `max(item[1] for item in parsed).isoformat()` when `parsed` is non-empty, falling back to `prev_state.get("last_post_created_at")`.
  - Include `"last_post_created_at"` in `new_state` (when non-null) and `"latest_post_created_at"` in `IngestionResult.details` across all 3 return paths (`304`, `no new posts`, `wrote records`), logging `latest_post_created_at=%s age=%s` at `INFO`.
- In `ingestion/sources/binance.py` inside `_flush_day`: emit `logger.info("binance checkpoint: symbol=%s date=%s records=%d", symbol, date_str, len(rows))` after `state.put_json(...)`.
- In `ingestion/sources/mempool_space.py` inside `_flush_buffer`: compute `target_blocks = end_height - start_height + 1` and emit `logger.info("mempool_space checkpoint: blocks=%d/%d last_block_height=%d", total_records, target_blocks, max_h)` after `state.put_json(...)`.

- [ ] **Step 4: Run tests to verify GREEN**

Run: `uv run pytest tests/ingestion/ -v`
Expected: All ingestion tests PASS.

- [ ] **Step 5: Commit Task 1**

```bash
git add ingestion/sources/truth_social.py ingestion/sources/binance.py ingestion/sources/mempool_space.py tests/ingestion/test_truth_social.py tests/ingestion/test_binance.py tests/ingestion/test_mempool_space.py
git commit -m "feat(ingestion): log backfill checkpoints and Truth Social latest post freshness"
```

---

### Task 2: Forward `ingestion.*` Logs to Dagster UI Events & Expose Freshness Metadata (#6 Part B)

**Files:**
- Modify: `etl/orchestration/definitions.py:1-100`
- Test: `tests/etl/test_orchestration.py`

**Interfaces:**
- Consumes: `IngestionResult.details["latest_post_created_at"]` from Task 1, `logging.getLogger("ingestion")`.
- Produces:
  - `_DagsterForwardingHandler(logging.Handler)` and `@contextmanager def _forward_ingestion_logs(context: AssetExecutionContext, level: int = logging.INFO) -> Iterator[None]` in `etl/orchestration/definitions.py`.
  - `_run_bronze_connector(...)` wraps `connector.run(...)` with `_forward_ingestion_logs(context)` and forwards `latest_post_created_at` into `MaterializeResult.metadata` when present in `result.details`.

- [ ] **Step 1: Write failing tests in `tests/etl/test_orchestration.py`**

Add tests:
1. `test_bronze_asset_forwards_rate_limit_warnings_and_checkpoints_to_dagster_log`:
   - Mock `httpx.MockTransport` for `bronze_binance` returning HTTP `429` (`Retry-After: 0`) on first request then `200 OK` on second request (with `sleep_fn` patched to no-op).
   - Capture Dagster log events from `dg.materialize([bronze_binance], resources={"http_client": client})`.
   - Assert a `WARNING` event contains `"429"` / `"rate limited"` AND an `INFO` event contains `"binance checkpoint:"`.
   - Materialize a second time (and once with a simulated failure) and assert `logging.getLogger("ingestion")` has no lingering `_DagsterForwardingHandler` attached and logs are not duplicated.
2. `test_bronze_truth_social_exposes_latest_post_created_at_metadata_and_log`:
   - Materialize `bronze_truth_social` with mocked HTTP response and assert `latest_post_created_at` appears both in `MaterializeResult.metadata` and in captured Dagster `INFO` log events.

- [ ] **Step 2: Run targeted tests to verify RED**

Run: `uv run pytest tests/etl/test_orchestration.py::test_bronze_asset_forwards_rate_limit_warnings_and_checkpoints_to_dagster_log tests/etl/test_orchestration.py::test_bronze_truth_social_exposes_latest_post_created_at_metadata_and_log -v`
Expected: FAIL (events not forwarded / metadata key missing).

- [ ] **Step 3: Implement `_forward_ingestion_logs` and wire into `_run_bronze_connector`**

- In `etl/orchestration/definitions.py`:
  - Add `_DagsterForwardingHandler(logging.Handler)` mapping record levels (`CRITICAL` -> `context.log.critical`, `ERROR` -> `context.log.error`, `WARNING` -> `context.log.warning`, `INFO` -> `context.log.info`, else `debug`) using formatted `[%(name)s] %(message)s`.
  - Add `@contextmanager def _forward_ingestion_logs(context: AssetExecutionContext, level: int = logging.INFO)`: attach handler to `logging.getLogger("ingestion")`, temporarily ensure effective level allows `level` (saving and restoring previous `logger.level` in `finally`), and remove handler in `finally`.
  - Wrap `connector.run(...)` inside `_run_bronze_connector` with `with _forward_ingestion_logs(context):`.
  - Include `"latest_post_created_at"` in `MaterializeResult.metadata` when `result.details.get("latest_post_created_at")` is not `None`.

- [ ] **Step 4: Run tests to verify GREEN**

Run: `uv run pytest tests/etl/test_orchestration.py -v`
Expected: All orchestration tests PASS.

- [ ] **Step 5: Commit Task 2**

```bash
git add etl/orchestration/definitions.py tests/etl/test_orchestration.py
git commit -m "feat(orchestration): forward ingestion logs and post freshness to Dagster UI"
```

---

### Task 3: Scope `dbt seed` and `dbt run` in `run_silver_transform` (#9 Part A)

**Files:**
- Modify: `etl/transform.py:19-35, 105-145`
- Test: `tests/etl/test_silver_transform.py`

**Interfaces:**
- Produces:
  - `SILVER_DBT_SEEDS: tuple[str, ...] = ("asset_metadata",)`
  - `SILVER_DBT_SELECTORS: tuple[str, ...] = ("path:models/staging", "path:models/silver", "path:models/quarantine")`
  - `_invoke_dbt(runner: dbtRunner, command: str, common_args: list[str], select: Sequence[str] = ()) -> dbtRunnerResult` helper reusable by future `run_gold_transform()`.
  - `run_silver_transform(...)` runs `dbt seed --select asset_metadata` and `dbt run --select path:models/staging path:models/silver path:models/quarantine`.

- [ ] **Step 1: Write failing test in `tests/etl/test_silver_transform.py`**

Add `test_silver_transform_ignores_models_under_gold_directory(synthetic_bronze_dir, tmp_path)`:
- Temporarily create a deliberately broken model file `etl/dbt/models/gold/_dummy_stage3_guard.sql` containing `SELECT * FROM nonexistent_table_that_must_not_run` (cleaned up in `try/finally`, removing empty `models/gold/` directory afterwards).
- Call `run_silver_transform(settings, run_at_utc=run_at)`.
- Assert `res.success is True` and all expected Silver/Quarantine Parquets are produced.

- [ ] **Step 2: Run targeted test to verify RED**

Run: `uv run pytest tests/etl/test_silver_transform.py::test_silver_transform_ignores_models_under_gold_directory -v`
Expected: FAIL (unscoped `dbt run` attempts to build `models/gold/_dummy_stage3_guard.sql` and fails with catalog error).

- [ ] **Step 3: Implement scoped dbt execution in `etl/transform.py`**

- Define `SILVER_DBT_SEEDS` and `SILVER_DBT_SELECTORS`.
- Add `_invoke_dbt(runner, command, common_args, select=())` appending `["--select", *select]` when `select` is non-empty.
- Use `_invoke_dbt` in `run_silver_transform` for `seed` (`SILVER_DBT_SEEDS`) and `run` (`SILVER_DBT_SELECTORS`).

- [ ] **Step 4: Run tests to verify GREEN**

Run: `uv run pytest tests/etl/test_silver_transform.py -v`
Expected: All transform tests PASS.

- [ ] **Step 5: Commit Task 3**

```bash
git add etl/transform.py tests/etl/test_silver_transform.py
git commit -m "refactor(etl): scope dbt seed and run in silver transform for Stage III Gold"
```

---

### Task 4: Non-Destructive Per-Stage & Run-Merged GX Reports (#9 Part B)

**Files:**
- Modify: `etl/quality/report.py`
- Modify: `etl/quality/__init__.py`
- Test: `tests/etl/test_quality_gates.py`

**Interfaces:**
- Produces in `etl/quality/report.py` (re-exported in `etl/quality/__init__.py`):
  - `gate_result_from_dict(data: dict[str, Any]) -> GateResult` (clean deserialization of persisted stage JSON back to `GateResult` / `TableValidationResult` / `CheckResult`).
  - `save_stage_report(reports_dir: Path | str, *, stage: Literal["bronze", "silver", "gold"], result: GateResult, run_at_utc: datetime, run_id: str | None = None, quarantine_counts: dict[str, int] | None = None) -> tuple[Path, Path]` — writes `latest_<stage>_report.json` and `latest_<stage>_report.html` (never touches other stages' `latest_<other>_report.*`), and when `run_id` is provided also writes a stage snapshot under `runs/<run_id>/<stage>.json`.
  - `load_run_stage_result(reports_dir: Path | str, *, run_id: str, stage: Literal["bronze", "silver", "gold"]) -> GateResult | None` — loads a stage's `GateResult` from `runs/<run_id>/<stage>.json` (returns `None` if missing or invalid).
  - `write_validation_report(..., gold_result: GateResult | None = None)` — keeps full backwards compatibility, renders optional Gold Quality Gate section when `gold_result` is provided, and also updates per-stage `latest_<stage>_report.{json,html}` for every non-`None` stage passed in.

- [ ] **Step 1: Write failing tests in `tests/etl/test_quality_gates.py`**

Add tests:
1. `test_save_stage_report_does_not_overwrite_other_stages_and_merges_by_run_id`:
   - Call `save_stage_report(..., stage="bronze", result=bronze_gate, run_at_utc=run_at, run_id="run-1")`.
   - Assert `latest_bronze_report.json` and `latest_bronze_report.html` exist; `latest_silver_report.json` does not.
   - Load back via `load_run_stage_result(..., run_id="run-1", stage="bronze")` and assert equality with `bronze_gate`.
   - Call `load_run_stage_result(..., run_id="run-2", stage="bronze")` and assert `None` (no cross-run contamination).
   - Call `write_validation_report(..., bronze_result=loaded_bronze, silver_result=silver_gate, quarantine_counts=..., run_at_utc=run_at)`.
   - Assert `latest_report.json` has both `bronze.passed == True` and `silver.passed == True`, `latest_report.html` contains both Bronze and Silver tables, and both `latest_bronze_report.json` and `latest_silver_report.json` exist with valid content.
   - Verify a subsequent `save_stage_report(..., stage="silver", ...)` leaves `latest_bronze_report.json` untouched.

- [ ] **Step 2: Run targeted test to verify RED**

Run: `uv run pytest tests/etl/test_quality_gates.py::test_save_stage_report_does_not_overwrite_other_stages_and_merges_by_run_id -v`
Expected: FAIL (`ImportError` for `save_stage_report` / `load_run_stage_result`).

- [ ] **Step 3: Implement per-stage reports, run-scoped persistence, and optional Gold section**

- Implement `gate_result_from_dict`, `save_stage_report`, `load_run_stage_result`, and extend `write_validation_report` / `_render_html` in `etl/quality/report.py` (with optional `gold_result: GateResult | None = None`; include `"gold"` key in JSON only when `gold_result is not None` or keep `None`? Keep `"gold": asdict(gold_result)` only when `gold_result is not None` or always `None` — let's check existing tests in `tests/etl/test_quality_gates.py` and `tests/etl/test_cli.py` so zero existing assertions break).
- Re-export `save_stage_report` and `load_run_stage_result` from `etl/quality/__init__.py`.

- [ ] **Step 4: Run tests to verify GREEN**

Run: `uv run pytest tests/etl/test_quality_gates.py tests/etl/test_cli.py -v`
Expected: All quality gate and CLI tests PASS.

- [ ] **Step 5: Commit Task 4**

```bash
git add etl/quality/report.py etl/quality/__init__.py tests/etl/test_quality_gates.py
git commit -m "feat(quality): support non-destructive per-stage and run-merged GX reports"
```

---

### Task 5: Consistent Run-Level Clock & Non-Destructive GX Wiring in Dagster (#9 Part C)

**Files:**
- Modify: `etl/orchestration/definitions.py:40-290`
- Test: `tests/etl/test_orchestration.py`

**Interfaces:**
- Consumes: `save_stage_report`, `load_run_stage_result`, `write_validation_report` from Task 4.
- Produces:
  - `_resolve_run_at_utc(context: AssetExecutionContext) -> datetime`: returns a single UTC timestamp shared by all steps within the same Dagster run (resolved from `context.instance.get_run_record_by_id(context.run_id)` creation/start timestamp when available, cached per `run_id` in-process for ephemeral/in-memory runs where `create_timestamp` may be absent or mocked, falling back to `_utcnow()`).
  - `bronze_quality_gate`: always calls `save_stage_report(..., stage="bronze", run_id=context.run_id)` on PASS and FAIL; on FAIL also writes `latest_report.{json,html}`.
  - `silver_dbt_models`: loads `bronze_result` for `context.run_id` if transform fails so failure report includes Bronze PASS + transform error.
  - `silver_quality_gate`: saves `latest_silver_report.{json,html}`, loads `bronze_result = load_run_stage_result(..., run_id=context.run_id, stage="bronze")`, and writes combined `latest_report.{json,html}` with both `bronze` and `silver` populated.

- [ ] **Step 1: Write failing tests in `tests/etl/test_orchestration.py`**

Add/update tests:
1. `test_silver_only_job_preserves_bronze_and_silver_reports_without_overwriting`:
   - Run `silver_only_job.execute_in_process()` on `synthetic_bronze_dir`.
   - Assert `latest_bronze_report.json`, `latest_bronze_report.html`, `latest_silver_report.json`, `latest_silver_report.html`, `latest_report.json`, and `latest_report.html` all exist.
   - Assert `latest_report.json` has `payload["bronze"]["passed"] is True` AND `payload["silver"]["passed"] is True` (no `"bronze": null`!).
   - Assert `bronze_quality_gate` materialization metadata includes `report_json` and `report_html`.
2. `test_dagster_run_uses_consistent_cutoff_across_30m_boundary`:
   - Monkeypatch `_utcnow` to return `2025-01-20 12:29:55 UTC` on first call and `2025-01-20 12:30:05 UTC` on subsequent calls (crossing a 30-minute slot boundary mid-run!).
   - Spy on `run_bronze_validation`, `run_silver_transform`, and `run_silver_validation` `run_at_utc` arguments during `silver_only_job.execute_in_process()`.
   - Assert all three received the exact same `run_at_utc` (hence identical `upper_cutoff_utc`).
3. `test_standalone_silver_gate_does_not_contaminate_or_delete_bronze_report`:
   - Seed `latest_bronze_report.json` from an older run (`run_id="old-run"`), then execute `silver_quality_gate` alone under a new run.
   - Assert `latest_bronze_report.json` is still intact on disk, while `latest_report.json` for the standalone Silver run has `bronze is None` and `silver["passed"] is True` (no stale Bronze merged from `old-run`).

- [ ] **Step 2: Run targeted tests to verify RED**

Run: `uv run pytest tests/etl/test_orchestration.py::test_silver_only_job_preserves_bronze_and_silver_reports_without_overwriting tests/etl/test_orchestration.py::test_dagster_run_uses_consistent_cutoff_across_30m_boundary tests/etl/test_orchestration.py::test_standalone_silver_gate_does_not_contaminate_or_delete_bronze_report -v`
Expected: FAIL (currently `bronze` is `None` in `latest_report.json`, per-stage reports missing, `_utcnow()` drifts across steps).

- [ ] **Step 3: Implement `_resolve_run_at_utc` and per-stage + merged GX report calls in `etl/orchestration/definitions.py`**

- Add `_RUN_CLOCK_CACHE: dict[str, datetime] = {}` (bounded / simple LRU or keyed by `run_id`) and `_resolve_run_at_utc(context)`:
  - If `context.run_id` is in `_RUN_CLOCK_CACHE`, return cached timestamp.
  - Otherwise query `context.instance.get_run_record_by_id(context.run_id)` (wrapped in defensive `try/except`) to get `create_timestamp` ONLY when `_utcnow` has not been monkeypatched — wait: notice existing tests monkeypatch `orch_defs._utcnow` to `fixed_run_at`! Using `context.instance`'s real wall-clock `create_timestamp` would IGNORE `monkeypatch.setattr(orch_defs, "_utcnow", lambda: fixed_run_at)` and break existing tests!
  - **Clean solution that works identically in production AND tests:** store the run's clock on the Dagster run tag / run cache: check `_RUN_CLOCK_CACHE[run_id]` first; on miss, if `run_tags` has `"pdf/run_at_utc"` parse it, else call `_utcnow()`, persist it in `_RUN_CLOCK_CACHE[run_id]` AND (when `context.instance` supports `add_run_tags`) write `{"pdf/run_at_utc": run_at.isoformat()}` onto the Dagster run! That way:
    - Across separate subprocesses in production Dagster (multi-process executor), every step reads the exact same `pdf/run_at_utc` tag from the Dagster run record in SQLite!
    - In-process tests with `monkeypatch.setattr(orch_defs, "_utcnow", ...)` immediately honor the monkeypatched `_utcnow()` on the first step and freeze that exact timestamp for every subsequent step in the same run!
- Update `bronze_quality_gate`, `silver_dbt_models`, and `silver_quality_gate` to use `_resolve_run_at_utc(context)` and `save_stage_report` / `load_run_stage_result`.

- [ ] **Step 4: Run full test suite & linter to verify GREEN**

Run: `uv run pytest -v && uv run ruff check .`
Expected: 100% tests PASS, 0 ruff errors.

- [ ] **Step 5: Commit Task 5**

```bash
git add etl/orchestration/definitions.py tests/etl/test_orchestration.py
git commit -m "refactor(orchestration): unify Dagster run clock and preserve per-stage GX reports"
```
