# Silver Layer (`dbt-duckdb`), Quarantine & Great Expectations Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the Stage II Parquet-first Silver layer (`dbt-core` + `dbt-duckdb`), Quarantine outputs, and Bronze/Silver `Great Expectations` quality gates with HTML/JSON validation reporting and a clean `etl` CLI.

**Architecture:** `etl/config.py` validates shared `ENV` settings and computes a deterministic half-open UTC window `[backfill_start_utc, upper_cutoff_utc)`. `etl/dbt/` reads Bronze Parquet directly via DuckDB and materializes cleaned Silver and Quarantine tables as `external` Parquet under `SILVER_URI` and `QUARANTINE_URI` with lightweight views in `DUCKDB_PATH`. `etl/quality/` runs `Great Expectations` gates before and after `dbt` and writes JSON + HTML reports under `GX_REPORTS_DIR`, orchestrated by `etl/cli.py` (which PR #3 Dagster assets will import).

**Tech Stack:** Python 3.12+ (`uv`), `duckdb`, `dbt-core`, `dbt-duckdb`, `great-expectations`, `pandas`, `pyarrow`, `pydantic-settings`, `pytest`, `ruff`.

**Spec:** `docs/superpowers/specs/2026-12-12-silver-and-data-quality-design.md`

## Global Constraints

- All Silver and Quarantine models materialize as `external` Parquet (`materialized='external'`, `format='parquet'`) under `SILVER_URI` / `QUARANTINE_URI`; `DUCKDB_PATH` (`./data/pdf.duckdb`) stores only lightweight views + `asset_metadata` seed (no duplicated table storage).
- All paths passed to DuckDB/dbt must be normalized to forward slashes (`/`) for Windows and Linux compatibility.
- Unified half-open UTC window across all 3 sources: `[BACKFILL_START_DATE 00:00:00 UTC, floor(run_at_utc - INGESTION_LAG_MINUTES, SILVER_CANDLE_INTERVAL))`.
- Bronze Parquet layouts: `binance/interval=<BINANCE_INTERVAL>/symbol=*/date=*/klines_*.parquet`, `truth_social/date=*/posts_*.parquet`, `mempool_space/date=*/blocks_*.parquet`.
- Empty Bitcoin blocks (`tx_count = 1`) are preserved in Silver with `is_empty_block = TRUE`; completely empty Truth Social posts (`content` blank AND empty `media`) are routed to Quarantine.
- Keep `ingestion/` untouched and passing (`uv run --no-sync pytest -v -k "not sigint"`, `ruff check`, `ruff format --check`).

## Review Focus

1. **Invalid or non-divisible `SILVER_CANDLE_INTERVAL` vs `BINANCE_INTERVAL`:** e.g. `15m -> 5m` or `15m -> 20m` must raise `ValidationError` before touching DuckDB (pinned in Task 1 tests).
2. **Windows backslash paths in `ENV` (`.\data\bronze`, `C:\...\silver`):** must normalize to POSIX forward-slash paths for DuckDB `read_parquet` and `COPY TO` (pinned in Task 1 & Task 2 tests).
3. **Mempool blocks with `extras_json = NULL` or missing `feeRange`/`medianFee` keys (plus empty BTC blocks `tx_count = 1`):** must stay in `silver_mempool_blocks` (not quarantined), and `silver_mempool_buckets` must emit `'Unknown'` for fee-dependent regimes and `FALSE` for `is_settlement_bottleneck` (pinned in Task 2 tests).
4. **Bronze GX gate failure in `etl run`:** must abort BEFORE invoking `dbt` transforms, still write `latest_report.json` + `latest_report.html` reflecting the failure, and exit with status `1` (pinned in Task 4 tests).

---

### Task 1: ETL Dependencies, Configuration & Synthetic Bronze Fixtures

**Files:**
- Modify: `pyproject.toml:9-27`
- Modify: `.env.example:1-24`
- Create: `etl/config.py`
- Create: `tests/etl/__init__.py`
- Create: `tests/etl/conftest.py`
- Test: `tests/etl/test_config.py`

**Interfaces:**
- Consumes: `ingestion.config.interval_to_ms` (or shared `SUPPORTED_BINANCE_INTERVALS` from `ingestion.config`)
- Produces:
  - `SUPPORTED_SILVER_INTERVALS: tuple[str, ...] = ("1m", "5m", "15m", "30m", "1h", "4h", "1d")`
  - `EtlSettings(BaseSettings)` in `etl/config.py` with fields:
    - `bronze_uri: str` (env `BRONZE_URI`, fallback to `STORAGE_URI`, default `"./data/bronze"`)
    - `silver_uri: str = "./data/silver"`
    - `quarantine_uri: str = "./data/quarantine"`
    - `gx_reports_dir: str = "./data/reports/gx"`
    - `duckdb_path: str = "./data/pdf.duckdb"`
    - `binance_interval: str = "1m"`
    - `silver_candle_interval: str = "30m"`
    - `backfill_start_date: date = date(2025, 1, 18)`
    - `ingestion_lag_minutes: int = Field(default=60, ge=0)`
  - Methods on `EtlSettings`:
    - `backfill_start_utc(self) -> datetime`
    - `upper_cutoff_utc(self, run_at_utc: datetime | None = None) -> datetime`
    - `expected_candles_per_bucket(self) -> int`
    - `bronze_posix(self) -> str`, `silver_posix(self) -> str`, `quarantine_posix(self) -> str`, `duckdb_posix(self) -> str`
    - `dbt_vars(self, run_at_utc: datetime | None = None, *, has_binance: bool = True, has_truth_social: bool = True, has_mempool: bool = True) -> dict[str, Any]`
  - Shared pytest fixture `synthetic_bronze_dir(tmp_path)` in `tests/etl/conftest.py` writing realistic Bronze Parquet files (valid + duplicate + quarantina-able + empty BTC block) using the exact Arrow schemas from `ingestion/sources/`.

- [ ] **Step 1: Add `[project.optional-dependencies] etl` and `etl` CLI script to `pyproject.toml`, sync with `uv`, and update `.env.example`**

In `pyproject.toml`:
- Set `etl = ["duckdb>=1.1", "dbt-core>=1.9", "dbt-duckdb>=1.9", "great-expectations>=1.3", "pandas>=2.2", "pyarrow>=18.0", "pydantic-settings>=2.6"]`.
- Add `etl = "etl.cli:main"` under `[project.scripts]`.
- Run `uv sync --extra ingestion --extra etl` to verify lock & environment resolution.
- Append `BRONZE_URI`, `SILVER_URI`, `QUARANTINE_URI`, `GX_REPORTS_DIR`, `DUCKDB_PATH`, `SILVER_CANDLE_INTERVAL=30m` to `.env.example`.

- [ ] **Step 2: Write failing config tests in `tests/etl/test_config.py`**

```python
def test_etl_settings_defaults_and_storage_uri_fallback(monkeypatch):
    monkeypatch.delenv("BRONZE_URI", raising=False)
    monkeypatch.setenv("STORAGE_URI", r".\custom\bronze")
    s = EtlSettings(_env_file=None)
    assert s.bronze_posix() == "./custom/bronze"
    assert s.silver_candle_interval == "30m"
    assert s.expected_candles_per_bucket() == 30

def test_etl_settings_rejects_non_divisible_or_smaller_silver_interval():
    with pytest.raises(ValidationError):
        EtlSettings(_env_file=None, binance_interval="15m", silver_candle_interval="5m")
    with pytest.raises(ValidationError):
        EtlSettings(_env_file=None, binance_interval="15m", silver_candle_interval="20m")

def test_upper_cutoff_floors_to_silver_interval_utc():
    s = EtlSettings(_env_file=None, silver_candle_interval="30m", ingestion_lag_minutes=60)
    run_at = datetime(2025, 1, 20, 14, 47, 12, tzinfo=UTC)
    assert s.upper_cutoff_utc(run_at) == datetime(2025, 1, 20, 13, 30, 0, tzinfo=UTC)

def test_windows_backslash_paths_normalize_to_posix():
    s = EtlSettings(
        _env_file=None,
        bronze_uri=r"C:\data\bronze\\",
        silver_uri=r".\data\silver",
        quarantine_uri=r".\data\quarantine",
        duckdb_path=r".\data\pdf.duckdb",
    )
    assert "\\" not in s.bronze_posix() and not s.bronze_posix().endswith("/")
    assert s.silver_posix() == "./data/silver"
    assert s.duckdb_posix() == "./data/pdf.duckdb"
```

- [ ] **Step 3: Run test to verify it fails**

Run: `uv run --no-sync pytest tests/etl/test_config.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'etl.config'`.

- [ ] **Step 4: Implement `etl/config.py` and `tests/etl/conftest.py`**

- Implement `EtlSettings` in `etl/config.py` (using `Path`/`str.replace("\\", "/")` normalization, `BACKFILL_START_DATE` validator matching `ingestion/config.py`, `model_validator` checking `silver_candle_interval in SUPPORTED_SILVER_INTERVALS`, `silver_ms >= bronze_ms`, and `silver_ms % bronze_ms == 0`, and `BRONZE_URI` fallback to `os.environ.get("STORAGE_URI", "./data/bronze")`).
- Implement `tests/etl/conftest.py` providing `synthetic_bronze_dir(tmp_path)` returning `(bronze_dir, fixed_run_at_utc)` with:
  - Binance `1m` (`BTCUSDT`, `TRUMPUSDT`): 1 full `30m` bucket (30 candles), 1 partial historical gap bucket (2 candles), 1 trailing bucket after `upper_cutoff_utc`, 1 duplicate `(symbol, open_time_ms)` with newer `ingested_at`, and 2 bad candles (`high < low`, unknown symbol `DOGEUSDT`).
  - Truth Social: 2 posts in the same `30m` slot (testing `is_first_in_slot`), 1 `ReTruth`, 1 `Media_Only`, 1 `URL_Only`, 1 duplicate `id`, 1 completely empty post (`content=""`, `media=[]`), 1 post after `upper_cutoff_utc`.
  - Mempool.space: 2 normal blocks in the same `30m` slot with `extras_json` (`medianFee`, `feeRange`, `avgFeeRate`, `totalFees`), 1 empty block (`tx_count=1`, `weight=2024`), 1 block with `extras_json=None` in its own slot, 1 duplicate `height`, 2 bad blocks (`weight=4_500_000`, malformed `extras_json="{bad"`), and 1 block after `upper_cutoff_utc`.

- [ ] **Step 5: Run tests and lint**

Run: `uv run --no-sync pytest tests/etl/test_config.py -v`
Run: `uv run --no-sync ruff check etl tests/etl`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml uv.lock .env.example etl/config.py tests/etl/__init__.py tests/etl/conftest.py tests/etl/test_config.py
git commit -m "feat(etl): add etl dependencies, settings, and synthetic bronze fixtures"
```

---

### Task 2: `dbt-duckdb` Silver & Quarantine Models, `dbt test`, and Python Runner

**Files:**
- Create: `etl/dbt/dbt_project.yml`
- Create: `etl/dbt/profiles.yml`
- Create: `etl/dbt/seeds/asset_metadata.csv`
- Create: `etl/dbt/seeds/schema.yml`
- Create: `etl/dbt/models/staging/stg_binance_klines.sql`
- Create: `etl/dbt/models/staging/stg_truth_social_posts.sql`
- Create: `etl/dbt/models/staging/stg_mempool_blocks.sql`
- Create: `etl/dbt/models/quarantine/quarantine_binance_candles.sql`
- Create: `etl/dbt/models/quarantine/quarantine_truth_social_posts.sql`
- Create: `etl/dbt/models/quarantine/quarantine_mempool_blocks.sql`
- Create: `etl/dbt/models/silver/silver_binance_candles.sql`
- Create: `etl/dbt/models/silver/silver_truth_social_posts.sql`
- Create: `etl/dbt/models/silver/silver_mempool_blocks.sql`
- Create: `etl/dbt/models/silver/silver_mempool_buckets.sql`
- Create: `etl/dbt/models/silver/schema.yml`
- Create: `etl/dbt/tests/assert_binance_ohlc_invariants.sql`
- Create: `etl/dbt/tests/assert_mempool_weight_limit.sql`
- Create: `etl/dbt/tests/assert_truth_social_no_empty_posts.sql`
- Create: `etl/transform.py`
- Test: `tests/etl/test_silver_transform.py`

**Interfaces:**
- Consumes: `EtlSettings` from `etl/config.py`
- Produces:
  - `TransformResult(dataclass)` in `etl/transform.py`: `success: bool`, `silver_files: dict[str, Path]`, `quarantine_files: dict[str, Path]`, `silver_row_counts: dict[str, int]`, `quarantine_row_counts: dict[str, int]`, `dbt_test_passed: bool`, `error: str | None = None`
  - `discover_bronze_sources(settings: EtlSettings) -> dict[str, list[Path]]` (globs only PR #1 Bronze paths: `binance/interval=<interval>/symbol=*/date=*/klines_*.parquet`, `truth_social/date=*/posts_*.parquet`, `mempool_space/date=*/blocks_*.parquet`)
  - `run_silver_transform(settings: EtlSettings, run_at_utc: datetime | None = None) -> TransformResult`
  - External Parquet outputs:
    - `<SILVER_URI>/silver_binance_candles.parquet`
    - `<SILVER_URI>/silver_truth_social_posts.parquet`
    - `<SILVER_URI>/silver_mempool_blocks.parquet`
    - `<SILVER_URI>/silver_mempool_buckets.parquet`
    - `<QUARANTINE_URI>/quarantine_binance_candles.parquet`
    - `<QUARANTINE_URI>/quarantine_truth_social_posts.parquet`
    - `<QUARANTINE_URI>/quarantine_mempool_blocks.parquet`

- [ ] **Step 1: Write failing end-to-end Silver transform tests in `tests/etl/test_silver_transform.py`**

```python
def test_silver_transform_end_to_end_and_quarantine(synthetic_bronze_dir, tmp_path):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = EtlSettings(
        _env_file=None,
        bronze_uri=str(bronze_dir),
        silver_uri=str(tmp_path / "silver"),
        quarantine_uri=str(tmp_path / "quarantine"),
        duckdb_path=str(tmp_path / "pdf.duckdb"),
    )
    res = run_silver_transform(settings, run_at_utc=run_at)
    assert res.success is True
    assert res.dbt_test_passed is True
    # Binance: 1 full 30m bucket (is_complete_bucket=True, candle_count=30) + 1 gap bucket (is_complete_bucket=False, candle_count=2); 2 quarantined; trailing excluded; duplicate collapsed
    # Truth Social: valid posts include Original, ReTruth, Media_Only, URL_Only; 1 empty post quarantined; trailing excluded; is_first_in_slot marks exactly 1 per slot
    # Mempool: empty block (tx_count=1, is_empty_block=True) preserved; extras_json=None kept with 'Unknown' bucket regime; 2 bad blocks quarantined; trailing excluded
    assert res.quarantine_row_counts["quarantine_binance_candles"] == 2
    assert res.quarantine_row_counts["quarantine_truth_social_posts"] == 1
    assert res.quarantine_row_counts["quarantine_mempool_blocks"] == 2

def test_silver_transform_is_idempotent_on_rerun(synthetic_bronze_dir, tmp_path):
    # Running run_silver_transform twice yields identical row counts and 0 duplicates.

def test_silver_transform_supports_custom_env_interval(synthetic_bronze_dir, tmp_path):
    # Setting silver_candle_interval="5m" aggregates 30 1m candles into 6 5m buckets (expected_candle_count=5).

def test_silver_transform_handles_missing_bronze_source_gracefully(synthetic_bronze_dir, tmp_path):
    # Removing mempool_space/ still succeeds and writes empty typed silver_mempool_*.parquet and quarantine_mempool_blocks.parquet.
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run --no-sync pytest tests/etl/test_silver_transform.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'etl.transform'`.

- [ ] **Step 3: Create `etl/dbt/` project, seed, staging/quarantine/silver models, and `dbt test` suite**

- `etl/dbt/profiles.yml`: DuckDB target reading `path: "{{ env_var('PDF_DUCKDB_PATH', './data/pdf.duckdb') }}"` (plus `settings: {TimeZone: 'UTC'}`).
- `etl/dbt/dbt_project.yml`: default `vars` for paths, window bounds, `bronze_interval_ms`, `silver_interval_ms`, `expected_candles_per_bucket`, `has_binance`, `has_truth_social`, `has_mempool`, and profiling thresholds (`mempool_fee_p25: 1.0`, `mempool_fee_p75: 2.0`, `mempool_fee_p95: 4.0`, `mempool_weight_p25: 3993039`, `mempool_weight_p75: 3994080`). Configure `staging` as `view`, `silver` and `quarantine` as `materialized: external`, `format: parquet` with per-model `location` pointing to `<silver_uri>/<model>.parquet` and `<quarantine_uri>/<model>.parquet`.
- `etl/dbt/seeds/asset_metadata.csv` + `schema.yml`: 5 canonical rows (`BTC`, `ETH`, `SOL`, `XRP`, `TRUMP`) with `asset_id (1..5)`, `asset_symbol`, `trading_pair`, `asset_name`, `asset_category`, `market_cap_tier`, `launch_year`, `volatility_profile`.
- Staging models (`stg_*.sql`): when `var('has_<source>')` is false, emit a `WHERE FALSE` typed empty query with exact Bronze columns; otherwise `read_parquet('<bronze_uri>/...', hive_partitioning=true)` and deduplicate via `QUALIFY ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY ingested_at DESC) = 1`.
- Quarantine models (`quarantine_*.sql`): implement every quarantine predicate from Spec Section 2 (Goal 3) with explicit `quarantine_reason` string.
- Silver models (`silver_*.sql`): implement every column, cast, lossless OHLCV aggregation (`arg_min`/`arg_max`/`MAX`/`MIN`/`SUM`), Truth Social `post_type`/`content_format`/`linked_domain`/`is_first_in_slot`, Mempool `extras_json` JSON extraction (`json_extract` guarded by `json_valid`), `is_empty_block`, and `silver_mempool_buckets` regime bands per Spec Section 2 & Section 4.
- `etl/dbt/models/silver/schema.yml` + `etl/dbt/tests/*.sql`: `not_null`, `unique` (including composite key `(asset_symbol, slot_start_utc)`), `accepted_values`, `relationships` to `asset_metadata`, OHLC bounds, `weight_wu <= 4_000_000`, and 0 empty Truth Social posts.

- [ ] **Step 4: Implement `etl/transform.py`**

- Implement `discover_bronze_sources(settings)` and `run_silver_transform(settings, run_at_utc=None)` creating output directories (`silver_uri`, `quarantine_uri`, `duckdb_path.parent`), setting `PDF_DUCKDB_PATH`, running `dbt seed`, `dbt run`, and `dbt test` via `dbt.cli.main.dbtRunner` with `--project-dir`, `--profiles-dir`, and `--vars`, then reading Parquet row counts via `pyarrow.parquet.read_metadata`.

- [ ] **Step 5: Run tests and lint**

Run: `uv run --no-sync pytest tests/etl/test_silver_transform.py -v`
Run: `uv run --no-sync ruff check etl tests/etl`
Expected: PASS (all `dbt` models build, `dbt test` passes, all pytest assertions pass).

- [ ] **Step 6: Commit**

```bash
git add etl/dbt etl/transform.py tests/etl/test_silver_transform.py
git commit -m "feat(etl): add dbt-duckdb silver and quarantine models with dbt tests"
```

---

### Task 3: Great Expectations Bronze & Silver Gates and HTML/JSON Report

**Files:**
- Create: `etl/quality/__init__.py`
- Create: `etl/quality/gates.py`
- Create: `etl/quality/report.py`
- Test: `tests/etl/test_quality_gates.py`

**Interfaces:**
- Consumes: `EtlSettings` from `etl/config.py`, `discover_bronze_sources` and `run_silver_transform` from `etl/transform.py`
- Produces:
  - `ExpectationCheck(dataclass)`: `expectation_type: str`, `column: str | None`, `success: bool`, `severity: Literal["critical", "warning"]`, `details: str`
  - `TableGateResult(dataclass)`: `table_name: str`, `row_count: int`, `passed: bool`, `checks: list[ExpectationCheck]`
  - `GateResult(dataclass)`: `stage: Literal["bronze", "silver"]`, `passed: bool`, `tables: list[TableGateResult]`, `warnings: list[str]`, `errors: list[str]`
  - `run_bronze_validation(settings: EtlSettings, run_at_utc: datetime | None = None, *, allow_missing_sources: bool = False) -> GateResult`
  - `run_silver_validation(settings: EtlSettings, run_at_utc: datetime | None = None, *, allow_missing_sources: bool = False) -> GateResult`
  - `write_validation_report(reports_dir: Path | str, *, bronze_result: GateResult | None, silver_result: GateResult | None, quarantine_counts: dict[str, int], run_at_utc: datetime) -> tuple[Path, Path]` (returns `(latest_json_path, latest_html_path)`, also writes timestamped JSON)

- [ ] **Step 1: Write failing quality gate & report tests in `tests/etl/test_quality_gates.py`**

```python
def test_bronze_and_silver_gx_gates_pass_on_synthetic_data(synthetic_bronze_dir, tmp_path):
    # Bronze gate passes (logs warning for 1 empty Truth Social post & 2 bad Binance/Mempool rows without failing).
    # After run_silver_transform, Silver gate passes all critical expectations.
    # write_validation_report creates latest_report.json, timestamped json, and latest_report.html containing table names and quarantine counts.

def test_bronze_gate_fails_on_missing_source_by_default_and_skips_when_allowed(synthetic_bronze_dir, tmp_path):
    # Removing mempool_space/: allow_missing_sources=False -> passed is False; allow_missing_sources=True -> passed is True with warning.

def test_bronze_gate_fails_on_missing_required_column(synthetic_bronze_dir, tmp_path):
    # Overwriting a Bronze Binance parquet without 'open_time_ms' -> bronze_result.passed is False.

def test_silver_gate_fails_on_injected_violation(synthetic_bronze_dir, tmp_path):
    # After transform, injecting weight_wu=4_500_000 into silver_mempool_blocks.parquet -> silver_result.passed is False.
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run --no-sync pytest tests/etl/test_quality_gates.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'etl.quality'`.

- [ ] **Step 3: Implement `etl/quality/gates.py` and `etl/quality/report.py`**

- Use `great_expectations` ephemeral context (`gx.get_context(mode="ephemeral")`) with `context.data_sources.add_pandas(...)` validating DataFrames loaded from Bronze/Silver Parquet (via `pyarrow.parquet` / `duckdb` using `discover_bronze_sources`).
- **Bronze Gate:** check source presence (fail unless `allow_missing_sources=True`), readable Parquet, required columns (`ExpectTableColumnsToMatchSet` / `ExpectColumnToExist`), non-null keys (`id`, `height`, `open_time_ms`). Record expected row-level anomalies (empty Truth Social posts, `weight > 4_000_000`, invalid OHLC strings) as `severity="warning"` entries so they appear in the report without blocking Silver.
- **Silver Gate:** validate all 4 Silver Parquet tables using GX expectations:
  - `silver_binance_candles`: `not_null` required columns, unique `(asset_symbol, slot_start_utc)`, `open_price > 0`, `low_price <= open_price/close_price <= high_price`, volumes/trades `>= 0`.
  - `silver_truth_social_posts`: `not_null` required columns, unique `truth_post_id`, `post_type` in `("Original", "ReTruth")`, `content_format` in `("Text_Only", "Media_And_Text", "Media_Only", "URL_Only")`, 0 empty posts (`content_clean == ""` and `has_media == False`).
  - `silver_mempool_blocks`: `not_null` required columns, unique `block_height`, `tx_count >= 1`, `weight_wu <= 4_000_000` (when non-null).
  - `silver_mempool_buckets`: `not_null` required columns, unique `slot_start_utc`, `block_count >= 1`, accepted enum sets for `fee_regime`, `block_utilization_band`, `congestion_level`.
- **`etl/quality/report.py`:** serialize results + quarantine counts to `<GX_REPORTS_DIR>/report_<timestamp>.json`, `<GX_REPORTS_DIR>/latest_report.json`, and self-contained `<GX_REPORTS_DIR>/latest_report.html` (clean HTML table with pass/fail badges, check breakdown, warnings, and quarantine counts).

- [ ] **Step 4: Run tests and lint**

Run: `uv run --no-sync pytest tests/etl/test_quality_gates.py -v`
Run: `uv run --no-sync ruff check etl tests/etl`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add etl/quality tests/etl/test_quality_gates.py
git commit -m "feat(etl): add Great Expectations bronze/silver gates and HTML/JSON reports"
```

---

### Task 4: ETL CLI Pipeline Runner & Documentation

**Files:**
- Create: `etl/cli.py`
- Modify: `etl/README.md`
- Modify: `README.md`
- Test: `tests/etl/test_cli.py`

**Interfaces:**
- Consumes: `EtlSettings` (`etl/config.py`), `run_silver_transform` (`etl/transform.py`), `run_bronze_validation`, `run_silver_validation`, `write_validation_report` (`etl/quality/`)
- Produces:
  - `PipelineResult(dataclass)` in `etl/cli.py`: `success: bool`, `bronze_gate: GateResult`, `transform: TransformResult | None`, `silver_gate: GateResult | None`, `report_json: Path`, `report_html: Path`
  - `run_etl_pipeline(settings: EtlSettings, run_at_utc: datetime | None = None, *, allow_missing_sources: bool = False) -> PipelineResult`
  - `main(argv: Sequence[str] | None = None) -> int` supporting:
    - `etl run [--allow-missing-sources]`
    - `etl transform`
    - `etl validate --stage {bronze,silver,all} [--allow-missing-sources]`

- [ ] **Step 1: Write failing CLI tests in `tests/etl/test_cli.py`**

```python
def test_cli_run_end_to_end_returns_zero_and_writes_reports(synthetic_bronze_dir, tmp_path, monkeypatch):
    # Sets BRONZE_URI, SILVER_URI, QUARANTINE_URI, GX_REPORTS_DIR, DUCKDB_PATH; invokes main(["run"]) with fixed clock -> returns 0, Silver Parquets and latest_report.html exist.

def test_cli_run_aborts_before_transform_when_bronze_gate_fails(synthetic_bronze_dir, tmp_path, monkeypatch):
    # Deletes mempool_space/, invokes main(["run"]) without --allow-missing-sources -> returns 1, Silver dir remains empty, latest_report.json records bronze failure.

def test_cli_validate_and_transform_subcommands(synthetic_bronze_dir, tmp_path, monkeypatch):
    # Invokes main(["transform"]) -> 0; main(["validate", "--stage", "silver"]) -> 0.
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run --no-sync pytest tests/etl/test_cli.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'etl.cli'`.

- [ ] **Step 3: Implement `etl/cli.py` and update `etl/README.md` and `README.md`**

- Implement `run_etl_pipeline(...)` and `main(argv)` in `etl/cli.py`:
  - `run` executes: `run_bronze_validation` → if failed, write failure report and return `PipelineResult(success=False, transform=None, silver_gate=None, ...)` (exit `1`) → `run_silver_transform` → if failed, return exit `1` → `run_silver_validation` → `write_validation_report` → exit `0` if passed else `1`.
  - `transform` runs `run_silver_transform` and exits `0` or `1`.
  - `validate --stage bronze|silver|all` runs the requested GX gate(s), writes the report, and exits `0` or `1`.
- Update `etl/README.md` and `README.md` with `uv sync --extra ingestion --extra etl`, `uv run etl run|transform|validate`, and the new `ENV` variables.

- [ ] **Step 4: Run full test suite & linters**

Run: `uv run --no-sync ruff format --check ingestion etl tests`
Run: `uv run --no-sync ruff check ingestion etl tests`
Run: `uv run --no-sync pytest -v -k "not sigint"`
Expected: 0 ruff issues, all `tests/ingestion/` and `tests/etl/` tests PASS.

- [ ] **Step 5: Commit**

```bash
git add etl/cli.py etl/README.md README.md tests/etl/test_cli.py
git commit -m "feat(etl): add etl CLI entrypoint and Silver/GX documentation"
```
