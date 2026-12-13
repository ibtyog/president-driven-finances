# Replace `dbt test` with Great Expectations Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Consolidate all ETL data quality validation into Great Expectations (`etl/quality/gates.py`) with zero loss of rule coverage, leaving `dbt` responsible strictly for `dbt seed` and `dbt run` (Bronze → Silver + Quarantine).

**Architecture:** `etl/quality/gates.py` becomes the single source of truth for Bronze and Silver validation: it dynamically reads allowed `asset_symbol` and `trading_pair` sets from `etl/dbt/seeds/asset_metadata.csv` (replacing `dbt` `relationships` and hardcoded tuples) and adds the 3 Binance candle invariants previously enforced only in `assert_binance_ohlc_invariants.sql`. `etl/transform.py` drops the `dbt test` invocation and `dbt_test_passed` field, and `etl/dbt/` drops its test definitions while preserving `seeds/schema.yml` column types for `dbt seed`.

**Tech Stack:** Python 3.12+, Great Expectations (`great-expectations>=1.3`), `dbt-core` + `dbt-duckdb`, PyArrow, Pandas, pytest, ruff.

**Spec:** Agreed in conversation (2026-12-13) — replace `dbt test` with GX-only validation, keep `asset_metadata.csv` as dbt seed + GX reference source without adding a separate `asset_metadata` table to the GX report.

## Global Constraints

- `dbt` MUST continue to run `dbt seed` and `dbt run` to materialize all 4 Silver Parquets (`silver_binance_candles`, `silver_truth_social_posts`, `silver_mempool_blocks`, `silver_mempool_buckets`) and 3 Quarantine Parquets (`quarantine_binance_candles`, `quarantine_truth_social_posts`, `quarantine_mempool_blocks`).
- `etl/dbt/seeds/schema.yml` MUST retain `config.column_types` for `asset_metadata` so `dbt seed` preserves DuckDB column types.
- `GX` HTML/JSON reports MUST contain only Bronze and Silver pipeline tables (no separate `asset_metadata` table in `silver_result.tables`).
- All existing pytest suites (`uv run --no-sync pytest`) and linter checks (`uv run --no-sync ruff check .`) MUST pass.
- No new dependencies added to `pyproject.toml`.

## Review Focus

1. Missing or unreadable `etl/dbt/seeds/asset_metadata.csv` — `_load_asset_metadata_sets` should raise a clear `FileNotFoundError` / `ValueError` rather than silently returning an empty set that fails every row obscurely.
2. Whitespace or empty values in `asset_metadata.csv` — stripping values and rejecting empty `asset_symbol` / `trading_pair` entries avoids false negatives.
3. Decimal / numeric comparison in `ExpectColumnPairValuesAToBeGreaterThanB` — PyArrow `Decimal128` columns converted via `.to_pandas()` (object `Decimal` dtype) must compare cleanly for `volume >= taker_buy_base_asset_volume` and `quote_asset_volume >= taker_buy_quote_asset_volume` (tested against real DuckDB-written Silver Parquets in Task 1).
4. `etl/dbt/seeds/schema.yml` still valid YAML for `dbt seed` after removing `columns` / `data_tests:` — verified by running `test_silver_transform.py` end-to-end in Task 2.
5. `TransformResult` callers across `etl/cli.py`, `etl/orchestration/definitions.py`, and `tests/etl/` — removing `dbt_test_passed` must not leave stale keyword arguments or attribute reads anywhere (verified by full `pytest` and `grep` in Task 2).

---

### Task 1: Dynamic `asset_metadata.csv` loading and 3 missing Binance invariants in GX

**Files:**
- Modify: `etl/quality/gates.py:16-30, 265-295, 423-496`
- Test: `tests/etl/test_quality_gates.py`

**Interfaces:**
- Consumes: `etl/transform.DBT_PROJECT_DIR` (`Path`) pointing to `etl/dbt/` (so seed path is `DBT_PROJECT_DIR / "seeds" / "asset_metadata.csv"`).
- Produces:
  - `ASSET_METADATA_SEED_PATH: Path` in `etl/quality/gates.py`
  - `_load_asset_metadata_sets(seed_path: Path = ASSET_METADATA_SEED_PATH) -> tuple[tuple[str, ...], tuple[str, ...]]` returning `(asset_symbols, trading_pairs)`.
  - 3 new critical `ExpectColumnPairValuesAToBeGreaterThanB(..., or_equal=True)` expectations on `silver_binance_candles`:
    - `volume >= taker_buy_base_asset_volume`
    - `quote_asset_volume >= taker_buy_quote_asset_volume`
    - `expected_candle_count >= candle_count`

- [ ] **Step 1: Write the failing tests in `tests/etl/test_quality_gates.py`**

Append tests verifying:
1. `_load_asset_metadata_sets` reads `(asset_symbols, trading_pairs)` dynamically from a custom CSV (and raises `ValueError` on missing required columns / empty values).
2. `run_silver_validation` fails when `silver_binance_candles.parquet` violates any of the 3 new invariants (`taker_buy_base_asset_volume > volume`, `taker_buy_quote_asset_volume > quote_asset_volume`, `candle_count > expected_candle_count`) or contains an `asset_symbol` absent from `asset_metadata.csv`.

```python
def test_load_asset_metadata_sets_reads_csv_and_validates(tmp_path):
    from etl.quality.gates import _load_asset_metadata_sets

    custom_csv = tmp_path / "asset_metadata.csv"
    custom_csv.write_text(
        "asset_id,asset_symbol,trading_pair\n1,BTC,BTCUSDT\n2,DOGE,DOGEUSDT\n",
        encoding="utf-8",
    )
    symbols, pairs = _load_asset_metadata_sets(custom_csv)
    assert symbols == ("BTC", "DOGE")
    assert pairs == ("BTCUSDT", "DOGEUSDT")

    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("asset_id,asset_symbol\n1,BTC\n", encoding="utf-8")
    with pytest.raises(ValueError, match="trading_pair"):
        _load_asset_metadata_sets(bad_csv)


@pytest.mark.parametrize(
    ("column", "bad_value"),
    [
        ("taker_buy_base_asset_volume", 999999.0),
        ("taker_buy_quote_asset_volume", 999999999999.0),
        ("candle_count", 999),
        ("asset_symbol", "DOGE"),
    ],
)
def test_silver_gate_fails_on_binance_invariants_and_unknown_asset(
    synthetic_bronze_dir, tmp_path, column, bad_value
):
    bronze_dir, run_at = synthetic_bronze_dir
    settings = _make_settings(bronze_dir, tmp_path)
    transform_res = run_silver_transform(settings, run_at_utc=run_at)
    assert transform_res.success is True, transform_res.error

    candles_path = transform_res.silver_files["silver_binance_candles"]
    table = pq.read_table(candles_path)
    idx = table.schema.get_field_index(column)
    col_type = table.schema.field(column).type
    vals = table[column].to_pylist()
    if pa.types.is_decimal(col_type):
        from decimal import Decimal
        vals[0] = Decimal(str(bad_value))
    else:
        vals[0] = bad_value
    table = table.set_column(idx, column, pa.array(vals, type=col_type))
    pq.write_table(table, candles_path)

    silver_result = run_silver_validation(settings, run_at_utc=run_at)
    assert silver_result.passed is False
    assert any(column in err for err in silver_result.errors)
```

*(Ensure `import pytest` is at the top of `tests/etl/test_quality_gates.py`.)*

- [ ] **Step 2: Run the new tests to verify they fail**

Run: `uv run --no-sync pytest tests/etl/test_quality_gates.py -k "asset_metadata_sets or binance_invariants" -v`
Expected: FAIL (`ImportError: cannot import name '_load_asset_metadata_sets'` and failures on `taker_buy_base_asset_volume`, `taker_buy_quote_asset_volume`, `candle_count`).

- [ ] **Step 3: Implement `_load_asset_metadata_sets` and the 3 Binance invariants in `etl/quality/gates.py`**

- Import `csv` and `DBT_PROJECT_DIR` from `etl.transform`.
- Define `ASSET_METADATA_SEED_PATH: Path = DBT_PROJECT_DIR / "seeds" / "asset_metadata.csv"`.
- Implement `_load_asset_metadata_sets(seed_path: Path = ASSET_METADATA_SEED_PATH) -> tuple[tuple[str, ...], tuple[str, ...]]` using `csv.DictReader`, verifying required headers `asset_symbol` and `trading_pair`, stripping whitespace, rejecting empty values, and returning deduplicated ordered tuples `(asset_symbols, trading_pairs)`.
- Remove module-level hardcoded `ASSET_SYMBOLS` and `TRADING_PAIRS` constants (call `_load_asset_metadata_sets()` inside `_build_bronze_expectations` and `_silver_specs` so edits to `asset_metadata.csv` take effect without restarting Python).
- In `_silver_specs()` under `"silver_binance_candles"`, add:
  - `ExpectColumnPairValuesAToBeGreaterThanB(column_A="volume", column_B="taker_buy_base_asset_volume", or_equal=True, meta=crit)`
  - `ExpectColumnPairValuesAToBeGreaterThanB(column_A="quote_asset_volume", column_B="taker_buy_quote_asset_volume", or_equal=True, meta=crit)`
  - `ExpectColumnPairValuesAToBeGreaterThanB(column_A="expected_candle_count", column_B="candle_count", or_equal=True, meta=crit)`

- [ ] **Step 4: Run quality gate tests to verify they pass**

Run: `uv run --no-sync pytest tests/etl/test_quality_gates.py -v`
Expected: All tests in `test_quality_gates.py` PASS (including the 5 new test cases).

- [ ] **Step 5: Commit Task 1**

```bash
git add etl/quality/gates.py tests/etl/test_quality_gates.py
git commit -m "feat(etl): move asset_metadata and binance invariants into GX gates"
```

---

### Task 2: Remove `dbt test` execution, dbt test definitions, and update CLI/docs/tests

**Files:**
- Modify: `etl/transform.py:33-45, 87-172`
- Modify: `etl/cli.py:205-215`
- Modify: `etl/README.md:1-35`
- Modify: `etl/dbt/seeds/schema.yml:1-51`
- Delete: `etl/dbt/models/silver/schema.yml`
- Delete: `etl/dbt/tests/` (`assert_binance_ohlc_invariants.sql`, `assert_mempool_weight_limit.sql`, `assert_truth_social_no_empty_posts.sql`, `generic/unique_combination.sql`)
- Test: `tests/etl/test_silver_transform.py`, `tests/etl/test_cli.py`, `tests/etl/test_orchestration.py`

**Interfaces:**
- Consumes: Task 1's GX coverage in `etl/quality/gates.py`.
- Produces: `TransformResult` without `dbt_test_passed`:
  ```python
  @dataclass
  class TransformResult:
      success: bool
      silver_files: dict[str, Path]
      quarantine_files: dict[str, Path]
      silver_row_counts: dict[str, int]
      quarantine_row_counts: dict[str, int]
      error: str | None = None
  ```

- [ ] **Step 1: Update `etl/transform.py` to remove `dbt test` and `dbt_test_passed`**

- Remove `dbt_test_passed: bool` from `TransformResult`.
- Update `run_silver_transform` docstring to `"Execute dbt seed and dbt run against the Bronze Parquet lake."`.
- Remove `test_res = runner.invoke(["test", *common_args])` and the `if not test_res.success:` return branch, returning `TransformResult(success=True, ...)` directly after collecting row counts.

- [ ] **Step 2: Remove dbt test definitions from `etl/dbt/`**

- Delete `etl/dbt/tests/` directory (all 4 `.sql` files).
- Delete `etl/dbt/models/silver/schema.yml`.
- Edit `etl/dbt/seeds/schema.yml` to keep only `version: 2`, `seeds:`, `- name: asset_metadata`, and `config.column_types` (removing the `columns:` / `data_tests:` block).

- [ ] **Step 3: Update `etl/cli.py`, `etl/README.md`, and `tests/etl/`**

- `etl/cli.py`: update `transform` subparser help string to `"Run dbt seed and dbt run to materialize Silver and Quarantine Parquets"`.
- `etl/README.md`: update Pipeline Flow step 2 and CLI usage comment to reflect `dbt seed` + `dbt run` (GX as the sole quality gate).
- `tests/etl/test_silver_transform.py`: remove the 4 `assert ...dbt_test_passed is True` lines.
- `tests/etl/test_cli.py`: remove `dbt_test_passed=False,` from `_failed_transform`.

- [ ] **Step 4: Run full verification suite**

Run:
```bash
uv run --no-sync pytest -v
uv run --no-sync ruff check .
```
Expected: All tests PASS with 0 failures; `ruff check .` exits 0 with no issues.

- [ ] **Step 5: Commit Task 2**

```bash
git add -A etl/ tests/etl/
git commit -m "refactor(etl): remove redundant dbt tests in favor of Great Expectations"
```
