# Bronze Mempool Fixes, Unified Backfill & Rate-Limit Retry Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix PR #3's `mempool.space` Bronze connector and unify date-based checkpointed backfill (`BACKFILL_START_DATE=2025-01-18`), freshness lag (`INGESTION_LAG_MINUTES=60`), and escalating `1m -> 15m -> 60m` rate-limit retries across all three Bronze sources.

**Architecture:** Extract a single HTTP retry module (`ingestion/http.py`) shared by Truth Social, Binance, and Mempool.space that applies `60s -> 900s -> 3600s` delays on HTTP `429`/`418` and short exponential backoff on `5xx`/transport errors. Replace per-source lookback-hours knobs with `backfill_start_date` (`YYYY-MM-DD` at `00:00:00 UTC`) and `ingestion_lag_minutes`, paginate forward in both `BinanceConnector` and `MempoolSpaceConnector` (using `/api/v1/mining/blocks/timestamp/{ts}`), and checkpoint Parquet + `StateStore` incrementally per completed UTC day / block chunk.

**Tech Stack:** Python 3.12+, `httpx`, `pyarrow`, `fsspec`, `pydantic` / `pydantic-settings`, `pytest`, `ruff`.

**Spec:** `docs/superpowers/specs/2026-12-12-bronze-mempool-and-backfill-design.md`

## Global Constraints

- `BACKFILL_START_DATE` format is `YYYY-MM-DD` (interpreted as `00:00:00 UTC`), default `2025-01-18`.
- `INGESTION_LAG_MINUTES` is an integer `>= 0`, default `60`.
- `BINANCE_INTERVAL` default is `"1m"` in both `IngestionSettings` and `.env.example`.
- `MEMPOOL_REQUEST_DELAY_SECONDS` default is `0.3` (`>= 0.0`).
- Rate-limit responses (`HTTP 429` or `HTTP 418`) retry across all 3 sources with escalating schedule `(60.0, 900.0, 3600.0)` seconds (`max(Retry-After, schedule_delay)`).
- `uv run ruff check ingestion tests`, `uv run ruff format --check ingestion tests`, and `uv run pytest -k "not sigint"` (on Windows; full `pytest` on Linux) must pass with zero errors.

## Review Focus

- `GET /api/v1/mining/blocks/timestamp/{start_ts}` returning the block mined slightly *before* `start_ts` (`timestamp < start_ts`) must start at `height + 1`, whereas an exact match (`timestamp == start_ts`) starts at `height`, and an empty blockchain window (`start_height > end_height`) cleanly returns `status="skipped"`.
- Mid-backfill HTTP failure after checkpointing chunk 1 (or day 1) must preserve the already-written Parquet files and advanced `_state` cursor so the next run resumes from `checkpoint + 1` rather than restarting from `BACKFILL_START_DATE`.
- Live `mempool.space` quirks: `GET /api/blocks/tip/height` returns `Content-Type: text/plain` body `"979832"`, historical blocks return integer `"stale": 0`, and genesis/early blocks return `"previousblockhash": null` and integer `"difficulty": 1`.
- `TruthSocialConnector` uses HTTP `ETag` + `Last-Modified` (`HTTP 304`), retries `HTTP 429` using `(60.0, 900.0, 3600.0)`, writes only incremental posts (`created_at >= BACKFILL_START_DATE` on initial run; `int(id) > int(last_post_id)` thereafter) partitioned under `truth_social/date=YYYY-MM-DD/posts_<first_id>_<last_id>.parquet`, and returns `status="skipped"` (while updating `etag`/`last_modified`) when a `200` refresh contains no new post IDs.
- `BACKFILL_START_DATE` set to a date after `now - INGESTION_LAG_MINUTES` (e.g., fresh start within the lag window) must return `status="skipped"` with `0` records instead of crashing or fetching negative ranges.

---

### Task 1: Unified Settings (`BACKFILL_START_DATE`, `INGESTION_LAG_MINUTES`) & Shared Rate-Limit HTTP Helper

**Files:**
- Create: `ingestion/http.py`
- Modify: `ingestion/config.py`
- Modify: `.env.example`
- Test: `tests/ingestion/test_config_storage_state.py`

**Interfaces:**
- Produces in `ingestion/config.py`:
  - `IngestionSettings.backfill_start_date: date = date(2025, 1, 18)` (with helper `backfill_start_utc(self) -> datetime` returning midnight UTC)
  - `IngestionSettings.ingestion_lag_minutes: int = Field(default=60, ge=0)`
  - `IngestionSettings.binance_interval: str = "1m"`
  - `IngestionSettings.mempool_base_url: str = "https://mempool.space"`
  - `IngestionSettings.mempool_request_delay_seconds: float = Field(default=0.3, ge=0.0)`
  - Keeps `binance_initial_lookback_hours: int = 24` and `mempool_initial_lookback_hours: int = 720` temporarily until Task 3 so the full test suite stays green after Task 1 and Task 2.
- Produces in `ingestion/http.py`:
  - `DEFAULT_RATE_LIMIT_DELAYS: tuple[float, ...] = (60.0, 900.0, 3600.0)`
  - `parse_retry_after(value: str | None, now: datetime | None = None) -> float`
  - `get_with_retry(client: httpx.Client, url: str, *, source: str, params: Mapping[str, str] | None = None, headers: Mapping[str, str] | None = None, allow_statuses: Container[int] = (), rate_limit_delays: Sequence[float] = DEFAULT_RATE_LIMIT_DELAYS, max_retries: int = 3, backoff_seconds: float = 1.0, sleep_fn: Callable[[float], None] = time.sleep) -> httpx.Response`
  - `get_json_with_retry(client: httpx.Client, url: str, *, source: str, params: Mapping[str, str] | None = None, headers: Mapping[str, str] | None = None, rate_limit_delays: Sequence[float] = DEFAULT_RATE_LIMIT_DELAYS, max_retries: int = 3, backoff_seconds: float = 1.0, sleep_fn: Callable[[float], None] = time.sleep) -> Any` (retries JSON `ValueError` with exponential backoff up to `max_retries`)

- [ ] **Step 1: Write failing config and HTTP retry tests in `tests/ingestion/test_config_storage_state.py`**

```python
from datetime import UTC, date, datetime
import httpx


def test_settings_backfill_start_date_and_lag_defaults_and_validation(monkeypatch):
    settings = IngestionSettings(_env_file=None)
    assert settings.backfill_start_date == date(2025, 1, 18)
    assert settings.backfill_start_utc() == datetime(2025, 1, 18, 0, 0, 0, tzinfo=UTC)
    assert settings.ingestion_lag_minutes == 60
    assert settings.binance_interval == "1m"
    assert settings.mempool_request_delay_seconds == 0.3

    monkeypatch.setenv("BACKFILL_START_DATE", "2022-10-01")
    monkeypatch.setenv("INGESTION_LAG_MINUTES", "120")
    custom = IngestionSettings(_env_file=None)
    assert custom.backfill_start_utc() == datetime(2022, 10, 1, 0, 0, 0, tzinfo=UTC)
    assert custom.ingestion_lag_minutes == 120

    monkeypatch.setenv("BACKFILL_START_DATE", "01-10-2022")
    with pytest.raises(ValidationError):
        IngestionSettings(_env_file=None)


def test_get_with_retry_escalates_1m_15m_60m_on_rate_limit_and_short_backoff_on_5xx():
    from ingestion.http import get_with_retry

    sleeps: list[float] = []
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(429)
        if calls == 2:
            return httpx.Response(418, headers={"Retry-After": "1200"})
        if calls == 3:
            return httpx.Response(429)
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        resp = get_with_retry(
            client,
            "https://example.com/data",
            source="test_src",
            sleep_fn=sleeps.append,
        )
    assert resp.status_code == 200
    assert sleeps == [60.0, 1200.0, 3600.0]
```

- [ ] **Step 2: Run pytest on `test_config_storage_state.py` to verify failure**

Run: `uv run --no-sync pytest tests/ingestion/test_config_storage_state.py -v`
Expected: FAIL (`AttributeError: 'IngestionSettings' object has no attribute 'backfill_start_date'` / `ModuleNotFoundError: No module named 'ingestion.http'`)

- [ ] **Step 3: Implement `ingestion/http.py`, update `ingestion/config.py`, and align `.env.example`**

- In `ingestion/http.py`, implement `parse_retry_after` and `get_with_retry`:
  - Return immediately without raising if `response.status_code in allow_statuses` (so `TruthSocialConnector` can allow `304`).
  - On `HTTPStatusError` with `status in (429, 418)`: retry up to `len(rate_limit_delays)` attempts (when `backoff_seconds == 0.0` and `rate_limit_delays is DEFAULT_RATE_LIMIT_DELAYS`, use `0.0` schedule delay if `Retry-After` is `0`/absent only when caller explicitly disabled delays; better: pass explicit `rate_limit_delays` or `sleep_fn` in connectors/tests so production always uses `(60.0, 900.0, 3600.0)`). Compute `delay = max(retry_after, rate_limit_delays[rate_attempt - 1])`.
  - On `HTTPStatusError` with `status >= 500` or `httpx.RequestError`: retry up to `max_retries` times with `delay = max(retry_after, backoff_seconds * (2 ** (err_attempt - 1)))`.
  - Non-retryable `4xx` logs `ERROR` (source, url, status, `body[:300]`) and re-raises immediately.
- In `ingestion/config.py`: add `backfill_start_date: date = date(2025, 1, 18)` (rejecting `datetime` strings containing `"T"` or timestamps via `@field_validator("backfill_start_date", mode="before")` so strict `YYYY-MM-DD` / `date` is enforced cleanly), `backfill_start_utc()`, `ingestion_lag_minutes: int = Field(default=60, ge=0)`, `mempool_request_delay_seconds: float = Field(default=0.3, ge=0.0)`, `binance_interval: str = "1m"`. Keep `binance_initial_lookback_hours` and `mempool_initial_lookback_hours` until Task 3 removes them.
- In `.env.example`: set `BINANCE_INTERVAL=1m`, `BACKFILL_START_DATE=2025-01-18`, `INGESTION_LAG_MINUTES=60`, `MEMPOOL_REQUEST_DELAY_SECONDS=0.3`, removing `*_INITIAL_LOOKBACK_HOURS`.

- [ ] **Step 4: Run `test_config_storage_state.py` to verify PASS**

Run: `uv run --no-sync pytest tests/ingestion/test_config_storage_state.py -v`
Expected: PASS

---

### Task 2: Wire `TruthSocialConnector` & `BinanceConnector` to Shared Retries, Date Backfill, Lag & Day Checkpoints

**Files:**
- Modify: `ingestion/sources/truth_social.py`
- Modify: `ingestion/sources/binance.py`
- Test: `tests/ingestion/test_truth_social.py`
- Test: `tests/ingestion/test_binance.py`

**Interfaces:**
- Consumes: `get_with_retry`, `parse_retry_after`, `DEFAULT_RATE_LIMIT_DELAYS` from `ingestion/http.py`; `settings.backfill_start_utc()` and `settings.ingestion_lag_minutes` from `ingestion/config.py`.
- Produces:
  - `TruthSocialConnector(max_retries: int = 3, backoff_seconds: float = 1.0, rate_limit_delays: Sequence[float] = DEFAULT_RATE_LIMIT_DELAYS, sleep_fn: Callable[[float], None] = time.sleep)`
  - `BinanceConnector(max_limit: int = 1000, max_retries: int = 3, backoff_seconds: float = 1.0, rate_limit_delays: Sequence[float] = DEFAULT_RATE_LIMIT_DELAYS, sleep_fn: Callable[[float], None] = time.sleep)`

- [ ] **Step 1: Update & expand tests in `tests/ingestion/test_truth_social.py` and `tests/ingestion/test_binance.py`**

- In `tests/ingestion/test_truth_social.py`:
  - Update path/incremental assertions for Option A: initial run with `backfill_start_date=date(2025, 1, 18)` filters out the `2022-02-14` post, writes `truth_social/date=2026-11-18/posts_117634741427255539_117634741427255539.parquet`, and saves `last_post_id`; a subsequent `304` skips; a subsequent `200` with a new `ETag` but only updated `favourites_count` on existing IDs skips without writing a duplicate Parquet file while updating `etag`/`last_modified`; a subsequent `200` with a newer `id` writes only the new post.
  - Pass `max_retries=0` in `test_truth_social_missing_etag_and_corrupt_response_preserves_state` and add `test_truth_social_retries_429_with_escalating_delays` asserting `sleeps == [60.0, 900.0]` before succeeding on attempt 3.
- In `tests/ingestion/test_binance.py`:
  - Set `ingestion_lag_minutes=0` on existing boundary tests that assert immediate `now` behavior, update `test_binance_initial_lookback_without_state_and_already_caught_up` to test `backfill_start_date=date(2026, 11, 18)` + `ingestion_lag_minutes=60` (verifying candles newer than `now - 60m` are excluded and `startTime` starts at `2026-11-18T00:00:00Z`), and add `test_binance_checkpoints_completed_utc_day_before_later_page_fails` proving that if day 1 finishes on page 1 and page 3 raises `HTTP 500`, day 1's Parquet file and `_state/binance_BTCUSDT_1m.json` watermark are already persisted!

- [ ] **Step 2: Run `pytest` on both files to verify new tests fail**

Run: `uv run --no-sync pytest tests/ingestion/test_truth_social.py tests/ingestion/test_binance.py -v`
Expected: FAIL

- [ ] **Step 3: Implement updates in `ingestion/sources/truth_social.py` and `ingestion/sources/binance.py`**

- In `truth_social.py`:
  - Call `get_with_retry(..., allow_statuses=(304,), rate_limit_delays=self.rate_limit_delays, max_retries=self.max_retries, backoff_seconds=self.backoff_seconds, sleep_fn=self.sleep_fn)` preserving `If-None-Match` (`etag`) and `If-Modified-Since` (`last_modified`).
  - Filter incremental records: if `prev_state.get("last_post_id")` is set, keep `int(r["id"]) > int(prev_state["last_post_id"])`; otherwise keep records whose parsed UTC `created_at >= settings.backfill_start_utc()`.
  - If no new records match (e.g., CNN refreshed only engagement counts on older posts), advance `etag`/`last_modified` (and `last_post_id` if payload had posts on cold start) in `_state/truth_social.json` and return `status="skipped"`.
  - Otherwise sort matching posts ascending by `int(r["id"])`, group by UTC `date_str` (`YYYY-MM-DD` from `created_at`), write `truth_social/date={date_str}/posts_{first_id}_{last_id}.parquet`, and persist `last_post_id`, `etag`, `last_modified`, `last_ingested_at`, `record_count` to `StateStore`.
- In `binance.py`:
  - Re-export `_parse_retry_after = parse_retry_after` for backwards compatibility; use `get_with_retry` in `_fetch_page` (retrying JSON `ValueError` as well if body is truncated).
  - Compute `effective_now_ms = int(now.timestamp() * 1000) - settings.ingestion_lag_minutes * 60_000`. Use `effective_now_ms` for `aligned_now_ms`, `max_closed_open_ms`, `end_time_ms`, and closed-candle filter `int(row[6]) < effective_now_ms`.
  - When `last_open_ms is None`, set `start_ms = align_down(int(settings.backfill_start_utc().timestamp() * 1000), interval_ms)`.
  - During pagination, buffer rows by UTC `date_str`; whenever a newer `date_str` appears (`len(pending_days) > 1`), flush all completed earlier `date_str` buckets to `storage.write_parquet(...)` and immediately `state.put_json(state_key, ...)` with their `max_open_ms`. Flush the final `date_str` bucket after the loop completes.

- [ ] **Step 4: Run `pytest` on `test_truth_social.py` and `test_binance.py` to verify PASS**

Run: `uv run --no-sync pytest tests/ingestion/test_truth_social.py tests/ingestion/test_binance.py -v`
Expected: PASS

---

### Task 3: Forward Checkpointed `MempoolSpaceConnector`, Remove Legacy Lookback Fields, CLI/Docs Polish & Full Verification

**Files:**
- Modify: `ingestion/config.py` (remove deprecated `binance_initial_lookback_hours` and `mempool_initial_lookback_hours`)
- Modify: `ingestion/sources/mempool_space.py`
- Modify: `ingestion/cli.py`
- Modify: `README.md`
- Modify: `tests/ingestion/test_mempool_space.py`
- Modify: `tests/ingestion/test_cli.py`
- Modify: `tests/ingestion/test_config_storage_state.py` (assert legacy `*_initial_lookback_hours` attrs are gone)

**Interfaces:**
- Consumes: `get_with_retry`, `DEFAULT_RATE_LIMIT_DELAYS` from `ingestion/http.py`; `IngestionSettings` from `ingestion/config.py`.
- Produces:
  - `MempoolSpaceConnector(checkpoint_blocks: int = 300, max_retries: int = 3, backoff_seconds: float = 1.0, rate_limit_delays: Sequence[float] = DEFAULT_RATE_LIMIT_DELAYS, sleep_fn: Callable[[float], None] = time.sleep)`

- [ ] **Step 1: Write comprehensive English tests in `tests/ingestion/test_mempool_space.py` and registry test in `tests/ingestion/test_cli.py`**

Cover in `tests/ingestion/test_mempool_space.py`:
1. `test_mempool_initial_backfill_resolves_start_and_lag_heights_and_writes_contiguous_blocks`:
   - `backfill_start_date=date(2025, 1, 18)`, `ingestion_lag_minutes=60`.
   - `/api/v1/mining/blocks/timestamp/{start_ts}` returns `{"height": 100, "timestamp": "2025-01-17T23:50:00.000Z"}` -> starts at `101`!
   - `/api/v1/mining/blocks/timestamp/{cutoff_ts}` returns `{"height": 103, "timestamp": "..."}` -> ends at `103`!
   - Includes block `102` with out-of-order timestamp `< start_ts`, `"stale": 0` (MySQL int), `tx_count=1`, `"previousblockhash": None`, and integer `"difficulty": 1` — verifying **no missing-block hole** (`[101, 102, 103]` all saved!), `stale is False`, and `extras_json` intact.
2. `test_mempool_checkpoints_chunks_and_resumes_after_mid_backfill_error_and_escalates_429`:
   - `checkpoint_blocks=2`: chunk `101..102` writes Parquet and saves `_state/mempool_space.json` (`last_block_height=102`), then request for `104` hits `429` (asserting `sleeps` records `60.0` before succeeding or failing cleanly without losing `102`).
3. `test_mempool_zero_lag_uses_text_plain_tip_and_skips_when_caught_up`:
   - `ingestion_lag_minutes=0` calls `/api/blocks/tip/height` returning `httpx.Response(200, text="103", headers={"Content-Type": "text/plain"})`; second run returns `status="skipped"`.
4. In `tests/ingestion/test_cli.py`: assert `set(cli_module.build_registry()) == {"truth_social", "binance", "mempool_space"}` and `--source mempool_space` works via `run_once`.

- [ ] **Step 2: Run `pytest` on `test_mempool_space.py` and `test_cli.py` to verify failure**

Run: `uv run --no-sync pytest tests/ingestion/test_mempool_space.py tests/ingestion/test_cli.py -v`
Expected: FAIL

- [ ] **Step 3: Implement forward checkpointed `MempoolSpaceConnector` and update `cli.py` & `README.md`**

- In `ingestion/sources/mempool_space.py`:
  - Validate block items (`isinstance(b, dict)`, non-null `id`, `height`, `timestamp`, `tx_count`).
  - `_resolve_end_height(client, base, now_sec, lag_minutes)`:
    - If `lag_minutes > 0`: `GET {base}/api/v1/mining/blocks/timestamp/{now_sec - lag_minutes * 60}` -> validate dict with non-bool `int` `height >= 0`, return `int(payload["height"])`.
    - Else: `GET {base}/api/blocks/tip/height` -> validate non-bool `int >= 0`.
  - `_resolve_start_height(client, base, start_dt)`:
    - `start_ts = int(start_dt.timestamp())`
    - `payload = GET {base}/api/v1/mining/blocks/timestamp/{start_ts}` -> parse `height = int(payload["height"])` and ISO `payload["timestamp"]` (`datetime.fromisoformat(ts.replace("Z", "+00:00"))`); return `height` if `block_dt >= start_dt` else `height + 1`.
  - Forward loop from `next_height = start_height` while `next_height <= end_height`:
    - `page_top = min(end_height, next_height + 14)`
    - Fetch `GET {base}/api/v1/blocks/{page_top}`, keep blocks with `next_height <= int(b["height"]) <= page_top`, sort ascending by `height`, verify non-empty progress, append to `buffer`, set `next_height = page_top + 1`.
    - Whenever `len(buffer) >= self.checkpoint_blocks` or `next_height > end_height`: group `buffer` by UTC `date_str`, write `mempool_space/date={date_str}/blocks_{first_h}_{last_h}.parquet`, update `state.put_json("mempool_space", {"last_block_height": max_h, "updated_at": now.isoformat()})`, clear `buffer`.
    - Sleep `settings.mempool_request_delay_seconds` via `self.sleep_fn` only when more pages remain (`next_height <= end_height`).
- In `ingestion/cli.py:179` and `README.md`: update descriptions to cover `Truth Social, Binance 1m klines, and Mempool.space Bitcoin blocks`, `--source truth_social | binance | mempool_space`, and the new `BACKFILL_START_DATE` / `INGESTION_LAG_MINUTES` settings.

- [ ] **Step 4: Run full linter, formatter, and test suite**

Run:
```powershell
uv run --no-sync ruff format --check ingestion tests
uv run --no-sync ruff check ingestion tests
uv run --no-sync pytest -v -k "not sigint"
```
Expected: All pass with 0 errors and 0 warnings.

- [ ] **Step 5: Review `git diff` / `git status` (commit only when user requests)**

Verify clean diff against `main` (`497c4c5`).
