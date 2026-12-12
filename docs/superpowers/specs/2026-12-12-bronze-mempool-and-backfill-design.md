# Short Design: Mempool.space Bronze Fixes, Unified Backfill & Escalating Rate-Limit Retries

**Date:** 2026-12-12  
**Branch:** `feat/mempool-connector` (PR #1 of 3: Bronze fixes -> Silver -> Great Expectations)

---

## 1. Intent and Why

PR #3 added `MempoolSpaceConnector` (`/api/v1/blocks/{height}`), completing the 3rd data source for **PDF (President Driven Finances)** alongside Truth Social and Binance. Review against the latest project specifications (`2026-11-25` to `2026-11-30`) and live API testing showed that:
1. Live `/api/mempool` queue snapshots are unnecessary; mined block metadata (`/api/v1/blocks`) alone keeps the 2022–2026 dataset methodologically uniform.
2. Bronze must collect **`1m` Binance candles** (re-aggregated losslessly to `30m` or another target interval via `ENV` in Silver).
3. All three Bronze connectors need a unified, `ENV`-configurable backfill start date (`YYYY-MM-DD` from `00:00:00 UTC`, defaulting to TrumpCoin's launch `2025-01-18`), a unified `ENV`-configurable freshness lag (`INGESTION_LAG_MINUTES`, default `60` minutes — eliminating Bitcoin 1–2 block reorg risk and aligning with CNN archive delay), chunked checkpoints so multi-month/multi-year backfills survive interruptions with flat memory usage, and escalating `1m -> 15m -> 60m` rate-limit retries across all three sources.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
- **Unified `ENV` window controls (`IngestionSettings` & `.env.example`):**
  - `BACKFILL_START_DATE=2025-01-18` (`YYYY-MM-DD`, interpreted as `00:00:00 UTC` when no `_state` watermark exists; replaces per-source `*_INITIAL_LOOKBACK_HOURS`).
  - `INGESTION_LAG_MINUTES=60` (non-negative integer minutes; caps Binance closed candles and Mempool blocks at `now - lag`).
  - `BINANCE_INTERVAL=1m` (consistent across `config.py` and `.env.example`).
  - `MEMPOOL_REQUEST_DELAY_SECONDS=0.3` (safe default pacing `< 200 req/min` for public `mempool.space`).
- **Forward, checkpointed pagination for `MempoolSpaceConnector` and `BinanceConnector`:**
  - `MempoolSpaceConnector`: resolves `start_height` (when `_state` is empty) and `end_height` (at `now - lag`) via `GET /api/v1/mining/blocks/timestamp/{ts}` (falling back to `GET /api/blocks/tip/height` when `lag == 0`), walks **forward** `start_height -> end_height` in 15-block pages, and checkpoints date-partitioned Parquet + `_state/mempool_space.json` every chunk (`300` blocks, ~20 requests) so heights are 100% contiguous (no timestamp-jitter holes) and memory stays flat.
  - `BinanceConnector`: flushes completed UTC days (and checkpoints `_state/binance_{symbol}_{interval}.json`) incrementally during forward pagination rather than buffering years of `1m` rows in RAM.
  - `TruthSocialConnector`: keeps HTTP conditional GET (`If-None-Match` / `If-Modified-Since` using `ETag` and HTTP `Last-Modified` on the archive file — individual post records in CNN's JSON have no `last_modified`/`edited_at` field), and switches from full-archive snapshots to **incremental delta writes by `last_post_id`** (strictly monotonic 64-bit Snowflake IDs verified across all 38,377 posts): initial run filters `created_at >= BACKFILL_START_DATE` (`00:00:00 UTC`), subsequent runs write only `int(id) > int(last_post_id)` into `truth_social/date=YYYY-MM-DD/posts_<first_id>_<last_id>.parquet` (advancing `etag`/`last_modified` without writing files when only old engagement counts changed), upgraded to use the shared rate-limit retry helper.
- **Shared escalating rate-limit retry across all 3 sources (`ingestion/http.py`):**
  - On HTTP `429` or `418` (rate limit): retry up to 3 times with escalating delays `(60.0, 900.0, 3600.0)` seconds (`1m -> 15m -> 60m`), honoring `max(Retry-After, schedule_delay)`.
  - On HTTP `>= 500` or `httpx.RequestError`: short exponential backoff (`1s, 2s, 4s`).
- **Quality & docs hygiene:** pass `ruff check` and `ruff format --check`, update `README.md` and `ingestion/cli.py` `--help`, and cover real API quirks (`text/plain` tip height, integer `stale: 0`, checkpoint resume, rate-limit schedule) in `pytest`.

### Non-Goals
- Live `/api/mempool` or `/api/v1/fees/recommended` endpoints (dropped by design).
- Silver aggregation (`1m -> 30m` via `ENV`) — scheduled for PR #2.
- Great Expectations validation suites — scheduled for PR #3.

### Anti-Goals
- Applying `INGESTION_LAG_MINUTES` inside `TruthSocialConnector` (would conflict with `ETag`/`Last-Modified` `HTTP 304` caching or force repeated 5 MB downloads every poll; Silver trims the upper `now - lag` horizon across all 3 sources).
- Uncheckpointed backward pagination from chain tip in RAM.

---

## 3. Approaches Considered

1. **Selected — Forward pagination via `/api/v1/mining/blocks/timestamp/{ts}` + chunked Parquet/`StateStore` checkpoints + shared `ingestion/http.py` retry helper:**
   - Resolves arbitrary start/cutoff dates in 1 call, guarantees contiguous block heights with zero timestamp-jitter holes, bounds memory to a few hundred rows, resumes cleanly after `SIGINT` or transient failure, and deduplicates HTTP retry/rate-limit logic across all 3 connectors.
2. **Rejected — Patching the backward tip-to-past loop in `mempool_space.py`:**
   - Cannot checkpoint `last_block_height` mid-backfill without leaving unrecoverable historical gaps behind the watermark, and buffers the entire backfill range in RAM.

---

## 4. Builder Decisions & File Layout

- `ingestion/http.py`: shared `_parse_retry_after` and `request_with_retry` supporting `rate_limit_delays: Sequence[float] = (60.0, 900.0, 3600.0)`, `max_retries: int = 3`, `backoff_seconds: float = 1.0`, and injectable `sleep_fn: Callable[[float], None] = time.sleep` for instant deterministic unit tests.
- `ingestion/config.py` & `.env.example`: `backfill_start_date: date = date(2025, 1, 18)` (`YYYY-MM-DD`), `ingestion_lag_minutes: int = Field(default=60, ge=0)`, `mempool_request_delay_seconds: float = Field(default=0.3, ge=0.0)`, `binance_interval: str = "1m"`.
- `ingestion/sources/mempool_space.py`, `ingestion/sources/binance.py`, `ingestion/sources/truth_social.py`: wire shared retry helper, `backfill_start_date`, `ingestion_lag_minutes`, and incremental checkpoint flushes.
- `ingestion/cli.py`, `README.md`, `tests/ingestion/*`: update CLI help/docs and expand unit tests.
