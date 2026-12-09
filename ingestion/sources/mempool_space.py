"""Public Mempool.space REST API (/api/v1/blocks) connector for Bronze Parquet."""

from __future__ import annotations

import json
import logging
import math
import time
from collections import defaultdict
from collections.abc import Callable
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
import pyarrow as pa

from ingestion.config import IngestionSettings
from ingestion.sources.base import IngestionResult
from ingestion.state import StateStore
from ingestion.storage import BronzeStorage

logger = logging.getLogger(__name__)

# Bitcoin allows block timestamps up to ~2 hours behind previous blocks in edge cases.
_BLOCK_TIMESTAMP_JITTER_SEC = 2 * 3600

MEMPOOL_BLOCK_ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("height", pa.int64(), nullable=False),
        pa.field("version", pa.int64(), nullable=True),
        pa.field("timestamp", pa.int64(), nullable=False),
        pa.field("bits", pa.int64(), nullable=True),
        pa.field("nonce", pa.int64(), nullable=True),
        pa.field("difficulty", pa.float64(), nullable=True),
        pa.field("merkle_root", pa.string(), nullable=True),
        pa.field("tx_count", pa.int64(), nullable=False),
        pa.field("size", pa.int64(), nullable=True),
        pa.field("weight", pa.int64(), nullable=True),
        pa.field("previousblockhash", pa.string(), nullable=True),
        pa.field("mediantime", pa.int64(), nullable=True),
        pa.field("stale", pa.bool_(), nullable=True),
        pa.field("extras_json", pa.string(), nullable=True),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


def _parse_retry_after(value: str | None, now: datetime | None = None) -> float:
    """Parse an HTTP Retry-After header (seconds or HTTP-date) into non-negative seconds."""
    if not value or not value.strip():
        return 0.0
    text = value.strip()
    try:
        seconds = float(text)
    except ValueError:
        try:
            target = parsedate_to_datetime(text)
        except (TypeError, ValueError):
            return 0.0
        if target.tzinfo is None:
            target = target.replace(tzinfo=UTC)
        ref = now if now is not None else datetime.now(UTC)
        return max(0.0, (target - ref).total_seconds())
    return max(0.0, seconds) if math.isfinite(seconds) else 0.0


def _blocks_to_arrow(blocks: list[dict[str, Any]], ingested_at: datetime) -> pa.Table:
    n = len(blocks)
    return pa.table(
        {
            "id": pa.array([str(b["id"]) for b in blocks], type=pa.string()),
            "height": pa.array([int(b["height"]) for b in blocks], type=pa.int64()),
            "version": pa.array(
                [int(b["version"]) if b.get("version") is not None else None for b in blocks],
                type=pa.int64(),
            ),
            "timestamp": pa.array([int(b["timestamp"]) for b in blocks], type=pa.int64()),
            "bits": pa.array(
                [int(b["bits"]) if b.get("bits") is not None else None for b in blocks],
                type=pa.int64(),
            ),
            "nonce": pa.array(
                [int(b["nonce"]) if b.get("nonce") is not None else None for b in blocks],
                type=pa.int64(),
            ),
            "difficulty": pa.array(
                [
                    float(b["difficulty"]) if b.get("difficulty") is not None else None
                    for b in blocks
                ],
                type=pa.float64(),
            ),
            "merkle_root": pa.array(
                [str(b["merkle_root"]) if b.get("merkle_root") is not None else None for b in blocks],
                type=pa.string(),
            ),
            "tx_count": pa.array([int(b["tx_count"]) for b in blocks], type=pa.int64()),
            "size": pa.array(
                [int(b["size"]) if b.get("size") is not None else None for b in blocks],
                type=pa.int64(),
            ),
            "weight": pa.array(
                [int(b["weight"]) if b.get("weight") is not None else None for b in blocks],
                type=pa.int64(),
            ),
            "previousblockhash": pa.array(
                [
                    str(b["previousblockhash"])
                    if b.get("previousblockhash") is not None
                    else None
                    for b in blocks
                ],
                type=pa.string(),
            ),
            "mediantime": pa.array(
                [
                    int(b["mediantime"]) if b.get("mediantime") is not None else None
                    for b in blocks
                ],
                type=pa.int64(),
            ),
            "stale": pa.array(
                [bool(b["stale"]) if b.get("stale") is not None else None for b in blocks],
                type=pa.bool_(),
            ),
            "extras_json": pa.array(
                [
                    json.dumps(b["extras"], sort_keys=True)
                    if b.get("extras") is not None
                    else None
                    for b in blocks
                ],
                type=pa.string(),
            ),
            "ingested_at": pa.array([ingested_at] * n, type=pa.timestamp("us", tz="UTC")),
        },
        schema=MEMPOOL_BLOCK_ARROW_SCHEMA,
    )


class MempoolSpaceConnector:
    """Incrementally fetches raw Bitcoin blocks from Mempool.space into date-partitioned Parquet."""

    name = "mempool_space"

    def __init__(
        self,
        max_retries: int = 3,
        backoff_seconds: float = 1.0,
    ) -> None:
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds

    def _get_json(self, client: httpx.Client, url: str) -> Any:
        max_attempts = max(1, self.max_retries + 1)

        for attempt in range(1, max_attempts + 1):
            try:
                response = client.get(url)
                response.raise_for_status()
                return response.json()
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                body_snippet = exc.response.text[:300]
                retryable = status == 429 or status >= 500
                if retryable and attempt < max_attempts:
                    retry_after = _parse_retry_after(exc.response.headers.get("Retry-After"))
                    delay = max(retry_after, self.backoff_seconds * (2 ** (attempt - 1)))
                    logger.warning(
                        "mempool_space transient HTTP error, retrying: url=%s "
                        "attempt=%d/%d status=%s delay=%.2fs body=%r",
                        url,
                        attempt,
                        max_attempts,
                        status,
                        delay,
                        body_snippet,
                    )
                    if delay > 0:
                        time.sleep(delay)
                    continue
                logger.error(
                    "mempool_space fetch failed: url=%s status=%s body=%r",
                    url,
                    status,
                    body_snippet,
                )
                raise
            except (httpx.RequestError, ValueError) as exc:
                if attempt < max_attempts:
                    delay = self.backoff_seconds * (2 ** (attempt - 1))
                    logger.warning(
                        "mempool_space request error, retrying: url=%s attempt=%d/%d error=%s",
                        url,
                        attempt,
                        max_attempts,
                        exc,
                    )
                    if delay > 0:
                        time.sleep(delay)
                    continue
                logger.error("mempool_space fetch failed: url=%s error=%s", url, exc)
                raise

        raise RuntimeError(f"Unreachable retry loop termination for {url}")

    def _fetch_blocks(
        self,
        client: httpx.Client,
        base_url: str,
        start_ts_sec: int | None,
        last_block_height: int | None,
        request_delay_seconds: float,
    ) -> list[dict[str, Any]]:
        base = base_url.rstrip("/")
        tip_raw = self._get_json(client, f"{base}/api/blocks/tip/height")
        if not isinstance(tip_raw, int):
            raise TypeError(
                f"Expected int tip height from mempool.space, got {type(tip_raw).__name__}"
            )

        cursor_height = tip_raw
        collected: list[dict[str, Any]] = []
        seen_heights: set[int] = set()

        while cursor_height >= 0:
            if last_block_height is not None and cursor_height <= last_block_height:
                break

            batch = self._get_json(client, f"{base}/api/v1/blocks/{cursor_height}")
            if not isinstance(batch, list):
                raise TypeError(
                    f"Expected list payload from mempool.space blocks, got {type(batch).__name__}"
                )
            if not batch:
                break

            reached_stop = False
            min_height = cursor_height

            for block in batch:
                height = int(block["height"])
                min_height = min(min_height, height)
                if height in seen_heights:
                    continue
                seen_heights.add(height)

                if last_block_height is not None and height <= last_block_height:
                    reached_stop = True
                    continue

                block_ts_sec = int(block["timestamp"])
                if (
                    start_ts_sec is not None
                    and block_ts_sec < start_ts_sec - _BLOCK_TIMESTAMP_JITTER_SEC
                ):
                    reached_stop = True
                    continue

                if start_ts_sec is None or block_ts_sec >= start_ts_sec:
                    collected.append(block)

            if reached_stop or min_height <= 0:
                break

            next_cursor = min_height - 1
            if next_cursor >= cursor_height:
                break
            cursor_height = next_cursor

            if request_delay_seconds > 0:
                time.sleep(request_delay_seconds)

        collected.sort(key=lambda b: int(b["height"]))
        return collected

    def run(
        self,
        storage: BronzeStorage,
        state: StateStore,
        settings: IngestionSettings,
        client: httpx.Client,
        now_fn: Callable[[], datetime] | None = None,
    ) -> IngestionResult:
        now = (now_fn or (lambda: datetime.now(UTC)))().astimezone(UTC)
        prev_state = state.get_json(self.name) or {}
        last_block_height = prev_state.get("last_block_height")
        if last_block_height is not None:
            last_block_height = int(last_block_height)
            start_ts_sec = None
        else:
            start_ts_sec = int(now.timestamp()) - settings.mempool_initial_lookback_hours * 3600

        blocks = self._fetch_blocks(
            client=client,
            base_url=settings.mempool_base_url,
            start_ts_sec=start_ts_sec,
            last_block_height=last_block_height,
            request_delay_seconds=settings.mempool_request_delay_seconds,
        )

        if not blocks:
            logger.info("mempool_space already caught up (no new blocks)")
            return IngestionResult(
                source=self.name,
                status="skipped",
                records_written=0,
                files_written=[],
                details={"last_block_height": last_block_height},
            )

        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for block in blocks:
            ts_sec = int(block["timestamp"])
            date_str = datetime.fromtimestamp(ts_sec, tz=UTC).strftime("%Y-%m-%d")
            grouped[date_str].append(block)

        written_files: list[str] = []
        for date_str, day_blocks in sorted(grouped.items()):
            first_height = int(day_blocks[0]["height"])
            last_height = int(day_blocks[-1]["height"])
            rel_path = f"mempool_space/date={date_str}/blocks_{first_height}_{last_height}.parquet"
            table = _blocks_to_arrow(day_blocks, ingested_at=now)
            written_files.append(storage.write_parquet(rel_path, table))

        new_last_height = max(int(b["height"]) for b in blocks)
        state.put_json(
            self.name,
            {
                "last_block_height": new_last_height,
                "updated_at": now.isoformat(),
            },
        )

        logger.info(
            "mempool_space finished: blocks=%d files=%d last_block_height=%d",
            len(blocks),
            len(written_files),
            new_last_height,
        )
        return IngestionResult(
            source=self.name,
            status="success",
            records_written=len(blocks),
            files_written=written_files,
            details={"last_block_height": new_last_height},
        )
