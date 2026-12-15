"""Public Mempool.space REST API (/api/v1/blocks) connector for Bronze Parquet."""

from __future__ import annotations

import json
import logging
import time
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pyarrow as pa

from ingestion.config import IngestionSettings
from ingestion.http import DEFAULT_RATE_LIMIT_DELAYS, get_json_with_retry, get_with_retry
from ingestion.sources.base import IngestionResult
from ingestion.state import StateStore
from ingestion.storage import BronzeStorage

logger = logging.getLogger(__name__)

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


def _is_non_bool_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_block(block: Any) -> dict[str, Any]:
    if not isinstance(block, dict):
        raise TypeError(f"Expected dict block from mempool.space, got {type(block).__name__}")
    block_id = block.get("id")
    if not isinstance(block_id, str) or not block_id.strip():
        raise ValueError(f"Invalid block id in mempool.space payload: {block_id!r}")
    height = block.get("height")
    if not _is_non_bool_int(height) or height < 0:
        raise ValueError(f"Invalid block height in mempool.space payload: {height!r}")
    timestamp = block.get("timestamp")
    if not _is_non_bool_int(timestamp):
        raise ValueError(f"Invalid block timestamp in mempool.space payload: {timestamp!r}")
    tx_count = block.get("tx_count")
    if not _is_non_bool_int(tx_count) or tx_count < 0:
        raise ValueError(f"Invalid block tx_count in mempool.space payload: {tx_count!r}")
    return block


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
                [
                    str(b["merkle_root"]) if b.get("merkle_root") is not None else None
                    for b in blocks
                ],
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
                    str(b["previousblockhash"]) if b.get("previousblockhash") is not None else None
                    for b in blocks
                ],
                type=pa.string(),
            ),
            "mediantime": pa.array(
                [int(b["mediantime"]) if b.get("mediantime") is not None else None for b in blocks],
                type=pa.int64(),
            ),
            "stale": pa.array(
                [bool(b["stale"]) if b.get("stale") is not None else None for b in blocks],
                type=pa.bool_(),
            ),
            "extras_json": pa.array(
                [
                    json.dumps(b["extras"], sort_keys=True) if b.get("extras") is not None else None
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
        checkpoint_blocks: int = 300,
        max_retries: int = 3,
        backoff_seconds: float = 1.0,
        rate_limit_delays: Sequence[float] = DEFAULT_RATE_LIMIT_DELAYS,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if checkpoint_blocks < 1:
            raise ValueError(f"checkpoint_blocks must be >= 1, got {checkpoint_blocks}")
        self.checkpoint_blocks = checkpoint_blocks
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.rate_limit_delays = rate_limit_delays
        self.sleep_fn = sleep_fn

    def _get_json(self, client: httpx.Client, url: str) -> Any:
        return get_json_with_retry(
            client,
            url,
            source=self.name,
            rate_limit_delays=self.rate_limit_delays,
            max_retries=self.max_retries,
            backoff_seconds=self.backoff_seconds,
            sleep_fn=self.sleep_fn,
        )

    def _lookup_block_at_timestamp(
        self,
        client: httpx.Client,
        base: str,
        ts_sec: int,
    ) -> tuple[int, dict[str, Any]]:
        payload = self._get_json(client, f"{base}/api/v1/mining/blocks/timestamp/{ts_sec}")
        if not isinstance(payload, dict):
            raise TypeError(
                f"Expected dict from mempool.space timestamp lookup, got {type(payload).__name__}"
            )
        height = payload.get("height")
        if not _is_non_bool_int(height) or height < 0:
            raise ValueError(f"Invalid block height from mempool.space: {height!r}")
        return int(height), payload

    def _resolve_end_height(
        self,
        client: httpx.Client,
        base: str,
        cutoff_sec: int,
        lag_minutes: int,
    ) -> int:
        if lag_minutes > 0:
            height, _ = self._lookup_block_at_timestamp(client, base, cutoff_sec)
            return height

        response = get_with_retry(
            client,
            f"{base}/api/blocks/tip/height",
            source=self.name,
            rate_limit_delays=self.rate_limit_delays,
            max_retries=self.max_retries,
            backoff_seconds=self.backoff_seconds,
            sleep_fn=self.sleep_fn,
        )
        text = response.text.strip()
        try:
            height = int(text)
        except ValueError as exc:
            raise ValueError(
                f"Expected integer tip height from mempool.space, got {text!r}"
            ) from exc
        if height < 0:
            raise ValueError(f"Expected non-negative tip height from mempool.space, got {height}")
        return height

    def _resolve_start_height(
        self,
        client: httpx.Client,
        base: str,
        start_dt: datetime,
    ) -> int:
        height, payload = self._lookup_block_at_timestamp(client, base, int(start_dt.timestamp()))
        ts_raw = payload.get("timestamp")
        if not isinstance(ts_raw, str) or not ts_raw.strip():
            raise ValueError(f"Invalid block timestamp from mempool.space: {ts_raw!r}")
        block_dt = datetime.fromisoformat(ts_raw.strip())
        if block_dt.tzinfo is None:
            block_dt = block_dt.replace(tzinfo=UTC)
        return height if block_dt >= start_dt else height + 1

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
            if not _is_non_bool_int(last_block_height) or last_block_height < 0:
                raise ValueError(f"Invalid last_block_height in state: {last_block_height!r}")
            last_block_height = int(last_block_height)

        cutoff_dt = now - timedelta(minutes=settings.ingestion_lag_minutes)
        cutoff_sec = int(cutoff_dt.timestamp())
        start_dt = settings.backfill_start_utc()
        if cutoff_sec < 0 or (last_block_height is None and start_dt > cutoff_dt):
            logger.info(
                "mempool_space empty target window (lagged cutoff precedes start); skipping"
            )
            return IngestionResult(
                source=self.name,
                status="skipped",
                records_written=0,
                files_written=[],
                details={"last_block_height": last_block_height},
            )

        base = settings.mempool_base_url.rstrip("/")
        end_height = self._resolve_end_height(
            client, base, cutoff_sec, settings.ingestion_lag_minutes
        )
        start_height = (
            last_block_height + 1
            if last_block_height is not None
            else self._resolve_start_height(client, base, start_dt)
        )

        if start_height > end_height:
            logger.info("mempool_space already caught up (no new blocks)")
            return IngestionResult(
                source=self.name,
                status="skipped",
                records_written=0,
                files_written=[],
                details={"last_block_height": last_block_height},
            )

        page_span = min(14, self.checkpoint_blocks - 1)
        next_height = start_height
        buffer: list[dict[str, Any]] = []
        written_files: list[str] = []
        total_records = 0

        def _flush_buffer() -> None:
            nonlocal buffer, total_records
            if not buffer:
                return
            grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for block in buffer:
                ts_sec = int(block["timestamp"])
                date_str = datetime.fromtimestamp(ts_sec, tz=UTC).strftime("%Y-%m-%d")
                grouped[date_str].append(block)

            for date_str, day_blocks in sorted(grouped.items()):
                first_h = int(day_blocks[0]["height"])
                last_h = int(day_blocks[-1]["height"])
                rel_path = f"mempool_space/date={date_str}/blocks_{first_h}_{last_h}.parquet"
                table = _blocks_to_arrow(day_blocks, ingested_at=now)
                written_files.append(storage.write_parquet(rel_path, table))

            max_h = max(int(b["height"]) for b in buffer)
            state.put_json(
                self.name,
                {
                    "last_block_height": max_h,
                    "updated_at": now.isoformat(),
                },
            )
            total_records += len(buffer)
            target_blocks = end_height - start_height + 1
            logger.info(
                "mempool_space checkpoint: blocks=%d/%d last_block_height=%d",
                total_records,
                target_blocks,
                max_h,
            )
            buffer = []

        while next_height <= end_height:
            page_top = min(end_height, next_height + page_span)
            batch = self._get_json(client, f"{base}/api/v1/blocks/{page_top}")
            if not isinstance(batch, list):
                raise TypeError(
                    f"Expected list payload from mempool.space blocks, got {type(batch).__name__}"
                )

            by_height: dict[int, dict[str, Any]] = {}
            for raw_block in batch:
                block = _validate_block(raw_block)
                height = int(block["height"])
                if next_height <= height <= page_top and height not in by_height:
                    by_height[height] = block

            page_blocks = [by_height[h] for h in sorted(by_height)]
            expected_heights = list(range(next_height, page_top + 1))
            if [int(b["height"]) for b in page_blocks] != expected_heights:
                raise ValueError(
                    f"Incomplete or gapped blocks from mempool.space for "
                    f"{next_height}..{page_top}: got {[int(b['height']) for b in page_blocks]}"
                )

            buffer.extend(page_blocks)
            next_height = page_top + 1

            if len(buffer) >= self.checkpoint_blocks or next_height > end_height:
                _flush_buffer()

            if next_height <= end_height and settings.mempool_request_delay_seconds > 0:
                self.sleep_fn(settings.mempool_request_delay_seconds)

        logger.info(
            "mempool_space finished: blocks=%d files=%d last_block_height=%d",
            total_records,
            len(written_files),
            end_height,
        )
        return IngestionResult(
            source=self.name,
            status="success",
            records_written=total_records,
            files_written=written_files,
            details={"last_block_height": end_height},
        )
