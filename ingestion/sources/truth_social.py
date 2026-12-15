"""Truth Social CNN archive connector writing immutable Bronze Parquet partitions."""

from __future__ import annotations

import logging
import time
from collections import defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

import httpx
import pyarrow as pa

from ingestion.config import IngestionSettings
from ingestion.http import DEFAULT_RATE_LIMIT_DELAYS, get_with_retry
from ingestion.sources.base import IngestionResult
from ingestion.state import StateStore
from ingestion.storage import BronzeStorage

logger = logging.getLogger(__name__)

TRUTH_SOCIAL_ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("created_at", pa.string()),
        pa.field("content", pa.string()),
        pa.field("url", pa.string()),
        pa.field("media", pa.list_(pa.string())),
        pa.field("replies_count", pa.int64(), nullable=True),
        pa.field("reblogs_count", pa.int64(), nullable=True),
        pa.field("favourites_count", pa.int64(), nullable=True),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
        pa.field("source_etag", pa.string(), nullable=True),
    ]
)


def _format_age(latest_iso: str | None, now: datetime) -> str:
    """Format elapsed age from an ISO-8601 timestamp string to `now` as human-readable text."""
    if not latest_iso:
        return "unknown"
    try:
        latest_dt = datetime.fromisoformat(latest_iso)
    except (TypeError, ValueError):
        return "unknown"
    if latest_dt.tzinfo is None:
        latest_dt = latest_dt.replace(tzinfo=UTC)
    else:
        latest_dt = latest_dt.astimezone(UTC)
    age_seconds = max(0.0, (now.astimezone(UTC) - latest_dt).total_seconds())
    if age_seconds < 60:
        return f"{age_seconds:.0f}s"
    if age_seconds < 3600:
        return f"{age_seconds / 60:.1f}m"
    if age_seconds < 86400:
        return f"{age_seconds / 3600:.1f}h"
    return f"{age_seconds / 86400:.1f}d"


def _parse_archive_rows(payload: object) -> list[tuple[int, datetime, dict[str, Any]]]:
    """Validate the archive JSON list and parse each post's integer ID and UTC timestamp."""
    if not isinstance(payload, list):
        raise TypeError(
            f"Expected JSON list from truth_social archive, got {type(payload).__name__}"
        )
    parsed: list[tuple[int, datetime, dict[str, Any]]] = []
    for row in payload:
        if not isinstance(row, dict) or row.get("id") is None:
            raise ValueError("Truth Social archive item must be an object with non-null 'id'")
        raw_id = str(row["id"]).strip()
        if not raw_id:
            raise ValueError("Truth Social archive item 'id' must not be empty")
        post_id = int(raw_id)
        created_at = row.get("created_at")
        if not isinstance(created_at, str) or not created_at.strip():
            raise ValueError(f"Truth Social post {post_id} missing valid 'created_at'")
        created_dt = datetime.fromisoformat(created_at)
        if created_dt.tzinfo is None:
            created_dt = created_dt.replace(tzinfo=UTC)
        else:
            created_dt = created_dt.astimezone(UTC)
        parsed.append((post_id, created_dt, row))
    return parsed


def _records_to_arrow(
    records: list[dict[str, Any]],
    ingested_at: datetime,
    source_etag: str | None,
) -> pa.Table:
    n = len(records)
    ids: list[str] = []
    created_ats: list[str | None] = []
    contents: list[str | None] = []
    urls: list[str | None] = []
    media_lists: list[list[str]] = []
    replies: list[int | None] = []
    reblogs: list[int | None] = []
    favourites: list[int | None] = []

    for row in records:
        if not isinstance(row, dict) or row.get("id") is None:
            raise ValueError("Truth Social archive item must be an object with non-null 'id'")
        ids.append(str(row["id"]))
        created_ats.append(row.get("created_at"))
        contents.append(row.get("content"))
        urls.append(row.get("url"))
        raw_media = row.get("media") or []
        media_lists.append([str(item) for item in raw_media])
        replies.append(row.get("replies_count"))
        reblogs.append(row.get("reblogs_count"))
        favourites.append(row.get("favourites_count"))

    return pa.table(
        {
            "id": pa.array(ids, type=pa.string()),
            "created_at": pa.array(created_ats, type=pa.string()),
            "content": pa.array(contents, type=pa.string()),
            "url": pa.array(urls, type=pa.string()),
            "media": pa.array(media_lists, type=pa.list_(pa.string())),
            "replies_count": pa.array(replies, type=pa.int64()),
            "reblogs_count": pa.array(reblogs, type=pa.int64()),
            "favourites_count": pa.array(favourites, type=pa.int64()),
            "ingested_at": pa.array([ingested_at] * n, type=pa.timestamp("us", tz="UTC")),
            "source_etag": pa.array([source_etag] * n, type=pa.string()),
        },
        schema=TRUTH_SOCIAL_ARROW_SCHEMA,
    )


class TruthSocialConnector:
    """Fetches the CNN Truth Social archive conditionally and writes date-partitioned Parquet."""

    name = "truth_social"

    def __init__(
        self,
        max_retries: int = 3,
        backoff_seconds: float = 1.0,
        rate_limit_delays: Sequence[float] = DEFAULT_RATE_LIMIT_DELAYS,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.rate_limit_delays = rate_limit_delays
        self.sleep_fn = sleep_fn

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
        prev_latest_post_raw = prev_state.get("last_post_created_at")
        prev_latest_post_iso = (
            prev_latest_post_raw
            if isinstance(prev_latest_post_raw, str) and prev_latest_post_raw.strip()
            else None
        )

        headers: dict[str, str] = {}
        if prev_state.get("last_post_id") is not None:
            if prev_state.get("etag"):
                headers["If-None-Match"] = str(prev_state["etag"])
            if prev_state.get("last_modified"):
                headers["If-Modified-Since"] = str(prev_state["last_modified"])

        response = get_with_retry(
            client,
            settings.truth_social_url,
            source=self.name,
            headers=headers,
            allow_statuses=(304,),
            rate_limit_delays=self.rate_limit_delays,
            max_retries=self.max_retries,
            backoff_seconds=self.backoff_seconds,
            sleep_fn=self.sleep_fn,
        )
        if response.status_code == 304:
            logger.info(
                "truth_social unchanged (HTTP 304 Not Modified), skipping snapshot "
                "latest_post_created_at=%s age=%s",
                prev_latest_post_iso or "unknown",
                _format_age(prev_latest_post_iso, now),
            )
            return IngestionResult(
                source=self.name,
                status="skipped",
                records_written=0,
                files_written=[],
                details={
                    "status_code": 304,
                    "latest_post_created_at": prev_latest_post_iso,
                },
            )

        try:
            payload = response.json()
            parsed = _parse_archive_rows(payload)
            latest_post_iso = (
                max(item[1] for item in parsed).isoformat() if parsed else prev_latest_post_iso
            )
            etag = response.headers.get("ETag")
            last_modified = response.headers.get("Last-Modified")

            prev_last_id = prev_state.get("last_post_id")
            if prev_last_id is not None:
                prev_last_id_int = int(prev_last_id)
                matching = [item for item in parsed if item[0] > prev_last_id_int]
            else:
                backfill_start = settings.backfill_start_utc()
                matching = [item for item in parsed if item[1] >= backfill_start]

            matching.sort(key=lambda item: item[0])
            grouped: dict[str, list[tuple[int, datetime, dict[str, Any]]]] = defaultdict(list)
            for item in matching:
                date_str = item[1].strftime("%Y-%m-%d")
                grouped[date_str].append(item)

            tables_to_write: list[tuple[str, pa.Table]] = []
            for date_str in sorted(grouped):
                day_items = grouped[date_str]
                first_id = day_items[0][0]
                last_id = day_items[-1][0]
                rel_path = f"truth_social/date={date_str}/posts_{first_id}_{last_id}.parquet"
                table = _records_to_arrow(
                    [item[2] for item in day_items],
                    ingested_at=now,
                    source_etag=etag,
                )
                tables_to_write.append((rel_path, table))
        except Exception as exc:
            logger.error(
                "truth_social payload parsing/conversion failed: url=%s error=%s",
                settings.truth_social_url,
                exc,
            )
            raise

        if not matching:
            new_state: dict[str, Any] = {
                "last_ingested_at": now.isoformat(),
                "record_count": 0,
            }
            if prev_last_id is not None:
                new_state["last_post_id"] = str(prev_last_id)
            elif parsed:
                new_state["last_post_id"] = str(max(item[0] for item in parsed))
            if latest_post_iso is not None:
                new_state["last_post_created_at"] = latest_post_iso
            if etag:
                new_state["etag"] = etag
            if last_modified:
                new_state["last_modified"] = last_modified
            state.put_json(self.name, new_state)
            logger.info(
                "truth_social had no new posts since watermark, skipping write "
                "latest_post_created_at=%s age=%s",
                latest_post_iso or "unknown",
                _format_age(latest_post_iso, now),
            )
            return IngestionResult(
                source=self.name,
                status="skipped",
                records_written=0,
                files_written=[],
                details={
                    "etag": etag,
                    "last_modified": last_modified,
                    "latest_post_created_at": latest_post_iso,
                },
            )

        written_files = [
            storage.write_parquet(rel_path, table) for rel_path, table in tables_to_write
        ]

        new_state = {
            "last_post_id": str(matching[-1][0]),
            "last_ingested_at": now.isoformat(),
            "record_count": len(matching),
        }
        if latest_post_iso is not None:
            new_state["last_post_created_at"] = latest_post_iso
        if etag:
            new_state["etag"] = etag
        if last_modified:
            new_state["last_modified"] = last_modified
        state.put_json(self.name, new_state)

        logger.info(
            "truth_social wrote %d records across %d files latest_post_created_at=%s age=%s",
            len(matching),
            len(written_files),
            latest_post_iso or "unknown",
            _format_age(latest_post_iso, now),
        )
        return IngestionResult(
            source=self.name,
            status="success",
            records_written=len(matching),
            files_written=written_files,
            details={
                "etag": etag,
                "last_modified": last_modified,
                "latest_post_created_at": latest_post_iso,
            },
        )
