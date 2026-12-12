"""Shared HTTP retry helpers with escalating rate-limit handling."""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable, Container, Mapping, Sequence
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

logger = logging.getLogger(__name__)

DEFAULT_RATE_LIMIT_DELAYS: tuple[float, ...] = (60.0, 900.0, 3600.0)


def parse_retry_after(value: str | None, now: datetime | None = None) -> float:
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


def get_with_retry(
    client: httpx.Client,
    url: str,
    *,
    source: str,
    params: Mapping[str, str] | None = None,
    headers: Mapping[str, str] | None = None,
    allow_statuses: Container[int] = (),
    rate_limit_delays: Sequence[float] = DEFAULT_RATE_LIMIT_DELAYS,
    max_retries: int = 3,
    backoff_seconds: float = 1.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> httpx.Response:
    """Perform an HTTP GET with escalating delays on 429/418 and exponential backoff on 5xx/network errors."""
    rl_attempt = 0
    err_attempt = 0

    while True:
        try:
            response = client.get(url, params=params, headers=headers)
            if response.status_code in allow_statuses:
                return response
            response.raise_for_status()
            return response
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            body_snippet = exc.response.text[:300]
            retry_after = parse_retry_after(exc.response.headers.get("Retry-After"))

            if status in (429, 418):
                if rl_attempt < len(rate_limit_delays):
                    rl_attempt += 1
                    delay = max(retry_after, float(rate_limit_delays[rl_attempt - 1]))
                    logger.warning(
                        "HTTP rate-limit response, retrying: source=%s url=%s status=%s "
                        "attempt=%d/%d delay=%.2fs body=%r",
                        source,
                        url,
                        status,
                        rl_attempt,
                        len(rate_limit_delays),
                        delay,
                        body_snippet,
                    )
                    if delay > 0:
                        sleep_fn(delay)
                    continue
                logger.error(
                    "HTTP rate-limit retries exhausted: source=%s url=%s status=%s "
                    "attempts=%d body=%r",
                    source,
                    url,
                    status,
                    rl_attempt,
                    body_snippet,
                )
                raise

            if status >= 500:
                if err_attempt < max_retries:
                    err_attempt += 1
                    delay = max(retry_after, backoff_seconds * (2 ** (err_attempt - 1)))
                    logger.warning(
                        "HTTP server error, retrying: source=%s url=%s status=%s "
                        "attempt=%d/%d delay=%.2fs body=%r",
                        source,
                        url,
                        status,
                        err_attempt,
                        max_retries,
                        delay,
                        body_snippet,
                    )
                    if delay > 0:
                        sleep_fn(delay)
                    continue
                logger.error(
                    "HTTP server retries exhausted: source=%s url=%s status=%s attempts=%d body=%r",
                    source,
                    url,
                    status,
                    err_attempt,
                    body_snippet,
                )
                raise

            logger.error(
                "HTTP non-retryable error: source=%s url=%s status=%s body=%r",
                source,
                url,
                status,
                body_snippet,
            )
            raise
        except httpx.RequestError as exc:
            if err_attempt < max_retries:
                err_attempt += 1
                delay = backoff_seconds * (2 ** (err_attempt - 1))
                logger.warning(
                    "HTTP transport error, retrying: source=%s url=%s attempt=%d/%d "
                    "delay=%.2fs error=%r",
                    source,
                    url,
                    err_attempt,
                    max_retries,
                    delay,
                    exc,
                )
                if delay > 0:
                    sleep_fn(delay)
                continue
            logger.error(
                "HTTP transport retries exhausted: source=%s url=%s attempts=%d error=%r",
                source,
                url,
                err_attempt,
                exc,
            )
            raise


def get_json_with_retry(
    client: httpx.Client,
    url: str,
    *,
    source: str,
    params: Mapping[str, str] | None = None,
    headers: Mapping[str, str] | None = None,
    rate_limit_delays: Sequence[float] = DEFAULT_RATE_LIMIT_DELAYS,
    max_retries: int = 3,
    backoff_seconds: float = 1.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Any:
    """Fetch JSON via get_with_retry, retrying malformed JSON responses with exponential backoff."""
    json_attempt = 0

    while True:
        response = get_with_retry(
            client,
            url,
            source=source,
            params=params,
            headers=headers,
            rate_limit_delays=rate_limit_delays,
            max_retries=max_retries,
            backoff_seconds=backoff_seconds,
            sleep_fn=sleep_fn,
        )
        try:
            return response.json()
        except ValueError as exc:
            if json_attempt < max_retries:
                json_attempt += 1
                delay = backoff_seconds * (2 ** (json_attempt - 1))
                logger.warning(
                    "Malformed JSON response, retrying: source=%s url=%s attempt=%d/%d "
                    "delay=%.2fs error=%r",
                    source,
                    url,
                    json_attempt,
                    max_retries,
                    delay,
                    exc,
                )
                if delay > 0:
                    sleep_fn(delay)
                continue
            logger.error(
                "Malformed JSON retries exhausted: source=%s url=%s attempts=%d error=%r body=%r",
                source,
                url,
                json_attempt,
                exc,
                response.text[:300],
            )
            raise
