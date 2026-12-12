from datetime import UTC, date, datetime

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from ingestion.config import IngestionSettings, interval_to_ms
from ingestion.state import StateStore
from ingestion.storage import BronzeStorage


def test_settings_parses_comma_separated_symbols_and_rejects_invalid_interval(monkeypatch):
    monkeypatch.setenv("BINANCE_SYMBOLS", "BTCUSDT, ETHUSDT ,SOLUSDT")
    monkeypatch.setenv("BINANCE_INTERVAL", "5m")
    settings = IngestionSettings(_env_file=None)
    assert settings.binance_symbols == ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
    assert settings.binance_interval == "5m"
    assert interval_to_ms("1m") == 60_000
    assert interval_to_ms("5m") == 300_000

    monkeypatch.setenv("BINANCE_INTERVAL", "2m")
    with pytest.raises(ValidationError):
        IngestionSettings(_env_file=None)


def test_bronze_storage_atomic_write_and_file_uri(tmp_path, monkeypatch):
    table = pa.table({"id": pa.array(["1", "2"], type=pa.string())})
    for uri in (str(tmp_path / "bronze"), f"file://{tmp_path / 'bronze_uri'}"):
        storage = BronzeStorage(uri)
        written = storage.write_parquet("sample/part-0.parquet", table)
        assert written.endswith("sample/part-0.parquet")
        read_back = pq.read_table(written.removeprefix("file://"))
        assert read_back.to_pydict() == {"id": ["1", "2"]}

    # Simulate failure inside pq.write_table and ensure no corrupt target or leftover tmp file remains
    storage = BronzeStorage(str(tmp_path / "bronze_fail"))
    monkeypatch.setattr(
        pq, "write_table", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("disk full"))
    )
    with pytest.raises(RuntimeError):
        storage.write_parquet("sample/bad.parquet", table)
    target_dir = tmp_path / "bronze_fail" / "sample"
    assert not any(target_dir.glob("*")) if target_dir.exists() else True


def test_state_store_roundtrip_inside_storage_uri(tmp_path):
    storage = BronzeStorage(str(tmp_path / "bronze"))
    store = StateStore(storage)
    assert store.get_json("binance_BTCUSDT_1m") is None
    store.put_json("binance_BTCUSDT_1m", {"last_closed_open_time_ms": 1700000000000})
    assert store.get_json("binance_BTCUSDT_1m") == {"last_closed_open_time_ms": 1700000000000}
    assert (tmp_path / "bronze" / "_state" / "binance_BTCUSDT_1m.json").is_file()


def test_settings_backfill_start_date_and_lag_defaults_and_validation(monkeypatch):
    settings = IngestionSettings(_env_file=None)
    assert settings.backfill_start_date == date(2025, 1, 18)
    assert settings.backfill_start_utc() == datetime(2025, 1, 18, 0, 0, 0, tzinfo=UTC)
    assert settings.ingestion_lag_minutes == 60
    assert settings.binance_interval == "1m"
    assert settings.mempool_request_delay_seconds == 0.3
    assert not hasattr(settings, "binance_initial_lookback_hours")
    assert not hasattr(settings, "mempool_initial_lookback_hours")

    monkeypatch.setenv("BACKFILL_START_DATE", "2022-10-01")
    monkeypatch.setenv("INGESTION_LAG_MINUTES", "120")
    custom = IngestionSettings(_env_file=None)
    assert custom.backfill_start_utc() == datetime(2022, 10, 1, 0, 0, 0, tzinfo=UTC)
    assert custom.ingestion_lag_minutes == 120

    for bad_date in ("01-10-2022", "2025-01-18T00:00:00Z", "not-a-date"):
        monkeypatch.setenv("BACKFILL_START_DATE", bad_date)
        with pytest.raises(ValidationError):
            IngestionSettings(_env_file=None)

    monkeypatch.setenv("BACKFILL_START_DATE", "2025-01-18")
    monkeypatch.setenv("INGESTION_LAG_MINUTES", "-1")
    with pytest.raises(ValidationError):
        IngestionSettings(_env_file=None)


def test_parse_retry_after_handles_seconds_http_date_and_invalid():
    from ingestion.http import parse_retry_after

    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    assert parse_retry_after(None, now=now) == 0.0
    assert parse_retry_after("  ", now=now) == 0.0
    assert parse_retry_after("42.5", now=now) == 42.5
    assert parse_retry_after("-5", now=now) == 0.0
    assert parse_retry_after("nan", now=now) == 0.0
    assert parse_retry_after("Thu, 01 Jan 2026 12:02:00 GMT", now=now) == 120.0
    assert parse_retry_after("Thu, 01 Jan 2026 11:59:00 GMT", now=now) == 0.0
    assert parse_retry_after("garbage", now=now) == 0.0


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

    # Separate 5xx + RequestError exponential backoff
    err_sleeps: list[float] = []
    err_calls = 0

    def err_handler(request: httpx.Request) -> httpx.Response:
        nonlocal err_calls
        err_calls += 1
        if err_calls == 1:
            raise httpx.ConnectError("boom", request=request)
        if err_calls == 2:
            return httpx.Response(503)
        return httpx.Response(200, text="ok")

    with httpx.Client(transport=httpx.MockTransport(err_handler)) as client:
        resp = get_with_retry(
            client,
            "https://example.com/data",
            source="test_src",
            max_retries=3,
            backoff_seconds=1.5,
            sleep_fn=err_sleeps.append,
        )
    assert resp.status_code == 200
    assert err_sleeps == [1.5, 3.0]


def test_get_with_retry_allow_statuses_and_terminal_failures():
    from ingestion.http import get_with_retry

    sleeps: list[float] = []

    def not_modified(request: httpx.Request) -> httpx.Response:
        return httpx.Response(304)

    with httpx.Client(transport=httpx.MockTransport(not_modified)) as client:
        resp = get_with_retry(
            client,
            "https://example.com/etag",
            source="test_src",
            allow_statuses=(304,),
            sleep_fn=sleeps.append,
        )
    assert resp.status_code == 304
    assert sleeps == []

    # Non-retryable 4xx fails immediately with no sleeps
    def not_found(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, text="missing")

    with (
        httpx.Client(transport=httpx.MockTransport(not_found)) as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        get_with_retry(
            client,
            "https://example.com/missing",
            source="test_src",
            sleep_fn=sleeps.append,
        )
    assert sleeps == []

    # Exhausting rate-limit schedule raises HTTPStatusError
    rl_sleeps: list[float] = []

    def always_429(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, text="slow down")

    with (
        httpx.Client(transport=httpx.MockTransport(always_429)) as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        get_with_retry(
            client,
            "https://example.com/rl",
            source="test_src",
            rate_limit_delays=(10.0, 20.0),
            sleep_fn=rl_sleeps.append,
        )
    assert rl_sleeps == [10.0, 20.0]


def test_get_json_with_retry_retries_malformed_json():
    from ingestion.http import get_json_with_retry

    sleeps: list[float] = []
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(200, text="{bad json")
        return httpx.Response(200, json={"ok": True})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        data = get_json_with_retry(
            client,
            "https://example.com/json",
            source="test_src",
            max_retries=2,
            backoff_seconds=2.0,
            sleep_fn=sleeps.append,
        )
    assert data == {"ok": True}
    assert sleeps == [2.0]

    # Exhausting JSON parse retries raises ValueError
    fail_sleeps: list[float] = []

    def bad_json(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="not json")

    with (
        httpx.Client(transport=httpx.MockTransport(bad_json)) as client,
        pytest.raises(ValueError),
    ):
        get_json_with_retry(
            client,
            "https://example.com/bad",
            source="test_src",
            max_retries=2,
            backoff_seconds=1.0,
            sleep_fn=fail_sleeps.append,
        )
    assert fail_sleeps == [1.0, 2.0]
