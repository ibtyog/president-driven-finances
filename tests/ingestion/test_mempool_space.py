import json
from datetime import UTC, date, datetime

import httpx
import pyarrow.parquet as pq
import pytest

from ingestion.config import IngestionSettings
from ingestion.sources.mempool_space import MempoolSpaceConnector
from ingestion.state import StateStore
from ingestion.storage import BronzeStorage


def _block(
    height: int,
    ts_sec: int,
    tx_count: int = 2500,
    median_fee: float = 12.5,
    *,
    stale: bool | int | None = False,
    previousblockhash: str | None = "default",
    difficulty: float = 100_000_000_000.0,
) -> dict:
    prev_hash = (
        f"0000000000000000000{height - 1}" if previousblockhash == "default" else previousblockhash
    )
    return {
        "id": f"0000000000000000000{height}",
        "height": height,
        "version": 536870912,
        "timestamp": ts_sec,
        "bits": 386012787,
        "nonce": 123456,
        "difficulty": difficulty,
        "merkle_root": f"merkle_{height}",
        "tx_count": tx_count,
        "size": 1_500_000,
        "weight": 3_995_000,
        "previousblockhash": prev_hash,
        "mediantime": ts_sec - 300,
        "stale": stale,
        "extras": {
            "medianFee": median_fee,
            "avgFeeRate": 15,
            "totalFees": 25_000_000,
            "pool": {"name": "Foundry USA"},
        },
    }


def test_mempool_initial_backfill_resolves_start_and_lag_heights_and_writes_contiguous_blocks(
    tmp_path,
):
    """Verify start/lag height resolution, out-of-order block retention, and MySQL/nullable fields."""
    now_dt = datetime(2025, 1, 18, 2, 0, 0, tzinfo=UTC)
    start_ts = int(datetime(2025, 1, 18, 0, 0, 0, tzinfo=UTC).timestamp())
    cutoff_ts = int(now_dt.timestamp()) - 60 * 60

    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        backfill_start_date=date(2025, 1, 18),
        ingestion_lag_minutes=60,
        mempool_request_delay_seconds=0.0,
    )

    blocks_page = [
        _block(103, cutoff_ts - 300),
        # Out-of-order timestamp before start_ts, MySQL integer stale=0, None prevhash, int difficulty.
        _block(
            102,
            start_ts - 120,
            tx_count=1,
            median_fee=0.0,
            stale=0,
            previousblockhash=None,
            difficulty=1,
        ),
        _block(101, start_ts + 60),
        _block(100, start_ts - 600),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == f"/api/v1/mining/blocks/timestamp/{start_ts}":
            return httpx.Response(
                200, json={"height": 100, "timestamp": "2025-01-17T23:50:00.000Z"}
            )
        if path == f"/api/v1/mining/blocks/timestamp/{cutoff_ts}":
            return httpx.Response(
                200, json={"height": 103, "timestamp": "2025-01-18T00:55:00.000Z"}
            )
        if path == "/api/v1/blocks/103":
            return httpx.Response(200, json=blocks_page)
        return httpx.Response(404)

    sleeps: list[float] = []
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        res = MempoolSpaceConnector(sleep_fn=sleeps.append).run(
            storage, state, settings, client, now_fn=lambda: now_dt
        )

    assert res.status == "success"
    assert res.records_written == 3
    assert sleeps == []

    assert any("date=2025-01-17" in f and "blocks_102_102.parquet" in f for f in res.files_written)
    assert any("date=2025-01-18" in f and "blocks_101_103.parquet" in f for f in res.files_written)

    cols_to_read = ["height", "stale", "tx_count", "previousblockhash", "difficulty", "extras_json"]
    all_rows: dict[int, dict] = {}
    for file_path in res.files_written:
        table = pq.read_table(file_path, columns=cols_to_read)
        data = table.to_pydict()
        for idx, height in enumerate(data["height"]):
            all_rows[height] = {col: data[col][idx] for col in cols_to_read}

    assert sorted(all_rows) == [101, 102, 103]
    assert all_rows[102]["stale"] is False
    assert all_rows[102]["tx_count"] == 1
    assert all_rows[102]["previousblockhash"] is None
    assert all_rows[102]["difficulty"] == 1.0
    extras_parsed = json.loads(all_rows[103]["extras_json"])
    assert extras_parsed["medianFee"] == 12.5
    assert extras_parsed["pool"]["name"] == "Foundry USA"

    saved_state = state.get_json("mempool_space")
    assert saved_state is not None
    assert saved_state["last_block_height"] == 103


def test_mempool_checkpoints_chunks_and_resumes_after_mid_backfill_error_and_escalates_429(
    tmp_path,
):
    """Verify chunk checkpoints survive mid-backfill failures and 429 escalates starting at 60s."""
    now_dt = datetime(2025, 1, 18, 2, 0, 0, tzinfo=UTC)
    start_ts = int(datetime(2025, 1, 18, 0, 0, 0, tzinfo=UTC).timestamp())
    cutoff_ts = int(now_dt.timestamp()) - 60 * 60

    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        backfill_start_date=date(2025, 1, 18),
        ingestion_lag_minutes=60,
        mempool_request_delay_seconds=0.0,
    )

    page2_calls = 0

    def handler_run1(request: httpx.Request) -> httpx.Response:
        nonlocal page2_calls
        path = request.url.path
        if path == f"/api/v1/mining/blocks/timestamp/{start_ts}":
            return httpx.Response(
                200, json={"height": 101, "timestamp": "2025-01-18T00:05:00.000Z"}
            )
        if path == f"/api/v1/mining/blocks/timestamp/{cutoff_ts}":
            return httpx.Response(
                200, json={"height": 104, "timestamp": "2025-01-18T00:55:00.000Z"}
            )
        if path == "/api/v1/blocks/102":
            return httpx.Response(
                200, json=[_block(102, start_ts + 600), _block(101, start_ts + 300)]
            )
        if path == "/api/v1/blocks/104":
            page2_calls += 1
            return httpx.Response(429)
        return httpx.Response(404)

    sleeps_run1: list[float] = []
    with (
        httpx.Client(transport=httpx.MockTransport(handler_run1)) as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        MempoolSpaceConnector(
            checkpoint_blocks=2,
            rate_limit_delays=(60.0,),
            sleep_fn=sleeps_run1.append,
        ).run(storage, state, settings, client, now_fn=lambda: now_dt)

    assert page2_calls == 2
    assert sleeps_run1 == [60.0]
    assert state.get_json("mempool_space")["last_block_height"] == 102
    chunk1_file = (
        tmp_path / "bronze" / "mempool_space" / "date=2025-01-18" / "blocks_101_102.parquet"
    )
    assert chunk1_file.is_file()
    assert pq.read_table(chunk1_file).column("height").to_pylist() == [101, 102]

    # Resume from checkpoint 102: request for 104 hits 429 once (60s sleep), then succeeds.
    resume_calls: list[str] = []
    page2_resume_calls = 0

    def handler_run2(request: httpx.Request) -> httpx.Response:
        nonlocal page2_resume_calls
        path = request.url.path
        resume_calls.append(path)
        if path == f"/api/v1/mining/blocks/timestamp/{cutoff_ts}":
            return httpx.Response(
                200, json={"height": 104, "timestamp": "2025-01-18T00:55:00.000Z"}
            )
        if path == "/api/v1/blocks/104":
            page2_resume_calls += 1
            if page2_resume_calls == 1:
                return httpx.Response(429)
            return httpx.Response(
                200, json=[_block(104, start_ts + 1200), _block(103, start_ts + 900)]
            )
        return httpx.Response(404)

    sleeps_run2: list[float] = []
    with httpx.Client(transport=httpx.MockTransport(handler_run2)) as client:
        res2 = MempoolSpaceConnector(
            checkpoint_blocks=2,
            sleep_fn=sleeps_run2.append,
        ).run(storage, state, settings, client, now_fn=lambda: now_dt)

    assert res2.status == "success"
    assert res2.records_written == 2
    assert sleeps_run2 == [60.0]
    assert f"/api/v1/mining/blocks/timestamp/{start_ts}" not in resume_calls
    assert "/api/v1/blocks/102" not in resume_calls
    assert state.get_json("mempool_space")["last_block_height"] == 104

    chunk2_file = (
        tmp_path / "bronze" / "mempool_space" / "date=2025-01-18" / "blocks_103_104.parquet"
    )
    assert chunk2_file.is_file()
    assert pq.read_table(chunk2_file).column("height").to_pylist() == [103, 104]


def test_mempool_zero_lag_uses_text_plain_tip_and_skips_when_caught_up(tmp_path):
    """Verify lag=0 reads text/plain /api/blocks/tip/height and skips when already caught up."""
    now_dt = datetime(2025, 1, 18, 1, 5, 10, tzinfo=UTC)
    block_ts = int(datetime(2025, 1, 18, 0, 42, 0, tzinfo=UTC).timestamp())

    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    state.put_json("mempool_space", {"last_block_height": 102})

    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        ingestion_lag_minutes=0,
        mempool_request_delay_seconds=0.0,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/blocks/tip/height":
            return httpx.Response(200, text="103", headers={"Content-Type": "text/plain"})
        if path == "/api/v1/blocks/103":
            return httpx.Response(200, json=[_block(103, block_ts), _block(102, block_ts - 600)])
        return httpx.Response(404)

    sleeps: list[float] = []
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        res1 = MempoolSpaceConnector(sleep_fn=sleeps.append).run(
            storage, state, settings, client, now_fn=lambda: now_dt
        )
        res2 = MempoolSpaceConnector(sleep_fn=sleeps.append).run(
            storage, state, settings, client, now_fn=lambda: now_dt
        )

    assert res1.status == "success"
    assert res1.records_written == 1
    assert state.get_json("mempool_space")["last_block_height"] == 103
    assert res2.status == "skipped"
    assert res2.records_written == 0
    assert sleeps == []


def test_mempool_skips_when_lagged_cutoff_precedes_backfill_start_and_rejects_gapped_page(tmp_path):
    """Verify empty start > cutoff window skips cleanly and gapped block pages raise ValueError."""
    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        backfill_start_date=date(2025, 1, 18),
        ingestion_lag_minutes=60,
        mempool_request_delay_seconds=0.0,
    )

    # now - 60m = 2025-01-17T23:30:00Z < 2025-01-18T00:00:00Z -> skipped without HTTP calls.
    early_now = datetime(2025, 1, 18, 0, 30, 0, tzinfo=UTC)

    def fail_if_called(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Unexpected HTTP call: {request.url}")

    with httpx.Client(transport=httpx.MockTransport(fail_if_called)) as client:
        skipped = MempoolSpaceConnector(sleep_fn=lambda _: None).run(
            storage, state, settings, client, now_fn=lambda: early_now
        )

    assert skipped.status == "skipped"
    assert skipped.records_written == 0
    assert skipped.files_written == []
    assert state.get_json("mempool_space") is None

    # Gapped block page (missing height 102) must raise ValueError rather than skipping a block.
    now_dt = datetime(2025, 1, 18, 2, 0, 0, tzinfo=UTC)
    start_ts = int(datetime(2025, 1, 18, 0, 0, 0, tzinfo=UTC).timestamp())
    cutoff_ts = int(now_dt.timestamp()) - 60 * 60

    def gapped_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == f"/api/v1/mining/blocks/timestamp/{start_ts}":
            return httpx.Response(
                200, json={"height": 101, "timestamp": "2025-01-18T00:05:00.000Z"}
            )
        if path == f"/api/v1/mining/blocks/timestamp/{cutoff_ts}":
            return httpx.Response(
                200, json={"height": 103, "timestamp": "2025-01-18T00:55:00.000Z"}
            )
        if path == "/api/v1/blocks/103":
            return httpx.Response(
                200, json=[_block(103, start_ts + 600), _block(101, start_ts + 300)]
            )
        return httpx.Response(404)

    with (
        httpx.Client(transport=httpx.MockTransport(gapped_handler)) as client,
        pytest.raises(ValueError, match="Incomplete or gapped"),
    ):
        MempoolSpaceConnector(sleep_fn=lambda _: None).run(
            storage, state, settings, client, now_fn=lambda: now_dt
        )


def test_mempool_logs_checkpoint_on_buffer_flush(tmp_path, caplog):
    now_dt = datetime(2025, 1, 18, 2, 0, 0, tzinfo=UTC)
    start_ts = int(datetime(2025, 1, 18, 0, 0, 0, tzinfo=UTC).timestamp())
    cutoff_ts = int(now_dt.timestamp()) - 60 * 60

    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        backfill_start_date=date(2025, 1, 18),
        ingestion_lag_minutes=60,
        mempool_request_delay_seconds=0.0,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == f"/api/v1/mining/blocks/timestamp/{start_ts}":
            return httpx.Response(
                200, json={"height": 101, "timestamp": "2025-01-18T00:05:00.000Z"}
            )
        if path == f"/api/v1/mining/blocks/timestamp/{cutoff_ts}":
            return httpx.Response(
                200, json={"height": 104, "timestamp": "2025-01-18T00:55:00.000Z"}
            )
        if path == "/api/v1/blocks/102":
            return httpx.Response(
                200, json=[_block(102, start_ts + 600), _block(101, start_ts + 300)]
            )
        if path == "/api/v1/blocks/104":
            return httpx.Response(
                200, json=[_block(104, start_ts + 1200), _block(103, start_ts + 900)]
            )
        return httpx.Response(404)

    with (
        caplog.at_level("INFO"),
        httpx.Client(transport=httpx.MockTransport(handler)) as client,
    ):
        res = MempoolSpaceConnector(checkpoint_blocks=2, sleep_fn=lambda _: None).run(
            storage, state, settings, client, now_fn=lambda: now_dt
        )

    assert res.status == "success"
    assert "mempool_space checkpoint: blocks=2/4 last_block_height=102" in caplog.text
    assert "mempool_space checkpoint: blocks=4/4 last_block_height=104" in caplog.text
