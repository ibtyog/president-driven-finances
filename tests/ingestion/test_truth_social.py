from datetime import UTC, date, datetime

import httpx
import pyarrow.parquet as pq
import pytest

from ingestion.config import IngestionSettings
from ingestion.sources.truth_social import TruthSocialConnector
from ingestion.state import StateStore
from ingestion.storage import BronzeStorage

SAMPLE_POSTS = [
    {
        "id": "117634741427255539",
        "created_at": "2026-11-18T01:01:45.859Z",
        "content": "Hello",
        "url": "https://truthsocial.com/@realDonaldTrump/117634741427255539",
        "media": ["https://example.com/a.jpg"],
        "replies_count": 586,
        "reblogs_count": 1622,
        "favourites_count": 6329,
    },
    {
        "id": "107797156496908384",
        "created_at": "2022-02-14T15:54:32.528Z",
        "content": "",
        "url": "https://truthsocial.com/@realDonaldTrump/107797156496908384",
        "media": [],
        "replies_count": None,
        "reblogs_count": None,
        "favourites_count": None,
    },
]


def test_truth_social_writes_parquet_with_nulls_and_skips_304(tmp_path):
    calls: list[dict[str, str]] = []
    mode = "initial"

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(dict(request.headers))
        if mode == "initial":
            return httpx.Response(
                200,
                json=SAMPLE_POSTS,
                headers={"ETag": '"etag-1"', "Last-Modified": "Wed, 18 Nov 2026 05:01:49 GMT"},
            )
        if mode == "not_modified":
            assert request.headers.get("if-none-match") == '"etag-1"'
            assert request.headers.get("if-modified-since") == "Wed, 18 Nov 2026 05:01:49 GMT"
            return httpx.Response(304)
        if mode == "engagement_only":
            updated_posts = [
                {**SAMPLE_POSTS[0], "favourites_count": 7000},
                SAMPLE_POSTS[1],
            ]
            return httpx.Response(
                200,
                json=updated_posts,
                headers={"ETag": '"etag-2"', "Last-Modified": "Wed, 18 Nov 2026 06:00:00 GMT"},
            )
        new_post = {
            "id": "117634741427255999",
            "created_at": "2026-11-19T02:00:00.000Z",
            "content": "New post",
            "url": "https://truthsocial.com/@realDonaldTrump/117634741427255999",
            "media": [],
            "replies_count": None,
            "reblogs_count": None,
            "favourites_count": None,
        }
        return httpx.Response(
            200,
            json=[new_post, *SAMPLE_POSTS],
            headers={"ETag": '"etag-3"', "Last-Modified": "Thu, 19 Nov 2026 02:05:00 GMT"},
        )

    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        backfill_start_date=date(2025, 1, 18),
    )
    connector = TruthSocialConnector()

    def fixed_now() -> datetime:
        return datetime(2026, 11, 18, 7, 0, 0, tzinfo=UTC)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        res1 = connector.run(storage, state, settings, client, now_fn=fixed_now)
        mode = "not_modified"
        res2 = connector.run(storage, state, settings, client, now_fn=fixed_now)
        mode = "engagement_only"
        res3 = connector.run(storage, state, settings, client, now_fn=fixed_now)
        saved_after_3 = state.get_json("truth_social")
        mode = "new_post"
        res4 = connector.run(storage, state, settings, client, now_fn=fixed_now)

    assert res1.status == "success"
    assert res1.records_written == 1
    assert len(res1.files_written) == 1
    assert (
        "truth_social/date=2026-11-18/posts_117634741427255539_117634741427255539.parquet"
        in res1.files_written[0]
    )

    table1 = pq.read_table(res1.files_written[0])
    assert table1.column("id").to_pylist() == ["117634741427255539"]
    assert table1.column("replies_count").to_pylist() == [586]
    assert table1.column("media").to_pylist() == [["https://example.com/a.jpg"]]
    assert table1.column("source_etag").to_pylist() == ['"etag-1"']

    assert res2.status == "skipped"
    assert res2.records_written == 0
    assert calls[1].get("if-none-match") == '"etag-1"'
    assert calls[1].get("if-modified-since") == "Wed, 18 Nov 2026 05:01:49 GMT"

    assert res3.status == "skipped"
    assert res3.records_written == 0
    assert res3.files_written == []
    assert saved_after_3["etag"] == '"etag-2"'
    assert saved_after_3["last_modified"] == "Wed, 18 Nov 2026 06:00:00 GMT"
    assert saved_after_3["last_post_id"] == "117634741427255539"
    assert calls[3].get("if-none-match") == '"etag-2"'

    assert res4.status == "success"
    assert res4.records_written == 1
    assert len(res4.files_written) == 1
    assert (
        "truth_social/date=2026-11-19/posts_117634741427255999_117634741427255999.parquet"
        in res4.files_written[0]
    )
    table4 = pq.read_table(res4.files_written[0])
    assert table4.column("id").to_pylist() == ["117634741427255999"]
    assert table4.column("replies_count").to_pylist() == [None]
    assert table4.column("media").to_pylist() == [[]]
    assert table4.column("source_etag").to_pylist() == ['"etag-3"']
    assert state.get_json("truth_social")["last_post_id"] == "117634741427255999"


def test_truth_social_missing_etag_and_corrupt_response_preserves_state(tmp_path, caplog):
    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    state.put_json(
        "truth_social",
        {"etag": '"prev"', "last_modified": "Tue, 17 Nov 2026 00:00:00 GMT"},
    )
    settings = IngestionSettings(_env_file=None, storage_uri=str(tmp_path / "bronze"))
    connector = TruthSocialConnector(max_retries=0)

    def fixed_now() -> datetime:
        return datetime(2026, 11, 18, 8, 0, 0, tzinfo=UTC)

    # HTTP 502 must log failure context and preserve saved state
    with (
        caplog.at_level("ERROR"),
        httpx.Client(
            transport=httpx.MockTransport(lambda r: httpx.Response(502, text="bad gateway"))
        ) as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        connector.run(storage, state, settings, client, now_fn=fixed_now)
    assert "502" in caplog.text and "truth_social" in caplog.text
    assert state.get_json("truth_social")["etag"] == '"prev"'

    # Corrupt non-list JSON must fail without overwriting saved state
    with (
        httpx.Client(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"error": "bad"}))
        ) as client,
        pytest.raises(TypeError),
    ):
        connector.run(storage, state, settings, client, now_fn=fixed_now)
    assert state.get_json("truth_social")["etag"] == '"prev"'

    # Valid 200 without ETag/Last-Modified must still write snapshot cleanly
    with httpx.Client(
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json=SAMPLE_POSTS))
    ) as client:
        res = connector.run(storage, state, settings, client, now_fn=fixed_now)
    assert res.status == "success"
    assert res.records_written == 1
    assert pq.read_table(res.files_written[0]).column("source_etag").to_pylist() == [None]


def test_truth_social_retries_429_with_escalating_delays(tmp_path):
    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    settings = IngestionSettings(_env_file=None, storage_uri=str(tmp_path / "bronze"))
    sleeps: list[float] = []
    connector = TruthSocialConnector(sleep_fn=sleeps.append)

    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            return httpx.Response(429, text="rate limited")
        return httpx.Response(200, json=[SAMPLE_POSTS[0]], headers={"ETag": '"ok"'})

    def fixed_now() -> datetime:
        return datetime(2026, 11, 18, 9, 0, 0, tzinfo=UTC)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        res = connector.run(storage, state, settings, client, now_fn=fixed_now)

    assert attempts == 3
    assert sleeps == [60.0, 900.0]
    assert res.status == "success"
    assert res.records_written == 1


def test_truth_social_upgrade_from_main_state_omits_conditional_headers(tmp_path):
    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    state.put_json(
        "truth_social",
        {
            "etag": '"old-main-etag"',
            "last_modified": "Tue, 17 Nov 2026 00:00:00 GMT",
            "record_count": 100,
        },
    )
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        backfill_start_date=date(2025, 1, 18),
    )
    connector = TruthSocialConnector()
    seen_headers: list[httpx.Headers] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(request.headers)
        return httpx.Response(
            200,
            json=SAMPLE_POSTS,
            headers={"ETag": '"new-etag"', "Last-Modified": "Wed, 18 Nov 2026 05:01:49 GMT"},
        )

    def fixed_now() -> datetime:
        return datetime(2026, 11, 18, 10, 0, 0, tzinfo=UTC)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        res = connector.run(storage, state, settings, client, now_fn=fixed_now)

    assert len(seen_headers) == 1
    assert "if-none-match" not in seen_headers[0]
    assert "if-modified-since" not in seen_headers[0]
    assert res.status == "success"
    assert res.records_written == 1
    assert len(res.files_written) == 1
    assert "truth_social/date=2026-11-18/posts_" in res.files_written[0]
    assert res.files_written[0].endswith(".parquet")
    assert state.get_json("truth_social")["last_post_id"] == "117634741427255539"


def test_truth_social_logs_and_persists_latest_post_created_at(tmp_path, caplog):
    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        backfill_start_date=date(2025, 1, 18),
    )
    connector = TruthSocialConnector()
    expected_iso = "2026-11-18T01:01:45.859000+00:00"

    def fixed_now() -> datetime:
        return datetime(2026, 11, 18, 4, 31, 45, 859000, tzinfo=UTC)

    mode = "initial_200"

    def handler(request: httpx.Request) -> httpx.Response:
        if mode in {"initial_200", "no_new_posts_200"}:
            return httpx.Response(
                200,
                json=SAMPLE_POSTS,
                headers={"ETag": '"etag-1"', "Last-Modified": "Wed, 18 Nov 2026 05:01:49 GMT"},
            )
        return httpx.Response(304)

    with (
        caplog.at_level("INFO"),
        httpx.Client(transport=httpx.MockTransport(handler)) as client,
    ):
        # 1. Initial 200 OK writes last_post_created_at and logs it
        res1 = connector.run(storage, state, settings, client, now_fn=fixed_now)
        assert res1.status == "success"
        assert res1.details["latest_post_created_at"] == expected_iso
        assert state.get_json("truth_social")["last_post_created_at"] == expected_iso
        assert f"latest_post_created_at={expected_iso}" in caplog.text
        assert "age=3.5h" in caplog.text

        # 2. Subsequent 304 Not Modified reads persisted timestamp and logs it
        caplog.clear()
        mode = "not_modified_304"
        res2 = connector.run(storage, state, settings, client, now_fn=fixed_now)
        assert res2.status == "skipped"
        assert res2.details["latest_post_created_at"] == expected_iso
        assert f"latest_post_created_at={expected_iso}" in caplog.text

        # 3. Legacy state missing last_post_created_at on 304 logs unknown and returns None
        caplog.clear()
        state.put_json(
            "truth_social",
            {
                "last_post_id": "117634741427255539",
                "etag": '"etag-1"',
                "last_modified": "Wed, 18 Nov 2026 05:01:49 GMT",
            },
        )
        res3 = connector.run(storage, state, settings, client, now_fn=fixed_now)
        assert res3.status == "skipped"
        assert res3.details["latest_post_created_at"] is None
        assert "latest_post_created_at=unknown" in caplog.text

        # 4. 200 OK with no new posts backfills last_post_created_at from payload
        caplog.clear()
        mode = "no_new_posts_200"
        res4 = connector.run(storage, state, settings, client, now_fn=fixed_now)
        assert res4.status == "skipped"
        assert res4.details["latest_post_created_at"] == expected_iso
        assert state.get_json("truth_social")["last_post_created_at"] == expected_iso
        assert f"latest_post_created_at={expected_iso}" in caplog.text
