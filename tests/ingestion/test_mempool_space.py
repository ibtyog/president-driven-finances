import json
from datetime import UTC, datetime

import httpx
import pyarrow.parquet as pq

from ingestion.config import IngestionSettings
from ingestion.sources.mempool_space import MempoolSpaceConnector
from ingestion.state import StateStore
from ingestion.storage import BronzeStorage


def _block(height: int, ts_sec: int, tx_count: int = 2500, median_fee: float = 12.5):
    return {
        "id": f"0000000000000000000{height}",
        "height": height,
        "version": 536870912,
        "timestamp": ts_sec,
        "bits": 386012787,
        "nonce": 123456,
        "difficulty": 100_000_000_000.0,
        "merkle_root": f"merkle_{height}",
        "tx_count": tx_count,
        "size": 1_500_000,
        "weight": 3_995_000,
        "previousblockhash": f"0000000000000000000{height - 1}",
        "mediantime": ts_sec - 300,
        "stale": False,
        "extras": {
            "medianFee": median_fee,
            "avgFeeRate": 15,
            "totalFees": 25_000_000,
            "pool": {"name": "Foundry USA"},
        },
    }


def test_mempool_initial_backfill_saves_raw_blocks_partitioned_by_date(tmp_path):

    """
    Sprawdza pierwsze uruchomienie (kiedy w bazie nie ma jeszcze żadnego zapisanego stanu):

    Używamy klasy MockTransport, aby mimikować połączenie się z API. Testowanie połączenia i odpowiedzi jest kluczowe, aby test był rzetelny. 
    """

    now_dt = datetime(2026, 11, 18, 0, 35, 0, tzinfo=UTC)
    t_day1 = int(datetime(2026, 11, 17, 23, 45, 10, tzinfo=UTC).timestamp())
    t_day2 = int(datetime(2026, 11, 18, 0, 12, 30, tzinfo=UTC).timestamp())

    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        mempool_initial_lookback_hours=2,
        mempool_request_delay_seconds=0.0,
    )

    blocks_page1 = [_block(102, t_day2), _block(101, t_day1, tx_count=1, median_fee=0.0)]
    blocks_page2 = [_block(100, t_day1 - 20_000)]

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/blocks/tip/height":
            return httpx.Response(200, json=102)
        if path == "/api/v1/blocks/102":
            return httpx.Response(200, json=blocks_page1)
        if path == "/api/v1/blocks/100":
            return httpx.Response(200, json=blocks_page2)
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        res = MempoolSpaceConnector().run(
            storage, state, settings, client, now_fn=lambda: now_dt #zamrożony, sztuczny czas. Nie bierze z komputera
        )

    assert res.status == "success"
    assert res.records_written == 2
    assert len(res.files_written) == 2
    assert any("date=2026-11-17" in f and "blocks_101_101.parquet" in f for f in res.files_written)
    assert any("date=2026-11-18" in f and "blocks_102_102.parquet" in f for f in res.files_written)

    day2_file = next(f for f in res.files_written if "date=2026-11-18" in f)
    day2_table = pq.read_table(day2_file)
    assert day2_table.column("height").to_pylist() == [102]
    assert day2_table.column("tx_count").to_pylist() == [2500]
    extras_parsed = json.loads(day2_table.column("extras_json").to_pylist()[0])
    assert extras_parsed["medianFee"] == 12.5
    assert extras_parsed["pool"]["name"] == "Foundry USA"

    saved_state = state.get_json("mempool_space")
    assert saved_state is not None
    assert saved_state["last_block_height"] == 102


def test_mempool_incremental_and_skipped_when_caught_up_and_retries_429(tmp_path):

    """
    Sprawdza kolejne uruchomienia oraz odporność na błędy sieci

    Loockback -> ile wstecz
    """

    now_dt = datetime(2026, 11, 18, 1, 5, 10, tzinfo=UTC)
    t_new_block = int(datetime(2026, 11, 18, 0, 42, 0, tzinfo=UTC).timestamp())

    #Tworzymy sztuczne miejsce dla danych 
    storage = BronzeStorage(str(tmp_path / "bronze"))
    state = StateStore(storage)

    #Utwórz JSON
    state.put_json("mempool_space", {"last_block_height": 102})

    #Kontrola w jaki sposób dane są importowan
    settings = IngestionSettings(
        _env_file=None,
        storage_uri=str(tmp_path / "bronze"),
        mempool_request_delay_seconds=0.0,
    )

    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        path = request.url.path
        if path == "/api/blocks/tip/height":
            attempts += 1
            if attempts == 1:
                return httpx.Response(429, headers={"Retry-After": "0"})
            return httpx.Response(200, json=103)
        if path == "/api/v1/blocks/103":
            return httpx.Response(
                200, json=[_block(103, t_new_block), _block(102, t_new_block - 600)]
            )
        return httpx.Response(404)

    #
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        res1 = MempoolSpaceConnector(max_retries=2, backoff_seconds=0.0).run(
            storage, state, settings, client, now_fn=lambda: now_dt
        )
        res2 = MempoolSpaceConnector().run(
            storage, state, settings, client, now_fn=lambda: now_dt
        )

    #Sprawdzamy: czy kod po błędzie 429 nie wybuchł, tylko ponowił próbę i pobrał blok 103, czy pominął stary blok 102, czy zaktualizował stan ostatniego bloku na 103, czy nowe uruchomienie skipnie bloki, których nie widzi
    assert attempts == 3
    assert res1.status == "success"
    assert res1.records_written == 1
    assert state.get_json("mempool_space")["last_block_height"] == 103
    assert res2.status == "skipped"
    assert res2.records_written == 0
