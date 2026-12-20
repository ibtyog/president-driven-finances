"""Shared synthetic Bronze Parquet fixtures for ETL tests."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from etl.config import EtlSettings
from etl.transform import run_gold_transform
from ingestion.sources.binance import BINANCE_KLINE_ARROW_SCHEMA, _klines_to_arrow
from ingestion.sources.mempool_space import MEMPOOL_BLOCK_ARROW_SCHEMA
from ingestion.sources.truth_social import TRUTH_SOCIAL_ARROW_SCHEMA, _records_to_arrow


def _kline_row(
    open_dt: datetime,
    *,
    open_price: str = "100000.00",
    high_price: str = "100100.00",
    low_price: str = "99900.00",
    close_price: str = "100050.00",
    volume: str = "10.00",
    quote_volume: str = "1000000.00",
    trades: int = 100,
    taker_base: str = "5.00",
    taker_quote: str = "500000.00",
) -> list[Any]:
    open_ms = int(open_dt.timestamp() * 1000)
    close_ms = open_ms + 59_999
    return [
        open_ms,
        open_price,
        high_price,
        low_price,
        close_price,
        volume,
        close_ms,
        quote_volume,
        trades,
        taker_base,
        taker_quote,
        "0",
    ]


def _write_parquet(path: Path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path, compression="zstd")


def _build_mempool_table(blocks: list[dict[str, Any]], ingested_at: datetime) -> pa.Table:
    n = len(blocks)
    return pa.table(
        {
            "id": pa.array([str(b["id"]) for b in blocks], type=pa.string()),
            "height": pa.array([int(b["height"]) for b in blocks], type=pa.int64()),
            "version": pa.array([b.get("version", 0x20000000) for b in blocks], type=pa.int64()),
            "timestamp": pa.array([int(b["timestamp"]) for b in blocks], type=pa.int64()),
            "bits": pa.array([b.get("bits", 386089497) for b in blocks], type=pa.int64()),
            "nonce": pa.array([b.get("nonce", 123456) for b in blocks], type=pa.int64()),
            "difficulty": pa.array(
                [b.get("difficulty", 108_000_000_000_000.0) for b in blocks],
                type=pa.float64(),
            ),
            "merkle_root": pa.array(
                [b.get("merkle_root", "b" * 64) for b in blocks],
                type=pa.string(),
            ),
            "tx_count": pa.array([int(b["tx_count"]) for b in blocks], type=pa.int64()),
            "size": pa.array([b.get("size") for b in blocks], type=pa.int64()),
            "weight": pa.array([b.get("weight") for b in blocks], type=pa.int64()),
            "previousblockhash": pa.array(
                [b.get("previousblockhash", "0" * 64) for b in blocks],
                type=pa.string(),
            ),
            "mediantime": pa.array([b.get("mediantime") for b in blocks], type=pa.int64()),
            "stale": pa.array([b.get("stale", False) for b in blocks], type=pa.bool_()),
            "extras_json": pa.array([b.get("extras_json") for b in blocks], type=pa.string()),
            "ingested_at": pa.array([ingested_at] * n, type=pa.timestamp("us", tz="UTC")),
        },
        schema=MEMPOOL_BLOCK_ARROW_SCHEMA,
    )


@pytest.fixture
def synthetic_bronze_dir(tmp_path: Path) -> tuple[Path, datetime]:
    """Create deterministic Bronze Parquet partitions covering valid, edge, and bad records.

    Returns ``(bronze_dir, fixed_run_at_utc)`` where ``upper_cutoff_utc`` (for 30m Silver
    candles with 60m lag) evaluates to ``2025-01-20 13:30:00 UTC``.
    """
    bronze_dir = tmp_path / "bronze"
    fixed_run_at_utc = datetime(2025, 1, 20, 14, 47, 12, tzinfo=UTC)
    ingested_old = datetime(2025, 1, 20, 14, 40, 0, tzinfo=UTC)
    ingested_new = datetime(2025, 1, 20, 14, 45, 0, tzinfo=UTC)

    # --- Binance 1m ---
    # 1. BTCUSDT full 30m bucket at 10:00..10:29 + trailing bucket at 13:30..13:31 + 1 bad (high < low)
    btc_start = datetime(2025, 1, 20, 10, 0, 0, tzinfo=UTC)
    btc_full_rows = [
        _kline_row(
            btc_start + timedelta(minutes=i),
            open_price=f"{100000 + i:.2f}",
            high_price=f"{100150 + i:.2f}",
            low_price=f"{99950 + i:.2f}",
            close_price=f"{100050 + i:.2f}",
        )
        for i in range(30)
    ]
    btc_trailing_rows = [
        _kline_row(datetime(2025, 1, 20, 13, 30, 0, tzinfo=UTC)),
        _kline_row(datetime(2025, 1, 20, 13, 31, 0, tzinfo=UTC)),
    ]
    btc_bad_row = _kline_row(
        datetime(2025, 1, 20, 12, 0, 0, tzinfo=UTC),
        open_price="100000.00",
        high_price="99000.00",
        low_price="101000.00",
        close_price="100500.00",
    )
    btc_all = btc_full_rows + [btc_bad_row] + btc_trailing_rows
    btc_table = _klines_to_arrow(btc_all, symbol="BTCUSDT", interval="1m", ingested_at=ingested_old)
    assert btc_table.schema.equals(BINANCE_KLINE_ARROW_SCHEMA)
    _write_parquet(
        bronze_dir
        / "binance"
        / "interval=1m"
        / "symbol=BTCUSDT"
        / "date=2025-01-20"
        / f"klines_{btc_all[0][0]}_{btc_all[-1][0]}.parquet",
        btc_table,
    )

    # Duplicate (BTCUSDT, 10:00) with newer ingested_at and updated close/volume
    btc_dup_row = _kline_row(
        btc_start,
        open_price="100000.00",
        high_price="100200.00",
        low_price="99900.00",
        close_price="100120.00",
        volume="12.00",
    )
    _write_parquet(
        bronze_dir
        / "binance"
        / "interval=1m"
        / "symbol=BTCUSDT"
        / "date=2025-01-20"
        / f"klines_{btc_dup_row[0]}_{btc_dup_row[0]}_dup.parquet",
        _klines_to_arrow([btc_dup_row], symbol="BTCUSDT", interval="1m", ingested_at=ingested_new),
    )

    # 2. TRUMPUSDT partial gap bucket (2 candles in 11:00..11:29 slot)
    trump_rows = [
        _kline_row(
            datetime(2025, 1, 20, 11, 0, 0, tzinfo=UTC),
            open_price="30.00",
            high_price="32.00",
            low_price="29.50",
            close_price="31.00",
        ),
        _kline_row(
            datetime(2025, 1, 20, 11, 1, 0, tzinfo=UTC),
            open_price="31.00",
            high_price="33.00",
            low_price="30.50",
            close_price="32.50",
        ),
    ]
    _write_parquet(
        bronze_dir
        / "binance"
        / "interval=1m"
        / "symbol=TRUMPUSDT"
        / "date=2025-01-20"
        / f"klines_{trump_rows[0][0]}_{trump_rows[-1][0]}.parquet",
        _klines_to_arrow(trump_rows, symbol="TRUMPUSDT", interval="1m", ingested_at=ingested_old),
    )

    # 3. Unknown symbol DOGEUSDT (quarantined)
    doge_rows = [
        _kline_row(
            datetime(2025, 1, 20, 12, 0, 0, tzinfo=UTC),
            open_price="0.35",
            high_price="0.36",
            low_price="0.34",
            close_price="0.355",
        )
    ]
    _write_parquet(
        bronze_dir
        / "binance"
        / "interval=1m"
        / "symbol=DOGEUSDT"
        / "date=2025-01-20"
        / f"klines_{doge_rows[0][0]}_{doge_rows[-1][0]}.parquet",
        _klines_to_arrow(doge_rows, symbol="DOGEUSDT", interval="1m", ingested_at=ingested_old),
    )

    # --- Truth Social ---
    ts_posts = [
        # 2 posts in 10:00 slot (testing is_first_in_slot)
        {
            "id": "1001",
            "created_at": "2025-01-20T10:05:00+00:00",
            "content": "Big announcement on American energy!",
            "url": "https://truthsocial.com/@realDonaldTrump/1001",
            "media": [],
            "replies_count": 10,
            "reblogs_count": 25,
            "favourites_count": 100,
        },
        {
            "id": "1002",
            "created_at": "2025-01-20T10:15:00+00:00",
            "content": "Strong numbers today.",
            "url": "https://truthsocial.com/@realDonaldTrump/1002",
            "media": ["https://cdn.example.com/chart.png"],
            "replies_count": 15,
            "reblogs_count": 30,
            "favourites_count": 150,
        },
        # ReTruth
        {
            "id": "1003",
            "created_at": "2025-01-20T10:35:00+00:00",
            "content": "RT @realDonaldTrump: America First!",
            "url": "https://truthsocial.com/@realDonaldTrump/1003",
            "media": [],
            "replies_count": 5,
            "reblogs_count": 12,
            "favourites_count": 40,
        },
        # Media_Only
        {
            "id": "1004",
            "created_at": "2025-01-20T11:05:00+00:00",
            "content": "",
            "url": "https://truthsocial.com/@realDonaldTrump/1004",
            "media": ["https://cdn.example.com/photo.jpg"],
            "replies_count": 2,
            "reblogs_count": 8,
            "favourites_count": 20,
        },
        # URL_Only
        {
            "id": "1005",
            "created_at": "2025-01-20T11:35:00+00:00",
            "content": "https://www.wsj.com/articles/market-rally",
            "url": "https://truthsocial.com/@realDonaldTrump/1005",
            "media": [],
            "replies_count": 3,
            "reblogs_count": 9,
            "favourites_count": 25,
        },
        # Completely empty post (quarantined)
        {
            "id": "1006",
            "created_at": "2025-01-20T12:05:00+00:00",
            "content": "",
            "url": "https://truthsocial.com/@realDonaldTrump/1006",
            "media": [],
            "replies_count": 0,
            "reblogs_count": 0,
            "favourites_count": 0,
        },
        # Post after upper_cutoff_utc (13:30 UTC)
        {
            "id": "1007",
            "created_at": "2025-01-20T13:35:00+00:00",
            "content": "Trailing post after cutoff.",
            "url": "https://truthsocial.com/@realDonaldTrump/1007",
            "media": [],
            "replies_count": 1,
            "reblogs_count": 2,
            "favourites_count": 5,
        },
    ]
    ts_table = _records_to_arrow(ts_posts, ingested_at=ingested_old, source_etag='"etag-1"')
    assert ts_table.schema.equals(TRUTH_SOCIAL_ARROW_SCHEMA)
    _write_parquet(
        bronze_dir / "truth_social" / "date=2025-01-20" / "posts_1001_1007.parquet",
        ts_table,
    )

    # Duplicate Truth Social post id=1001 with newer ingested_at
    ts_dup = [
        {
            "id": "1001",
            "created_at": "2025-01-20T10:05:00+00:00",
            "content": "Big announcement on American energy!",
            "url": "https://truthsocial.com/@realDonaldTrump/1001",
            "media": [],
            "replies_count": 12,
            "reblogs_count": 35,
            "favourites_count": 200,
        }
    ]
    _write_parquet(
        bronze_dir / "truth_social" / "date=2025-01-20" / "posts_1001_1001_dup.parquet",
        _records_to_arrow(ts_dup, ingested_at=ingested_new, source_etag='"etag-2"'),
    )

    # --- Mempool.space ---
    def _ts(hour: int, minute: int) -> int:
        return int(datetime(2025, 1, 20, hour, minute, 0, tzinfo=UTC).timestamp())

    mempool_blocks = [
        # 2 normal blocks in 10:00 slot
        {
            "id": f"{880001:064x}",
            "height": 880001,
            "timestamp": _ts(10, 5),
            "tx_count": 3200,
            "size": 1_600_000,
            "weight": 3_994_000,
            "mediantime": _ts(10, 0),
            "extras_json": json.dumps(
                {
                    "medianFee": 2.5,
                    "feeRange": [1.0, 2.0, 2.5, 5.0, 10.0],
                    "avgFeeRate": 3.0,
                    "totalFees": 15_000_000,
                },
                sort_keys=True,
            ),
        },
        {
            "id": f"{880002:064x}",
            "height": 880002,
            "timestamp": _ts(10, 15),
            "tx_count": 3100,
            "size": 1_550_000,
            "weight": 3_990_000,
            "mediantime": _ts(10, 10),
            "extras_json": json.dumps(
                {
                    "medianFee": 1.5,
                    "feeRange": [1.0, 1.5, 2.0, 4.0, 6.0],
                    "avgFeeRate": 2.0,
                    "totalFees": 10_000_000,
                },
                sort_keys=True,
            ),
        },
        # 1 empty block (tx_count=1, weight=2024) in 11:00 slot
        {
            "id": f"{880003:064x}",
            "height": 880003,
            "timestamp": _ts(11, 5),
            "tx_count": 1,
            "size": 506,
            "weight": 2024,
            "mediantime": _ts(11, 0),
            "extras_json": json.dumps(
                {
                    "medianFee": 0.0,
                    "feeRange": [0.0, 0.0],
                    "avgFeeRate": 0.0,
                    "totalFees": 0,
                },
                sort_keys=True,
            ),
        },
        # 1 block with extras_json=None in 11:30 slot
        {
            "id": f"{880004:064x}",
            "height": 880004,
            "timestamp": _ts(11, 35),
            "tx_count": 2800,
            "size": 1_500_000,
            "weight": 3_993_500,
            "mediantime": _ts(11, 30),
            "extras_json": None,
        },
        # Bad block 1: weight > 4_000_000 (quarantined)
        {
            "id": f"{880005:064x}",
            "height": 880005,
            "timestamp": _ts(12, 5),
            "tx_count": 2000,
            "size": 1_500_000,
            "weight": 4_500_000,
            "mediantime": _ts(12, 0),
            "extras_json": json.dumps(
                {
                    "medianFee": 2.0,
                    "feeRange": [1.0, 4.0],
                    "avgFeeRate": 2.5,
                    "totalFees": 5_000_000,
                },
                sort_keys=True,
            ),
        },
        # Bad block 2: malformed extras_json (quarantined)
        {
            "id": f"{880006:064x}",
            "height": 880006,
            "timestamp": _ts(12, 15),
            "tx_count": 2000,
            "size": 1_500_000,
            "weight": 3_900_000,
            "mediantime": _ts(12, 10),
            "extras_json": "{bad",
        },
        # Block after upper_cutoff_utc (13:30 UTC)
        {
            "id": f"{880007:064x}",
            "height": 880007,
            "timestamp": _ts(13, 35),
            "tx_count": 2500,
            "size": 1_500_000,
            "weight": 3_992_000,
            "mediantime": _ts(13, 30),
            "extras_json": json.dumps(
                {
                    "medianFee": 2.0,
                    "feeRange": [1.0, 4.0],
                    "avgFeeRate": 2.5,
                    "totalFees": 8_000_000,
                },
                sort_keys=True,
            ),
        },
    ]
    mempool_table = _build_mempool_table(mempool_blocks, ingested_at=ingested_old)
    assert mempool_table.schema.equals(MEMPOOL_BLOCK_ARROW_SCHEMA)
    _write_parquet(
        bronze_dir / "mempool_space" / "date=2025-01-20" / "blocks_880001_880007.parquet",
        mempool_table,
    )

    # Duplicate height 880001 with newer ingested_at
    mempool_dup = [
        {
            "id": f"{880001:064x}",
            "height": 880001,
            "timestamp": _ts(10, 5),
            "tx_count": 3205,
            "size": 1_600_100,
            "weight": 3_994_100,
            "mediantime": _ts(10, 0),
            "extras_json": json.dumps(
                {
                    "medianFee": 2.5,
                    "feeRange": [1.0, 2.0, 2.5, 5.0, 10.0],
                    "avgFeeRate": 3.0,
                    "totalFees": 15_100_000,
                },
                sort_keys=True,
            ),
        }
    ]
    _write_parquet(
        bronze_dir / "mempool_space" / "date=2025-01-20" / "blocks_880001_880001_dup.parquet",
        _build_mempool_table(mempool_dup, ingested_at=ingested_new),
    )

    return bronze_dir, fixed_run_at_utc


# --- Gold warehouse world: handcrafted Silver + AI inputs shared by the Gold test modules ---
TS = pa.timestamp("us", tz="UTC")
D18, D24 = pa.decimal128(18, 8), pa.decimal128(24, 8)
T0 = datetime(2025, 1, 21, tzinfo=UTC)  # Tuesday, New York is on EST
BTC_BASE, TRUMP_BASE = 100_000, 30
TRUMP_GAP = 68  # slot index of 2025-01-22 10:00 UTC, missing for TRUMP only

# (congestion, fee regime, block utilization band, urgency band, bottleneck, empty blocks, fee)
ARCHETYPES = [
    ("Low", "Cheap", "Under_P25", "Flat_Queue", False, 0, 0.5),
    ("High", "Spike", "Near_Full_Cap", "Panic_Outbidding", True, 0, 8.0),
    ("Moderate", "Normal", "Normal_IQR", "Priority_Premium", False, 1, 1.5),
    ("Unknown", "Unknown", "Unknown", "Unknown", False, 0, None),
]

# id, published (UTC), content_format, post_type, has_media, domain
POSTS = [
    ("113000000000001001", "2025-01-21 14:35", "Text_Only", "Original", False, "none"),
    ("113000000000001002", "2025-01-21 14:40", "Text_Only", "Original", False, "none"),
    ("113000000000001003", "2025-01-21 15:05", "Media_And_Text", "Original", True, "none"),
    ("113000000000001004", "2025-01-21 16:05", "Media_Only", "Original", True, "none"),
    ("113000000000001005", "2025-01-22 09:35", "URL_Only", "Original", False, "wsj.com"),
    ("113000000000001006", "2025-01-22 10:35", "Text_Only", "ReTruth", False, "none"),
    ("113000000000001007", "2025-01-22 20:05", "Text_Only", "Original", False, "none"),
    ("113000000000001008", "2025-01-23 18:05", "Text_Only", "Original", False, "none"),
    ("113000000000001009", "2025-01-23 18:10", "Text_Only", "Original", False, "none"),
]
PID = {n: f"11300000000000{n}" for n in range(1001, 1010)}

# post number -> (topic, topic confidence, sentiment, sentiment confidence)
PREDICTIONS = {
    1001: ("Crypto", 0.96, "Positive", 0.53),
    1002: ("General_Politics", 0.90, "Neutral", 0.90),
    1003: ("Tariffs_And_Trade", 0.90, "Neutral", 0.85),
    1007: ("Fed_And_Economy", 0.6999, "Negative", 0.70),
    1008: ("General_Politics", 0.70, "Positive", 0.95),
}
FT_PREDICTIONS = {**PREDICTIONS, 1001: ("Fed_And_Economy", 0.95, "Negative", 0.95)}

TABLES = {
    "dim_time",
    "dim_asset",
    "dim_post",
    "dim_bitcoin_network",
    "fact_market_candles",
    "agg_daily_market_summary",
    "agg_narrative_market_impact",
    "agg_post_event_study",
}


def _utc(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


class World:
    """Handcrafted Silver + AI inputs and the Gold warehouse built from them."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.silver = root / "silver"
        self.gold_db = root / "gold" / "gold.duckdb"
        self.parquet = root / "gold" / "parquet"
        self.ai = root / "ai"

    def settings(self, model_version: str = "laya_base_v1", **extra) -> EtlSettings:
        values = {
            "bronze_uri": str(self.root / "bronze"),
            "silver_uri": str(self.silver),
            "quarantine_uri": str(self.root / "quarantine"),
            "duckdb_path": str(self.root / "pdf.duckdb"),
            "gold_duckdb_path": str(self.gold_db),
            "gold_parquet_uri": str(self.parquet),
            "gold_bi_duckdb_path": str(self.root / "gold" / "gold_bi.duckdb"),
            "gx_reports_dir": str(self.root / "reports" / "gx"),
            "ai_data_dir": str(self.ai),
            "ai_model_version": model_version,
            **extra,
        }
        return EtlSettings(_env_file=None, **values)

    def set_env(self, monkeypatch, **extra) -> EtlSettings:
        """Point the ETL environment variables (CLI, Dagster assets) at this world."""
        settings = self.settings(**extra)
        for name, value in settings.model_dump().items():
            if name.endswith(("_uri", "_path", "_dir", "_version")):
                monkeypatch.setenv(name.upper(), str(value))
        return settings

    def run(self, model_version: str = "laya_base_v1"):
        res = run_gold_transform(self.settings(model_version))
        assert res.success, res.error
        return res

    def q(self, sql: str) -> list[tuple]:
        con = duckdb.connect(str(self.gold_db), read_only=True)
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()

    def one(self, sql: str):
        return self.q(sql)[0][0]

    def silver_q(self, sql: str) -> list[tuple]:
        con = duckdb.connect()
        try:
            con.execute(
                f"CREATE VIEW c AS SELECT * FROM '{self.silver}/silver_binance_candles.parquet'"
            )
            return con.execute(sql).fetchall()
        finally:
            con.close()

    def write_silver(self, days: int = 3, corrections: dict | None = None) -> None:
        corrections = corrections or {}
        self.silver.mkdir(parents=True, exist_ok=True)
        end = T0 + timedelta(days=days)
        rows = []
        for sym, base, step in (
            ("BTC", BTC_BASE, Decimal(1)),
            ("TRUMP", TRUMP_BASE, Decimal("0.1")),
        ):
            for i in range(48 * days):
                if sym == "TRUMP" and i == TRUMP_GAP:
                    continue
                o = Decimal(base) + step * i
                c = {
                    "asset_symbol": sym,
                    "slot_start_utc": T0 + timedelta(minutes=30 * i),
                    "open_price": o,
                    "high_price": o + 3,
                    "low_price": o - 1,
                    "close_price": o + 2,
                    "volume": Decimal(10 + i),
                    "quote_asset_volume": Decimal((10 + i) * 1000),
                    "number_of_trades": 100 + i,
                    "taker_buy_base_asset_volume": Decimal(10 + i) * Decimal("0.4"),
                    "taker_buy_quote_asset_volume": Decimal((10 + i) * 400),
                    "candle_count": 30,
                    "expected_candle_count": 30,
                    "is_complete_bucket": True,
                    "range_pct": float(Decimal(4) / o),
                }
                c.update(corrections.get((sym, i), {}))
                rows.append(c)
        schema = pa.schema(
            [
                ("asset_symbol", pa.string()),
                ("slot_start_utc", TS),
                *[(n, D18) for n in ("open_price", "high_price", "low_price", "close_price")],
                ("volume", D24),
                ("quote_asset_volume", D24),
                ("number_of_trades", pa.int64()),
                ("taker_buy_base_asset_volume", D24),
                ("taker_buy_quote_asset_volume", D24),
                ("candle_count", pa.int64()),
                ("expected_candle_count", pa.int64()),
                ("is_complete_bucket", pa.bool_()),
                ("range_pct", pa.float64()),
            ]
        )
        pq.write_table(
            pa.Table.from_pylist(rows, schema=schema),
            self.silver / "silver_binance_candles.parquet",
        )

        posts = [p for p in POSTS if _utc(p[1]) < end]
        first_in_slot = {}
        for pid, published, *_ in sorted(posts, key=lambda p: (p[1], p[0])):
            slot = _utc(published).replace(minute=_utc(published).minute // 30 * 30)
            first_in_slot.setdefault(slot, pid)
        post_rows = []
        for pid, published, fmt, ptype, media, domain in posts:
            at = _utc(published)
            slot = at.replace(minute=at.minute // 30 * 30)
            post_rows.append(
                {
                    "truth_post_id": pid,
                    "published_at_utc": at,
                    "slot_start_utc": slot,
                    "content_clean": f"Post {pid} " + "x" * 400,
                    "url": f"https://truthsocial.com/@realDonaldTrump/{pid}",
                    "post_type": ptype,
                    "has_media": media,
                    "media_count": int(media),
                    "linked_domain": domain,
                    "content_format": fmt,
                    "replies_count": 1,
                    "reblogs_count": 2,
                    "favourites_count": 3,
                    "is_first_in_slot": first_in_slot[slot] == pid,
                    "ingested_at": at,
                }
            )
        post_schema = pa.schema(
            [
                ("truth_post_id", pa.string()),
                ("published_at_utc", TS),
                ("slot_start_utc", TS),
                ("content_clean", pa.string()),
                ("url", pa.string()),
                ("post_type", pa.string()),
                ("has_media", pa.bool_()),
                ("media_count", pa.int32()),
                ("linked_domain", pa.string()),
                ("content_format", pa.string()),
                ("replies_count", pa.int64()),
                ("reblogs_count", pa.int64()),
                ("favourites_count", pa.int64()),
                ("is_first_in_slot", pa.bool_()),
                ("ingested_at", TS),
            ]
        )
        pq.write_table(
            pa.Table.from_pylist(post_rows, schema=post_schema),
            self.silver / "silver_truth_social_posts.parquet",
        )

        buckets = []
        for i in range(48 * days):
            if i % 20 == 0:  # no block mined in this slot
                continue
            cong, regime, band, urgency, bottleneck, empty, fee = ARCHETYPES[i % 4]
            buckets.append(
                {
                    "slot_start_utc": T0 + timedelta(minutes=30 * i),
                    "block_count": 3,
                    "empty_block_count": empty,
                    "tx_count_sum": 9000,
                    "avg_weight_wu": 3_990_000.0,
                    "max_weight_wu": 3_999_000,
                    "avg_block_utilization_pct": 0.95,
                    "median_fee_sat_vb": fee,
                    "avg_fee_urgency_spread": 100.0,
                    "fee_regime": regime,
                    "block_utilization_band": band,
                    "congestion_level": cong,
                    "fee_urgency_spread_band": urgency,
                    "is_settlement_bottleneck": bottleneck,
                }
            )
        bucket_schema = pa.schema(
            [
                ("slot_start_utc", TS),
                ("block_count", pa.int64()),
                ("empty_block_count", pa.int64()),
                ("tx_count_sum", pa.int64()),
                ("avg_weight_wu", pa.float64()),
                ("max_weight_wu", pa.int64()),
                ("avg_block_utilization_pct", pa.float64()),
                ("median_fee_sat_vb", pa.float64()),
                ("avg_fee_urgency_spread", pa.float64()),
                ("fee_regime", pa.string()),
                ("block_utilization_band", pa.string()),
                ("congestion_level", pa.string()),
                ("fee_urgency_spread_band", pa.string()),
                ("is_settlement_bottleneck", pa.bool_()),
            ]
        )
        pq.write_table(
            pa.Table.from_pylist(buckets, schema=bucket_schema),
            self.silver / "silver_mempool_buckets.parquet",
        )

    def write_predictions(self, version: str, predictions: dict = PREDICTIONS) -> None:
        rows = [
            {
                "truth_post_id": PID[n],
                "content_hash": "h",
                "model_version": version,
                "topic_pred": topic,
                "topic_confidence": tc,
                "sentiment_pred": sent,
                "sentiment_confidence": sc,
                "min_confidence": min(tc, sc),
            }
            for n, (topic, tc, sent, sc) in predictions.items()
        ]
        path = self.ai / "classifications" / version / "predictions.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), path)


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    world = World(tmp_path_factory.mktemp("gold_world"))
    world.write_silver()
    world.write_predictions("laya_base_v1")
    return world, world.run()


@pytest.fixture
def fresh_world(tmp_path):
    return World(tmp_path)
