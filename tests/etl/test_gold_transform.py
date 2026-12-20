"""End-to-end tests for the dbt-duckdb Gold star schema and its Python runner.

Most tests share one Gold warehouse built from handcrafted Silver Parquet (module-scoped fixture);
tests that rebuild or mutate the warehouse create their own world.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from etl.config import EtlSettings
from etl.transform import GOLD_MODELS, run_gold_transform, run_silver_transform

TS = pa.timestamp("us", tz="UTC")
D18, D24 = pa.decimal128(18, 8), pa.decimal128(24, 8)
T0 = datetime(2025, 1, 21, tzinfo=UTC)  # Tuesday, New York is on EST
BTC_BASE, TRUMP_BASE = 100_000, 30
TRUMP_GAP = 68  # slot index of 2025-01-22 10:00 UTC, missing for TRUMP only

# (congestion, fee regime, block utilization band, urgency band, bottleneck, empty blocks, fee)
ARCHETYPES = [
    ("Low", "Cheap", "Under_P25", "Flat_Queue", False, 0, 0.5),
    ("High", "Spike", "Near_Full_Cap", "Panic_Outbidding", True, 0, 8.0),
    ("High", "Normal", "Normal_IQR", "Priority_Premium", False, 1, 1.5),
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
            "ai_data_dir": str(self.ai),
            "ai_model_version": model_version,
            **extra,
        }
        return EtlSettings(_env_file=None, **values)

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


def test_full_build_has_exactly_eight_physical_tables_and_no_views(built):
    world, res = built
    assert set(GOLD_MODELS) == TABLES
    rows = world.q("SELECT table_name, table_type FROM information_schema.tables")
    assert {name for name, _ in rows} == TABLES
    assert {kind for _, kind in rows} == {"BASE TABLE"}
    assert set(res.row_counts) == TABLES
    assert res.row_counts["dim_time"] == 51_744


def test_every_table_and_column_has_a_description(built):
    world, _ = built
    assert world.one("SELECT count(*) FROM duckdb_columns() WHERE NOT internal") > 100
    assert (
        world.q(
            "SELECT table_name FROM duckdb_tables() WHERE NOT internal AND (comment IS NULL OR comment = '')"
        )
        == []
    )
    assert (
        world.q(
            "SELECT table_name, column_name FROM duckdb_columns() WHERE NOT internal AND comment IS NULL"
        )
        == []
    )


def test_dim_time_horizon_ids_and_calendar_columns(built):
    world, _ = built
    assert world.one("SELECT count(*) FROM dim_time") == 51_744
    assert world.one("SELECT count(DISTINCT time_id) FROM dim_time") == 51_744
    first, last = world.q("SELECT min(slot_start_utc), max(slot_start_utc) FROM dim_time")[0]
    assert first == datetime(2025, 1, 18, tzinfo=UTC)
    assert last == datetime(2027, 12, 31, 23, 30, tzinfo=UTC)
    row = world.q(
        "SELECT time_id, date_utc, year, quarter, year_quarter, month, month_name, year_month,"
        " day_of_week, day_of_week_num, day_type FROM dim_time"
        " WHERE slot_start_utc = TIMESTAMPTZ '2025-01-21 14:30:00+00'"
    )[0]
    assert row == (
        202501211430, datetime(2025, 1, 21).date(), 2025, 1, "2025-Q1", 1, "January", "2025-01",
        "Tuesday", 2, "Weekday",
    )  # fmt: skip


@pytest.mark.parametrize(
    ("utc", "hour_ny", "session", "market", "holiday"),
    [
        # EST (winter): 04:00 ET = 09:00 UTC
        ("2025-01-21 08:30", 3, "Overnight (Closed)", "Market Closed", "Regular Day"),
        ("2025-01-21 09:00", 4, "Pre-Market", "Market Closed", "Regular Day"),
        ("2025-01-21 14:00", 9, "Pre-Market", "Market Closed", "Regular Day"),
        ("2025-01-21 14:30", 9, "Regular Session", "Market Open", "Regular Day"),
        ("2025-01-21 20:30", 15, "Regular Session", "Market Open", "Regular Day"),
        ("2025-01-21 21:00", 16, "After-Hours", "Market Closed", "Regular Day"),
        ("2025-01-22 00:30", 19, "After-Hours", "Market Closed", "Regular Day"),
        ("2025-01-22 01:00", 20, "Overnight (Closed)", "Market Closed", "Regular Day"),
        # EDT (summer): 04:00 ET = 08:00 UTC
        ("2025-07-15 07:30", 3, "Overnight (Closed)", "Market Closed", "Regular Day"),
        ("2025-07-15 08:00", 4, "Pre-Market", "Market Closed", "Regular Day"),
        ("2025-07-15 13:00", 9, "Pre-Market", "Market Closed", "Regular Day"),
        ("2025-07-15 13:30", 9, "Regular Session", "Market Open", "Regular Day"),
        ("2025-07-15 19:30", 15, "Regular Session", "Market Open", "Regular Day"),
        ("2025-07-15 20:00", 16, "After-Hours", "Market Closed", "Regular Day"),
        ("2025-07-15 23:30", 19, "After-Hours", "Market Closed", "Regular Day"),
        ("2025-07-16 00:00", 20, "Overnight (Closed)", "Market Closed", "Regular Day"),
        # holiday (MLK day, 2025-01-20) and its New York evening that is already 01-21 in UTC
        ("2025-01-20 15:00", 10, "Weekend / Holiday", "Market Closed", "NYSE Holiday"),
        ("2025-01-21 01:00", 20, "Weekend / Holiday", "Market Closed", "NYSE Holiday"),
        # weekend: Saturday, and Sunday evening in New York that is already Monday in UTC
        ("2025-01-18 15:00", 10, "Weekend / Holiday", "Market Closed", "Regular Day"),
        ("2025-01-27 02:00", 21, "Weekend / Holiday", "Market Closed", "Regular Day"),
        # Friday evening in New York that is already Saturday in UTC
        ("2025-01-25 03:00", 22, "Overnight (Closed)", "Market Closed", "Regular Day"),
    ],
)
def test_dim_time_us_sessions_use_new_york_local_time(
    built, utc, hour_ny, session, market, holiday
):
    world, _ = built
    row = world.q(
        "SELECT hour_us_eastern, us_market_session, us_market_status, us_holiday_status"
        f" FROM dim_time WHERE slot_start_utc = TIMESTAMPTZ '{utc}:00+00'"
    )[0]
    assert row == (hour_ny, session, market, holiday)


def test_dim_time_day_columns_follow_utc_and_holidays_follow_new_york(built):
    world, _ = built
    sat, sun_evening, holiday_evening = (
        world.q(
            "SELECT day_type, day_of_week, date_utc FROM dim_time"
            f" WHERE slot_start_utc = TIMESTAMPTZ '{utc}:00+00'"
        )[0]
        for utc in ("2025-01-25 03:00", "2025-01-27 02:00", "2025-01-21 01:00")
    )
    assert sat[:2] == ("Weekend", "Saturday")
    assert sun_evening[:2] == ("Weekday", "Monday")
    assert holiday_evening[:2] == ("Weekday", "Tuesday")
    # 2025-01-01 and 2025-01-09 fall before the horizon: 9 + 10 + 10 NYSE holidays remain
    assert (
        world.one(
            "SELECT count(DISTINCT CAST(slot_start_utc AT TIME ZONE 'America/New_York' AS DATE))"
            " FROM dim_time WHERE us_holiday_status = 'NYSE Holiday'"
        )
        == 29
    )


@pytest.mark.parametrize(
    ("hour", "fx"),
    [
        (0, "Asia"), (7, "Asia"), (8, "London"), (12, "London"),
        (13, "London–New York Overlap"), (16, "London–New York Overlap"),
        (17, "New York"), (23, "New York"),
    ],
)  # fmt: skip
def test_dim_time_global_fx_sessions_use_disjoint_utc_hours(built, hour, fx):
    world, _ = built
    assert (
        world.one(
            "SELECT DISTINCT global_fx_session FROM dim_time"
            f" WHERE hour(slot_start_utc AT TIME ZONE 'UTC') = {hour}"
        )
        == fx
    )


def test_dim_time_sort_order_columns(built):
    world, _ = built
    assert world.q(
        "SELECT DISTINCT us_market_session, us_market_session_order FROM dim_time ORDER BY 2"
    ) == [
        ("Pre-Market", 1),
        ("Regular Session", 2),
        ("After-Hours", 3),
        ("Overnight (Closed)", 4),
        ("Weekend / Holiday", 5),
    ]
    assert world.q(
        "SELECT DISTINCT global_fx_session, global_fx_session_order FROM dim_time ORDER BY 2"
    ) == [("Asia", 1), ("London", 2), ("London–New York Overlap", 3), ("New York", 4)]
    assert world.q("SELECT DISTINCT day_of_week, day_of_week_num FROM dim_time ORDER BY 2")[
        ::6
    ] == [("Monday", 1), ("Sunday", 7)]


def test_dim_asset_labels(built):
    world, _ = built
    rows = world.q(
        "SELECT asset_id, symbol, trading_pair, asset_name, asset_category, market_cap_tier,"
        " launch_year, volatility_profile FROM dim_asset ORDER BY 1"
    )
    assert rows[0] == (1, "BTC", "BTCUSDT", "Bitcoin", "Layer 1", "Mega Cap (>$200B)", 2009, "Low")
    assert rows[2][5] == "Large Cap ($10B–$200B)"
    assert rows[3][4] == "Payment Token"
    assert rows[4] == (
        5, "TRUMP", "TRUMPUSDT", "Official Trump", "Memecoin", "Small/Mid Cap (<$10B)", 2025, "High",
    )  # fmt: skip
    assert len(rows) == 5


@pytest.mark.parametrize(
    ("table", "key"),
    [
        ("dim_time", "time_id"),
        ("dim_asset", "asset_id"),
        ("dim_post", "post_id"),
        ("dim_bitcoin_network", "bitcoin_network_id"),
        ("fact_market_candles", "time_id, asset_id"),
        ("agg_daily_market_summary", "date_utc, asset_id"),
        (
            "agg_narrative_market_impact",
            "topic_category, sentiment_label, asset_id, us_market_session",
        ),
        ("agg_post_event_study", "post_id, asset_id"),
    ],
)
def test_primary_keys_and_grains_are_unique_and_not_null(built, table, key):
    world, _ = built
    total = world.one(f"SELECT count(*) FROM {table}")
    assert total > 0
    assert world.one(f"SELECT count(*) FROM (SELECT DISTINCT {key} FROM {table})") == total
    for column in key.split(", "):
        assert world.one(f"SELECT count(*) FROM {table} WHERE {column} IS NULL") == 0


@pytest.mark.parametrize(
    ("table", "child", "parent"),
    [
        ("dim_time", "year_quarter", "year"),
        ("dim_time", "year_month", "year_quarter"),
        ("dim_time", "date_utc", "year_month"),
        ("dim_time", "time_id", "date_utc"),
        ("dim_time", "us_market_session", "us_market_status"),
        ("dim_time", "time_id", "us_market_session"),
        ("dim_asset", "asset_id", "asset_category"),
        ("dim_asset", "asset_id", "market_cap_tier"),
        ("dim_post", "topic_sentiment_key", "topic_category"),
        ("dim_post", "post_id", "topic_sentiment_key"),
        # settlement_status / network_congestion are not nested: the congestion level is identified
        # by the pair, and the id is 1:N under that pair
        ("dim_bitcoin_network", "bitcoin_network_id", "settlement_status || network_congestion"),
    ],
)
def test_hierarchies_are_strictly_one_to_n(built, table, child, parent):
    world, _ = built
    broken = world.q(
        f"SELECT {child} FROM {table} GROUP BY {child} HAVING count(DISTINCT {parent}) > 1"
    )
    assert broken == []


def test_sentinels_and_referential_integrity(built):
    world, _ = built
    assert world.q(
        "SELECT post_type, content_format, media_presence, slot_rank_role, topic_category,"
        " sentiment_label, confidence_tier, topic_sentiment_key, confidence_tier_order"
        " FROM dim_post WHERE post_id = -1"
    ) == [
        (
            "No Post", "No Post", "No Post", "No Post", "No Post", "Not Applicable",
            "Not Applicable", "No Post | Not Applicable", 5,
        )
    ]  # fmt: skip
    assert world.q(
        "SELECT network_congestion, fee_regime, fee_pressure_level, block_fill_level,"
        " settlement_status, empty_block_status FROM dim_bitcoin_network"
        " WHERE bitcoin_network_id = -1"
    ) == [("No Block",) * 6]
    for fk, dim in (
        ("time_id", "dim_time"),
        ("asset_id", "dim_asset"),
        ("post_id", "dim_post"),
        ("bitcoin_network_id", "dim_bitcoin_network"),
    ):
        assert world.one(f"SELECT count(*) FROM fact_market_candles WHERE {fk} IS NULL") == 0
        assert (
            world.one(
                f"SELECT count(*) FROM fact_market_candles f LEFT JOIN {dim} d USING ({fk})"
                f" WHERE d.{fk} IS NULL"
            )
            == 0
        )


def test_fact_columns_and_measure_mapping(built):
    world, _ = built
    assert [(r[0], r[1]) for r in world.q("DESCRIBE fact_market_candles")] == [
        ("time_id", "BIGINT"),
        ("asset_id", "SMALLINT"),
        ("post_id", "BIGINT"),
        ("bitcoin_network_id", "SMALLINT"),
        ("open_price", "DECIMAL(18,8)"),
        ("high_price", "DECIMAL(18,8)"),
        ("low_price", "DECIMAL(18,8)"),
        ("close_price", "DECIMAL(18,8)"),
        ("volume_base", "DECIMAL(24,8)"),
        ("trading_volume_usd", "DECIMAL(24,8)"),
        ("aggressive_buy_volume_usd", "DECIMAL(24,8)"),
        ("trades_count", "BIGINT"),
        ("price_volatility_pct", "DOUBLE"),
        ("bitcoin_median_fee", "DOUBLE"),
    ]
    # BTC slot index 29 = 2025-01-21 14:30: first post of the slot, archetype 1 (29 % 4)
    row = world.q(
        "SELECT post_id, open_price, close_price, volume_base, trading_volume_usd,"
        " aggressive_buy_volume_usd, trades_count, price_volatility_pct, bitcoin_median_fee"
        " FROM fact_market_candles WHERE time_id = 202501211430 AND asset_id = 1"
    )[0]
    assert row[0] == int(PID[1001])
    assert row[1:7] == (
        Decimal(100029), Decimal(100031), Decimal(39), Decimal(39000), Decimal(15600), 129,
    )  # fmt: skip
    assert row[7] == pytest.approx(4 / 100029)
    assert row[8] == 8.0


def test_slot_without_block_or_post_uses_sentinels_and_null_fee(built):
    world, _ = built
    assert world.q(
        "SELECT post_id, bitcoin_network_id, bitcoin_median_fee FROM fact_market_candles"
        " WHERE time_id = 202501210000 AND asset_id = 1"
    ) == [(-1, -1, None)]
    # about 5% of slots have no block, and only the first post of a slot is attached
    assert world.one("SELECT count(*) FROM fact_market_candles WHERE bitcoin_network_id = -1") == 16
    assert world.one("SELECT count(DISTINCT post_id) FROM fact_market_candles") == 8  # 7 + sentinel


def test_dim_bitcoin_network_ids_are_arithmetic_and_stable(built):
    world, _ = built
    # radix code of (congestion, fee regime, pressure, block fill, settlement, empty block) + 1
    assert world.q(
        "SELECT bitcoin_network_id, network_congestion_order, fee_regime_order,"
        " fee_pressure_order, block_fill_order FROM dim_bitcoin_network"
        " WHERE fee_regime = 'Spike' AND fee_pressure_level = 'Panic Outbidding'"
    ) == [(875, 3, 4, 3, 3)]
    assert (
        world.one("SELECT bitcoin_network_id FROM dim_bitcoin_network WHERE fee_regime = 'Cheap'")
        == 1
    )
    assert world.one("SELECT count(*) FROM dim_bitcoin_network") == 5  # 3 archetypes + Unknown + -1
    assert (
        world.one(
            "SELECT settlement_status || empty_block_status FROM dim_bitcoin_network"
            " WHERE fee_regime = 'Normal'"
        )
        == "Normal FlowContains Empty Block"
    )


def test_dim_post_uncertain_is_decided_per_field_and_tiers_use_min_confidence(built):
    world, _ = built

    def post(n):
        return world.q(
            "SELECT topic_category, sentiment_label, confidence_tier, confidence_tier_order,"
            " topic_sentiment_key, ai_model_version FROM dim_post"
            f" WHERE truth_post_id = '{PID[n]}'"
        )[0]

    # topic 0.96 but sentiment 0.53: only the sentiment is Uncertain
    assert post(1001) == (
        "Crypto",
        "Uncertain",
        "Low (<70%)",
        3,
        "Crypto | Uncertain",
        "laya_base_v1",
    )
    # min confidence exactly 0.85 is High
    assert post(1003)[:4] == ("Tariffs & Trade", "Neutral", "High (85%+)", 1)
    # topic 0.6999 is Uncertain, sentiment 0.70 is kept
    assert post(1007)[:3] == ("Uncertain", "Negative", "Low (<70%)")
    # 0.70 is not Uncertain
    assert post(1008)[:4] == ("General Politics", "Positive", "Moderate (70–85%)", 2)
    assert post(1002)[:3] == ("General Politics", "Neutral", "High (85%+)")


def test_dim_post_pending_media_only_url_only_and_confidences(built):
    world, _ = built

    def post(n):
        return world.q(
            "SELECT topic_category, sentiment_label, confidence_tier, confidence_tier_order,"
            " topic_confidence, sentiment_confidence, min_confidence, ai_model_version"
            f" FROM dim_post WHERE truth_post_id = '{PID[n]}'"
        )[0]

    assert post(1006) == ("Pending AI", "Pending AI", "Pending AI", 4, None, None, None, None)
    assert post(1004) == (
        "Media Only",
        "Not Applicable",
        "Not Applicable",
        5,
        None,
        None,
        None,
        None,
    )
    assert post(1005) == ("URL Only", "Not Applicable", "Not Applicable", 5, None, None, None, None)
    assert post(1001)[4:7] == (0.96, 0.53, 0.53)
    assert world.one("SELECT count(*) FROM dim_post") == 10  # 9 posts + sentinel


def test_dim_post_publication_columns(built):
    world, _ = built
    rows = world.q(
        "SELECT post_id, post_type, content_format, media_presence, linked_domain, slot_rank_role,"
        " length(content_preview), published_at_utc FROM dim_post"
        f" WHERE truth_post_id IN ('{PID[1002]}', '{PID[1003]}', '{PID[1005]}', '{PID[1006]}')"
        " ORDER BY post_id"
    )
    assert rows[0] == (
        int(PID[1002]), "Original", "Text Only", "No Media", "none", "Subsequent Post in Slot", 280,
        _utc("2025-01-21 14:40"),
    )  # fmt: skip
    assert rows[1][1:6] == ("Original", "Media & Text", "Has Media", "none", "First Post in Slot")
    assert rows[2][1:5] == ("Original", "URL Only", "No Media", "wsj.com")
    assert rows[3][1] == "ReTruth"


def test_display_labels_have_no_underscores_or_booleans(built):
    world, _ = built
    technical = {
        "truth_post_id", "ai_model_version", "url", "linked_domain", "content_preview",
        "trading_pair", "symbol", "asset_name",
    }  # fmt: skip
    for table in ("dim_time", "dim_asset", "dim_post", "dim_bitcoin_network"):
        for name, kind in world.q(
            f"SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = '{table}'"
        ):
            assert kind != "BOOLEAN", (table, name)
            if kind == "VARCHAR" and name not in technical:
                bad = world.q(
                    f"SELECT DISTINCT {name} FROM {table}"
                    f" WHERE {name} LIKE '%\\_%' ESCAPE '\\' OR lower({name}) IN ('true', 'false')"
                    f" OR {name} LIKE '%P25%' OR {name} LIKE '%IQR%'"
                )
                assert bad == [], (table, name)


def test_reconciliation_silver_fact_and_daily_aggregate(built):
    world, _ = built
    silver = world.silver_q(
        "SELECT count(*), sum(quote_asset_volume), sum(number_of_trades),"
        " sum(taker_buy_quote_asset_volume), sum(volume) FROM c"
    )[0]
    fact = world.q(
        "SELECT count(*), sum(trading_volume_usd), sum(trades_count),"
        " sum(aggressive_buy_volume_usd), sum(volume_base) FROM fact_market_candles"
    )[0]
    daily = world.q(
        "SELECT sum(total_trading_volume_usd), sum(total_trades_count),"
        " sum(total_aggressive_buy_volume_usd) FROM agg_daily_market_summary"
    )[0]
    assert silver == fact
    assert daily == fact[1:4]
    assert world.one("SELECT sum(candles_count) FROM agg_narrative_market_impact") == fact[0]
    assert (
        world.one("SELECT sum(total_trading_volume_usd) FROM agg_narrative_market_impact")
        == fact[1]
    )


def test_daily_summary_values_and_both_post_counts(built):
    world, _ = built
    row = world.q(
        "SELECT open_price, high_price, low_price, close_price, daily_return_pct,"
        " total_trading_volume_usd, total_trades_count, buyer_volume_ratio,"
        " avg_price_volatility_pct, posts_count, slots_with_posts_count,"
        " avg_bitcoin_median_fee, bottleneck_slots_count FROM agg_daily_market_summary"
        " WHERE date_utc = DATE '2025-01-21' AND asset_id = 1"
    )[0]
    assert row[:4] == (Decimal(100000), Decimal(100050), Decimal(99999), Decimal(100049))
    assert row[4] == pytest.approx(49 / 100000)
    assert row[5:7] == (Decimal(1608000), 5928)
    assert row[7] == pytest.approx(0.4)
    assert row[8] == pytest.approx(sum(4 / (100000 + i) for i in range(48)) / 48)
    assert row[9:11] == (4, 3)  # four posts, in three slots
    assert row[11] == pytest.approx((9 * 0.5 + 12 * 8.0 + 12 * 1.5) / 33)
    assert row[12] == 12
    # posts_count is the same for every asset, slots_with_posts_count counts that asset's candles
    assert world.q(
        "SELECT asset_id, posts_count, slots_with_posts_count FROM agg_daily_market_summary"
        " WHERE date_utc = DATE '2025-01-22' ORDER BY 1"
    ) == [(1, 3, 3), (5, 3, 3)]
    assert world.q(
        "SELECT posts_count, slots_with_posts_count FROM agg_daily_market_summary"
        " WHERE date_utc = DATE '2025-01-23' AND asset_id = 5"
    ) == [(2, 1)]
    assert "repeated" in world.one(
        "SELECT comment FROM duckdb_columns() WHERE table_name = 'agg_daily_market_summary'"
        " AND column_name = 'posts_count'"
    )


def test_narrative_aggregate_keeps_no_post_baseline_and_counts_distinct_posts(built):
    world, _ = built
    no_post = world.q(
        "SELECT sum(candles_count), sum(distinct_posts_count) FROM agg_narrative_market_impact"
        " WHERE topic_category = 'No Post'"
    )[0]
    assert no_post[0] > 0
    assert no_post[1] == 0
    crypto = world.q(
        "SELECT sentiment_label, asset_id, us_market_session, candles_count, distinct_posts_count,"
        " avg_return_pct, avg_abs_return_pct, avg_trading_volume_usd, total_trading_volume_usd,"
        " avg_buyer_volume_ratio, avg_trades_count FROM agg_narrative_market_impact"
        " WHERE topic_category = 'Crypto' AND asset_id = 1"
    )
    # post 1001 sits in the 14:30 UTC (09:30 ET) slot: Regular Session
    assert len(crypto) == 1
    sentiment, _asset, session, candles, posts, ret, abs_ret, avg_vol, total_vol, ratio, trades = (
        crypto[0]
    )
    assert (sentiment, session, candles, posts) == ("Uncertain", "Regular Session", 1, 1)
    assert ret == pytest.approx(2 / 100029) and abs_ret == pytest.approx(2 / 100029)
    assert float(avg_vol) == 39000.0 and total_vol == Decimal(39000)
    assert ratio == pytest.approx(0.4) and trades == 129


def test_event_study_returns_baseline_and_abnormal_volume_with_a_gap(built):
    world, _ = built
    assert world.one("SELECT count(*) FROM agg_post_event_study WHERE post_id = -1") == 0
    assert world.one("SELECT count(*) FROM agg_post_event_study") == 14  # 7 first posts x 2 assets
    columns = [r[0] for r in world.q("DESCRIBE agg_post_event_study")]
    assert "return_t_plus_1h" not in columns
    assert {"time_id", "bitcoin_network_id", "post_id", "asset_id"} <= set(columns)

    def event(asset_id):
        return world.q(
            "SELECT time_id, return_t0_30m, baseline_volatility_t_minus_30m,"
            " abnormal_volume_ratio, buyer_volume_ratio_t0 FROM agg_post_event_study"
            f" WHERE post_id = {PID[1006]} AND asset_id = {asset_id}"
        )[0]

    btc = event(1)  # slot index 69, previous slots 65..68 all present
    assert btc[0] == 202501221030
    assert btc[1] == pytest.approx(2 / 100069)
    assert btc[2] == pytest.approx(4 / 100068)
    assert btc[3] == pytest.approx(79000 / 76500)
    assert btc[4] == pytest.approx(0.4)
    trump = event(5)  # slot index 68 is missing: no baseline, mean over three slots only
    assert trump[1] == pytest.approx(2 / (30 + 6.9))
    assert trump[2] is None
    assert trump[3] == pytest.approx(79000 / 76000)
    assert (
        world.one("SELECT count(*) FROM agg_post_event_study WHERE abnormal_volume_ratio IS NULL")
        == 0
    )


def test_parquet_export_matches_tables(built):
    world, res = built
    assert set(res.parquet_files) == TABLES
    for table, path in res.parquet_files.items():
        assert path == world.parquet / f"{table}.parquet"
        assert (
            pq.read_metadata(path).num_rows
            == res.row_counts[table]
            == world.one(f"SELECT count(*) FROM {table}")
        )
        assert [f.name for f in pq.read_schema(path)] == [
            r[0] for r in world.q(f"DESCRIBE {table}")
        ]
    assert sorted(p.name for p in world.parquet.iterdir()) == sorted(f"{t}.parquet" for t in TABLES)


def test_incremental_append_rerun_and_late_corrections(fresh_world):
    w = fresh_world
    w.write_silver(days=2)
    w.write_predictions("laya_base_v1")
    w.run()
    old_fact = w.q("SELECT * FROM fact_market_candles ORDER BY time_id, asset_id")
    old_network = w.q("SELECT * FROM dim_bitcoin_network ORDER BY 1")
    assert len(old_fact) == 2 * 96 - 1  # TRUMP has one missing slot

    w.write_silver(days=3)  # a new day of candles is appended
    res = w.run()
    new_fact = w.q("SELECT * FROM fact_market_candles ORDER BY time_id, asset_id")
    assert res.row_counts["fact_market_candles"] == len(new_fact) == len(old_fact) + 96
    assert set(old_fact) <= set(new_fact)  # old rows keep their ids and values
    assert set(old_network) <= set(w.q("SELECT * FROM dim_bitcoin_network ORDER BY 1"))
    dupes = w.one("SELECT count(*) - count(DISTINCT (time_id, asset_id)) FROM fact_market_candles")
    assert dupes == 0

    w.run()  # nothing changed: still no duplicates
    assert w.q("SELECT * FROM fact_market_candles ORDER BY time_id, asset_id") == new_fact

    # a correction inside the 48 h lookback is picked up, one older than that is not
    w.write_silver(
        days=3,
        corrections={
            ("BTC", 100): {"close_price": Decimal(123456)},
            ("BTC", 0): {"close_price": Decimal(123456)},
        },
    )
    w.run()
    close = {
        t: w.one(
            f"SELECT close_price FROM fact_market_candles WHERE time_id = {t} AND asset_id = 1"
        )
        for t in (202501210000, 202501230200)
    }
    assert close[202501230200] == Decimal(123456)  # slot index 100
    assert close[202501210000] == Decimal(100002)
    assert run_gold_transform(w.settings(), full_refresh=True).success  # a full refresh picks it up
    assert w.one(
        "SELECT close_price FROM fact_market_candles WHERE time_id = 202501210000 AND asset_id = 1"
    ) == Decimal(123456)
    assert (
        w.one("SELECT count(*) - count(DISTINCT (time_id, asset_id)) FROM fact_market_candles") == 0
    )


def test_model_switch_changes_dim_post_and_aggregates_but_not_the_fact(fresh_world):
    w = fresh_world
    w.write_silver()
    w.write_predictions("laya_base_v1")
    w.write_predictions("laya_ft_v1", FT_PREDICTIONS)
    w.run("laya_base_v1")
    fact = w.q("SELECT * FROM fact_market_candles ORDER BY time_id, asset_id")
    assert (
        w.one("SELECT count(*) FROM agg_narrative_market_impact WHERE topic_category = 'Crypto'")
        > 0
    )

    w.run("laya_ft_v1")
    assert w.q("SELECT * FROM fact_market_candles ORDER BY time_id, asset_id") == fact
    assert w.q(
        f"SELECT topic_category, sentiment_label, ai_model_version FROM dim_post"
        f" WHERE truth_post_id = '{PID[1001]}'"
    ) == [("Fed & Economy", "Negative", "laya_ft_v1")]
    assert (
        w.one("SELECT count(*) FROM agg_narrative_market_impact WHERE topic_category = 'Crypto'")
        == 0
    )
    assert (
        w.one(
            "SELECT count(*) FROM agg_narrative_market_impact"
            " WHERE topic_category = 'Fed & Economy' AND sentiment_label = 'Negative'"
        )
        > 0
    )


def test_missing_predictions_file_marks_text_posts_pending_and_warns(fresh_world, caplog):
    w = fresh_world
    w.write_silver()
    with caplog.at_level(logging.WARNING, logger="etl.transform"):
        w.run()
    assert [
        r for r in caplog.records if r.levelno == logging.WARNING and "predictions" in r.message
    ]
    assert w.q(
        "SELECT topic_category, sentiment_label, confidence_tier, count(*) FROM dim_post"
        " WHERE content_format IN ('Text Only', 'Media & Text') GROUP BY ALL"
    ) == [("Pending AI", "Pending AI", "Pending AI", 7)]
    assert w.one("SELECT count(*) FROM dim_post WHERE topic_category = 'Media Only'") == 1


def test_gold_transform_rejects_non_30m_silver_interval(fresh_world):
    with pytest.raises(ValueError, match="30m"):
        run_gold_transform(fresh_world.settings(silver_candle_interval="1h"))


def test_gold_builds_from_real_silver_output_and_silver_run_never_builds_gold(
    synthetic_bronze_dir, tmp_path
):
    bronze_dir, run_at = synthetic_bronze_dir
    w = World(tmp_path)
    settings = w.settings(bronze_uri=str(bronze_dir))
    assert run_silver_transform(settings, run_at_utc=run_at).success
    silver_pdf = duckdb.connect(str(tmp_path / "pdf.duckdb"), read_only=True)
    try:
        names = {
            r[0]
            for r in silver_pdf.execute(
                "SELECT table_name FROM information_schema.tables"
            ).fetchall()
        }
    finally:
        silver_pdf.close()
    assert not names & TABLES
    assert not w.gold_db.exists()

    res = run_gold_transform(settings, run_at_utc=run_at)
    assert res.success, res.error
    silver_rows = pq.read_metadata(w.silver / "silver_binance_candles.parquet").num_rows
    assert res.row_counts["fact_market_candles"] == silver_rows
    assert {r[0] for r in w.q("SELECT table_name FROM information_schema.tables")} == TABLES
