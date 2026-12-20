{{
    config(
        materialized='incremental',
        unique_key=['time_id', 'asset_id'],
        incremental_strategy='delete+insert'
    )
}}

WITH candles AS (
    SELECT
        c.*,
        a.asset_id
    FROM read_parquet('{{ var("silver_uri") }}/silver_binance_candles.parquet') AS c
    INNER JOIN {{ ref('dim_asset') }} AS a
        ON c.asset_symbol = a.symbol
{% if is_incremental() %}
    -- reprocess from the newest loaded slot minus the lookback, so late corrections are picked up
    WHERE (c.slot_start_utc AT TIME ZONE 'UTC') >= COALESCE(
        (SELECT strptime(CAST(MAX(time_id) AS VARCHAR), '%Y%m%d%H%M') FROM {{ this }}),
        TIMESTAMP '1900-01-01'
    ) - INTERVAL '{{ var("gold_lookback_hours") }} hours'
{% endif %}
),
first_posts AS (
    SELECT
        slot_start_utc,
        CAST(truth_post_id AS BIGINT) AS post_id
    FROM read_parquet('{{ var("silver_uri") }}/silver_truth_social_posts.parquet')
    WHERE is_first_in_slot
)
SELECT
    {{ gold_time_id('c.slot_start_utc') }} AS time_id,
    c.asset_id,
    COALESCE(p.post_id, -1) AS post_id,
    COALESCE(n.bitcoin_network_id, CAST(-1 AS SMALLINT)) AS bitcoin_network_id,
    c.open_price,
    c.high_price,
    c.low_price,
    c.close_price,
    c.volume AS volume_base,
    c.quote_asset_volume AS trading_volume_usd,
    c.taker_buy_quote_asset_volume AS aggressive_buy_volume_usd,
    c.number_of_trades AS trades_count,
    c.range_pct AS price_volatility_pct,
    n.bitcoin_median_fee
FROM candles AS c
LEFT JOIN first_posts AS p
    ON c.slot_start_utc = p.slot_start_utc
LEFT JOIN {{ bitcoin_network_slots() }} AS n
    ON c.slot_start_utc = n.slot_start_utc
