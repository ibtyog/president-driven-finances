-- Windows run over the whole fact before the post filter, and are time based (RANGE on the slot):
-- a missing slot gives NULL / fewer slots, never a wrong neighbour.
WITH candles AS (
    SELECT
        f.*,
        t.slot_start_utc AT TIME ZONE 'UTC' AS slot_utc
    FROM {{ ref('fact_market_candles') }} AS f
    INNER JOIN {{ ref('dim_time') }} AS t USING (time_id)
),
windowed AS (
    SELECT
        time_id,
        asset_id,
        post_id,
        bitcoin_network_id,
        CAST(close_price - open_price AS DOUBLE) / NULLIF(CAST(open_price AS DOUBLE), 0) AS return_t0_30m,
        MAX(price_volatility_pct) OVER previous_slot AS baseline_volatility_t_minus_30m,
        CAST(trading_volume_usd AS DOUBLE)
            / NULLIF(AVG(CAST(trading_volume_usd AS DOUBLE)) OVER previous_2h, 0) AS abnormal_volume_ratio,
        CAST(aggressive_buy_volume_usd AS DOUBLE)
            / NULLIF(CAST(trading_volume_usd AS DOUBLE), 0) AS buyer_volume_ratio_t0
    FROM candles
    WINDOW
        previous_slot AS (
            PARTITION BY asset_id ORDER BY slot_utc
            RANGE BETWEEN INTERVAL 30 MINUTE PRECEDING AND INTERVAL 30 MINUTE PRECEDING
        ),
        previous_2h AS (
            PARTITION BY asset_id ORDER BY slot_utc
            RANGE BETWEEN INTERVAL 120 MINUTE PRECEDING AND INTERVAL 30 MINUTE PRECEDING
        )
)
SELECT *
FROM windowed
WHERE post_id <> -1
ORDER BY post_id, asset_id
