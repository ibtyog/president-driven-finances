WITH candles AS (
    SELECT
        t.date_utc,
        f.*,
        n.settlement_status
    FROM {{ ref('fact_market_candles') }} AS f
    INNER JOIN {{ ref('dim_time') }} AS t USING (time_id)
    INNER JOIN {{ ref('dim_bitcoin_network') }} AS n USING (bitcoin_network_id)
),
daily AS (
    SELECT
        date_utc,
        asset_id,
        arg_min(open_price, time_id) AS open_price,
        MAX(high_price) AS high_price,
        MIN(low_price) AS low_price,
        arg_max(close_price, time_id) AS close_price,
        SUM(trading_volume_usd) AS total_trading_volume_usd,
        CAST(SUM(trades_count) AS BIGINT) AS total_trades_count,
        SUM(aggressive_buy_volume_usd) AS total_aggressive_buy_volume_usd,
        CAST(SUM(aggressive_buy_volume_usd) AS DOUBLE)
            / NULLIF(CAST(SUM(trading_volume_usd) AS DOUBLE), 0) AS buyer_volume_ratio,
        AVG(price_volatility_pct) AS avg_price_volatility_pct,
        CAST(COUNT(*) FILTER (WHERE post_id <> -1) AS BIGINT) AS slots_with_posts_count,
        AVG(bitcoin_median_fee) AS avg_bitcoin_median_fee,
        CAST(COUNT(*) FILTER (WHERE settlement_status = 'Settlement Bottleneck') AS BIGINT)
            AS bottleneck_slots_count
    FROM candles
    GROUP BY date_utc, asset_id
),
posts AS (
    SELECT
        CAST(published_at_utc AT TIME ZONE 'UTC' AS DATE) AS date_utc,
        CAST(COUNT(*) AS BIGINT) AS posts_count
    FROM {{ ref('dim_post') }}
    WHERE post_id <> -1
    GROUP BY 1
)
SELECT
    d.date_utc,
    d.asset_id,
    d.open_price,
    d.high_price,
    d.low_price,
    d.close_price,
    CAST(d.close_price - d.open_price AS DOUBLE) / NULLIF(CAST(d.open_price AS DOUBLE), 0) AS daily_return_pct,
    d.total_trading_volume_usd,
    d.total_trades_count,
    d.total_aggressive_buy_volume_usd,
    d.buyer_volume_ratio,
    d.avg_price_volatility_pct,
    COALESCE(p.posts_count, 0) AS posts_count,
    d.slots_with_posts_count,
    d.avg_bitcoin_median_fee,
    d.bottleneck_slots_count
FROM daily AS d
LEFT JOIN posts AS p USING (date_utc)
ORDER BY d.date_utc, d.asset_id
