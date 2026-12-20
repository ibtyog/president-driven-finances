WITH candles AS (
    SELECT
        p.topic_category,
        p.sentiment_label,
        f.asset_id,
        t.us_market_session,
        f.post_id,
        f.trading_volume_usd,
        f.trades_count,
        f.price_volatility_pct,
        CAST(f.close_price - f.open_price AS DOUBLE) / NULLIF(CAST(f.open_price AS DOUBLE), 0) AS return_t0,
        CAST(f.aggressive_buy_volume_usd AS DOUBLE) / NULLIF(CAST(f.trading_volume_usd AS DOUBLE), 0) AS buyer_ratio
    FROM {{ ref('fact_market_candles') }} AS f
    INNER JOIN {{ ref('dim_time') }} AS t USING (time_id)
    INNER JOIN {{ ref('dim_post') }} AS p USING (post_id)
)
SELECT
    topic_category,
    sentiment_label,
    asset_id,
    us_market_session,
    CAST(COUNT(*) AS BIGINT) AS candles_count,
    CAST(COUNT(DISTINCT CASE WHEN post_id <> -1 THEN post_id END) AS BIGINT) AS distinct_posts_count,
    AVG(return_t0) AS avg_return_pct,
    AVG(ABS(return_t0)) AS avg_abs_return_pct,
    AVG(price_volatility_pct) AS avg_price_volatility_pct,
    CAST(AVG(trading_volume_usd) AS DOUBLE) AS avg_trading_volume_usd,
    SUM(trading_volume_usd) AS total_trading_volume_usd,
    AVG(buyer_ratio) AS avg_buyer_volume_ratio,
    CAST(AVG(trades_count) AS DOUBLE) AS avg_trades_count
FROM candles
GROUP BY topic_category, sentiment_label, asset_id, us_market_session
ORDER BY topic_category, sentiment_label, asset_id, us_market_session
