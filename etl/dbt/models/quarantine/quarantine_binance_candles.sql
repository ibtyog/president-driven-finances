{{ config(location=var('quarantine_uri') ~ '/quarantine_binance_candles.parquet') }}

WITH typed AS (
    SELECT
        s.*,
        a.trading_pair AS matched_trading_pair,
        TRY_CAST(s.open AS DECIMAL(18, 8)) AS open_d,
        TRY_CAST(s.high AS DECIMAL(18, 8)) AS high_d,
        TRY_CAST(s.low AS DECIMAL(18, 8)) AS low_d,
        TRY_CAST(s.close AS DECIMAL(18, 8)) AS close_d,
        TRY_CAST(s.volume AS DECIMAL(24, 8)) AS volume_d,
        TRY_CAST(s.quote_asset_volume AS DECIMAL(24, 8)) AS quote_volume_d,
        TRY_CAST(s.taker_buy_base_asset_volume AS DECIMAL(24, 8)) AS taker_base_d,
        TRY_CAST(s.taker_buy_quote_asset_volume AS DECIMAL(24, 8)) AS taker_quote_d,
        CASE
            WHEN s.open_time_ms IS NOT NULL
                 AND s.open_time_ms >= 0
                 AND s.open_time_ms < 4102444800000
            THEN (epoch_ms(s.open_time_ms) AT TIME ZONE 'UTC')
        END AS open_ts_utc
    FROM {{ ref('stg_binance_klines') }} AS s
    LEFT JOIN {{ ref('asset_metadata') }} AS a
        ON s.symbol = a.trading_pair
),
flagged AS (
    SELECT
        symbol,
        interval,
        open_time_ms,
        open,
        high,
        low,
        close,
        volume,
        close_time_ms,
        quote_asset_volume,
        number_of_trades,
        taker_buy_base_asset_volume,
        taker_buy_quote_asset_volume,
        ignore,
        ingested_at,
        CASE
            WHEN open_ts_utc IS NULL OR close_time_ms IS NULL THEN 'invalid_timestamp'
            WHEN open_d IS NULL
                 OR high_d IS NULL
                 OR low_d IS NULL
                 OR close_d IS NULL
                 OR volume_d IS NULL
                 OR quote_volume_d IS NULL
                 OR number_of_trades IS NULL
                 OR taker_base_d IS NULL
                 OR taker_quote_d IS NULL
            THEN 'unparseable_numeric'
            WHEN matched_trading_pair IS NULL THEN 'unknown_symbol'
            WHEN open_time_ms >= close_time_ms THEN 'open_after_close'
            WHEN open_d <= 0 OR high_d <= 0 OR low_d <= 0 OR close_d <= 0 THEN 'non_positive_price'
            WHEN high_d < low_d
                 OR high_d < GREATEST(open_d, close_d)
                 OR low_d > LEAST(open_d, close_d)
            THEN 'invalid_ohlc_bounds'
            WHEN volume_d < 0
                 OR quote_volume_d < 0
                 OR number_of_trades < 0
                 OR taker_base_d < 0
                 OR taker_quote_d < 0
            THEN 'negative_volume_or_trades'
            WHEN taker_base_d > volume_d OR taker_quote_d > quote_volume_d
            THEN 'taker_exceeds_total_volume'
            ELSE NULL
        END AS quarantine_reason
    FROM typed
    WHERE open_ts_utc IS NULL
       OR (
           open_ts_utc >= CAST('{{ var("backfill_start_utc") }}' AS TIMESTAMPTZ)
           AND open_ts_utc < CAST('{{ var("upper_cutoff_utc") }}' AS TIMESTAMPTZ)
       )
)
SELECT *
FROM flagged
WHERE quarantine_reason IS NOT NULL
