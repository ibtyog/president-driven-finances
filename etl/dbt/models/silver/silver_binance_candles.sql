{{ config(location=var('silver_uri') ~ '/silver_binance_candles.parquet') }}

WITH valid_candles AS (
    SELECT
        a.asset_symbol,
        s.open_time_ms,
        (
            epoch_ms(
                (s.open_time_ms // {{ var('silver_interval_ms') }}) * {{ var('silver_interval_ms') }}
            ) AT TIME ZONE 'UTC'
        ) AS slot_start_utc,
        TRY_CAST(s.open AS DECIMAL(18, 8)) AS open_d,
        TRY_CAST(s.high AS DECIMAL(18, 8)) AS high_d,
        TRY_CAST(s.low AS DECIMAL(18, 8)) AS low_d,
        TRY_CAST(s.close AS DECIMAL(18, 8)) AS close_d,
        TRY_CAST(s.volume AS DECIMAL(24, 8)) AS volume_d,
        TRY_CAST(s.quote_asset_volume AS DECIMAL(24, 8)) AS quote_volume_d,
        s.number_of_trades,
        TRY_CAST(s.taker_buy_base_asset_volume AS DECIMAL(24, 8)) AS taker_base_d,
        TRY_CAST(s.taker_buy_quote_asset_volume AS DECIMAL(24, 8)) AS taker_quote_d
    FROM {{ ref('stg_binance_klines') }} AS s
    INNER JOIN {{ ref('asset_metadata') }} AS a
        ON s.symbol = a.trading_pair
    WHERE s.open_time_ms IS NOT NULL
      AND s.close_time_ms IS NOT NULL
      AND s.open_time_ms >= 0
      AND s.open_time_ms < 4102444800000
      AND s.open_time_ms < s.close_time_ms
      AND (epoch_ms(s.open_time_ms) AT TIME ZONE 'UTC') >= CAST('{{ var("backfill_start_utc") }}' AS TIMESTAMPTZ)
      AND (epoch_ms(s.open_time_ms) AT TIME ZONE 'UTC') < CAST('{{ var("upper_cutoff_utc") }}' AS TIMESTAMPTZ)
      AND TRY_CAST(s.open AS DECIMAL(18, 8)) > 0
      AND TRY_CAST(s.high AS DECIMAL(18, 8)) > 0
      AND TRY_CAST(s.low AS DECIMAL(18, 8)) > 0
      AND TRY_CAST(s.close AS DECIMAL(18, 8)) > 0
      AND TRY_CAST(s.high AS DECIMAL(18, 8)) >= TRY_CAST(s.low AS DECIMAL(18, 8))
      AND TRY_CAST(s.high AS DECIMAL(18, 8)) >= GREATEST(
          TRY_CAST(s.open AS DECIMAL(18, 8)),
          TRY_CAST(s.close AS DECIMAL(18, 8))
      )
      AND TRY_CAST(s.low AS DECIMAL(18, 8)) <= LEAST(
          TRY_CAST(s.open AS DECIMAL(18, 8)),
          TRY_CAST(s.close AS DECIMAL(18, 8))
      )
      AND TRY_CAST(s.volume AS DECIMAL(24, 8)) >= 0
      AND TRY_CAST(s.quote_asset_volume AS DECIMAL(24, 8)) >= 0
      AND s.number_of_trades >= 0
      AND TRY_CAST(s.taker_buy_base_asset_volume AS DECIMAL(24, 8)) >= 0
      AND TRY_CAST(s.taker_buy_quote_asset_volume AS DECIMAL(24, 8)) >= 0
      AND TRY_CAST(s.taker_buy_base_asset_volume AS DECIMAL(24, 8)) <= TRY_CAST(s.volume AS DECIMAL(24, 8))
      AND TRY_CAST(s.taker_buy_quote_asset_volume AS DECIMAL(24, 8)) <= TRY_CAST(s.quote_asset_volume AS DECIMAL(24, 8))
)
SELECT
    asset_symbol,
    slot_start_utc,
    CAST(arg_min(open_d, open_time_ms) AS DECIMAL(18, 8)) AS open_price,
    CAST(MAX(high_d) AS DECIMAL(18, 8)) AS high_price,
    CAST(MIN(low_d) AS DECIMAL(18, 8)) AS low_price,
    CAST(arg_max(close_d, open_time_ms) AS DECIMAL(18, 8)) AS close_price,
    CAST(SUM(volume_d) AS DECIMAL(24, 8)) AS volume,
    CAST(SUM(quote_volume_d) AS DECIMAL(24, 8)) AS quote_asset_volume,
    CAST(SUM(number_of_trades) AS BIGINT) AS number_of_trades,
    CAST(SUM(taker_base_d) AS DECIMAL(24, 8)) AS taker_buy_base_asset_volume,
    CAST(SUM(taker_quote_d) AS DECIMAL(24, 8)) AS taker_buy_quote_asset_volume,
    CAST(COUNT(*) AS BIGINT) AS candle_count,
    CAST({{ var('expected_candles_per_bucket') }} AS BIGINT) AS expected_candle_count,
    (COUNT(*) = {{ var('expected_candles_per_bucket') }}) AS is_complete_bucket,
    CAST(
        (MAX(high_d) - MIN(low_d)) / NULLIF(arg_min(open_d, open_time_ms), 0)
        AS DOUBLE
    ) AS range_pct
FROM valid_candles
GROUP BY asset_symbol, slot_start_utc
ORDER BY asset_symbol, slot_start_utc
