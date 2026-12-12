{% if var('has_binance') %}
SELECT
    CAST(symbol AS VARCHAR) AS symbol,
    CAST(interval AS VARCHAR) AS interval,
    CAST(open_time_ms AS BIGINT) AS open_time_ms,
    CAST(open AS VARCHAR) AS open,
    CAST(high AS VARCHAR) AS high,
    CAST(low AS VARCHAR) AS low,
    CAST(close AS VARCHAR) AS close,
    CAST(volume AS VARCHAR) AS volume,
    CAST(close_time_ms AS BIGINT) AS close_time_ms,
    CAST(quote_asset_volume AS VARCHAR) AS quote_asset_volume,
    CAST(number_of_trades AS BIGINT) AS number_of_trades,
    CAST(taker_buy_base_asset_volume AS VARCHAR) AS taker_buy_base_asset_volume,
    CAST(taker_buy_quote_asset_volume AS VARCHAR) AS taker_buy_quote_asset_volume,
    CAST(ignore AS VARCHAR) AS ignore,
    CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at
FROM read_parquet(
    '{{ var("bronze_uri") }}/binance/interval={{ var("binance_interval") }}/symbol=*/date=*/klines_*.parquet',
    hive_partitioning = true
)
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY symbol, open_time_ms
    ORDER BY ingested_at DESC
) = 1
{% else %}
SELECT
    CAST(NULL AS VARCHAR) AS symbol,
    CAST(NULL AS VARCHAR) AS interval,
    CAST(NULL AS BIGINT) AS open_time_ms,
    CAST(NULL AS VARCHAR) AS open,
    CAST(NULL AS VARCHAR) AS high,
    CAST(NULL AS VARCHAR) AS low,
    CAST(NULL AS VARCHAR) AS close,
    CAST(NULL AS VARCHAR) AS volume,
    CAST(NULL AS BIGINT) AS close_time_ms,
    CAST(NULL AS VARCHAR) AS quote_asset_volume,
    CAST(NULL AS BIGINT) AS number_of_trades,
    CAST(NULL AS VARCHAR) AS taker_buy_base_asset_volume,
    CAST(NULL AS VARCHAR) AS taker_buy_quote_asset_volume,
    CAST(NULL AS VARCHAR) AS ignore,
    CAST(NULL AS TIMESTAMPTZ) AS ingested_at
WHERE FALSE
{% endif %}
