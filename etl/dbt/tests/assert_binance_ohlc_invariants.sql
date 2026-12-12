SELECT *
FROM {{ ref('silver_binance_candles') }}
WHERE open_price <= 0
   OR high_price <= 0
   OR low_price <= 0
   OR close_price <= 0
   OR high_price < low_price
   OR high_price < GREATEST(open_price, close_price)
   OR low_price > LEAST(open_price, close_price)
   OR volume < 0
   OR quote_asset_volume < 0
   OR number_of_trades < 0
   OR taker_buy_base_asset_volume < 0
   OR taker_buy_quote_asset_volume < 0
   OR taker_buy_base_asset_volume > volume
   OR taker_buy_quote_asset_volume > quote_asset_volume
   OR candle_count <= 0
   OR candle_count > expected_candle_count
