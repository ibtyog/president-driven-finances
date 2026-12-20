{# Gold helpers shared by dim_bitcoin_network and fact_market_candles. #}

{% macro gold_time_id(slot) -%}
CAST(strftime({{ slot }} AT TIME ZONE 'UTC', '%Y%m%d%H%M') AS BIGINT)
{%- endmacro %}

{# One row per Silver mempool slot with the six regime labels and the stable network id.
   The id is a mixed-radix code of the label positions (+1), so it never depends on row order or on
   which combinations happen to exist: the incremental fact keeps old ids across runs. #}
{% macro bitcoin_network_slots() -%}
(
    WITH codes AS (
        SELECT
            slot_start_utc,
            median_fee_sat_vb AS bitcoin_median_fee,
            COALESCE(NULLIF(list_position(['Low', 'Moderate', 'High', 'Critical'], congestion_level), 0), 5) AS cong,
            COALESCE(NULLIF(list_position(['Cheap', 'Normal', 'Elevated', 'Spike'], fee_regime), 0), 5) AS regime,
            COALESCE(NULLIF(list_position(['Flat_Queue', 'Priority_Premium', 'Panic_Outbidding'], fee_urgency_spread_band), 0), 4) AS pressure,
            COALESCE(NULLIF(list_position(['Under_P25', 'Normal_IQR', 'Near_Full_Cap'], block_utilization_band), 0), 4) AS fill,
            CASE WHEN is_settlement_bottleneck THEN 2 ELSE 1 END AS settlement,
            CASE WHEN empty_block_count > 0 THEN 2 ELSE 1 END AS empty
        FROM read_parquet('{{ var("silver_uri") }}/silver_mempool_buckets.parquet')
    )
    SELECT
        slot_start_utc,
        bitcoin_median_fee,
        CAST(1 + ((((((cong - 1) * 5 + regime - 1) * 4 + pressure - 1) * 4 + fill - 1) * 2 + settlement - 1) * 2 + empty - 1) AS SMALLINT) AS bitcoin_network_id,
        list_extract(['Low', 'Moderate', 'High', 'Critical', 'Unknown'], cong) AS network_congestion,
        list_extract(['Cheap', 'Normal', 'Elevated', 'Spike', 'Unknown'], regime) AS fee_regime,
        list_extract(['Flat Queue', 'Priority Premium', 'Panic Outbidding', 'Unknown'], pressure) AS fee_pressure_level,
        list_extract(['Low Fill', 'Normal Fill', 'Near Full Capacity', 'Unknown'], fill) AS block_fill_level,
        list_extract(['Normal Flow', 'Settlement Bottleneck'], settlement) AS settlement_status,
        list_extract(['No Empty Blocks', 'Contains Empty Block'], empty) AS empty_block_status,
        CAST(cong AS SMALLINT) AS network_congestion_order,
        CAST(regime AS SMALLINT) AS fee_regime_order,
        CAST(pressure AS SMALLINT) AS fee_pressure_order,
        CAST(fill AS SMALLINT) AS block_fill_order
    FROM codes
)
{%- endmacro %}
