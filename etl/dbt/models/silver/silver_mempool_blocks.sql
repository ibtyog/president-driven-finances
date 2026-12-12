{{ config(location=var('silver_uri') ~ '/silver_mempool_blocks.parquet') }}

{% set interval_sec = (var('silver_interval_ms') | int) // 1000 %}

WITH valid_blocks AS (
    SELECT
        id AS block_id,
        height,
        to_timestamp(timestamp) AS block_timestamp_utc,
        to_timestamp((timestamp // {{ interval_sec }}) * {{ interval_sec }}) AS slot_start_utc,
        tx_count,
        (tx_count = 1) AS is_empty_block,
        size AS size_bytes,
        weight AS weight_wu,
        CAST(weight AS DOUBLE) / 4000000.0 AS block_utilization_pct,
        difficulty,
        stale,
        CASE
            WHEN extras_json IS NOT NULL AND json_valid(extras_json)
            THEN TRY_CAST(json_extract(extras_json, '$.medianFee') AS DOUBLE)
        END AS median_fee_sat_vb,
        CASE
            WHEN extras_json IS NOT NULL AND json_valid(extras_json)
            THEN TRY_CAST(json_extract(extras_json, '$.avgFeeRate') AS DOUBLE)
        END AS avg_fee_rate_sat_vb,
        CASE
            WHEN extras_json IS NOT NULL AND json_valid(extras_json)
            THEN TRY_CAST(json_extract(extras_json, '$.totalFees') AS BIGINT)
        END AS total_fees_sat,
        CASE
            WHEN extras_json IS NOT NULL AND json_valid(extras_json)
            THEN list_min(TRY_CAST(json_extract(extras_json, '$.feeRange') AS DOUBLE[]))
        END AS fee_range_min_sat_vb,
        CASE
            WHEN extras_json IS NOT NULL AND json_valid(extras_json)
            THEN list_max(TRY_CAST(json_extract(extras_json, '$.feeRange') AS DOUBLE[]))
        END AS fee_range_max_sat_vb,
        ingested_at
    FROM {{ ref('stg_mempool_blocks') }}
    WHERE id IS NOT NULL
      AND TRIM(id) <> ''
      AND height IS NOT NULL
      AND height >= 0
      AND timestamp IS NOT NULL
      AND timestamp > 0
      AND timestamp < 4102444800
      AND to_timestamp(timestamp) >= CAST('{{ var("backfill_start_utc") }}' AS TIMESTAMPTZ)
      AND to_timestamp(timestamp) < CAST('{{ var("upper_cutoff_utc") }}' AS TIMESTAMPTZ)
      AND tx_count IS NOT NULL
      AND tx_count >= 1
      AND weight IS NOT NULL
      AND weight > 0
      AND weight <= 4000000
      AND size IS NOT NULL
      AND size > 0
      AND (extras_json IS NULL OR json_valid(extras_json))
)
SELECT
    block_id,
    height,
    block_timestamp_utc,
    slot_start_utc,
    tx_count,
    is_empty_block,
    size_bytes,
    weight_wu,
    block_utilization_pct,
    difficulty,
    stale,
    median_fee_sat_vb,
    avg_fee_rate_sat_vb,
    total_fees_sat,
    fee_range_min_sat_vb,
    fee_range_max_sat_vb,
    fee_range_max_sat_vb / NULLIF(median_fee_sat_vb, 0.0) AS fee_urgency_spread,
    ingested_at
FROM valid_blocks
ORDER BY height
