{{ config(location=var('silver_uri') ~ '/silver_mempool_buckets.parquet') }}

WITH bucketed AS (
    SELECT
        slot_start_utc,
        CAST(COUNT(*) AS BIGINT) AS block_count,
        CAST(SUM(CASE WHEN is_empty_block THEN 1 ELSE 0 END) AS BIGINT) AS empty_block_count,
        CAST(SUM(tx_count) AS BIGINT) AS tx_count_sum,
        CAST(AVG(CAST(weight_wu AS DOUBLE)) AS DOUBLE) AS avg_weight_wu,
        CAST(MAX(weight_wu) AS BIGINT) AS max_weight_wu,
        CAST(AVG(block_utilization_pct) AS DOUBLE) AS avg_block_utilization_pct,
        CAST(MEDIAN(median_fee_sat_vb) AS DOUBLE) AS median_fee_sat_vb,
        CAST(AVG(fee_urgency_spread) AS DOUBLE) AS avg_fee_urgency_spread
    FROM {{ ref('silver_mempool_blocks') }}
    GROUP BY slot_start_utc
),
labeled AS (
    SELECT
        slot_start_utc,
        block_count,
        empty_block_count,
        tx_count_sum,
        avg_weight_wu,
        max_weight_wu,
        avg_block_utilization_pct,
        median_fee_sat_vb,
        avg_fee_urgency_spread,
        CASE
            WHEN median_fee_sat_vb IS NULL THEN 'Unknown'
            WHEN median_fee_sat_vb < {{ var('mempool_fee_p25') }} THEN 'Cheap'
            WHEN median_fee_sat_vb <= {{ var('mempool_fee_p75') }} THEN 'Normal'
            WHEN median_fee_sat_vb <= {{ var('mempool_fee_p95') }} THEN 'Elevated'
            ELSE 'Spike'
        END AS fee_regime,
        CASE
            WHEN avg_weight_wu IS NULL THEN 'Unknown'
            WHEN avg_weight_wu < {{ var('mempool_weight_p25') }} THEN 'Under_P25'
            WHEN avg_weight_wu <= {{ var('mempool_weight_p75') }} THEN 'Normal_IQR'
            ELSE 'Near_Full_Cap'
        END AS block_utilization_band,
        CASE
            WHEN median_fee_sat_vb IS NULL OR avg_block_utilization_pct IS NULL THEN 'Unknown'
            WHEN median_fee_sat_vb > {{ var('mempool_fee_p95') }}
                 AND avg_block_utilization_pct >= 0.95
            THEN 'Critical'
            WHEN median_fee_sat_vb > {{ var('mempool_fee_p75') }}
                 AND avg_block_utilization_pct >= 0.90
            THEN 'High'
            WHEN median_fee_sat_vb >= {{ var('mempool_fee_p25') }}
                 OR avg_block_utilization_pct >= 0.90
            THEN 'Moderate'
            ELSE 'Low'
        END AS congestion_level,
        CASE
            WHEN median_fee_sat_vb IS NULL THEN 'Unknown'
            -- mempool.space rounds sub-1 sat/vB medians to 0, so this NULL means no fee pressure
            WHEN avg_fee_urgency_spread IS NULL AND median_fee_sat_vb = 0 THEN 'Flat_Queue'
            WHEN avg_fee_urgency_spread IS NULL THEN 'Unknown'
            WHEN avg_fee_urgency_spread < {{ var('mempool_spread_p25') }} THEN 'Flat_Queue'
            WHEN avg_fee_urgency_spread <= {{ var('mempool_spread_p95') }} THEN 'Priority_Premium'
            ELSE 'Panic_Outbidding'
        END AS fee_urgency_spread_band
    FROM bucketed
)
SELECT
    slot_start_utc,
    block_count,
    empty_block_count,
    tx_count_sum,
    avg_weight_wu,
    max_weight_wu,
    avg_block_utilization_pct,
    median_fee_sat_vb,
    avg_fee_urgency_spread,
    fee_regime,
    block_utilization_band,
    congestion_level,
    fee_urgency_spread_band,
    (
        congestion_level IN ('High', 'Critical')
        AND fee_regime IN ('Elevated', 'Spike')
    ) AS is_settlement_bottleneck
FROM labeled
ORDER BY slot_start_utc
