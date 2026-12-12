{{ config(location=var('quarantine_uri') ~ '/quarantine_mempool_blocks.parquet') }}

WITH parsed AS (
    SELECT
        s.*,
        CASE
            WHEN s.timestamp IS NOT NULL AND s.timestamp > 0 AND s.timestamp < 4102444800
            THEN to_timestamp(s.timestamp)
        END AS parsed_ts_utc
    FROM {{ ref('stg_mempool_blocks') }} AS s
),
flagged AS (
    SELECT
        id,
        height,
        version,
        timestamp,
        bits,
        nonce,
        difficulty,
        merkle_root,
        tx_count,
        size,
        weight,
        previousblockhash,
        mediantime,
        stale,
        extras_json,
        ingested_at,
        CASE
            WHEN id IS NULL OR TRIM(id) = '' THEN 'blank_block_id'
            WHEN height IS NULL OR height < 0 THEN 'invalid_height'
            WHEN parsed_ts_utc IS NULL THEN 'invalid_timestamp'
            WHEN tx_count IS NULL OR tx_count < 1 THEN 'invalid_tx_count'
            WHEN weight IS NULL OR weight <= 0 OR weight > 4000000 THEN 'invalid_weight'
            WHEN size IS NULL OR size <= 0 THEN 'invalid_size'
            WHEN extras_json IS NOT NULL AND NOT json_valid(extras_json) THEN 'malformed_extras_json'
            ELSE NULL
        END AS quarantine_reason
    FROM parsed
    WHERE parsed_ts_utc IS NULL
       OR (
           parsed_ts_utc >= CAST('{{ var("backfill_start_utc") }}' AS TIMESTAMPTZ)
           AND parsed_ts_utc < CAST('{{ var("upper_cutoff_utc") }}' AS TIMESTAMPTZ)
       )
)
SELECT *
FROM flagged
WHERE quarantine_reason IS NOT NULL
