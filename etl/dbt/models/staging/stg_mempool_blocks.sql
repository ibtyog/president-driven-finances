{% if var('has_mempool') %}
SELECT
    CAST(id AS VARCHAR) AS id,
    CAST(height AS BIGINT) AS height,
    CAST(version AS BIGINT) AS version,
    CAST(timestamp AS BIGINT) AS timestamp,
    CAST(bits AS BIGINT) AS bits,
    CAST(nonce AS BIGINT) AS nonce,
    CAST(difficulty AS DOUBLE) AS difficulty,
    CAST(merkle_root AS VARCHAR) AS merkle_root,
    CAST(tx_count AS BIGINT) AS tx_count,
    CAST(size AS BIGINT) AS size,
    CAST(weight AS BIGINT) AS weight,
    CAST(previousblockhash AS VARCHAR) AS previousblockhash,
    CAST(mediantime AS BIGINT) AS mediantime,
    CAST(stale AS BOOLEAN) AS stale,
    CAST(extras_json AS VARCHAR) AS extras_json,
    CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at
FROM read_parquet(
    '{{ var("bronze_uri") }}/mempool_space/date=*/blocks_*.parquet',
    hive_partitioning = true
)
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY height
    ORDER BY ingested_at DESC
) = 1
{% else %}
SELECT
    CAST(NULL AS VARCHAR) AS id,
    CAST(NULL AS BIGINT) AS height,
    CAST(NULL AS BIGINT) AS version,
    CAST(NULL AS BIGINT) AS timestamp,
    CAST(NULL AS BIGINT) AS bits,
    CAST(NULL AS BIGINT) AS nonce,
    CAST(NULL AS DOUBLE) AS difficulty,
    CAST(NULL AS VARCHAR) AS merkle_root,
    CAST(NULL AS BIGINT) AS tx_count,
    CAST(NULL AS BIGINT) AS size,
    CAST(NULL AS BIGINT) AS weight,
    CAST(NULL AS VARCHAR) AS previousblockhash,
    CAST(NULL AS BIGINT) AS mediantime,
    CAST(NULL AS BOOLEAN) AS stale,
    CAST(NULL AS VARCHAR) AS extras_json,
    CAST(NULL AS TIMESTAMPTZ) AS ingested_at
WHERE FALSE
{% endif %}
