{% if var('has_truth_social') %}
SELECT
    CAST(id AS VARCHAR) AS id,
    CAST(created_at AS VARCHAR) AS created_at,
    CAST(content AS VARCHAR) AS content,
    CAST(url AS VARCHAR) AS url,
    CAST(media AS VARCHAR[]) AS media,
    CAST(replies_count AS BIGINT) AS replies_count,
    CAST(reblogs_count AS BIGINT) AS reblogs_count,
    CAST(favourites_count AS BIGINT) AS favourites_count,
    CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at,
    CAST(source_etag AS VARCHAR) AS source_etag
FROM read_parquet(
    '{{ var("bronze_uri") }}/truth_social/date=*/posts_*.parquet',
    hive_partitioning = true
)
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id
    ORDER BY ingested_at DESC
) = 1
{% else %}
SELECT
    CAST(NULL AS VARCHAR) AS id,
    CAST(NULL AS VARCHAR) AS created_at,
    CAST(NULL AS VARCHAR) AS content,
    CAST(NULL AS VARCHAR) AS url,
    CAST(NULL AS VARCHAR[]) AS media,
    CAST(NULL AS BIGINT) AS replies_count,
    CAST(NULL AS BIGINT) AS reblogs_count,
    CAST(NULL AS BIGINT) AS favourites_count,
    CAST(NULL AS TIMESTAMPTZ) AS ingested_at,
    CAST(NULL AS VARCHAR) AS source_etag
WHERE FALSE
{% endif %}
