{{ config(location=var('quarantine_uri') ~ '/quarantine_truth_social_posts.parquet') }}

WITH parsed AS (
    SELECT
        s.*,
        TRY_CAST(s.created_at AS TIMESTAMPTZ) AS parsed_ts_utc
    FROM {{ ref('stg_truth_social_posts') }} AS s
),
flagged AS (
    SELECT
        id,
        created_at,
        content,
        url,
        media,
        replies_count,
        reblogs_count,
        favourites_count,
        ingested_at,
        source_etag,
        CASE
            WHEN id IS NULL OR TRIM(id) = '' OR TRY_CAST(TRIM(id) AS HUGEINT) IS NULL
            THEN 'invalid_post_id'
            WHEN parsed_ts_utc IS NULL THEN 'unparseable_created_at'
            WHEN TRIM(COALESCE(content, '')) = '' AND COALESCE(len(media), 0) = 0
            THEN 'empty_post'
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
