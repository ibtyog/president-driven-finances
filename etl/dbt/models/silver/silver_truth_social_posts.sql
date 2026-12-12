{{ config(location=var('silver_uri') ~ '/silver_truth_social_posts.parquet') }}

{% set interval_sec = (var('silver_interval_ms') | int) // 1000 %}

WITH valid_posts AS (
    SELECT
        TRIM(id) AS truth_post_id,
        TRY_CAST(created_at AS TIMESTAMPTZ) AS published_at_utc,
        TRIM(REGEXP_REPLACE(COALESCE(content, ''), '\s+', ' ', 'g')) AS content_clean,
        url,
        COALESCE(len(media), 0) > 0 AS has_media,
        CAST(COALESCE(len(media), 0) AS INTEGER) AS media_count,
        replies_count,
        reblogs_count,
        favourites_count,
        ingested_at
    FROM {{ ref('stg_truth_social_posts') }}
    WHERE id IS NOT NULL
      AND TRIM(id) <> ''
      AND TRY_CAST(TRIM(id) AS HUGEINT) IS NOT NULL
      AND TRY_CAST(created_at AS TIMESTAMPTZ) IS NOT NULL
      AND TRY_CAST(created_at AS TIMESTAMPTZ) >= CAST('{{ var("backfill_start_utc") }}' AS TIMESTAMPTZ)
      AND TRY_CAST(created_at AS TIMESTAMPTZ) < CAST('{{ var("upper_cutoff_utc") }}' AS TIMESTAMPTZ)
      AND NOT (TRIM(COALESCE(content, '')) = '' AND COALESCE(len(media), 0) = 0)
),
enriched AS (
    SELECT
        truth_post_id,
        published_at_utc,
        to_timestamp(
            (CAST(FLOOR(EXTRACT(EPOCH FROM published_at_utc)) AS BIGINT) // {{ interval_sec }})
            * {{ interval_sec }}
        ) AS slot_start_utc,
        content_clean,
        url,
        CASE
            WHEN STARTS_WITH(content_clean, 'RT @') THEN 'ReTruth'
            ELSE 'Original'
        END AS post_type,
        has_media,
        media_count,
        COALESCE(
            NULLIF(
                REGEXP_REPLACE(
                    LOWER(regexp_extract(content_clean, 'https?://([^/\s:?#]+)', 1)),
                    '^www\.',
                    ''
                ),
                ''
            ),
            'none'
        ) AS linked_domain,
        CASE
            WHEN has_media AND content_clean = '' THEN 'Media_Only'
            WHEN has_media AND content_clean <> '' THEN 'Media_And_Text'
            WHEN NOT has_media
                 AND REGEXP_MATCHES(content_clean, '^https?://\S+(\s+https?://\S+)*$')
            THEN 'URL_Only'
            ELSE 'Text_Only'
        END AS content_format,
        replies_count,
        reblogs_count,
        favourites_count,
        ingested_at
    FROM valid_posts
)
SELECT
    truth_post_id,
    published_at_utc,
    slot_start_utc,
    content_clean,
    url,
    post_type,
    has_media,
    media_count,
    linked_domain,
    content_format,
    replies_count,
    reblogs_count,
    favourites_count,
    (
        ROW_NUMBER() OVER (
            PARTITION BY slot_start_utc
            ORDER BY published_at_utc ASC, CAST(truth_post_id AS HUGEINT) ASC
        ) = 1
    ) AS is_first_in_slot,
    ingested_at
FROM enriched
ORDER BY published_at_utc, CAST(truth_post_id AS HUGEINT)
