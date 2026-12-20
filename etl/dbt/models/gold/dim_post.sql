{%- set high = (var('gold_high_confidence_from') * 100) | round | int -%}
{%- set low = (var('gold_uncertain_below') * 100) | round | int -%}
WITH predictions AS (
{% if var('has_predictions') %}
    SELECT
        truth_post_id,
        topic_pred,
        topic_confidence,
        sentiment_pred,
        sentiment_confidence,
        min_confidence,
        model_version
    FROM read_parquet('{{ var("predictions_path") }}')
{% else %}
    SELECT
        CAST(NULL AS VARCHAR) AS truth_post_id,
        CAST(NULL AS VARCHAR) AS topic_pred,
        CAST(NULL AS DOUBLE) AS topic_confidence,
        CAST(NULL AS VARCHAR) AS sentiment_pred,
        CAST(NULL AS DOUBLE) AS sentiment_confidence,
        CAST(NULL AS DOUBLE) AS min_confidence,
        CAST(NULL AS VARCHAR) AS model_version
    WHERE false
{% endif %}
),
joined AS (
    SELECT
        p.*,
        pr.truth_post_id IS NOT NULL AS has_prediction,
        (p.content_format IN ('Media_Only', 'URL_Only')) AS is_non_text,
        pr.topic_pred,
        pr.topic_confidence,
        pr.sentiment_pred,
        pr.sentiment_confidence,
        pr.min_confidence,
        pr.model_version
    FROM read_parquet('{{ var("silver_uri") }}/silver_truth_social_posts.parquet') AS p
    -- one prediction per post: joined on truth_post_id only, edits are ignored on purpose
    LEFT JOIN predictions AS pr
        ON p.truth_post_id = pr.truth_post_id
),
labelled AS (
    SELECT
        *,
        CASE
            WHEN is_non_text THEN REPLACE(content_format, '_', ' ')
            WHEN NOT has_prediction THEN 'Pending AI'
            WHEN topic_confidence < {{ var('gold_uncertain_below') }} THEN 'Uncertain'
            ELSE REPLACE(REPLACE(topic_pred, '_And_', ' & '), '_', ' ')
        END AS topic_category,
        CASE
            WHEN is_non_text THEN 'Not Applicable'
            WHEN NOT has_prediction THEN 'Pending AI'
            WHEN sentiment_confidence < {{ var('gold_uncertain_below') }} THEN 'Uncertain'
            ELSE REPLACE(sentiment_pred, '_', ' ')
        END AS sentiment_label,
        CASE
            WHEN is_non_text THEN 5
            WHEN NOT has_prediction THEN 4
            WHEN min_confidence >= {{ var('gold_high_confidence_from') }} THEN 1
            WHEN min_confidence >= {{ var('gold_uncertain_below') }} THEN 2
            ELSE 3
        END AS tier_order
    FROM joined
)
SELECT
    CAST(truth_post_id AS BIGINT) AS post_id,
    truth_post_id,
    published_at_utc,
    post_type,
    REPLACE(REPLACE(content_format, '_And_', ' & '), '_', ' ') AS content_format,
    CASE WHEN has_media THEN 'Has Media' ELSE 'No Media' END AS media_presence,
    linked_domain,
    CASE WHEN is_first_in_slot THEN 'First Post in Slot' ELSE 'Subsequent Post in Slot' END AS slot_rank_role,
    topic_category,
    sentiment_label,
    list_extract(
        ['High ({{ high }}%+)', 'Moderate ({{ low }}–{{ high }}%)', 'Low (<{{ low }}%)', 'Pending AI', 'Not Applicable'],
        tier_order
    ) AS confidence_tier,
    CAST(tier_order AS SMALLINT) AS confidence_tier_order,
    topic_category || ' | ' || sentiment_label AS topic_sentiment_key,
    topic_confidence,
    sentiment_confidence,
    min_confidence,
    model_version AS ai_model_version,
    LEFT(content_clean, 280) AS content_preview,
    url
FROM labelled

UNION ALL

SELECT
    CAST(-1 AS BIGINT),
    CAST(NULL AS VARCHAR),
    CAST(NULL AS TIMESTAMPTZ),
    'No Post',
    'No Post',
    'No Post',
    'No Post',
    'No Post',
    'No Post',
    'Not Applicable',
    'Not Applicable',
    CAST(5 AS SMALLINT),
    'No Post | Not Applicable',
    CAST(NULL AS DOUBLE),
    CAST(NULL AS DOUBLE),
    CAST(NULL AS DOUBLE),
    CAST(NULL AS VARCHAR),
    CAST(NULL AS VARCHAR),
    CAST(NULL AS VARCHAR)
ORDER BY post_id
