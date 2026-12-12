SELECT *
FROM {{ ref('silver_truth_social_posts') }}
WHERE TRIM(COALESCE(content_clean, '')) = ''
  AND NOT has_media
