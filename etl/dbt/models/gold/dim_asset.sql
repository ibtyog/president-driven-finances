SELECT
    CAST(asset_id AS SMALLINT) AS asset_id,
    asset_symbol AS symbol,
    trading_pair,
    asset_name,
    REPLACE(asset_category, '_', ' ') AS asset_category,
    CASE market_cap_tier
        WHEN 'Mega_Cap' THEN 'Mega Cap (>$200B)'
        WHEN 'Large_Cap' THEN 'Large Cap ($10B–$200B)'
        ELSE 'Small/Mid Cap (<$10B)'
    END AS market_cap_tier,
    launch_year,
    volatility_profile
FROM {{ ref('asset_metadata') }}
ORDER BY asset_id
