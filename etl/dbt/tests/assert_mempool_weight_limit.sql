SELECT *
FROM {{ ref('silver_mempool_blocks') }}
WHERE weight_wu <= 0
   OR weight_wu > 4000000
   OR size_bytes <= 0
   OR tx_count < 1
