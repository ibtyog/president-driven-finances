SELECT DISTINCT
    bitcoin_network_id,
    network_congestion,
    fee_regime,
    fee_pressure_level,
    block_fill_level,
    settlement_status,
    empty_block_status,
    network_congestion_order,
    fee_regime_order,
    fee_pressure_order,
    block_fill_order
FROM {{ bitcoin_network_slots() }}

UNION ALL

SELECT
    CAST(-1 AS SMALLINT),
    'No Block',
    'No Block',
    'No Block',
    'No Block',
    'No Block',
    'No Block',
    CAST(5 AS SMALLINT),
    CAST(5 AS SMALLINT),
    CAST(4 AS SMALLINT),
    CAST(4 AS SMALLINT)
ORDER BY bitcoin_network_id
