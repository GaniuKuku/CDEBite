SELECT
    o.order_id,
    o.restaurant_id,
    o.placed_at,
    c.contract_id,
    c.commission_pct,
    c.effective_from,
    c.effective_to
FROM {{ ref('stg_postgres__orders') }} AS o
INNER JOIN {{ ref('stg_sheets__restaurant_contracts') }} AS c
    ON o.restaurant_id = c.restaurant_id
    AND DATE(o.placed_at) BETWEEN DATE(c.effective_from)
                              AND DATE(c.effective_to)