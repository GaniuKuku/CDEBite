SELECT
    oi.order_item_id,
    oi.order_id,
    o.user_id,
    o.restaurant_id,

    oi.item_name,
    oi.item_category,
    oi.quantity,
    oi.unit_price,
    oi.line_total,

    oi.created_at AS item_created_at,
    o.placed_at AS order_placed_at,
    o.order_status

FROM {{ ref('stg_postgres__order_items') }} AS oi
LEFT JOIN {{ ref('stg_postgres__orders') }} AS o
    ON oi.order_id = o.order_id
