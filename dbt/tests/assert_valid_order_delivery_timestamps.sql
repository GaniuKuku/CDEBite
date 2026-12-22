SELECT
    order_id,
    order_status,
    placed_at,
    preparing_at,
    picked_up_at,
    delivered_at
FROM {{ ref('fct_orders') }}
WHERE LOWER(TRIM(order_status)) = 'delivered'
  AND (
      placed_at IS NULL
      OR preparing_at IS NULL
      OR picked_up_at IS NULL
      OR delivered_at IS NULL
      OR preparing_at < placed_at
      OR picked_up_at < preparing_at
      OR delivered_at < picked_up_at
  )
