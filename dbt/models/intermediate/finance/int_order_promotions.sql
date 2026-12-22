SELECT
    o.order_id,
    o.restaurant_id,
    r.city AS restaurant_city,
    o.promo_code,
    o.placed_at,
    o.subtotal_amount,
    o.discount_amount AS recorded_discount_amount,
    o.total_amount,

    c.campaign_promo_id,
    c.campaign_name,
    c.discount_type,
    c.discount_value,
    c.min_order_subtotal,
    o.subtotal_amount >= c.min_order_subtotal AS meets_campaign_minimum_subtotal,
    c.start_date AS campaign_start_date,
    c.end_date AS campaign_end_date,
    c.target_city

FROM {{ ref('stg_postgres__orders') }} AS o

INNER JOIN {{ ref('stg_postgres__restaurants') }} AS r
    ON o.restaurant_id = r.restaurant_id

INNER JOIN {{ ref('stg_sheets__marketing_campaigns_promos') }} AS c
    ON o.promo_code = c.promo_code_normalized
    AND DATE(o.placed_at) BETWEEN DATE(c.start_date) AND DATE(c.end_date)
    AND (
        UPPER(TRIM(c.target_city)) = 'ALL'
        OR UPPER(TRIM(r.city)) = UPPER(TRIM(c.target_city))
    )
WHERE o.promo_code IS NOT NULL
