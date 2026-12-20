SELECT
    o.order_id,
    o.user_id,
    o.restaurant_id,
    o.courier_id,
    o.promo_code,
    o.order_status,

    o.subtotal_amount,
    o.delivery_fee,
    o.discount_amount,
    o.total_amount,

    o.delivery_latitude,
    o.delivery_longitude,

    o.placed_at,
    o.preparing_at,
    o.picked_up_at,
    o.delivered_at,
    o.cancelled_at,
    o.updated_at,

    r.avg_prep_time_mins AS restaurant_avg_prep_time_mins,

    TIMESTAMP_DIFF(
        o.preparing_at,
        o.placed_at,
        MINUTE
    ) AS acceptance_delay_mins,

    TIMESTAMP_DIFF(
        o.picked_up_at,
        o.preparing_at,
        MINUTE
    ) AS prep_duration_mins,

    TIMESTAMP_DIFF(
        o.delivered_at,
        o.picked_up_at,
        MINUTE
    ) AS transit_duration_mins,

    TIMESTAMP_DIFF(
        o.delivered_at,
        o.placed_at,
        MINUTE
    ) AS total_delivery_mins,

    TIMESTAMP_DIFF(
        o.picked_up_at,
        o.preparing_at,
        MINUTE
    ) - r.avg_prep_time_mins AS prep_time_variance_vs_current_avg_mins

FROM {{ ref('stg_postgres__orders') }} AS o
LEFT JOIN {{ ref('dim_restaurants') }} AS r
    ON o.restaurant_id = r.restaurant_id
