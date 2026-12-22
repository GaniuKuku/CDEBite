WITH orders AS (
    SELECT
        order_id,
        user_id,
        restaurant_id,
        courier_id,
        promo_code,
        order_status,
        subtotal_amount,
        delivery_fee,
        discount_amount,
        total_amount,
        placed_at,
        updated_at
    FROM {{ ref('stg_postgres__orders') }}
),

payment_summary AS (
    SELECT
        order_id,
        payment_attempt_count,
        successful_attempt_count,
        failed_attempt_count,
        successful_payment_amount,
        failed_payment_attempt_amount,
        first_payment_at,
        latest_payment_at
    FROM {{ ref('int_order_payment_summary') }}
),

commission AS (
    SELECT
        order_id,
        contract_id,
        commission_pct,
        effective_from,
        effective_to
    FROM {{ ref('int_order_restaurant_commission') }}
),

refund_summary AS (
    SELECT
        order_id,
        refund_ticket_count,
        total_recorded_refund_amount,
        approved_refund_amount,
        pending_refund_amount,
        approved_refund_count,
        pending_refund_count,
        rejected_refund_count,
        first_refund_created_at,
        latest_refund_created_at
    FROM {{ ref('int_order_refund_summary') }}
),

promotion AS (
    SELECT
        order_id,
        campaign_promo_id,
        campaign_name,
        discount_type,
        discount_value,
        min_order_subtotal,
        meets_campaign_minimum_subtotal,
        campaign_start_date,
        campaign_end_date,
        target_city
    FROM {{ ref('int_order_promotions') }}
)

SELECT
    o.order_id,
    o.user_id,
    o.restaurant_id,
    o.courier_id,
    o.promo_code,
    o.order_status,
    o.placed_at,
    o.updated_at,

    -- Order financial values
    o.subtotal_amount,
    o.delivery_fee,
    o.discount_amount AS recorded_discount_amount,
    o.total_amount,

    -- Payment reconciliation
    COALESCE(p.payment_attempt_count, 0) AS payment_attempt_count,
    COALESCE(p.successful_attempt_count, 0) AS successful_attempt_count,
    COALESCE(p.failed_attempt_count, 0) AS failed_attempt_count,
    COALESCE(p.successful_payment_amount, 0) AS successful_payment_amount,
    COALESCE(p.failed_payment_attempt_amount, 0) AS failed_payment_attempt_amount,
    p.first_payment_at,
    p.latest_payment_at,

    COALESCE(p.successful_payment_amount, 0)
        - COALESCE(o.total_amount, 0) AS payment_amount_variance,

    CASE
        WHEN COALESCE(p.successful_attempt_count, 0) = 0
            THEN 'no_successful_payment'
        WHEN ABS(
            COALESCE(p.successful_payment_amount, 0)
            - COALESCE(o.total_amount, 0)
        ) < 0.01
            THEN 'reconciled'
        ELSE 'amount_mismatch'
    END AS payment_reconciliation_status,

    -- Historical restaurant commission contract
    c.contract_id,
    c.commission_pct,
    c.effective_from AS commission_effective_from,
    c.effective_to AS commission_effective_to,

    -- Refund information
    COALESCE(r.refund_ticket_count, 0) AS refund_ticket_count,
    COALESCE(r.total_recorded_refund_amount, 0) AS total_recorded_refund_amount,
    COALESCE(r.approved_refund_amount, 0) AS approved_refund_amount,
    COALESCE(r.pending_refund_amount, 0) AS pending_refund_amount,
    COALESCE(r.approved_refund_count, 0) AS approved_refund_count,
    COALESCE(r.pending_refund_count, 0) AS pending_refund_count,
    COALESCE(r.rejected_refund_count, 0) AS rejected_refund_count,
    r.first_refund_created_at,
    r.latest_refund_created_at,

    -- Marketing campaign information
    m.campaign_promo_id,
    m.campaign_name,
    m.discount_type AS campaign_discount_type,
    m.discount_value AS campaign_discount_value,
    m.min_order_subtotal AS campaign_min_order_subtotal,
    m.meets_campaign_minimum_subtotal,
    m.campaign_start_date,
    m.campaign_end_date,
    m.target_city AS campaign_target_city,

    CASE
        WHEN o.promo_code IS NULL THEN 'no_promo_code'
        WHEN m.campaign_promo_id IS NULL THEN 'unmatched_campaign'
        WHEN m.meets_campaign_minimum_subtotal THEN 'matched_and_meets_minimum'
        ELSE 'matched_below_minimum'
    END AS promotion_reconciliation_status

FROM orders AS o

LEFT JOIN payment_summary AS p
    ON o.order_id = p.order_id

LEFT JOIN commission AS c
    ON o.order_id = c.order_id

LEFT JOIN refund_summary AS r
    ON o.order_id = r.order_id

LEFT JOIN promotion AS m
    ON o.order_id = m.order_id