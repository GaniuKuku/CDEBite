WITH payment_attempts AS (
    SELECT
        order_id,
        COUNT(payment_id) AS payment_attempt_count,
        COUNTIF(payment_status = 'succeeded') AS successful_attempt_count,
        COUNTIF(payment_status = 'failed') AS failed_attempt_count,

        SUM(
            CASE
                WHEN payment_status = 'succeeded' THEN amount
                ELSE 0
            END
        ) AS successful_payment_amount,

        SUM(
            CASE
                WHEN payment_status = 'failed' THEN amount
                ELSE 0
            END
        ) AS failed_payment_attempt_amount,

        MIN(created_at) AS first_payment_at,
        MAX(created_at) AS latest_payment_at

    FROM {{ ref('stg_postgres__payments') }}
    GROUP BY order_id
)

SELECT
    o.order_id,
    COALESCE(p.payment_attempt_count, 0) AS payment_attempt_count,
    COALESCE(p.successful_attempt_count, 0) AS successful_attempt_count,
    COALESCE(p.failed_attempt_count, 0) AS failed_attempt_count,
    COALESCE(p.successful_payment_amount, 0) AS successful_payment_amount,
    COALESCE(p.failed_payment_attempt_amount, 0) AS failed_payment_attempt_amount,
    p.first_payment_at,
    p.latest_payment_at

FROM {{ ref('stg_postgres__orders') }} AS o
LEFT JOIN payment_attempts AS p
    ON o.order_id = p.order_id