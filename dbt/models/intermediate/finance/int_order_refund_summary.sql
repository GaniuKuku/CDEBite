WITH refund_tickets AS (
    SELECT
        order_id_normalized,
        COUNT(ticket_id) AS refund_ticket_count,
        SUM(refund_amount) AS total_recorded_refund_amount,
        SUM(
            CASE
                WHEN status = 'approved' THEN refund_amount
                ELSE 0
            END
        ) AS approved_refund_amount,
        SUM(
            CASE
                WHEN status = 'pending' THEN refund_amount
                ELSE 0
            END
        ) AS pending_refund_amount,
        COUNTIF(status = 'approved') AS approved_refund_count,
        COUNTIF(status = 'pending') AS pending_refund_count,
        COUNTIF(status = 'rejected') AS rejected_refund_count,
        MIN(created_at) AS first_refund_created_at,
        MAX(created_at) AS latest_refund_created_at
    FROM {{ ref('stg_sheets__support_refunds_disputes') }}
    GROUP BY order_id_normalized
)

SELECT
    o.order_id,
    COALESCE(r.refund_ticket_count, 0) AS refund_ticket_count,
    COALESCE(r.total_recorded_refund_amount, 0) AS total_recorded_refund_amount,
    COALESCE(r.approved_refund_amount, 0) AS approved_refund_amount,
    COALESCE(r.pending_refund_amount, 0) AS pending_refund_amount,
    COALESCE(r.approved_refund_count, 0) AS approved_refund_count,
    COALESCE(r.pending_refund_count, 0) AS pending_refund_count,
    COALESCE(r.rejected_refund_count, 0) AS rejected_refund_count,
    r.first_refund_created_at,
    r.latest_refund_created_at
FROM {{ ref('stg_postgres__orders') }} AS o
LEFT JOIN refund_tickets AS r
    ON o.order_id = r.order_id_normalized
