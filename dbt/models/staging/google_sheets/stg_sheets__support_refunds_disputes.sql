SELECT
    ticket_id,
    order_id,
    LOWER(
        TRIM(
            REGEXP_REPLACE(order_id, r'^#', '')
        )
    ) AS order_id_normalized,
    reason,
    refund_amount,
    status,
    created_at AS created_at_serial,
    TIMESTAMP_ADD(
        TIMESTAMP '1899-12-30 00:00:00+00',
        INTERVAL CAST(
            ROUND(created_at * 86400 * 1000000) AS INT64
        ) MICROSECOND
    ) AS created_at,
    source_file,
    source_tab,
    loaded_at,
    extraction_run_id
FROM {{ source('cdebite_raw', 'support_refunds_disputes') }}