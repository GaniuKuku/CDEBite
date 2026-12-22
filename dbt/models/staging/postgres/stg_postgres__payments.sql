SELECT
    TRIM(payment_id) AS payment_id,
    TRIM(order_id) AS order_id,
    LOWER(TRIM(payment_method)) AS payment_method,
    LOWER(TRIM(payment_status)) AS payment_status,
    amount,
    UPPER(TRIM(currency)) AS currency,
    TRIM(provider_txn_ref) AS provider_txn_ref,
    attempt_number,
    created_at,
    updated_at,
    source_table,
    loaded_at,
    extraction_run_id
FROM {{ source('cdebite_raw', 'payments') }}