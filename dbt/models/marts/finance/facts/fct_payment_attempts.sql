SELECT
    payment_id,
    order_id,
    payment_method,
    payment_status,
    amount,
    currency,
    provider_txn_ref,
    attempt_number,
    created_at,
    updated_at,
    source_table,
    loaded_at,
    extraction_run_id
FROM {{ ref('stg_postgres__payments') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY payment_id
    ORDER BY updated_at DESC, loaded_at DESC
) = 1