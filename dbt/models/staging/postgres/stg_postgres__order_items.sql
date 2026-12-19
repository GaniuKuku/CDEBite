SELECT
    TRIM(order_item_id) AS order_item_id,
    TRIM(order_id) AS order_id,
    TRIM(item_name) AS item_name,
    INITCAP(TRIM(item_category)) AS item_category,
    quantity,
    unit_price,
    line_total,
    created_at,
    source_table,
    loaded_at,
    extraction_run_id
FROM {{ source('cdebite_raw', 'order_items') }}
