SELECT
    campaign_promo_id,
    campaign_name,
    promo_code,
    UPPER(TRIM(promo_code)) AS promo_code_normalized,
    discount_type,
    discount_value,
    min_order_subtotal,

    start_date AS start_date_serial,
    {{ sheets_serial_to_timestamp('start_date') }} AS start_date,

    end_date AS end_date_serial,
    {{ sheets_serial_to_timestamp('end_date') }} AS end_date,

    target_city,
    source_file,
    source_tab,
    loaded_at,
    extraction_run_id
FROM {{ source('cdebite_raw', 'marketing_campaigns_promos') }}