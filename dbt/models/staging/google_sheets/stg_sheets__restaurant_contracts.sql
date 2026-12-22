SELECT
    contract_id,
    restaurant_id,
    restaurant_name,
    commission_pct,
    onboarding_fee,

    effective_from AS effective_from_serial,
    {{ sheets_serial_to_timestamp('effective_from') }} AS effective_from,

    effective_to AS effective_to_serial,
    {{ sheets_serial_to_timestamp('effective_to') }} AS effective_to,

    source_file,
    source_tab,
    loaded_at,
    extraction_run_id
FROM {{ source('cdebite_raw', 'restuarant_commission_contracts') }}