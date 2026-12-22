SELECT
    TRIM(courier_id) AS courier_id,
    TRIM(full_name) AS full_name,
    TRIM(phone_number) AS phone_number,
    INITCAP(TRIM(city)) AS city,
    LOWER(TRIM(vehicle_type)) AS vehicle_type,
    created_at,
    source_table,
    loaded_at,
    extraction_run_id
FROM {{ source('cdebite_raw', 'couriers') }}
