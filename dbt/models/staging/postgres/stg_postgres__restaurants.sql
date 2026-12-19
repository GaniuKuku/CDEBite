SELECT
    TRIM(restaurant_id) AS restaurant_id,
    TRIM(restaurant_name) AS restaurant_name,
    INITCAP(TRIM(cuisine_type)) AS cuisine_type,
    INITCAP(TRIM(city)) AS city,
    TRIM(street_address) AS street_address,
    CAST(latitude AS NUMERIC) AS latitude,
    CAST(longitude AS NUMERIC) AS longitude,
    CAST(avg_prep_time_mins AS INT64) AS avg_prep_time_mins,
    CAST(is_active AS BOOL) AS is_active,
    created_at,
    updated_at,
    source_table,
    loaded_at,
    extraction_run_id
FROM {{ source('cdebite_raw', 'restaurants') }}
