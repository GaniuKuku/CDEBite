SELECT
    TRIM(user_id) AS user_id,
    TRIM(full_name) AS full_name,
    LOWER(TRIM(email)) AS email,
    TRIM(phone_number) AS phone_number,
    INITCAP(TRIM(city)) AS city,
    signup_at,
    LOWER(TRIM(account_status)) AS account_status,
    updated_at,
    source_table,
    loaded_at,
    extraction_run_id
FROM {{ source('cdebite_raw', 'users') }}
