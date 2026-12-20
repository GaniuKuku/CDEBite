SELECT
    courier_id,
    full_name,
    phone_number,
    city,
    vehicle_type,
    created_at
FROM {{ ref('stg_postgres__couriers') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY courier_id
    ORDER BY created_at DESC
) = 1
