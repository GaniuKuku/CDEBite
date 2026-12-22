SELECT
    TRIM(ping_id) AS ping_id,
    TRIM(courier_id) AS courier_id,
    NULLIF(TRIM(order_id), '') AS order_id,
    ping_timestamp,
    received_at,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    LOWER(TRIM(courier_status)) AS courier_status,
    battery_pct
FROM {{ source('cdebite_raw', 'driver_gps_pings') }}
