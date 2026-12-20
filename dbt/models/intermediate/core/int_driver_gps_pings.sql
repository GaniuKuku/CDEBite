SELECT
    ping_id,
    courier_id,
    order_id,
    ping_timestamp,
    received_at,
    latitude,
    longitude,
    speed_kmh,
    heading_deg,
    accuracy_m,
    courier_status,
    battery_pct
FROM {{ ref('stg_s3__driver_gps_pings') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ping_id
    ORDER BY received_at DESC
) = 1
