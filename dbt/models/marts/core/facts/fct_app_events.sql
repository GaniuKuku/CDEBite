SELECT
    event_id,
    session_id,
    user_id,
    order_id,
    restaurant_id,

    event_name,
    event_timestamp,
    ingested_at,

    promo_code,
    device_platform,
    app_version,
    city,
    event_properties

FROM {{ ref('stg_s3__app_events') }}
