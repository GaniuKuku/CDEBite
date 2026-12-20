SELECT
    shift_id,
    courier_id,
    city,
    vehicle_type,

    shift_start_ts,
    shift_end_ts,

    TIMESTAMP_DIFF(
        shift_end_ts,
        shift_start_ts,
        MINUTE
    ) / 60.0 AS shift_duration_hours,

    base_hourly_rate,
    peak_bonus_per_order,

    source_file,
    source_tab,
    loaded_at,
    extraction_run_id

FROM {{ ref('stg_sheets__courier_shifts_incentives') }}
