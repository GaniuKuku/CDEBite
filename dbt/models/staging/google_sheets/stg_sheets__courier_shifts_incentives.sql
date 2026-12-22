SELECT
    shift_id,
    courier_id,
    city,
    vehicle_type,

    shift_start_ts AS shift_start_ts_serial,
    {{ sheets_serial_to_timestamp('shift_start_ts') }} AS shift_start_ts,

    shift_end_ts AS shift_end_ts_serial,
    {{ sheets_serial_to_timestamp('shift_end_ts') }} AS shift_end_ts,

    base_hourly_rate,
    peak_bonus_per_order,
    source_file,
    source_tab,
    loaded_at,
    extraction_run_id
FROM {{ source('cdebite_raw', 'courier_shifts_incentives') }}