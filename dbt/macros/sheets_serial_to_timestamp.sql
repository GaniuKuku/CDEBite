{% macro sheets_serial_to_timestamp(column_name) %}
    TIMESTAMP_ADD(
        TIMESTAMP '1899-12-30 00:00:00+00',
        INTERVAL CAST(
            ROUND({{ column_name }} * 86400 * 1000000) AS INT64
        ) MICROSECOND
    )
{% endmacro %}