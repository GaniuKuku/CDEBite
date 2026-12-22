SELECT
    campaign_promo_id,
    campaign_name,
    promo_code,
    promo_code_normalized,
    discount_type,
    discount_value,
    min_order_subtotal,

    start_date_serial,
    start_date,

    end_date_serial,
    end_date,

    target_city,
    source_file,
    source_tab,
    loaded_at,
    extraction_run_id

FROM {{ ref('stg_sheets__marketing_campaigns_promos') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY campaign_promo_id
    ORDER BY loaded_at DESC
) = 1
