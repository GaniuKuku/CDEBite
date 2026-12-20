SELECT
    contract_id,
    restaurant_id,
    restaurant_name,
    commission_pct,
    onboarding_fee,

    effective_from_serial,
    effective_from,

    effective_to_serial,
    effective_to,

    DATE(effective_to) = DATE '2099-12-31' AS is_current_contract

FROM {{ ref('stg_sheets__restaurant_contracts') }}
