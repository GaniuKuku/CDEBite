SELECT
    user_id,
    full_name,
    email,
    phone_number,
    city,
    signup_at,
    account_status,
    updated_at
FROM {{ ref('stg_postgres__users') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY user_id
    ORDER BY updated_at DESC
) = 1
