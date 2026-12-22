SELECT
    order_id,
    total_amount,
    successful_payment_amount,
    successful_attempt_count
FROM {{ ref('fct_order_financials') }}
WHERE successful_attempt_count > 0
  AND (
      total_amount IS NULL
      OR successful_payment_amount IS NULL
      OR ABS(total_amount - successful_payment_amount) > 0.01
  )
