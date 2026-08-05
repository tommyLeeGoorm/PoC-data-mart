-- Staging view: cleans raw pay_logs data.
-- Normalises currency to lowercase, filters rows missing required fields.
SELECT
    id,
    user_id,
    product_id,
    status,
    amount,
    LOWER(currency)  AS currency,
    purchased_at,
    last_update_date
FROM {{ source('staging', 'raw_pay_logs') }}
WHERE user_id    IS NOT NULL
  AND product_id IS NOT NULL
  AND status     IS NOT NULL
  AND amount     IS NOT NULL
