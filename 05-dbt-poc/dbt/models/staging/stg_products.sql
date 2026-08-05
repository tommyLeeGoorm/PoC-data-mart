-- Staging view: cleans raw products data.
-- Normalises currency to lowercase, filters rows missing required fields.
SELECT
    id,
    product_code,
    name,
    service_type,
    price,
    discounted_price,
    pricing_type,
    LOWER(currency) AS currency
FROM {{ source('staging', 'raw_products') }}
WHERE product_code IS NOT NULL
  AND price        IS NOT NULL
