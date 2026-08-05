-- Staging view: cleans raw products data.
-- Normalises currency to lowercase, filters rows missing required fields.
-- (stg_pay_logs.sql과 똑같은 패턴: 파일명이 곧 모델명, source()로 원본 참조)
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
