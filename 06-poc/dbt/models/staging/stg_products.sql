-- staging: products 정규화 결과를 1:1 노출. 개명 없음. service_type 소문자 통일만.
SELECT
    id,
    product_code,
    name,
    LOWER(service_type) AS service_type,
    price,
    pricing_type,
    source_env
FROM {{ source('staging', 'raw_products') }}
