{{ config(materialized='table') }}

SELECT
    id,
    product_code,
    name,
    service_type,
    price,
    discounted_price,
    pricing_type,
    currency
FROM {{ ref('stg_products') }}
