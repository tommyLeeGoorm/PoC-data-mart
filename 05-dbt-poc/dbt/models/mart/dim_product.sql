-- fact_purchase.sql과 대조되는 "단순한 쪽": materialized='table'이면 실행할 때마다
-- 통째로 다시 만든다(기존 테이블 DROP 후 이 SELECT 결과로 재생성, 이른바 "full-refresh").
-- 상품 개수가 적어서 매번 전체를 다시 계산해도 부담 없을 때 쓰는 방식 — is_incremental() 같은
-- 분기가 필요 없어서 코드가 훨씬 간단하다. 대신 상품이 수백만 개면 매번 전체 재계산은 느려진다.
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
