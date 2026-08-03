-- products는 신뢰 가능한 watermark가 없어 항상 최신 staging 값으로 덮어쓴다 (freshness guard 없음).
INSERT INTO mart.dim_product (id, product_code, name, service_type, price, discounted_price, pricing_type, currency)
SELECT id, product_code, name, service_type, price, discounted_price, pricing_type, currency
FROM staging.raw_products
ON CONFLICT (id) DO UPDATE SET
    product_code = EXCLUDED.product_code,
    name = EXCLUDED.name,
    service_type = EXCLUDED.service_type,
    price = EXCLUDED.price,
    discounted_price = EXCLUDED.discounted_price,
    pricing_type = EXCLUDED.pricing_type,
    currency = EXCLUDED.currency;
