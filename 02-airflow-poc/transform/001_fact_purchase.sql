INSERT INTO mart.fact_purchase (id, user_id, product_id, status, amount, currency, purchased_at, last_update_date)
SELECT id, user_id, product_id, status, amount, currency, purchased_at, last_update_date
FROM staging.raw_pay_logs
ON CONFLICT (id) DO UPDATE SET
    user_id = EXCLUDED.user_id,
    product_id = EXCLUDED.product_id,
    status = EXCLUDED.status,
    amount = EXCLUDED.amount,
    currency = EXCLUDED.currency,
    purchased_at = EXCLUDED.purchased_at,
    last_update_date = EXCLUDED.last_update_date
WHERE mart.fact_purchase.last_update_date < EXCLUDED.last_update_date;
