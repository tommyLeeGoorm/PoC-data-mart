INSERT INTO mart.fact_purchase (id, user_id, course_id, amount, purchased_at, last_update_date)
SELECT id, user_id, course_id, amount, purchased_at, last_update_date
FROM staging.raw_purchases
ON CONFLICT (id) DO UPDATE SET
    user_id = EXCLUDED.user_id,
    course_id = EXCLUDED.course_id,
    amount = EXCLUDED.amount,
    purchased_at = EXCLUDED.purchased_at,
    last_update_date = EXCLUDED.last_update_date
WHERE mart.fact_purchase.last_update_date < EXCLUDED.last_update_date;
