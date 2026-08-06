-- staging: users 1:1 노출. **여기서 dedup 하지 않는다** — user_id(id) 는 중복 가능.
-- 중복 제거는 intermediate(int_users_deduplicated)에서 '단 한 곳'만 정의(매출 fan-out 방지).
SELECT
    mongo_id,
    user_id,
    name,
    email,
    signup_date,
    last_login_date,
    state,
    level,
    source_env
FROM {{ source('staging', 'raw_users') }}
