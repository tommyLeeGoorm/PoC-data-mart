-- marts.core: 유저 차원(table). dedup 완료된 intermediate 소비 → user_id 유일 보장.
select
    user_id,
    name,
    email,
    signup_date,
    last_login_date,
    state,
    level,
    source_env
from {{ ref('int_users_deduplicated') }}
