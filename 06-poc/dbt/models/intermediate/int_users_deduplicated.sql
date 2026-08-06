-- intermediate: users 중복 제거를 **여기 단 한 곳**에서만 정의(스펙 3-3-1).
-- user_id(업무키)는 중복 가능 → 가장 최근 로그인 행 1개만 남긴다.
-- 이 지점이 dedup 유일점이라, 하위 mart 어디서 조인하든 fan-out(매출 뻥튀기)이 구조적으로 불가능.
-- (참고: extract 단계에서 Mongo id → user_id 로 이미 개명됨. mongo_id 대리키는 여기서 버린다.)
with ranked as (
    select *,
        row_number() over (
            partition by user_id
            order by last_login_date desc nulls last
        ) as rn
    from {{ ref('stg_users') }}
)
select
    user_id,
    name,
    email,
    signup_date,
    last_login_date,
    state,
    level,
    source_env
from ranked
where rn = 1
