-- marts.core: 원자 단위 구매 사실 테이블(table). intermediate 결과를 그대로 소비.
-- 미매칭 결제(lecture_title IS NULL, 스펙 3-2 ide 결제)도 보존한다 — 사실(fact)은 실제 일어난
-- 결제 이벤트 전부를 담아야 하며, 강의 메타 매칭 실패로 결제 사실을 지우면 안 된다.
select
    purchase_id,
    buyer_user_id,
    lecture_id,
    seller_user_id,
    status,
    status_code,
    total_pay_amount,
    unit,
    service_type,
    created_at,
    source_env,
    lecture_title,
    lecture_type
from {{ ref('int_purchase_lecture_joined') }}
