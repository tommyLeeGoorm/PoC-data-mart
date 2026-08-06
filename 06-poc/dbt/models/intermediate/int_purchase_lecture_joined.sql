-- intermediate: 까다로운 결제↔강의 조인을 **여기 단 한 곳**에서만 정의(스펙 1-2, 3-3-1).
-- 조인키 함정: pay_logs.product_id = lectures.**index** (lectures.id 아님! id 는 강사 userId).
-- LEFT JOIN 이라 미매칭 결제(스펙 3-2의 ide 결제 등)도 조용히 사라지지 않고 남는다
--   → lecture_title IS NULL 로 미매칭을 관측 가능(하위에서 필요시 필터).
-- 헷갈리는 개명은 문맥이 있는 여기서 딱 한 번(index→lecture_id, id→seller, subject→lecture_title).
select
    p.id            as purchase_id,       -- 원자 단위 구매 식별자(pay_logs._id)
    p.user_id       as buyer_user_id,     -- pay_logs.userId (구매자)
    p.product_id    as lecture_id,        -- pay_logs.productId = lectures.index
    p.product_owner as seller_user_id,    -- 판매자 userId (null 가능)
    p.status,
    p.status_code,
    p.total_pay_amount,
    p.unit,
    p.service_type,
    p.created_at,
    p.source_env,
    l.subject       as lecture_title,     -- lectures.subject
    l.type          as lecture_type
from {{ ref('stg_pay_logs') }} p
left join {{ ref('stg_lectures') }} l
    on p.product_id = l.index             -- ← 함정: l.id 가 아니라 l.index
