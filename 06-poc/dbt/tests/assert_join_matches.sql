-- singular 테스트: 조인 함정 회귀 방지(스펙 8 조인 정확성).
-- fact_purchase.lecture_id 가 dim_lecture 에 실제 존재하는데도 lecture_title 이 비어 있으면 실패.
-- → intermediate 조인이 잘못된 키(l.id)로 되면 title 이 전부 NULL 이 되어 이 테스트가 잡아낸다.
--   (매직넘버 없이 데이터 변화에 견고. 행이 하나라도 반환되면 dbt 가 실패 처리.)
select
    f.purchase_id,
    f.lecture_id
from {{ ref('fact_purchase') }} f
join {{ ref('dim_lecture') }} d
    on f.lecture_id = d.lecture_id
where f.lecture_title is null
