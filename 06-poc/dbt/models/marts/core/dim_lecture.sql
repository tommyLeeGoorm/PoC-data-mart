-- marts.core: 강의 차원(table). 여기서 헷갈리는 원본명을 정직하게 개명(스펙 3-3-2).
--   index   → lecture_id      (진짜 강의 식별자)
--   id      → owner_user_id   (강사 userId, 강의ID 아님!)
--   subject → lecture_title
-- ※ dim_product 는 만들지 않는다(스펙 1-3/3-3-2): 상품은 결제/강의로 충분, 별도 차원 불필요.
select
    index               as lecture_id,
    id                  as owner_user_id,
    subject             as lecture_title,
    type                as lecture_type,
    contents_type,
    origin_channel_index,
    is_started,
    create_time,
    source_env
from {{ ref('stg_lectures') }}
