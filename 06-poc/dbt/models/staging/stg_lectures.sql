-- staging: lectures 1:1 노출. **원본 이름 그대로** — 헷갈리는 컬럼(index/id)을 개명하지 않음.
--   index = 진짜 강의 식별자(= pay_logs.product_id 로 조인)
--   id    = 실제로는 강사(owner) userId (강의ID 아님!)
-- 개명은 intermediate 조인 시점에 문맥과 함께 한 번만 한다.
SELECT
    mongo_id,
    index,
    id,
    subject,
    type,
    contents_type,
    origin_channel_index,
    is_started,
    create_time,
    source_env
FROM {{ source('staging', 'raw_lectures') }}
