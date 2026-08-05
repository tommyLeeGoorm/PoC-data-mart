-- 아래 config(...) 블록: dbt_project.yml의 기본값(materialized: table)을 이 파일에서만 덮어쓴다.
-- - materialized='incremental': 매번 전체를 다시 만들지 않고, "새로 생긴/바뀐 것만" 추가한다
--   (데이터가 많아지면 매번 전체 재계산은 느려지니까). 반대가 dim_product.sql의 'table'(매번
--   통째로 다시 만듦 — 대신 항상 최신, incremental보다 로직이 단순함).
-- - unique_key='id': "같은 id면 같은 row"라는 뜻. 아래 delete+insert가 이 id로 기존 걸 지우고
--   새 값을 넣어서 중복을 막는다.
-- - incremental_strategy='delete+insert': "새로 읽어온 row들의 id에 해당하는 기존 row를 지우고,
--   새로 읽어온 값을 넣는다"는 구체적 갱신 방식. (다른 전략도 있음: merge, append 등 — DB
--   종류에 따라 지원 여부가 다르고, Postgres는 delete+insert가 흔히 쓰임)
{{
    config(
        materialized='incremental',
        unique_key='id',
        incremental_strategy='delete+insert'
    )
}}

SELECT
    id,
    user_id,
    product_id,
    status,
    amount,
    currency,
    purchased_at,
    last_update_date
FROM {{ ref('stg_pay_logs') }}
-- is_incremental()은 "mart.fact_purchase 테이블이 이미 존재하는가?"를 묻는 dbt 내장 함수다.
-- 맨 처음 실행(테이블이 아직 없음) → false → 아래 WHERE 없이 stg_pay_logs 전체를 가져와서
-- 테이블을 새로 만든다. 두 번째 실행부터(테이블이 이미 있음) → true → 아래 WHERE로 걸러진
-- "최근 것만" 가져와서 기존 테이블에 delete+insert 한다. 즉 같은 파일 하나가 "첫 실행"과
-- "그 이후 실행"에서 다르게 동작하도록 스스로 분기한다.
{% if is_incremental() %}
-- extract가 MongoDB에서 시간순으로 정렬해서 가져오지 않으므로, 한 배치 안에 last_update_date가
-- 뒤섞여 들어올 수 있다. 이 워터마크를 mart 테이블의 현재 MAX(last_update_date)로만 잡으면,
-- 그 MAX보다 오래된(하지만 mart에는 아직 한 번도 안 들어간) 새 row가 조용히 영구 누락된다 —
-- 에러 없이 데이터가 사라지는 가장 위험한 유형의 버그. 1일 lookback window로 그 구간을
-- 다시 스캔해 재포함시킨다(delete+insert가 unique_key로 중복 없이 덮어쓰므로 안전).
WHERE last_update_date > (
    SELECT COALESCE(MAX(last_update_date), '1970-01-01'::timestamptz)
    FROM {{ this }}
) - INTERVAL '1 day'
{% endif %}
