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
