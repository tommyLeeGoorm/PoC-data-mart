-- staging: 원본 1:1 정제 (스펙 3-3-2). **개명하지 않는다** — 원본 이름을 그대로 노출해 추적성 확보.
-- 여기선 타입/표기 정제만: unit 소문자 통일. dedup/조인/개명은 intermediate 이후.
-- null owner·미매칭 결제도 그대로 흘려보낸다(intermediate LEFT JOIN 에서 처리).
SELECT
    id,
    user_id,
    product_id,
    product_owner,
    status,
    status_code,
    total_pay_amount,
    LOWER(unit) AS unit,
    service_type,
    created_at,
    updated_at,
    source_env
FROM {{ source('staging', 'raw_pay_logs') }}
