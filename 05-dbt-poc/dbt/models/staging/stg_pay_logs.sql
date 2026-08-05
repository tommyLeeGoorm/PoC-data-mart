-- Staging view: cleans raw pay_logs data.
-- Normalises currency to lowercase, filters rows missing required fields.
--
-- 이 파일 하나가 곧 "stg_pay_logs"라는 모델이다(파일명 = 모델명). dbt가 이 SELECT문을 그대로
-- 가져다 `CREATE VIEW staging.stg_pay_logs AS <이 SELECT문>` 을 실행한다(dbt_project.yml에서
-- staging 폴더는 materialized: view로 정해놨기 때문). 즉 실제 데이터를 복사하는 게 아니라,
-- "조회할 때 이 SELECT문을 대신 실행해줘"라는 뷰(view)만 만든다.
SELECT
    id,
    user_id,
    product_id,
    status,
    amount,
    LOWER(currency)  AS currency,
    purchased_at,
    last_update_date
FROM {{ source('staging', 'raw_pay_logs') }}
WHERE user_id    IS NOT NULL
  AND product_id IS NOT NULL
  AND status     IS NOT NULL
  AND amount     IS NOT NULL
