-- singular 테스트: 화이트리스트 회귀 방지(스펙 8). 민감 컬럼이 마트 어디에도 새어들지 않았는지.
-- staging/intermediate/marts_* 스키마에 google_token/pw/githubaccesstoken/image 컬럼이 있으면
-- 행이 반환되어 실패. extract projection 이 뚫리면 이 테스트가 최후방에서 잡는다.
select
    table_schema,
    table_name,
    column_name
from information_schema.columns
where table_schema in (
        'staging', 'intermediate',
        'marts_core', 'marts_finance', 'marts_education'
    )
  and lower(column_name) in ('google_token', 'pw', 'githubaccesstoken', 'image')
