-- dbt 기본 스키마 명명(<target_schema>_<custom_schema>)을 오버라이드한다.
-- +schema: staging       → staging        (dbt_staging 아님)
-- +schema: marts_finance → marts_finance  (dbt_marts_finance 아님)
-- custom_schema 가 없으면 profiles.yml 의 target.schema 로 폴백.
-- 이 매크로는 dbt 가 모델 스키마를 정할 때 자동 호출된다(직접 부르는 곳 없음 — 규칙 이름).
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
