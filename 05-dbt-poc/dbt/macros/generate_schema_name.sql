-- "매크로"란: 여러 모델 파일에서 공통으로 쓰는 로직을 함수처럼 뽑아둔 것. dbt 내부적으로
-- "이 모델을 어느 스키마에 만들지" 정할 때 항상 이 매크로를 자동으로 호출한다(직접 부르는
-- 코드가 없다 — 이름이 dbt가 미리 정해둔 "이 이름이면 자동으로 덮어써진다"는 규칙임).
--
-- Override default dbt schema naming (<target_schema>_<custom_schema>) so that
-- +schema: mart  → writes to mart  (not dbt_mart or dbt_dev_mart)
-- +schema: staging → writes to staging (not dbt_staging)
-- Models with no custom schema fall back to target.schema defined in profiles.yml.
-- (dbt 기본 동작대로 뒀으면 mart 스키마가 아니라 "dbt_mart"라는 스키마에 테이블이 생겼을 것 —
-- 03-mcp-poc 등 다른 POC와 스키마 이름을 맞추려고 이 매크로로 오버라이드한다.)
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
