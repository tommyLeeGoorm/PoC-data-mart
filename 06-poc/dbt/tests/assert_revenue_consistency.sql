-- singular 테스트: 도메인 정합성(스펙 8). finance 사전집계 합계 = fact 원천 COMPLETE 합계.
-- daily_revenue 를 잘못 집계(취소 포함, 중복 조인 등)하면 두 합계가 어긋나 행이 반환되어 실패.
with agg as (
    select coalesce(sum(total_revenue), 0) as s
    from {{ ref('daily_revenue') }}
),
src as (
    select coalesce(sum(total_pay_amount), 0) as s
    from {{ ref('fact_purchase') }}
    where status = 'COMPLETE'
)
select agg.s as agg_total, src.s as src_total
from agg, src
where agg.s <> src.s
