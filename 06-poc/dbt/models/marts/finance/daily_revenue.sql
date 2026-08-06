-- marts.finance: 날짜별 매출(table). **status='COMPLETE' 만 합산**(스펙 4-3: 취소/실패 제외).
-- created_at 은 timestamptz → UTC 기준 날짜로 고정(배치 TZ 혼선 방지).
select
    (created_at at time zone 'UTC')::date as revenue_date,
    count(*)                              as purchase_count,
    sum(total_pay_amount)                 as total_revenue
from {{ ref('fact_purchase') }}
where status = 'COMPLETE'
group by 1
order by 1
