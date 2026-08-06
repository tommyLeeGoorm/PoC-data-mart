-- marts.education: 강사(판매자)별 매출(table, COMPLETE만). seller_user_id 는 null 가능(판매자 미상).
select
    seller_user_id,
    count(*)              as sales_count,
    sum(total_pay_amount) as total_revenue
from {{ ref('fact_purchase') }}
where status = 'COMPLETE'
group by seller_user_id
order by total_revenue desc
