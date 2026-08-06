-- marts.finance: 강의별 매출(table, COMPLETE만). 미매칭 결제는 lecture_title NULL 그룹으로 잡힌다.
select
    lecture_id,
    lecture_title,
    count(*)              as purchase_count,
    sum(total_pay_amount) as total_revenue
from {{ ref('fact_purchase') }}
where status = 'COMPLETE'
group by lecture_id, lecture_title
order by total_revenue desc
