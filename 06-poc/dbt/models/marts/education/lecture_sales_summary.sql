-- marts.education: 강의별 판매수·매출 요약(table, COMPLETE만).
-- dim_lecture 와 조인해 강의 메타(강사)까지 붙인다. LEFT JOIN 이라 미매칭 결제도 남는다.
select
    f.lecture_id,
    f.lecture_title,
    l.owner_user_id,
    count(*)                as sales_count,
    sum(f.total_pay_amount) as total_revenue
from {{ ref('fact_purchase') }} f
left join {{ ref('dim_lecture') }} l
    on f.lecture_id = l.lecture_id
where f.status = 'COMPLETE'
group by f.lecture_id, f.lecture_title, l.owner_user_id
order by total_revenue desc
