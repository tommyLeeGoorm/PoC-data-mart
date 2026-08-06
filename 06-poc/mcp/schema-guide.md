# poc_mart 스키마 가이드

구조(스키마 이름·컬럼명·개명)로 표현할 수 없는 업무 맥락만 담는다. 조인 키나 필터 실수를
막는 것이 목적이다. 여기 나오는 `스키마.테이블.컬럼` 표기는 전부 실제 존재하는 컬럼이어야
한다(최신성 테스트가 information_schema와 대조한다) — 컬럼이 리네이밍/삭제되면 이 문서도
같이 고쳐라.

## 테이블 선택 가이드

- **기간별(일별) 매출** → `marts_finance.daily_revenue.total_revenue`
  (날짜는 `marts_finance.daily_revenue.revenue_date`). 강의별/강사별로 쪼개지 않은 전체 합계가
  필요할 때 이것부터 써라.
- **강의별 매출** → `marts_finance.revenue_by_lecture.total_revenue`
  (`marts_finance.revenue_by_lecture.lecture_id` 기준). 강사 정보까지 필요하면
  `marts_education.lecture_sales_summary.owner_user_id`가 포함된 쪽을 대신 써라.
- **강사(판매자)별 매출** → `marts_education.instructor_revenue.total_revenue`
  (`marts_education.instructor_revenue.seller_user_id` 기준).
- **원자 단위 구매 내역 조회**(집계가 아니라 개별 결제 row가 필요할 때만) →
  `marts_core.fact_purchase`. 위 집계 테이블로 답이 나오면 굳이 여기서 직접 집계하지 마라 —
  `marts_core.fact_purchase.status` 필터를 빠뜨리기 쉽다.
- **유저 정보** → `marts_core.dim_user`. `marts_core.dim_user.user_id`가 유일함이 보장된다
  (dedup 완료).
- **강의 메타** → `marts_core.dim_lecture`. `marts_core.dim_lecture.lecture_id`가 유일함이
  보장된다.
- **상품(product) 테이블은 없다.** `staging.raw_products`까지만 존재하고 마트 계층에는
  안 올라간다 — 결제(`fact_purchase`)와 강의(`dim_lecture`)만으로 업무 질문에 충분하고,
  v2/레거시 필드가 섞인 원본 상품 데이터를 그대로 노출하면 오히려 혼란을 준다.

## 조인 맵

마트 계층은 이미 개명되어 있어 **같은 이름끼리 조인**하면 된다(원본의 `productId`/`index`
혼란은 `intermediate` 계층에서 이미 해소됨):

- `marts_core.fact_purchase.lecture_id` = `marts_core.dim_lecture.lecture_id`
- `marts_core.fact_purchase.buyer_user_id` = `marts_core.dim_user.user_id` (구매자)
- `marts_core.fact_purchase.seller_user_id` = `marts_core.dim_lecture.owner_user_id`
  (판매자/강사 — `marts_core.dim_user.user_id`와도 매칭 가능)
- 미매칭 결제(강의 메타를 못 찾은 경우) `marts_core.fact_purchase.lecture_title`이 NULL —
  `fact_purchase`에는 남아있지만 `dim_lecture`와 조인은 안 된다. 이런 row를 지우면 안 된다
  (실제 발생한 결제이므로).

## 매출 집계 시 필수 필터

`marts_core.fact_purchase.status = 'COMPLETE'` 인 row만 실매출이다. `CANCEL`은 환불이고,
다른 상태값도 집계에 넣으면 매출이 부풀려진다. `marts_finance.*`/`marts_education.*`의 집계
테이블들은 이미 이 필터가 적용된 채로 만들어져 있으니, 거기서 조회하면 별도로 필터할 필요
없다. `marts_core.fact_purchase`를 직접 집계할 때만 직접 필터를 걸어야 한다.

## source_env 컬럼

모든 마트 테이블에 `source_env` 컬럼이 있다(예: `marts_core.fact_purchase.source_env`,
`marts_core.dim_user.source_env`) — `'dev'`(실제 dev Mongo 데이터)와 `'local_test'`(이
클러스터 안에서만 존재하는 검증용 테스트 데이터)를 구분한다. 실사용 데이터만 보고 싶으면
`source_env = 'dev'`로 필터하라. 기본적으로는 필터 없이 둘 다 보여줘도 된다 — 사용자가
"테스트 데이터 빼고" 같은 요청을 할 때만 필터하면 된다.

## userId 형식

`marts_core.fact_purchase.buyer_user_id`, `marts_core.fact_purchase.seller_user_id`,
`marts_core.dim_user.user_id`, `marts_core.dim_lecture.owner_user_id` 값의 형식을 파싱하거나
가정하지 마라. 여러 형식(구버전/신버전)이 섞여 있고 앞으로도 바뀔 수 있다 — 항상 문자열
그대로 비교/조인만 하고, 부분 문자열을 잘라내거나 특정 패턴을 기대하는 로직을 만들지 마라.
