# 구름EDU 데이터 마트 POC

## 빠른 시작

```bash
cp .env.example .env
uv sync
make up            # mongo + postgres 컨테이너 기동 (몇 초 대기 필요)
make migrate        # 스키마 생성
make seed           # mock 데이터 주입
make extract         # mongo → staging
make transform       # staging → mart
make query USER_ID=u1  # 개인 조회
make test            # 전체 스모크 테스트
make down            # 컨테이너 정리
```

## 아키텍처 흐름

```
mongo(mock: users/purchases/enrollments)
        │  extract_purchases.py / extract_enrollments.py
        │  - projection에서 PII(email 등) 자체를 애초에 select 안 함
        │  - id(mongo _id) 기준 UPSERT → 재실행해도 중복 없음
        ▼
staging.raw_purchases / staging.raw_enrollments   (PostgreSQL)
        │  run_transform.py → 001_fact_purchase.sql, 002_fact_enrollment.sql
        │  - 순수 .sql 파일, 파일당 1 트랜잭션
        │  - ON CONFLICT ... WHERE last_update_date < EXCLUDED.last_update_date
        │    → mart보다 오래된 데이터로는 절대 덮어쓰지 않음 (freshness guard)
        ▼
mart.fact_purchase / mart.fact_enrollment
        │  lookup_by_user.py
        │  - user_id로 두 테이블을 조인 조회, PII 컬럼이 스키마에 아예 없음
        ▼
개인 조회 결과 (구매/수강 내역)
```

`mart.pipeline_state` 테이블은 이 흐름과 별도로, 컬렉션별 "마지막으로 어디까지
추출했는지"(watermark)를 기록한다. `extract_*.py`는 매 실행마다 **실제로 추출한
문서들의 `last_update_date` 최댓값**을 이 테이블에 저장한다 (`datetime.now()`가
아님 — 커서를 연 시점과 저장 시점 사이에 갱신된 문서가 다음 incremental 실행에서
영원히 누락되는 걸 방지하기 위함).

### 핵심 설계 포인트 3가지

1. **PII 배제는 select 단계 + 스키마 단계, 이중 방어.** `extract_*.py`의 mongo
   `find()` projection이 1차 방어선이고, `staging`/`mart` 테이블 자체에 email 등
   PII 컬럼이 존재하지 않는 게 2차 방어선이다. 코드가 실수해도 스키마가 막는다.
2. **멱등성은 두 지점에서 따로 보장된다.** staging은 `id`(mongo `_id`) 기준
   UPSERT로 재추출 시 중복을 막고, mart는 `last_update_date` 비교(freshness
   guard)로 오래된 데이터의 덮어쓰기를 막는다. `pipeline_state` watermark는
   incremental 추출의 시작점을 기록한다 — 셋 다 독립적인 멱등성 장치다.
3. **transform은 의도적으로 순수 SQL 파일이다.** Python/pandas 로직이 아니라
   `.sql` 파일 + 얇은 실행기(`run_transform.py`)로 짜서, 나중에 dbt로 이관할 때
   변환 로직을 새로 짜지 않고 옮길 수 있게 했다 (다만 UPSERT 문법은 dbt의
   incremental 모델 문법에 맞게 손볼 필요는 있다 — 완전히 그대로 복붙은 안 됨).

## 설계 문서

- 설계안: `docs/superpowers/specs/2026-07-30-poc-data-mart-design.md`
- 구현 계획: `docs/superpowers/plans/2026-07-30-poc-data-mart.md`

## 스코프

이번 POC는 개인 조회(user_id 기준 구매/수강 이력)만 검증한다. 집계 조회, CDC,
Keycloak 인증, dbt 전환은 다음 단계 과제다 — 자세한 내용은 설계 문서의
"스코프 아웃" 섹션 참고.

## Postgres 역할 분리 (mart_reader / mart_writer)

설계 문서에 따라 로컬 Docker 환경의 인증은 Keycloak 대신 Postgres 사용자
분리(`mart_reader` / `mart_writer`)를 사용한다. 마이그레이션
`0002_role_separation`이 두 역할을 생성한다: `mart_reader`는 `mart` 스키마에
대한 `USAGE` + 전 테이블 `SELECT` 권한을, `mart_writer`는 `staging`/`mart`
스키마에 대한 `USAGE` + 전 테이블 `SELECT, INSERT, UPDATE` 권한을 가진다.

현재 extract/transform/query 스크립트는 여전히 `poc` 슈퍼유저로 접속한다 —
이번 변경은 스키마 위에 역할 권한 체계를 갖추는 것이며, 실제 커넥션 문자열을
역할별로 나누는 작업(Makefile에서 다중 DSN을 넘기는 구조 변경 필요)은 범위
밖이다. 두 역할은 향후 스크립트가 최소 권한 원칙으로 접속하도록 전환할 때
사용할 후속 과제로 남겨둔다.
