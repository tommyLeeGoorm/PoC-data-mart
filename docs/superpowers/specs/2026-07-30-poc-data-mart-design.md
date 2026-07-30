# 구름EDU 데이터 마트 POC — 설계안 (v0.1)

- 작성일: 2026-07-30
- 상태: Draft (설계 승인 완료, 구현 계획 수립 전)
- 배경: SRE-DA 미팅에서 "구매/수강 데이터 → 마트 생성 → AI 에이전트(MCP) 조회"를 1차 POC 범위로 합의. 기존 DA팀 파이프라인(`goorm-data-engineering-main` 레포: Airflow + EMR Spark + Redshift)은 재사용하지 않고, 검증된 패턴(멱등성 처리, ETL 모드 분리)만 참고해 얇게 새로 만든다.

## 목적 / 성공 기준

- 목적: "이 설계 방향(MongoDB replica → PostgreSQL mart → MCP 개인 조회)이 실제로 동작하는가"를 3주 스프린트 안에 빠르게 검증한다. 프로덕션 품질 파이프라인을 만드는 것이 목적이 아니다.
- 성공 기준: 로컬 Docker 환경에서 mock 데이터 기준으로 (1) mongo → postgres 적재가 멱등하게 동작하고 (2) `user_id`로 구매/수강 내역을 조인 조회할 수 있으면 POC 통과로 간주한다.
- 스코프 아웃 (의도적으로 이번 POC에서 제외):
  - 집계 조회 마트/뷰 (개인 조회가 먼저 검증된 후 다음 단계)
  - CDC(`op` c/u/d 기반 실시간 처리), 삭제(d) 처리
  - Keycloak 연동, MCP 서버의 실제 인증/인가 구현 (로컬은 DB 유저 분리로 대체)
  - 카카오클라우드/VM 실 인프라 (인프라 착수는 별도 SR 트랙)
  - dbt 도입 (전환 이음매만 만들어두고, 실제 전환은 2차 POC 이후)

## 아키텍처

```
docker-compose
├── mongo     (mock 소스: users / purchases / enrollments)
└── postgres  (staging + mart 스키마)

Python 패키지 (uv 관리)
├── seed/         mock 데이터 → mongo
├── extract/      mongo → staging (PII 컬럼 원천 배제, 최소 변환)
├── transform/    staging → mart  (순수 .sql 파일 + 얇은 실행기)
├── mart/alembic/ 스키마 마이그레이션 (테이블 정의만)
└── query/        개인 조회 프로토타입 (MCP가 나중에 감쌀 로직)
```

**A(스크립트 파이프라인) → C(dbt) 전환 이음매**: `transform/`은 처음부터 Python 로직이 아니라 독립된 `.sql` 파일(`001_fact_purchase.sql`, `002_fact_enrollment.sql`)과, 파일을 순서대로 실행만 하는 얇은 러너(`run_transform.py`)로 구성한다. 다음 단계에서 dbt를 도입할 때 이 SQL 파일들을 `models/` 밑으로 옮기고 `ref()`로 바꾸기만 하면 되도록, 지금부터 staging/mart 참조를 명시적인 완전한 테이블명으로 작성한다.

## 컴포넌트

| 컴포넌트 | 파일 | 역할 |
|---|---|---|
| seed | `seed/seed_mock_data.py` | mock `users`(email 포함)/`purchases`/`enrollments` 문서를 mongo에 insert. 각 문서에 `last_update_date` 포함 |
| extract | `extract/extract_purchases.py`, `extract/extract_enrollments.py` | PyMongo read → PII 필드(email 등)는 select 단계에서 원천 배제 → `staging.raw_*`에 UPSERT (PK: mongo `_id`) |
| transform | `transform/001_fact_purchase.sql`, `transform/002_fact_enrollment.sql`, `transform/run_transform.py` | staging → mart 변환, 파일당 1 트랜잭션으로 순서 실행 |
| mart 스키마 | `mart/alembic/versions/*.py` | `staging.*`, `mart.*` 테이블 정의 (컬럼/PK/인덱스) |
| query | `query/lookup_by_user.py` | `user_id` 기준 `mart.fact_purchase` + `mart.fact_enrollment` 조인 조회 |
| schema_contract.yaml | 루트 | mongo 원본 필드 → postgres 컬럼 매핑 문서, PII 제외 필드 명시 |
| pipeline_state | mart 스키마 테이블 | `collection_name`, `last_extracted_at` — incremental 추출 기준점(watermark) |

### PII 처리 원칙 (확정)

- `user_id`(mongo `_id`) 자체는 PII가 아니므로 별도 익명화/해시 없이 그대로 mart의 FK로 사용한다.
- email 등 실제 개인정보 필드는 extract 단계의 select에서부터 제외한다 — mart/staging 어디에도 들어오지 않는다.
- 특정 유저의 상세 개인정보(이메일 등)가 필요한 경우는 이번 POC 범위 밖이며, 별도의 "개인정보 조회 워크플로우"(감사·최소화·계정분리 전제)로 다룬다.

## 데이터 흐름 / 멱등성

```
[mongo mock]
   │  ETL_MODE=full_refresh | incremental
   │  incremental: last_update_date > pipeline_state.last_extracted_at
   ▼
extract 스크립트 → staging.raw_* (UPSERT by id)
   ▼
transform/*.sql (순서대로, 파일당 1 트랜잭션)
   │  staging.last_update_date가 mart보다 최신일 때만 UPSERT
   ▼
mart.fact_purchase / mart.fact_enrollment
   ▼
extract 성공 시에만 pipeline_state.last_extracted_at 갱신
```

멱등성 3원칙:
1. staging은 `id`(mongo `_id`) 기준 UPSERT — 재추출해도 중복 없음
2. mart는 `last_update_date` 비교 후 갱신 — 오래된 값으로 덮어쓰지 않음
3. `pipeline_state`는 extract 성공 시에만 갱신 — 중간 실패 시 다음 실행이 안전하게 같은 구간 재처리

CDC(`op` 필드 기반 c/u/d 실시간 처리)는 이번 POC에 포함하지 않는다. 배치 재추출 + `last_update_date` 비교로 충분하다는 회의 결론을 따른다. 삭제(d) 처리도 스코프 아웃 — mock 데이터에 delete 시나리오를 두지 않는다.

## 에러 처리

| 상황 | 처리 |
|---|---|
| extract 중 필수 필드 누락 문서 | skip + 로그, skip율 5% 초과 시 non-zero exit |
| transform SQL 파일 실행 실패 | 파일당 1 트랜잭션, 실패 시 롤백 → mart 부분 갱신 방지 |
| query에서 존재하지 않는 user_id | 에러 아님, "조회 결과 없음" 반환 |
| mongo/postgres 연결 실패 | fail fast, 재시도 없음 (운영급 재시도는 POC 통과 후) |

## 테스트 범위 (POC 한정 완화)

기본 프로젝트 규칙(80%+ 커버리지, TDD 필수)은 프로덕션 코드 기준이며, 이번 POC는 3주 안에 방향성만 검증하고 폐기될 수 있는 산출물이므로 스모크 테스트 수준으로 완화한다 (사용자 승인됨, 2026-07-30):

- 컴포넌트당 1~2개 테스트: happy path 통과 확인 + 동일 입력 재실행 시 결과 동일(멱등성) 확인
- 풀 TDD/80% 커버리지는 POC 통과 후 실구현 단계로 넘어갈 때 적용

## 기술 스택 결정

- 언어: Python (PyMongo, SQLAlchemy, Alembic — 기존 DA 레포 및 Airflow/Spark 생태계와 통일)
- 패키지 매니저: uv
- 인증: 로컬 Docker 환경에서는 Postgres 유저 분리(`mart_reader`/`mart_writer`)만 적용, Keycloak 연동은 스코프 아웃
- 레포 위치: `poc-data-mart/` (신규 독립 디렉토리, 기존 `goorm-data-engineering-main`과 분리)

## 미해결 항목 (이번 POC 이후 논의)

- 개인 조회 vs 집계 조회 마트 분리 여부 — 개인 조회 검증 후 결정
- 카카오클라우드 vs VM 인프라 선택 — 이번 POC와 무관, SRE 인프라 트랙에서 별도 진행
- Keycloak ↔ DB Role 매핑 방식 — 실 인프라 착수 시 SR 요청으로 별도 논의
