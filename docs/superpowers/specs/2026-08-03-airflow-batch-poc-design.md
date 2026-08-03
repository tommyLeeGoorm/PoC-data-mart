# 2차 POC: Airflow 배치 오케스트레이션 설계

**작성일**: 2026-08-03
**상태**: 승인됨 (브레인스토밍 완료)
**선행 문서**: [2026-07-30-poc-data-mart-design.md](./2026-07-30-poc-data-mart-design.md) (1차 POC — `01-script-PoC/`)

## 배경 및 동기

1차 POC(`01-script-PoC/`)는 사람이 `make extract && make transform`을 수동 실행하는 배치 스크립트 파이프라인으로 "MongoDB → PostgreSQL 마트 → 개인조회" 흐름을 검증했다.

이번 세션은 원래 "MongoDB → CDC(Debezium) → Kafka Connect → MSK"로 수집 계층을 교체하는 실시간 파이프라인을 검토하며 시작했다. 그러나 브레인스토밍 과정에서 다음이 확인되었다:

- 실제 신선도(freshness) 요구사항은 **하루 1회 배치로 충분**함
- CDC를 검토한 진짜 동기는 "실시간성"이 아니라 "실제 운영 아키텍처(Kafka/MSK 기반)와의 정합성 확인"이었음
- 반면 CDC를 설계에 옮겨보니 replica set 전환, Debezium SMT 체인, PII 인플라이트 유출 리스크, delete 이벤트 전파, JDBC Sink PK 매핑 등 **현재 요구사항 대비 과도한 복잡도**가 드러남
- DA팀의 옛 파이프라인도 Airflow 기반 배치였으므로, Airflow 배치 오케스트레이션 자체가 이미 "운영 아키텍처 정합성"이 있는 선택임

이에 따라 **우선순위를 재정렬**하여, 2차 POC는 Airflow로 1차 POC의 배치 스크립트를 오케스트레이션(스케줄링 + 정합성 감사)하는 것으로 범위를 좁혔다. CDC/실시간 확장은 3차 POC로 명시적으로 연기한다 (하단 "향후 확장: CDC 실시간 경로" 참고).

## 목표

- 1차 POC의 `extract`/`transform` 스크립트를 사람이 수동 실행하지 않고 Airflow DAG로 스케줄링한다.
- CDC 없이도 "데이터가 실제로 다 반영됐는지"를 배치로 감사(reconciliation)하는 안전망을 검증한다.
- 1차 POC의 스크립트, 스키마, 쿼리 코드는 수정하지 않고 그대로 재사용한다 (Airflow는 순수 오케스트레이션 계층).

## 아키텍처

```
MongoDB (1차와 동일, standalone)
   │
   ▼
extract_purchases.py / extract_enrollments.py   ← 1차 POC 스크립트 100% 그대로
   │  (BashOperator: `python -m extract.extract_purchases` 등)
   ▼
staging.raw_purchases / staging.raw_enrollments  ← 1차와 동일 스키마
   │
   ▼
transform SQL (freshness guard UPSERT)   ← 1차 스크립트 그대로
   │
   ▼
mart.fact_purchase / mart.fact_enrollment
   │
   ▼
reconcile task (신규)  ← Mongo count/max(last_update_date) vs staging/mart 비교
```

단일 Airflow DAG `poc_pipeline`이 다음 순서로 태스크를 체인 실행한다:

```
extract_purchases >> extract_enrollments >> transform >> reconcile
```

드리프트 발견 시 `reconcile` task가 `AirflowException`을 던져 실패로 표시되며, 이는 Airflow UI/CLI에서 바로 확인 가능하다.

## 폴더 구조 및 재사용 전략

새 디렉터리 `02-airflow-poc/`를 만들고, `01-script-PoC/`의 다음 자산을 **그대로 복사**한다 (코드 수정 없음):

- `extract/` — `extract_purchases.py`, `extract_enrollments.py`, `db.py`
- `transform/` — `*.sql`, `run_transform.py`
- `mart/` — Alembic 스키마 (`alembic.ini`, `alembic/env.py`, `alembic/versions/*`)
- `schema_contract.yaml`
- `query/lookup_by_user.py` (이번 POC 검증 대상은 아니지만, 파이프라인 완결성을 위해 동일하게 복사)

각 POC 디렉터리는 완전히 독립적으로 동작해야 하며(자체 `docker-compose.yml`, 자체 `.env`), 공통 모듈로 추출하지 않는다. 코드 중복은 "POC 간 독립적 비교"라는 목적에 대한 의도적인 트레이드오프다.

## Airflow 인프라

- **Executor**: `LocalExecutor` — webserver + scheduler만 구성, Celery/Redis 없음. POC 규모(DAG 1개, task 4개)에 CeleryExecutor는 불필요한 복잡도.
- **메타데이터 DB**: 기존 Postgres 컨테이너 안에 `airflow`라는 별도 database를 추가한다 (컨테이너를 새로 띄우지 않음). mart 데이터와는 DB 레벨로 완전히 분리된다.
- **커스텀 Airflow 이미지**: 공식 `apache/airflow` 이미지를 베이스로, 1차 스크립트가 쓰는 의존성(`pymongo`, `sqlalchemy`, `psycopg2-binary`, `python-dotenv`)만 추가 설치한다.
- DAG 컨테이너 내부에서 BashOperator로 `python -m extract.extract_purchases` 형태로 기존 CLI 엔트리포인트를 그대로 실행한다.
- 연결 정보는 Airflow Connections를 쓰지 않고, 기존과 동일하게 `.env` + `load_dotenv()` 패턴을 유지한다. (1차 스크립트를 전혀 수정하지 않는다는 원칙과 일관됨)

## DAG 설계

**`poc_pipeline`**
- 스케줄: 매일 1회 (`@daily`) — 실제 신선도 요구사항(하루 1회)과 일치
- Task 순서: `extract_purchases >> extract_enrollments >> transform >> reconcile`
- 각 task는 실패 시 재시도 없이(POC 범위 최소화) 바로 실패로 표시 — 재시도 정책 튜닝은 범위 밖

## Reconciliation 로직

`reconcile` task는 다음을 검사한다:

1. Mongo `purchases`/`enrollments` collection의 document count vs `staging.raw_purchases`/`raw_enrollments`의 row count 비교
2. Mongo `max(last_update_date)` vs staging에 실제 반영된 최신 `last_update_date` 비교
3. 위 두 항목 중 하나라도 불일치(count 1건 이상 차이, 또는 시각 불일치)가 발견되면 `AirflowException`을 발생시켜 task를 실패시킨다

이 task는 CDC 없이도 "배치가 실제로 다 반영됐는지" 확인하는 안전망 역할을 검증하기 위한 것이며, 자동 복구(self-healing)는 이번 범위에 포함하지 않는다 — 실패를 표면화하는 것까지가 목표다.

## 에러 처리

- 각 BashOperator task는 기존 스크립트의 종료 코드를 그대로 Airflow의 성공/실패 판정에 사용한다 (1차 스크립트의 예외 처리 로직 — skip-rate guard 등 — 을 그대로 재사용).
- `reconcile` task 실패는 파이프라인 전체 DAG 실패로 이어지며, 이후 태스크(현재는 없음)는 실행되지 않는다.
- 외부 알림(Slack/이메일) 연동은 범위 밖 — Airflow 자체 UI/CLI에서 실패를 확인하는 것으로 충분하다고 판단.

## 테스트 전략

1차 POC와 동일하게 **smoke-level**을 유지한다 (1차 세션에서 사용자가 승인한, 글로벌 80%-커버리지/TDD 규칙에 대한 명시적 예외가 이번 POC에도 동일하게 적용됨):

- `airflow dags test poc_pipeline <execution_date>`로 DAG 전체를 1회성으로 실행해 `extract→transform→reconcile`이 순서대로 성공하는지 확인
- 드리프트 주입 테스트: staging row를 수동으로 하나 삭제한 뒤 `reconcile` task만 재실행해서 실제로 실패하는지 확인
- 기존 `01-script-PoC`의 pytest 스위트는 변경하지 않으며, 이번 POC용 신규 pytest는 작성하지 않는다 (Airflow DAG 자체의 단위 테스트는 이번 범위 밖)

## 성공 기준

- [ ] `poc_pipeline` DAG를 수동 트리거해서 4개 task가 모두 성공하고, 산출된 mart 데이터가 1차 POC를 `make`로 수동 실행했을 때와 동일함
- [ ] 드리프트를 인위적으로 주입했을 때 `reconcile` task가 실제로 실패함 (안전망이 실제로 동작함을 증명)
- [ ] 1차 POC의 스크립트/스키마/쿼리 코드가 한 줄도 수정되지 않음 (Airflow는 순수 오케스트레이션 계층이라는 원칙 검증)

## 범위 제외 (Scope-out)

- **CDC/Kafka Connect/MSK 실시간 경로** — 3차 POC로 명시적으로 연기 (하단 참고)
- Slack/이메일 등 외부 알림 연동
- CeleryExecutor, 분산 worker 구성
- Airflow Connections/Secrets backend 활용 (환경변수 `.env` 패턴 유지)
- 백필(backfill) 로직, 재처리 자동화
- Reconciliation 드리프트의 자동 복구(self-healing)

## 향후 확장: CDC 실시간 경로 (3차 POC 후보, 이번 범위 아님)

브레인스토밍 중 논의된 CDC 아키텍처 초안 — 실제로 "분 단위 반영이 필요한 use case"가 생겼을 때 착수할 것을 전제로 남겨둔다:

```
MongoDB(single-node replica set)
   │  oplog / change stream
   ▼
Debezium MongoDB Source Connector (Kafka Connect)
   │  CDC envelope {before, after, op, source}
   ▼
Kafka topics (MSK 시뮬레이션 — 로컬은 Debezium 공식 컴포즈 사용)
   │  SMT: unwrap(ExtractNewRecordState) → PII 필드 제거(ReplaceField)
   ▼
JDBC Sink Connector (Kafka Connect)
   │  upsert / delete by _id (delete.enabled=true)
   ▼
staging.raw_purchases / staging.raw_enrollments
   │  transform SQL (기존 재사용 + delete 전파 로직 추가 필요)
   ▼
mart.fact_purchase / mart.fact_enrollment
```

짚어둘 핵심 이슈:
- **PII 유출 리스크**: Debezium은 oplog 전체를 캡처하므로, PII 필드가 Kafka 토픽에 실리지 않도록 Sink 이전에 SMT로 반드시 제거해야 함 (1차 POC의 "PII는 Mongo 밖으로 나가지 않는다" 원칙 유지)
- **Delete 전파**: 1차/2차 POC는 UPSERT만 다루고 삭제를 다루지 않았으나, CDC 경로에서는 delete 이벤트가 staging→mart까지 전파되도록 transform 레이어에 추가 로직이 필요함
- **MongoDB replica set 전환 필수**: Debezium은 change stream 기반이라 standalone Mongo에서는 동작하지 않음
- 로컬 검증은 실제 AWS MSK가 아니라 Debezium 공식 Docker 컴포즈(Kafka+Connect+Debezium)로 시뮬레이션하는 것을 권장 (비용/권한 이슈 없이 반복 검증 가능)
