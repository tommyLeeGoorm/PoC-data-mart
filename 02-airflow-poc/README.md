# 2차 POC: Airflow 배치 오케스트레이션

1차 POC(`../01-script-PoC/`)와 동일한 incremental-extract + freshness-guard-UPSERT 패턴을,
`goorm_pay` 실 스키마(`pay_logs`/`products`)에 맞춰 재구현하고 Airflow(`LocalExecutor`)로
스케줄링 + reconciliation 안전망을 검증하는 POC.

- 설계 스펙: [`../docs/superpowers/specs/2026-08-03-airflow-batch-poc-design.md`](../docs/superpowers/specs/2026-08-03-airflow-batch-poc-design.md)
- 실 스키마 조사 결과: [`../docs/superpowers/specs/2026-08-03-goorm-pay-mongodb-schema.md`](../docs/superpowers/specs/2026-08-03-goorm-pay-mongodb-schema.md)
- 구현 계획: [`../docs/superpowers/plans/2026-08-03-airflow-batch-poc.md`](../docs/superpowers/plans/2026-08-03-airflow-batch-poc.md)

## 전체 아키텍처

```mermaid
flowchart TB
    subgraph Mongo["MongoDB (로컬, dev_goorm_pay 실 스키마로 시딩)"]
        PL["pay_logs<br/>(결제 기록)"]
        PR["products<br/>(레거시+v2 스키마 혼재)"]
    end

    subgraph Postgres["Postgres — staging 스키마"]
        RPL["staging.raw_pay_logs"]
        RPR["staging.raw_products"]
    end

    subgraph Mart["Postgres — mart 스키마"]
        FP["mart.fact_purchase"]
        DP["mart.dim_product"]
        PS["mart.pipeline_state<br/>(watermark 기록)"]
    end

    PL -->|"extract_pay_logs.py<br/>(incremental, updatedAt watermark,<br/>PII 필드 projection 제외)"| RPL
    PR -->|"extract_products.py<br/>(always full-refresh,<br/>레거시/v2 정규화)"| RPR

    RPL -->|"001_fact_purchase.sql<br/>(freshness-guard UPSERT)"| FP
    RPR -->|"002_dim_product.sql<br/>(단순 UPSERT, watermark 없음)"| DP

    PL -.->|"count + max(updatedAt) 비교"| Reconcile
    PR -.->|"count 비교"| Reconcile
    RPL -.-> Reconcile
    RPR -.-> Reconcile
    Reconcile["reconcile.py<br/>(드리프트 발견 시 실패로 표면화,<br/>자동 복구는 안 함)"]

    FP --> Query["query/lookup_by_user.py<br/>(개인 구매 조회)"]

    style Reconcile fill:#3d1f1f,stroke:#e06c75
```

Airflow DAG `poc_pipeline`이 위 흐름을 매일 1회(`@daily`) 순서대로 실행합니다:

```mermaid
flowchart LR
    A["extract_pay_logs"] --> B["extract_products"] --> C["transform"] --> D["reconcile"]
```

각 task는 `BashOperator`로 `python -m <module>`을 그대로 실행합니다 — extract/transform/reconcile
코드 어디에도 `airflow` 패키지를 import하지 않습니다 (Airflow는 순수 오케스트레이션 계층이라는 원칙).

## 데이터 흐름 단계별 설명

1. **extract** — MongoDB에서 필요한 필드만 골라 Postgres `staging` 스키마로 복사합니다.
   - `pay_logs`는 `updatedAt` 기준 incremental extract (매번 마지막 처리 시점 이후 것만 가져옴).
     `pgRaw`(PG사 원본 응답), `cardNumber`, `refundRequestUserId`는 Mongo projection 단계에서
     아예 조회 자체를 안 함 (PII/민감정보가 파이프라인에 들어오지 않도록).
   - `products`는 항상 full-refresh — 레거시(2018~, snake_case) 문서엔 신뢰 가능한 타임스탬프가
     없어서 incremental이 불가능하기 때문. 대신 `_normalize()`가 `doc.get("id") or doc.get("product_id")`
     식으로 레거시/v2 두 스키마를 하나의 형태로 합칩니다.
2. **transform** — `staging.raw_*`를 `mart.fact_purchase`/`mart.dim_product`로 옮깁니다.
   - `fact_purchase`는 freshness-guard UPSERT (`WHERE last_update_date < EXCLUDED.last_update_date`) —
     오래된 데이터가 최신 mart 값을 덮어쓰지 못하게 막음.
   - `dim_product`는 신뢰 가능한 watermark가 없어서 guard 없이 항상 최신 staging 값이 이김.
3. **reconcile** — Mongo 원본과 staging을 비교해서 드리프트(개수 불일치, watermark 불일치)를
   감지합니다. **감지만 하고 자동 복구는 하지 않습니다** — 실패를 표면화해서 사람이 알아채게
   만드는 것까지가 이번 POC의 목표입니다 (CDC 없이도 "배치가 실제로 다 반영됐는지" 확인하는 안전망).

## 설계 상 고민점 (Open Design Considerations)

구현하면서 나온, 정답이 하나로 정해지지 않은 트레이드오프들을 기록해둡니다.

### staging 레이어가 정말 필요한가?

현재 `transform/001_fact_purchase.sql`은 `staging.raw_pay_logs`를 `mart.fact_purchase`로
컬럼 이름 변경 없이 그대로 복사만 합니다 (필드 정규화는 이미 Python extract 단계에서 끝남).
그래서 "SQL 단계에서 실질적인 변환이 거의 없는데 왜 staging을 따로 두나?"라는 질문이 자연스럽게
나옵니다.

- **staging을 유지하는 이유**: (1) Airflow의 `extract`/`transform` task가 서로 독립적으로
  재시도 가능해야 하는데, 그러려면 extract 결과가 어딘가 영속적으로 남아있어야 함 (안 그러면
  transform만 재시도할 때마다 Mongo를 다시 긁어야 함). (2) `reconcile`이 "extract가 문제인지
  transform이 문제인지"를 구분하려면 Mongo↔staging, staging↔mart를 각각 비교할 수 있는 지점이
  필요함 (현재는 전자만 구현, 후자는 안 함). (3) 나중에 transform에 join/집계/비즈니스 룰이
  추가될 걸 대비한 여지.
- **없어도 되는 이유**: 지금 이 POC 규모에서는 extract가 바로 mart에 (freshness guard도
  Python으로) 써도 결과는 동일함. staging은 "당장 필요"보다는 "1차 POC 패턴 계승 + 미래
  확장 대비"라는 선투자 성격이 강함 — YAGNI 관점에서는 과할 수 있음.

결론은 아직 안 냈고, 이후 확장(3차 POC 등)에서 실제로 staging이 쓰이는 사례가 생기는지 보고
판단하기로 함.

## 1차 POC와의 차이

- 데이터 소스: mock(`purchases`/`enrollments`) → 실 스키마(`pay_logs`/`products`, `goorm_pay` DB 기준)
- `enrollments` 개념 폐기 ("결제 완료 = 수강 시작" 구조라 별도 컬렉션이 없음)
- `products`는 레거시(2018~, snake_case)/v2(2024~, camelCase) 스키마가 공존 — extract 단계에서 정규화
- 사람이 `make`로 수동 실행하던 것을 Airflow DAG(`poc_pipeline`)이 `@daily`로 스케줄링
- `reconcile` task 추가 — Mongo 원본과 mart 사이 드리프트를 감사하고, 발견 시 실패로 표면화
- `BashOperator`만 사용, `PythonOperator` 미사용 — 각 스크립트가 Airflow와 완전히 무관하게
  (터미널에서 `python -m ...`으로도) 독립 실행 가능해야 한다는 원칙 때문

## 로컬(스크립트만) 실행

```bash
cp .env.example .env
make up          # mongo + postgres
make migrate      # mart 스키마 생성
make seed         # 실 스키마 형태 샘플 데이터 시딩
make extract
make transform
make reconcile
make query USER_ID=u1_google
make test
```

## Airflow로 실행

```bash
docker compose up -d --build   # mongo + postgres + airflow-init/webserver/scheduler
docker compose exec airflow-scheduler airflow dags test poc_pipeline $(date +%Y-%m-%d)
```

webserver: http://localhost:8081 (admin/admin)

### 실행 화면

**DAG 목록** — `poc_pipeline`이 `@daily`로 등록되어 있고, 최근 실행 기록이 보임:

![Airflow DAG 목록](docs/screenshots/airflow-home.png)

**Graph 뷰** — 4개 task가 `extract_pay_logs → extract_products → transform → reconcile` 순서로
전부 성공(초록색)한 모습:

![Airflow Graph 뷰](docs/screenshots/airflow-graph.png)

### Postgres 접속 (DB 확인용)

VSCode 확장(PostgreSQL, SQLTools 등)이나 `psql`로 접속:

| 항목 | 값 |
|---|---|
| Host | `localhost` |
| Port | `55433` |
| Database | `poc_mart` |
| User | `poc` |
| Password | `poc` |

데이터는 `public`이 아니라 **`staging`**/**`mart`** 스키마 아래에 있습니다. Airflow 자체의
내부 메타데이터는 같은 Postgres 서버 안 별도 `airflow` database에 들어있으며(컨테이너를 새로
안 띄우기 위한 결정 — `init/001-create-airflow-db.sql` 참고), 이 프로젝트 데이터(`poc_mart`)와는
완전히 분리되어 있습니다.

**스키마 탐색기** — `poc_mart` 안에 `mart`(`dim_product`, `fact_purchase`, `pipeline_state`)와
`staging`(`raw_pay_logs`, `raw_products`) 두 스키마가 분리되어 있는 모습:

![Postgres 스키마 탐색기](docs/screenshots/db-schema-explorer.png)

**`mart.fact_purchase` 조회 결과** — 시딩된 3건. `currency`가 `krw`/`KRW`/`usd`로 제각각인 것도
(실데이터의 지저분함을 그대로 반영한 시딩) 볼 수 있음:

![fact_purchase 조회 결과](docs/screenshots/db-fact-purchase.png)
