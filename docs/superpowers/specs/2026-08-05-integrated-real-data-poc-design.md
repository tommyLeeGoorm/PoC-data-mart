# 6차 POC 설계: 실데이터 통합 + 인증 강화 + k8s 배포

**작성일:** 2026-08-05
**상태:** 브레인스토밍 완료, 승인 대기
**선행 POC:** 01-script-PoC, 02-airflow-poc, 03-mcp-poc, 04-web-chat-poc, 05-dbt-poc

## 목표

1~5차 POC를 하나의 시스템(`06-poc/`)으로 통합하되, **mock 데이터가 아닌 실제 dev 데이터**를
쓰고, 인증을 강화하고, 애플리케이션 계층을 로컬 k8s에 배포한다.

핵심 검증 질문: **"LLM이 우리 데이터의 조인 관계를 모르는 상태에서, 어떻게 틀린 답을 내지 않게
만들 것인가?"**

---

## 1. 실데이터 조사 결과 (이 설계의 근거)

설계 전에 speedwagon-mongodb MCP로 dev 실데이터를 직접 조사했다. **모든 조인 관계를 실제
`$lookup`/`$in` 쿼리로 검증**했으며, 그 결과가 이 설계 전체를 좌우한다.

### 1-1. 검증된 조인 관계

| From | To | 실측 결과 |
|---|---|---|
| `pay_logs.userId` | `users.id` | ✅ 매칭됨 |
| `pay_logs.productOwner` | `users.id` | ✅ 매칭됨 (단 null 1건 존재) |
| `pay_logs.productId` | **`lectures.index`** | ✅ **19/19 (100%)** |
| `pay_logs.productId` | `products.id` / `products.product_id` | ❌ **0/20 (전혀 안 맞음)** |

### 1-2. 이름이 실제 의미와 어긋나는 필드 (최대 함정)

```
lectures.id     = 강의 ID가 아니라 "강사(소유자)의 userId"
lectures.index  = 진짜 강의 식별자 (pay_logs.productId와 조인되는 키)
```

LLM에게 스키마만 주면 반드시 `ON pay.product_id = lecture.id`라고 쓴다. 결과는 **에러가 아니라
0건**이다. 사용자는 "이 강의는 판매가 없구나"라고 믿는다 — 조용히 틀린 답, 가장 위험한 실패.

### 1-3. `products`는 이 파이프라인에서 죽은 차원(dead dimension)

`products`(179건) 구성:
- 118건: v2, `serviceType='ide'`, id 형식 `prd_test_production1`
- 52건: 레거시, `service_type='edu'`, id 형식 `lec_Nfrgx_...`
- 9건: 레거시, `service_type='ide'`, id 형식 `ide_jhcgkz4nn`

레거시 edu 상품이 52건 있는데도 **dev의 pay_logs 20건 중 단 한 건도 매칭되지 않는다**($lookup
실측). 즉 dev 환경에서 "구매된 상품의 정보"를 알려면 `products`가 아니라 `lectures`를 봐야 한다.

→ **`dim_product`는 mart에 만들지 않는다.** 만들면 LLM이 "상품 정보니까 여기겠지" 하고 조인해서
또 0건을 받는다. 존재하지 않는 편이 안전하다. (`products`를 staging까지는 적재하되 mart로
승격하지 않고, 스키마 가이드에 "왜 없는지"를 명시한다.)

### 1-4. 데이터 품질 함정

| 문제 | 실측 | 영향 |
|---|---|---|
| **`users.id` 중복** | `109602436941116348526_n5rja_google` 2건 | 조인 시 fan-out → **매출 2배 뻥튀기** |
| `productOwner` null | 1건 | 조인 시 해당 구매 누락 |
| userId 형식 불일치 | `..._google`, `bion239_e2er39jjx`, `c9f9af1694e03ef7` 혼재 | 형식 가정하는 로직 금지 |
| `products` 스키마 혼재 | camelCase(v2) / snake_case(레거시) | extract에서 정규화 필요 |

`users.id` 중복 2건은 같은 email(`merry.lee@goorm.io`)에 이름만 다르고(`이민찬` vs
`Merry (이민찬)`) 가입일이 다르다(2022 vs 2023). soft-delete 플래그도 없다. 재가입/마이그레이션
잔재로 보인다. → **`last_login_date`가 최신인 문서 1건만 남기는 dedup 규칙**을 적용한다.

### 1-5. 보안: `users`에 살아있는 자격증명이 있음

`users` 문서에 다음이 평문/해시로 들어있다:
- `google_token` — 실제 Google OAuth 액세스 토큰
- `githubAccessToken` — 실제 GitHub 액세스 토큰
- `pw` — 비밀번호 해시(pbkdf2-sha256)
- `image` — base64 인코딩된 프로필 이미지(문서 크기 대부분을 차지)

이걸 mart에 적재하면 **살아있는 인증 토큰의 사본을 하나 더 만드는 것**이다. role 기반 권한으로도
못 막는다 — 애초에 넣으면 안 된다.

---

## 2. 아키텍처

```mermaid
flowchart TB
    subgraph Ext["외부 (클러스터 밖)"]
        DevPay[("dev goorm_pay<br/>pay_logs, products<br/>읽기 전용")]
        DevIde[("dev goorm_ide<br/>users, lectures<br/>읽기 전용")]
        TH["TokenHub<br/>(사내 LLM 게이트웨이)"]
        UI["브라우저"]
    end

    subgraph K8s["minikube · namespace poc06 · CNI=calico"]
        subgraph AF["Airflow"]
            Sched["scheduler / webserver"]
            ExtPod["extract Pod<br/>poc06-extract 이미지<br/>화이트리스트 projection"]
            DbtPod["dbt Pod<br/>poc06-dbt 이미지<br/>개명 + dedup"]
        end
        Mongo[("MongoDB<br/>StatefulSet+PVC<br/>테스트 데이터")]
        PG[("Postgres StatefulSet+PVC<br/>poc_mart · keycloak DB")]
        KC["Keycloak<br/>realm=ConfigMap import"]
        MCP["MCP 서버 (ClusterIP)<br/>query_mart · list_mart_tables<br/>get_schema_guide ★신규<br/>JWT(aud 검증) · role 권한 · 감사로그"]
        Web["웹 채팅 (ClusterIP)<br/>Keycloak PKCE · TokenHub 호출"]
    end

    Sched -->|"KubernetesPodOperator<br/>(in-cluster 인증)"| ExtPod
    Sched -->|"Cosmos<br/>ExecutionMode.KUBERNETES"| DbtPod
    DevPay & DevIde -.->|"읽기 전용"| ExtPod
    Mongo --> ExtPod
    ExtPod -->|"staging"| PG
    DbtPod -->|"staging → mart"| PG
    PG --> MCP
    KC --> PG
    Web -->|"TLS · NetworkPolicy로<br/>이 경로만 허용"| MCP
    UI -->|"port-forward"| Web
    Web <-->|"Auth Code + PKCE"| KC
    MCP -->|"JWKS 검증"| KC
    Web <-->|"x-client-id"| TH

    style DbtPod fill:#1f2d1f,stroke:#61af6c
    style ExtPod fill:#1f2d1f,stroke:#61af6c
    style MCP fill:#1f2d3d,stroke:#61afef
```

dbt는 5차 POC에서 쓴 Cosmos를 유지하되 `ExecutionMode.KUBERNETES`로 바꾼다. Cosmos가 내부적으로
`KubernetesPodOperator`를 쓰므로 "dbt 모델 하나 = Pod 하나"가 되고, 5차에서 겪은 protobuf 충돌을
격리 venv로 우회할 필요 자체가 없어진다.

### 네트워크 / 접근 경로

모든 컴포넌트가 `poc06` 네임스페이스 안에 있고, 서로 **k8s 서비스 DNS**로 통신한다
(`postgres.poc06.svc.cluster.local` 등). 호스트 포트를 잡는 것이 없으므로 **기존 POC와 포트가
충돌할 일 자체가 없다**.

클러스터 밖에서 봐야 하는 것만 `kubectl port-forward`로 연다:

| 대상 | 접근 방법 |
|---|---|
| 웹 채팅 UI | `kubectl port-forward svc/web-chat 3001:3001 -n poc06` |
| Airflow UI | `kubectl port-forward svc/airflow-webserver 8084:8080 -n poc06` |
| Keycloak 관리 콘솔 | `kubectl port-forward svc/keycloak 8085:8080 -n poc06` |
| MCP 서버 (개발자 디버깅용) | `kubectl port-forward svc/mcp 8091:8091 -n poc06` |
| Postgres (쿼리 확인용) | `kubectl port-forward svc/postgres 55436:5432 -n poc06` |

**단, 웹 채팅의 Keycloak 로그인은 브라우저 리다이렉트가 얽힌다.** 브라우저는 클러스터 밖에
있으므로 Keycloak의 issuer URL과 redirect URI가 브라우저·서버 양쪽에서 같은 주소로 해석돼야
한다. 이 값을 `http://localhost:8085`로 통일하고, 웹 채팅 Pod에서도 같은 주소로 Keycloak에
닿도록 `hostAliases` 또는 Keycloak `KC_HOSTNAME` 설정으로 맞춘다 (4차 POC에서 이미 PKCE
리다이렉트를 다뤄봤으므로 구현 시 그 경험을 재사용한다).

---

## 3. 데이터 파이프라인

### 3-1. Extract: 화이트리스트 방식

**핵심 원칙: 필요한 필드만 명시적으로 나열해서 읽는다.** 블랙리스트(위험한 것만 제외)가 아니라
화이트리스트여야 하는 이유는, 나중에 원본에 새 민감 필드가 추가돼도 자동으로 유입되지 않기
때문이다.

MongoDB projection 단계에서부터 제한하므로, **토큰/비밀번호는 애플리케이션 메모리에조차 올라오지
않는다.**

```python
USERS_PROJECTION = {
    "id": 1, "name": 1, "email": 1,
    "signup_date": 1, "last_login_date": 1, "state": 1, "level": 1,
    # google_token, githubAccessToken, pw, image 는 의도적으로 제외 —
    # 새 필드가 원본에 추가돼도 여기 없으면 절대 안 들어온다
}
```

| 컬렉션 | 소스 | 적재 필드 |
|---|---|---|
| `pay_logs` | dev goorm_pay | userId, productId, productOwner, status, statusCode, totalPayAmount, unit, serviceType, createdAt, updatedAt |
| `products` | dev goorm_pay | id/product_id, name/product_name, price/product_price, serviceType/service_type, pricingType/pricing_type (v2/레거시 정규화) |
| `users` | dev goorm_ide | id, name, email, signup_date, last_login_date, state, level |
| `lectures` | dev goorm_ide | index, id, subject, type, contentsType, origin_channel_index, is_started, create_time |

**dev는 읽기 전용.** 테스트 데이터는 클러스터 안 MongoDB(StatefulSet)에 넣고, extract가 양쪽을 읽어 staging에
합친다. staging의 모든 테이블에 `source_env` 컬럼(`dev` | `local_test`)을 둬서 어느 쪽에서 온
데이터인지 항상 구분 가능하게 한다.

### 3-2. 테스트 데이터 (클러스터 내 MongoDB)

dev에 없어서 검증이 불가능한 케이스를 로컬에 만든다:

| 테스트 케이스 | 검증 목적 |
|---|---|
| `serviceType='ide'`인 결제 (dev는 전부 `edu`) | 강의와 매칭 안 되는 결제가 파이프라인을 깨뜨리지 않고, `dim_lecture` 조인 시 정상적으로 미매칭 처리되는지 |
| `productOwner`가 null인 결제 | null 판매자 처리 (조인에서 조용히 누락되지 않는지) |
| 환불(`CANCEL`) 후 같은 강의 재구매 | 매출 집계 시 `status` 필터가 제대로 동작하는지 |
| 같은 강의를 여러 명이 구매 | 집계/GROUP BY 정확성 |
| `users.id`가 중복인 사용자의 결제 | dedup이 없으면 매출이 2배로 뻥튀기되는 것을 재현하고, dedup 후 정상이 되는지 |

마지막 케이스는 1-4에서 실측한 실제 버그를 로컬에서 의도적으로 재현하는 것으로, dedup 로직이
진짜 효과가 있는지 증명하는 회귀 테스트가 된다.

### 3-3. dbt 프로젝트 구조 (staging → intermediate → marts)

dbt Labs 권장 3계층 구조를 따르고, marts는 비즈니스 도메인으로 나눈다. 5차 POC는 2계층
(staging/mart)이었는데, 6차에서 **intermediate 계층을 추가하는 것이 우리 데이터에 특히
중요하다**(아래 설명).

```
models/
├── staging/                             원본 1:1 대응, 가벼운 정제만
│   ├── stg_pay_logs.sql
│   ├── stg_products.sql
│   ├── stg_users.sql
│   └── stg_lectures.sql
├── intermediate/                        재사용되는 중간 처리
│   ├── int_users_deduplicated.sql
│   └── int_purchase_lecture_joined.sql
└── marts/
    ├── core/                            도메인 공통 (conformed dimension)
    │   ├── fact_purchase.sql
    │   ├── dim_user.sql
    │   └── dim_lecture.sql
    ├── finance/                         매출 도메인
    │   ├── daily_revenue.sql
    │   └── revenue_by_lecture.sql
    └── education/                       강의/강사 도메인
        ├── instructor_revenue.sql
        └── lecture_sales_summary.sql
```

**계층별 역할과 물리 형태:**

| 계층 | 역할 | materialization |
|---|---|---|
| `staging` | 원본 1:1, 타입 정리·컬럼 정제 | view |
| `intermediate` | 조인·dedup 등 재사용 로직 | view (mart가 소비만 함) |
| `marts/core` | 조회의 기준이 되는 fact/dimension | table |
| `marts/<도메인>` | 도메인별 사전 집계 | table |

### 3-3-1. intermediate 계층이 이 프로젝트에 특히 중요한 이유

우리 데이터의 두 가지 위험(1-2의 조인 함정, 1-4의 중복)은 **한 곳에서만 정의되어야 안전하다.**
mart 모델마다 조인을 다시 쓰면, 그중 하나만 틀려도 그 테이블만 조용히 잘못된 값을 낸다.

- **`int_users_deduplicated`** — `users.id` 중복 제거를 여기서만 한다.
  `ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY last_login_date DESC NULLS LAST)`로
  최신 1건만 남긴다. `dim_user`와 이후 모든 집계가 이걸 물려받으므로 fan-out에 의한 매출
  뻥튀기가 **구조적으로** 불가능해진다.
- **`int_purchase_lecture_joined`** — `pay_logs.productId = lectures.index`라는 까다로운 조인을
  여기서만 정의한다. 하위 mart는 이미 조인된 결과를 받으므로 조인을 다시 쓸 일이 없다.

### 3-3-2. 정직한 이름으로 개명

staging은 원본 이름을 유지하고(추적성), intermediate/marts에서 개명한다.

| 원본 | 개명 후 | 근거 |
|---|---|---|
| `lectures.index` | `lecture_id` | 진짜 강의 식별자 |
| `lectures.id` | `owner_user_id` | 실제로는 강사 userId |
| `lectures.subject` | `lecture_title` | |
| `pay_logs.productId` | `lecture_id` | 조인 상대와 같은 이름으로 |
| `pay_logs.userId` | `buyer_user_id` | |
| `pay_logs.productOwner` | `seller_user_id` | |
| `users.id` | `user_id` | |

개명 후에는 **LLM이 아무 문서도 안 읽고 자연스럽게 쓰는 SQL이 정답**이 된다:

```sql
FROM marts_core.fact_purchase p
JOIN marts_core.dim_lecture l ON p.lecture_id = l.lecture_id   -- 같은 이름끼리 = 정답
JOIN marts_core.dim_user    u ON p.buyer_user_id = u.user_id
```

`dim_user.user_id`에 dbt `unique` 테스트를 걸어 **dedup이 깨지면 즉시 실패**하게 한다.

**만들지 않는 것**: `dim_product`. 근거는 1-3 참고 — 조인이 0건이라 있으면 오히려 해롭다.

### 3-3-3. 스키마 배치

dbt 스키마는 계층/도메인을 반영해 나눈다. 5차 POC에서 쓴
`macros/generate_schema_name.sql` 오버라이드를 그대로 재사용한다.

| 모델 위치 | Postgres 스키마 |
|---|---|
| `staging/` | `staging` |
| `intermediate/` | `intermediate` |
| `marts/core/` | `marts_core` |
| `marts/finance/` | `marts_finance` |
| `marts/education/` | `marts_education` |

MCP 서버의 role 권한(5절)은 이 스키마 단위로 준다 — 예를 들어 `mart-viewer`에게
`marts_finance`만 열어주는 식의 통제가 자연스럽게 가능해진다. 5차까지는 스키마가 `mart` 하나뿐이라
테이블 단위로 권한을 줘야 했는데, 도메인 분리로 **권한 관리 단위가 스키마로 올라간다.**

### 3-3-4. Pod 개수 트레이드오프

KubernetesPodOperator에서는 dbt 모델 하나가 Pod 하나다(6-3). 모델이 13개이므로 기본 설정
(`TestBehavior.AFTER_EACH`)이면 run 13 + test 13 = **Pod 26개**가 되고, Pod 기동 오버헤드만
수 분이 된다.

→ **`TestBehavior.AFTER_ALL`을 쓴다.** run은 모델별 Pod을 유지해 어느 모델이 실패했는지 Airflow
그래프에서 바로 보이게 하고, 테스트는 마지막에 Pod 1개로 모아 실행한다(26 → 14개).

대가: 테스트 실패 시 "어느 모델의 어떤 테스트가 깨졌는지"가 그래프에 안 보이고 로그를 봐야 한다.
모델 실패 지점 가시성(자주 필요)은 지키고, 테스트 실패 지점 가시성(드물게 필요)을 양보하는 선택이다.

### 3-4. Airflow 공용 라이브러리 (`custom_package`)

사내 데이터 엔지니어링 레포(`goorm-data-engineering-main`)의 구조를 참고한다. 그쪽은 **DAG 파일
160개가 각각 8줄**이고 로직은 전부 `custom_package/`에 있다.

```python
# custom_dags/dag-mongo-goorm_ide-exam_logs.py — 실제 사내 레포 파일 전문
from custom_package.etl_mongo import create_dag_etl_mongo

create_dag_etl_mongo(
    source="mongo", database="goorm_ide", collection="exam_logs",
    redshift_table_name="goorm_ide.exam_logs", dag_owner="miller.yoon",
)
```

같은 구조를 우리 스택(KubernetesPodOperator + Postgres)에 맞춰 옮긴다.

```
airflow/dags/
├── custom_package/
│   ├── etl_mongo.py          extract DAG 팩토리
│   ├── slack_alarm.py        실패 알림
│   └── custom_function.py    공용 유틸 (backfill 날짜 파싱 등)
└── custom_dags/
    ├── dag-mongo-goorm_pay-pay_logs.py     ← 각 8줄
    ├── dag-mongo-goorm_pay-products.py
    ├── dag-mongo-goorm_ide-users.py
    ├── dag-mongo-goorm_ide-lectures.py
    └── dag-dbt-transform.py                 dbt 변환 (Dataset으로 트리거)
```

**가져오지 않는 것**: EMR 앱 생성/삭제, S3 temp table → Redshift COPY. 그쪽 인프라(EMR
Serverless + Redshift) 전용이라 우리에게 해당 없다.

#### 3-4-1. 컬렉션당 DAG 1개 + Dataset으로 dbt 트리거

사내 레포처럼 **컬렉션마다 독립 DAG**을 만든다. 컬렉션별로 따로 재시도하거나 특정 컬렉션만
backfill하는 것이 실제로 필요한 기능이기 때문이다.

우리는 사내 레포와 달리 dbt 모델이 **4개 staging 테이블을 모두** 소비하므로, dbt DAG은 4개
extract가 전부 끝난 뒤에 돌아야 한다. Airflow Dataset으로 연결한다:

```python
# 각 extract DAG의 마지막 task
outlets=[Dataset("postgres://staging/raw_pay_logs")]

# dbt DAG
schedule=[Dataset("postgres://staging/raw_pay_logs"),
          Dataset("postgres://staging/raw_products"),
          Dataset("postgres://staging/raw_users"),
          Dataset("postgres://staging/raw_lectures")]
```

**Airflow 2.10 이상을 쓴다.** 5차 POC에서 Airflow 2.9의 Dataset 등록 경로가 병렬 실행 중
`todr_pkey` 중복키 경합을 일으켜 Cosmos의 Dataset 방출을 꺼야 했다. 그 문제는 2.10의
`DatasetAlias`에서 해결됐으므로, 이번엔 버전을 올려 Dataset을 정상적으로 쓴다.

#### 3-4-2. `Param`으로 런타임 제어 (환경변수 탈피)

2~5차 POC는 `ETL_MODE`를 **환경변수**로 박아서 모드를 바꾸려면 재배포해야 했다. 사내 레포처럼
`Param`으로 옮겨 Airflow UI에서 트리거할 때 고르게 한다.

```python
params={
    "etl_mode": Param("incremental", type="string",
                      enum=["full_refresh", "incremental", "backfill"]),
    "backfill_start_date": Param("YYYY-MM-DD", type="string"),
    "backfill_end_date": Param("YYYY-MM-DD", type="string"),
}
```

**`backfill` 모드는 우리 설계에 없던 개념**이다 — 특정 기간만 다시 적재하는 것으로, 운영 중
데이터 문제를 발견했을 때 전체 재적재 없이 복구하는 표준 수단이다. 이번에 도입한다.

Param 값은 Jinja 템플릿으로 Pod에 전달한다:
```python
KubernetesPodOperator(
    arguments=["--etl-mode", "{{ params.etl_mode }}",
               "--start-date", "{{ params.backfill_start_date }}"],
)
```

#### 3-4-3. Slack 알람

사내 레포의 `SlackAlarm` 클래스를 Block Kit 메시지 구조까지 그대로 가져오되, **전송 방식이
다르다.** 사내는 Bot OAuth 토큰 + `chat_postMessage`이고, 우리는 Incoming Webhook을 쓴다.

| | 사내 레포 | 6차 POC |
|---|---|---|
| 인증 | Bot OAuth 토큰 | 웹훅 URL 자체가 비밀 |
| 전송 | `WebClient.chat_postMessage()` | 웹훅 URL로 HTTP POST |
| 채널 지정 | 코드에서 가능 | 웹훅 생성 시 고정 |
| Block Kit 페이로드 | — | **동일** (그대로 재사용) |

`on_failure_callback=slack.fail_msg`를 DAG에 걸고, 실패 시 DAG id·task id·시각과 **로그 바로가기
버튼**(`task_instance.log_url`)을 보낸다. 2차 POC README에서 "장애를 빠르게 감지"를 논했으면서
정작 알림 체계는 만들지 않았던 공백을 메운다.

**웹훅 미설정 시 동작**: `SLACK_WEBHOOK_URL`이 없으면 조용히 로그만 남기고 넘어간다(no-op).
알림 설정이 없다는 이유로 파이프라인이 실패하면 안 되기 때문이다. 이 fallback 경로도 테스트한다.

**웹훅 URL은 비밀정보다.** k8s Secret으로만 주입하고 git에는 절대 커밋하지 않는다(`.env`는
gitignore). 웹훅 URL을 아는 사람은 누구나 해당 채널에 글을 쓸 수 있으므로, 유출 시 채널 설정에서
폐기하고 재발급해야 한다.

#### 3-4-4. 4개뿐인데 팩토리가 과한 것 아닌가

우리는 컬렉션이 4개다. 팩토리의 진가는 사내 레포처럼 160개일 때 나온다(5차 POC에서 dbt 의존성
자동 관리가 모델 4개로는 체감되지 않았던 것과 같은 성격).

그럼에도 도입하는 이유는 **팩토리가 코드를 늘리는 게 아니라 줄이기 때문**이다. extract 로직을
컬렉션마다 복사한 스크립트 4개 대신, 팩토리 1개 + 선언 4개(각 8줄)가 된다. "5번째 컬렉션 추가가
얼마나 쉬운가"를 실제로 보여주는 것이 이 패턴의 요점이며, 그건 4개에서도 증명 가능하다.

---

## 4. LLM에게 맥락을 주는 3계층 방어

핵심 원칙: **LLM의 협조에 의존하는 방어는 마지막에 둔다.** 문서를 안 읽거나 무시해도 정답이
나오는 구조가 우선이다.

| 계층 | 방어 방식 | LLM 협조 필요? | 커버 범위 |
|---|---|---|---|
| 1. 개명 (3-3-2) | 조인해도 맞음 | ❌ 불필요 | 조인 키 오류 |
| 2. 도메인 mart (4-2) | 조인 자체가 불필요 | ❌ 불필요 | 흔한 질문 대부분 |
| 3. `get_schema_guide` (4-3) | 문서로 맥락 제공 | ⭕ 필요 | 나머지 업무 규칙 |

### 4-1. 계층 1 — 개명

3-3-2에서 설명. `pay_logs.productId`를 `lecture_id`로, `lectures.index`를 `lecture_id`로 바꾸면
LLM이 자연스럽게 쓰는 `ON p.lecture_id = l.lecture_id`가 그대로 정답이 된다.

### 4-2. 계층 2 — 도메인 mart (사전 집계)

`marts/finance/daily_revenue` 같은 집계 테이블이 있으면, "이번 달 매출 얼마야?" 같은 흔한 질문에
LLM이 **조인을 아예 쓰지 않는다.** 조인을 안 하면 조인을 틀릴 수도 없다.

3계층 dbt 구조를 도입한 것이 스타일 문제가 아니라 **정확성 문제인 이유**가 여기 있다.

단, 이 계층에는 반대 방향의 위험이 있다: **테이블이 많아질수록 LLM이 엉뚱한 테이블을 고를 확률도
올라간다.** `daily_revenue`를 써야 하는데 `revenue_by_lecture`를 쓰는 식이다. 그래서 계층 3의
스키마 가이드에 "어떤 질문에 어떤 테이블을 쓰라"는 안내를 반드시 포함한다.

### 4-3. 계층 3 — `get_schema_guide` MCP 도구

구조로 표현할 수 없는 것만 담는다:

- 각 테이블/컬럼의 업무적 의미
- **테이블 선택 가이드** — "기간별 매출은 `marts_finance.daily_revenue`, 강의별은
  `revenue_by_lecture`, 원자 단위 조회가 필요할 때만 `marts_core.fact_purchase`" (4-2의 위험 완화)
- **조인 맵** (개명했어도 명시적으로 한 번 더)
- `status='COMPLETE'`만 실매출, `CANCEL`은 환불 — 매출 집계 시 필터 필수
- `products`를 mart에 두지 않은 이유 (LLM이 "상품 테이블 없나요?" 물을 때 답이 됨)
- `source_env` 컬럼으로 dev/테스트 데이터 구분하는 법
- userId 형식이 여러 가지라 형식 파싱 금지

**가이드가 낡는 것을 막는 장치**: 가이드에 언급된 모든 `스키마.테이블.컬럼`이 실제
`information_schema`에 존재하는지 검증하는 자동 테스트를 둔다. 컬럼명을 바꾸고 가이드를 안
고치면 테스트가 깨진다. 문서와 코드가 따로 노는 전형적 문제를 구조적으로 막는다.

---

## 5. 인증 강화

### 5-1. 토큰 수신자(`aud`) 검증 — 기존 실제 구멍

3차 POC의 `verifyToken`은 `issuer`와 서명만 검증하고 `audience`를 안 본다. 즉 **realm 안의 아무
클라이언트용 토큰이나 MCP 서버에서 통과**한다(웹채팅용 토큰으로 MCP 직접 호출 가능).

→ Keycloak에 audience mapper를 추가해 MCP용 토큰에 `aud: mcp-server`를 넣고, MCP 서버가
`audience` 옵션으로 검증한다.

### 5-2. 토큰 수명 단축

액세스 토큰 수명을 5분으로 줄인다. Keycloak에 토큰 폐기(revocation) 즉시 반영 기능이 없으므로,
**노출 창(window)을 줄이는 것이 현실적인 완화책**이다. 웹 채팅은 이미 refresh token으로 자동
갱신하므로 사용자 체감 영향 없음.

이건 완전한 해결이 아니라 완화다 — 진짜 즉시 폐기가 필요하면 매 요청마다 Keycloak
introspection을 호출해야 하고, 그건 지연시간과 Keycloak 부하를 늘린다. POC 스코프에서는
트레이드오프를 문서화하고 짧은 수명을 택한다.

### 5-3. 서비스 간 통신

- MCP 서버를 **ClusterIP로만** 노출 (Ingress 없음) → 클러스터 외부에서 직접 접근 불가
- **NetworkPolicy**로 `app=web-chat` 라벨 Pod에서 오는 트래픽만 허용 — 6-2에서 실제 차단
  동작을 검증한 패턴이다. **단, Calico CNI가 전제**이며 기본 CNI에서는 아무 효과가 없다
  (6-2 참고). 클러스터 생성 명령에 `--cni=calico`가 빠지면 이 통제가 조용히 사라지므로,
  README와 Makefile에 이 옵션을 고정하고 테스트로도 검증한다.
- 그 구간도 **자체 서명 인증서로 TLS** 적용 (인증서는 k8s Secret으로 주입)

개발자가 직접 MCP를 테스트할 때는 `kubectl port-forward`를 쓴다.

### 5-4. 시크릿 관리

`.env` 평문 대신 k8s Secret으로 주입한다. 로컬 개발 편의를 위해 `.env`도 계속 지원하되,
k8s 매니페스트에는 실제 값이 들어가지 않도록 `Secret` 템플릿(`*.example`)만 커밋한다.

관리 대상 시크릿:

| 시크릿 | 쓰는 곳 | 유출 시 영향 |
|---|---|---|
| dev MongoDB URI (goorm_pay / goorm_ide) | extract Pod | 실 데이터 읽기 가능 |
| Postgres 접속 정보 (role별) | dbt Pod, MCP 서버, Keycloak | mart 데이터 접근 |
| Keycloak admin 비밀번호 | Keycloak | 인증 체계 장악 |
| TokenHub `x-client-id` | 웹 채팅 | LLM 호출 비용 전가 |
| **Slack 웹훅 URL** | Airflow | **해당 채널에 임의 발송 가능** |
| TLS 인증서/키 | MCP 서버, 웹 채팅 | 통신 복호화 |

Slack 웹훅은 토큰이 아니라 **URL 자체가 자격증명**이라 특히 주의한다. 코드·로그·커밋 어디에도
남지 않게 하고, 노출되면 채널 설정에서 폐기 후 재발급한다.

`.gitignore`와 별개로, **커밋 직전 시크릿 패턴 검사**를 붙인다(`hooks.slack.com/services/`,
`mongodb+srv://`, `-----BEGIN.*PRIVATE KEY-----` 등). 실수로 커밋되는 경로를 구조적으로 막는다.

---

## 6. k8s 배포 범위

**전부 k8s에 넣는다. docker-compose를 쓰지 않는다.**

| 컴포넌트 | k8s 리소스 |
|---|---|
| Postgres (staging/mart + Keycloak용 DB) | StatefulSet + PVC |
| MongoDB (테스트 데이터) | StatefulSet + PVC |
| Keycloak | Deployment (realm은 ConfigMap + `--import-realm`) |
| Airflow scheduler / webserver | Deployment |
| extract / dbt task | `KubernetesPodOperator`가 동적 생성 (6-3) |
| MCP 서버 | Deployment + ClusterIP |
| 웹 채팅 | Deployment + ClusterIP |

**통일해서 얻는 것:**
- `host.minikube.internal` 우회가 사라지고 전부 k8s 서비스 DNS(`postgres.poc06.svc.cluster.local`)로 통일
- **DB에도 NetworkPolicy를 걸 수 있다.** 호스트에 두면 Postgres가 클러스터 어느 Pod에서나 접근
  가능하지만, k8s 안에 넣으면 "Airflow task Pod과 MCP 서버만 Postgres 접근 허용"을 강제할 수 있다.
  5-3의 격리가 애플리케이션 계층뿐 아니라 데이터 계층까지 확장된다.
- `kubectl get pods` 한 번으로 전체 상태 파악

Airflow를 k8s에 넣는 이유는 `KubernetesPodOperator`(6-3) 때문이기도 하다. Airflow가 클러스터
안에 있어야 in-cluster 인증으로 Pod을 생성할 수 있다.

### 6-0. 리소스 예산 (실측 기반)

기존 POC들의 실제 컨테이너 메모리 사용량을 측정해 산정했다.

| 컴포넌트 | 예상 메모리 | 근거 |
|---|---|---|
| k8s 시스템 + Calico | ~700 MB | 현재 클러스터 실측 |
| Keycloak | ~620 MB | 03-mcp-poc 실측 |
| Airflow scheduler | ~680 MB | 05-dbt-poc 실측 |
| Airflow webserver | ~630 MB | 05-dbt-poc 실측 |
| MongoDB | ~150 MB | 02/05-poc 실측 |
| Postgres | ~50 MB | 03/05-poc 실측 |
| MCP + 웹채팅 (Node) | ~200 MB | 03/04-poc 기준 |
| **정상 상태 합계** | **~3.0 GB** | |
| task Pod 실행 시 순간 | +~400 MB | |

**전제 조건 두 가지:**
1. `minikube start --memory=6144` (기본 4GB로는 빠듯함)
2. **예전 POC docker-compose 스택을 내린다.** 현재 01~05번 스택이 유휴 상태로 약 3.5 GB를
   점유 중이며, Docker Desktop 총량이 7.75 GB라 이걸 안 내리면 6 GB를 minikube에 줄 수 없다.
   06이 이들을 대체하므로 `docker compose down`으로 정리한다.

### 6-1. Keycloak의 DB 의존성 (신규 작업)

Keycloak은 프로덕션 모드에서 외부 DB를 요구한다. 별도 인스턴스를 띄우지 않고 **같은 Postgres
StatefulSet 안에 `keycloak` 데이터베이스를 따로 만들어** 사용한다(`poc_mart`와 분리). init
스크립트에서 두 DB를 함께 생성한다.

기동 순서는 readiness probe로 처리한다: Postgres Ready → Keycloak Ready → 앱/Airflow.

### 6-2. 검증된 실행 환경 (2026-08-05 실측)

설계에 넣기 전에 **모든 전제조건을 실제로 실행해서 확인**했다. 아래는 추정이 아니라 실측 결과다.

| 항목 | 결과 |
|---|---|
| minikube (docker driver, k8s v1.35.1) | ✅ 기동 |
| `minikube docker-env`로 로컬 이미지 빌드 → `imagePullPolicy: Never`로 Pod 실행 | ✅ 동작 (`pymongo 4.8.0` 출력 확인) |
| Pod → 호스트 서비스 (`host.minikube.internal:55434`) | ✅ 접속 (전부 k8s로 옮기며 불필요해졌지만, dev MongoDB 접근 경로 확보 차원에서 유효) |
| **기본 CNI에서 NetworkPolicy** | ❌ **강제되지 않음** |
| **Calico CNI에서 NetworkPolicy** | ✅ 강제됨 |

**기본 CNI의 NetworkPolicy 미적용은 이 설계를 바꾼 발견이다.** deny-all 정책을 적용한 상태에서도
접속이 그대로 성공했다(`10.244.0.5:80 open`). 즉 매니페스트는 API 서버가 받아들이지만 아무 효과가
없다. 이걸 모르고 진행했다면 "네트워크 격리했다"는 **거짓 보안 주장**을 문서에 남길 뻔했다.

→ **클러스터는 반드시 `minikube start --cni=calico`로 생성한다.** Calico 적용 후 동일 실험 재현:

| 조건 | 결과 |
|---|---|
| 정책 없음 (대조군) | `open` |
| deny-all 적용 | `Connection timed out` |
| `app=web-chat` 라벨만 허용 → 허용 라벨로 접속 | `open` |
| `app=web-chat` 라벨만 허용 → 다른 라벨로 접속 | `Connection timed out` |

마지막 두 줄이 5-3에서 쓸 실제 패턴이며, 실측으로 동작을 확인했다.

### 6-3. KubernetesPodOperator로 전환

2~5차 POC는 `BashOperator`로 `python -m extract...`를 실행했다. 6차에서는
`KubernetesPodOperator`로 바꿔 **task마다 독립 컨테이너 이미지**를 쓴다.

**이걸 하는 실질적 이유**는 5차 POC에서 실제로 겪은 문제다. Airflow 이미지 하나에 dbt를 함께
설치했더니 `protobuf<6`(Airflow의 google-cloud 계열) vs `protobuf>=6`(dbt-core)가 충돌해 DAG
파싱 자체가 실패했고, Cosmos의 격리 venv로 **우회**했었다. KubernetesPodOperator는 이 문제를
우회가 아니라 **구조적으로 제거**한다 — 서로 다른 이미지는 애초에 같은 파이썬 환경을 공유하지
않는다.

| | BashOperator (2~5차) | KubernetesPodOperator (6차) |
|---|---|---|
| 의존성 | 이미지 하나에 전부 → 충돌 가능 | task별 이미지 → 충돌 불가능 |
| 리소스 제한 | 없음 | Pod마다 `resources.limits` |
| 격리 | 같은 worker의 자원 공유 | 완전 격리 |

**이미지 구성**: `poc06-extract`(pymongo+sqlalchemy), `poc06-dbt`(dbt-postgres) 2개로 나눈다.
`minikube docker-env`로 빌드하고 `imagePullPolicy: Never`를 쓴다(레지스트리 불필요 — 6-2에서 검증).

**시크릿 주입**: dev Mongo URI, Postgres DSN은 k8s Secret으로 만들어 `env_from`으로 Pod에 주입한다
(`.env` 평문 파일을 컨테이너에 마운트하지 않는다).

### 6-4. 클러스터 밖 의존성

전부 k8s로 옮겼지만 두 가지는 여전히 클러스터 밖에 있다:

| 대상 | 접근 방법 |
|---|---|
| dev MongoDB (goorm_pay / goorm_ide) | extract Pod에서 외부 네트워크로 직접 접속. 접속 문자열은 k8s Secret |
| TokenHub (사내 LLM 게이트웨이) | 웹 채팅 Pod에서 HTTPS로 호출 |

둘 다 우리가 통제하는 대상이 아니므로 k8s로 가져올 수 없다. NetworkPolicy에서 egress를 막지
않도록 주의한다(egress 정책을 쓸 경우 이 두 경로를 명시적으로 허용).

---

## 7. 에러 처리

기존 POC의 정책을 승계하되, 이번에 새로 생기는 실패 유형을 추가한다:

| 상황 | 처리 |
|---|---|
| dev Mongo 연결 실패 | extract 태스크 실패, Airflow에서 재시도 |
| 화이트리스트에 없는 필드 요청 | 애초에 읽지 않으므로 발생 불가 |
| `dim_user` 중복 발생 | dbt `unique` 테스트 실패 → 파이프라인 중단 |
| 스키마 가이드가 실제 스키마와 불일치 | 전용 테스트 실패 |
| MCP 토큰 `aud` 불일치 | 403 |
| MCP 토큰 만료 | 401 → 웹 채팅이 refresh 후 재시도 |
| MCP tool 에러(권한 거부 등) | 정상 tool 결과로 LLM에 전달(4차 POC 정책 승계) |
| TokenHub 실패 | 502, 상세는 서버 로그에만 |

---

## 8. 테스트 범위

1~5차와 동일하게 smoke-level. 단, 이번 POC의 핵심 주장을 실제로 검증하는 테스트는 반드시 포함:

- **조인 정확성**: `marts_core.fact_purchase` → `dim_lecture` 조인이 실제로 19건 매칭되는지
  (0건이면 실패 — 1-2의 함정에 빠졌다는 뜻)
- **dedup**: `dim_user.user_id` 유일성 (dbt `unique` 테스트)
- **dedup 회귀**: 중복 user의 결제(3-2 테스트 데이터)가 매출을 2배로 만들지 않는지 —
  `int_users_deduplicated`를 우회하면 깨지도록 작성
- **도메인 mart 정합성**: `marts_finance.daily_revenue`의 합계가 `marts_core.fact_purchase`를
  직접 집계한 값과 일치하는지 (사전 집계가 원자 데이터와 어긋나면 LLM에게 서로 다른 답을 주게 됨)
- **화이트리스트**: staging/marts 어디에도 `google_token`, `githubAccessToken`, `pw` 컬럼이
  **존재하지 않는지** 검증
- **스키마 가이드 최신성**: 가이드가 언급한 모든 `스키마.테이블.컬럼`이 실제 DB에 존재하는지
- **`aud` 검증**: 다른 클라이언트용 토큰으로 MCP 호출 시 거부되는지
- **role 권한**: `mart-viewer`가 허용되지 않은 스키마(예: `marts_core`) 조회 시 거부되는지
- **k8s 통신**: 웹채팅 Pod → MCP Pod 호출이 되는지
- **NetworkPolicy 실효성**: 허용 라벨이 아닌 Pod에서 MCP/Postgres 접근 시 **실제로 차단되는지**.
  단순히 매니페스트가 `apply` 되는 것만 확인하면 안 된다 — 기본 CNI에서는 apply가 성공해도
  차단이 안 되기 때문이다(6-2). 반드시 "허용 Pod은 통하고 미허용 Pod은 막힌다"는 A/B로 검증한다.
- **KubernetesPodOperator**: extract/dbt task가 각각 별도 Pod으로 뜨고 로그가 Airflow에
  수집되는지
- **DAG 팩토리**: 선언 파일 하나 추가로 새 컬렉션 DAG이 생성되는지 (팩토리의 존재 이유를
  증명하는 테스트)
- **Dataset 연결**: extract DAG 4개가 모두 끝나야 dbt DAG이 트리거되는지, 3개만 끝났을 땐
  트리거되지 않는지
- **`Param` 런타임 제어**: `etl_mode=backfill` + 날짜를 UI에서 넘겼을 때 Pod에 그 값이 전달되고
  해당 기간만 적재되는지
- **Slack 알람 양쪽 경로**: (a) 웹훅 설정 시 실패하면 실제로 메시지가 가는지, (b) **웹훅
  미설정 시 파이프라인이 실패하지 않고 로그만 남기는지**. (b)가 더 중요하다 — 알림 설정이
  없다는 이유로 파이프라인이 죽으면 안 된다

---

## 9. 1~5차 POC와의 관계

`06-poc/`는 기존 POC들을 **복사해서 통합**한다(런타임 의존 아님). 06이 독립적으로 완결되며,
기존 POC 디렉터리는 각 단계의 기록으로 그대로 보존한다.

| 출처 | 가져오는 것 | 이번에 바뀌는 것 |
|---|---|---|
| 02-airflow-poc | DAG 구조, extract 패턴 | BashOperator → KubernetesPodOperator, Airflow가 k8s로, DAG 팩토리·Param·Slack 알람 추가 |
| 03-mcp-poc | MCP 서버(TS), Keycloak realm, role별 Postgres 권한, 감사 로그 | `aud` 검증 추가, 토큰 5분, `get_schema_guide` 도구 추가 |
| 04-web-chat-poc | 웹 채팅 백엔드, TokenHub 클라이언트, MCP 브릿지, PKCE 로그인 | k8s 배포, MCP 호출이 TLS+NetworkPolicy 경유 |
| 05-dbt-poc | dbt 프로젝트 뼈대, Cosmos 통합, incremental lookback, `generate_schema_name` 오버라이드 | mock → 실데이터, 2계층(staging/mart) → 3계층+도메인, 개명/dedup 추가, Cosmos가 KUBERNETES 모드 + `TestBehavior.AFTER_ALL` |

---

## 10. 알려진 스코프 한계

- 토큰 즉시 폐기 불가 (5분 수명으로 완화, 5-2 참고)
- mTLS 아님 — 자체 서명 TLS + NetworkPolicy 조합
- **NetworkPolicy는 Calico CNI 전제** — 기본 CNI로 클러스터를 만들면 이 통제가 조용히 사라진다(6-2)
- `dim_product` 없음 (의도적, 1-3 참고). 향후 `products`와 매칭되는 결제가 dev에 생기면 재검토
- 스키마 가이드는 사람이 작성 — 자동 생성이 아니라 최신성 테스트로만 보호
- dev 데이터 20건 규모라 성능 특성은 검증 불가
- 이미지를 `minikube docker-env`로 빌드하므로 레지스트리를 쓰지 않는다 — 실제 운영에서는
  레지스트리 push/pull과 이미지 태그 전략이 추가로 필요하다
- **단일 노드 클러스터** — 고가용성, 노드 장애, Pod 재스케줄링은 검증 불가. Postgres/Mongo도
  StatefulSet이지만 복제본 1개라 실질적으로는 단일 인스턴스다
- **메모리 예산이 빠듯하다**(6-0) — 기존 POC 스택을 내리지 않으면 클러스터가 안 뜬다. Airflow
  webserver를 빼면 ~630 MB를 아낄 수 있으나 DAG 그래프를 눈으로 못 봐서 유지한다
- Keycloak을 프로덕션 모드로 띄우되 TLS는 클러스터 내부 통신에만 적용 — 실제 운영이라면
  Keycloak 자체도 인증서와 정식 hostname 설정이 필요하다
- **도메인 mart가 데이터에 비해 과할 수 있다** — pay_logs 20건에 도메인 2개·집계 테이블 4개는
  구조 학습 목적이 크다. 실제로는 도메인이 늘어나고 데이터가 쌓인 뒤에야 이 구조의 값어치가
  드러난다(5차 POC에서 dbt 의존성 관리의 진가가 모델 4개로는 안 보였던 것과 같은 성격)
- **테스트 실패 지점 가시성 양보**(3-3-4) — `TestBehavior.AFTER_ALL`이라 어느 모델의 테스트가
  깨졌는지는 Airflow 그래프가 아니라 로그를 봐야 안다
- **Airflow 2.10 이상 필수**(3-4-1) — Dataset 기반 DAG 연결을 쓰므로 2.9의 Dataset 경합
  버그(5차 POC에서 실측)를 피하려면 버전을 올려야 한다. 2.9로 내려가면 extract→dbt 연결을
  다른 방식(TriggerDagRunOperator 등)으로 바꿔야 한다
- **DAG 팩토리의 값어치도 규모에 비례한다**(3-4-4) — 컬렉션 4개에서는 "선언 파일이 짧다"는 것
  이상을 보여주기 어렵다. 사내 레포처럼 160개가 되어야 진짜 효과가 드러난다
- **Slack 알람은 실패 알림만** — 성공 알림, 지연(SLA) 알림, 데이터 품질 경고(dbt 테스트 실패
  시 별도 알림) 등은 이번 범위 밖이다. 사내 레포의 `SlackAlarm`에는 `success_msg`도 있으나
  매 실행마다 알림이 오면 알림 피로도가 커져 실패만 보낸다
