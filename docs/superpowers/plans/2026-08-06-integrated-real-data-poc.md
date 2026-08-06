# 6차 POC: 실데이터 통합 + 인증 강화 + 전체 k8s 배포 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 1~5차 POC를 `06-poc/` 하나로 통합하고, 실제 dev MongoDB 데이터를 화이트리스트 방식으로
적재해 dbt 3계층으로 변환한 뒤, MCP + 웹채팅까지 전부 minikube에 배포한다.

**Architecture:** 모든 컴포넌트가 minikube 네임스페이스 `poc06` 안에서 동작한다(docker-compose
없음). Airflow가 `KubernetesPodOperator`로 extract/dbt를 각각 독립 Pod으로 실행하고, dbt는
staging → intermediate → marts(core/finance/education) 3계층으로 변환하며 **조인 함정을 유발하는
컬럼명을 정직하게 개명**한다. MCP 서버는 `get_schema_guide` 도구로 업무 맥락을 제공하고,
NetworkPolicy(Calico)와 자체 서명 TLS로 격리된다.

**Tech Stack:** minikube(Calico CNI), Kubernetes, Airflow 2.10+, `apache-airflow-providers-cncf-kubernetes`,
astronomer-cosmos(ExecutionMode.KUBERNETES), dbt-postgres, Alembic, PyMongo, SQLAlchemy,
Postgres 16, MongoDB 7, Keycloak 25, TypeScript(MCP 서버/웹채팅), pytest, vitest.

## Global Constraints

스펙(`docs/superpowers/specs/2026-08-05-integrated-real-data-poc-design.md`)에서 그대로 가져온
프로젝트 전역 요구사항. **모든 태스크의 요구사항에 암묵적으로 포함된다.**

- 새 디렉터리 `06-poc/`. 1~5차 POC 디렉터리는 **읽기만 하고 수정하지 않는다**(각 단계의 기록으로 보존).
- **docker-compose를 쓰지 않는다.** 모든 컴포넌트가 k8s 네임스페이스 `poc06` 안에 있다.
- **클러스터는 반드시 `minikube start --cpus=2 --memory=6144 --cni=calico`로 생성한다.**
  `--cni=calico`가 빠지면 NetworkPolicy가 조용히 무효화된다(실측 확인됨).
- 이미지는 `eval $(minikube docker-env)` 후 빌드하고 `imagePullPolicy: Never`를 쓴다(레지스트리 없음).
- 이미지명: `poc06-extract:latest`, `poc06-dbt:latest`, `poc06-mcp:latest`, `poc06-web:latest`.
- Postgres 데이터베이스 3개: `poc_mart`(staging/mart), `keycloak`, `airflow`.
- Postgres 스키마 5개: `staging`, `intermediate`, `marts_core`, `marts_finance`, `marts_education`.
- **화이트리스트 원칙**: MongoDB projection에 명시한 필드만 읽는다. `google_token`,
  `githubAccessToken`, `pw`, `image`는 어떤 경로로도 읽지 않는다.
- **dev MongoDB는 읽기 전용.** 절대 쓰기 작업을 하지 않는다. 테스트 데이터는 클러스터 내 MongoDB에만 넣는다.
- staging 모든 테이블에 `source_env` 컬럼(`dev` | `local_test`)을 둔다.
- **컬럼 개명 (정확히 이대로)**:
  - `lectures.index` → `lecture_id`
  - `lectures.id` → `owner_user_id`
  - `lectures.subject` → `lecture_title`
  - `pay_logs.productId` → `lecture_id`
  - `pay_logs.userId` → `buyer_user_id`
  - `pay_logs.productOwner` → `seller_user_id`
  - `users.id` → `user_id`
- **`dim_product`를 만들지 않는다.** `products`는 `pay_logs`와 0/20 매칭이라 존재하면 해롭다.
- `dim_user`는 `last_login_date` 최신 1건만 남긴다(중복 실재 → 매출 2배 뻥튀기 방지).
- Airflow **2.10 이상**(2.9의 Dataset 경합 버그 회피).
- Cosmos: `ExecutionMode.KUBERNETES` + `TestBehavior.AFTER_ALL`.
- MCP 토큰: `aud` 검증 필수, 액세스 토큰 수명 5분.
- 시크릿은 k8s Secret으로만 주입. `.env`와 실제 값은 **절대 커밋하지 않는다**.
- Slack 웹훅 미설정 시 파이프라인이 실패하면 안 된다(no-op fallback).

## 사전 조건 (Task 1 시작 전 확인)

```bash
# 1) 기존 POC compose 스택을 내린다 (약 3.5 GB 확보 — 안 하면 클러스터가 안 뜬다)
for d in 01-script-PoC 02-airflow-poc 03-mcp-poc 04-web-chat-poc 05-dbt-poc; do
  (cd "$d" 2>/dev/null && docker compose down 2>/dev/null || true)
done

# 2) 클러스터 재생성 (Calico 필수)
minikube delete
minikube start --cpus=2 --memory=6144 --cni=calico
kubectl wait --for=condition=Ready node/minikube --timeout=300s
```

## 파일 구조

```
06-poc/
├── Makefile                          전체 기동/빌드/배포 명령
├── .env.example                      시크릿 템플릿 (실제 값 없음)
├── .gitignore
├── pyproject.toml                    extract/dbt 파이썬 의존성
├── scripts/
│   └── check_secrets.sh              커밋 전 시크릿 패턴 검사
├── k8s/
│   ├── 00-namespace.yaml
│   ├── 01-secrets.example.yaml       Secret 템플릿
│   ├── 10-postgres.yaml              StatefulSet + PVC + Service + init ConfigMap
│   ├── 11-mongo.yaml                 StatefulSet + PVC + Service
│   ├── 20-keycloak.yaml              Deployment + Service + realm ConfigMap
│   ├── 30-airflow-rbac.yaml          ServiceAccount + Role + RoleBinding (Pod 생성 권한)
│   ├── 31-airflow.yaml               scheduler + webserver Deployment
│   ├── 40-mcp.yaml                   Deployment + ClusterIP Service
│   ├── 41-web-chat.yaml              Deployment + ClusterIP Service
│   └── 50-networkpolicy.yaml         MCP/Postgres 접근 제한
├── extract/                          설정 주도 extract (컬렉션마다 스크립트 X)
│   ├── __init__.py
│   ├── __main__.py                   CLI 진입점
│   ├── config.py                     CollectionConfig + COLLECTIONS 레지스트리 (화이트리스트)
│   ├── db.py                         Mongo/PG 연결, watermark
│   └── runner.py                     범용 extract 드라이버
├── mart/
│   ├── alembic.ini
│   └── alembic/
│       ├── env.py
│       └── versions/0001_initial_schema.py
├── seed/
│   └── seed_test_data.py             클러스터 내 Mongo에 테스트 케이스 삽입
├── airflow/dags/
│   ├── custom_package/
│   │   ├── __init__.py
│   │   ├── slack_alarm.py            Incoming Webhook + no-op fallback
│   │   ├── custom_function.py        backfill 날짜 파싱 등 공용 유틸
│   │   └── etl_mongo.py              extract DAG 팩토리
│   └── custom_dags/
│       ├── dag-mongo-goorm_pay-pay_logs.py      각 8줄
│       ├── dag-mongo-goorm_pay-products.py
│       ├── dag-mongo-goorm_ide-users.py
│       ├── dag-mongo-goorm_ide-lectures.py
│       └── dag-dbt-transform.py                 Dataset으로 트리거
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── macros/generate_schema_name.sql
│   └── models/
│       ├── sources.yml
│       ├── staging/{stg_pay_logs,stg_products,stg_users,stg_lectures}.sql + schema.yml
│       ├── intermediate/{int_users_deduplicated,int_purchase_lecture_joined}.sql + schema.yml
│       └── marts/
│           ├── core/{fact_purchase,dim_user,dim_lecture}.sql + schema.yml
│           ├── finance/{daily_revenue,revenue_by_lecture}.sql + schema.yml
│           └── education/{instructor_revenue,lecture_sales_summary}.sql + schema.yml
├── docker/
│   ├── Dockerfile.extract
│   ├── Dockerfile.dbt
│   └── Dockerfile.airflow
├── mcp/                              03-mcp-poc 복사 + 개조
│   ├── src/{app,auth,db,server,tools,audit,sqlGuard,schemaGuide}.ts
│   ├── schema-guide.md               업무 맥락 문서
│   └── tests/
├── web/                              04-web-chat-poc 복사 + 개조
│   └── src/{app,config,oidc,session,tokenhub,mcpBridge,chatHandler}.ts
├── tests/                            파이썬 테스트 (extract, custom_package)
└── README.md
```

---

### Task 1: 프로젝트 스캐폴딩 + 시크릿 가드

**Files:**

- Create: `06-poc/pyproject.toml`
- Create: `06-poc/.gitignore`
- Create: `06-poc/.env.example`
- Create: `06-poc/scripts/check_secrets.sh`

**Interfaces:**

- Produces: 파이썬 의존성 정의(extract/dbt/test), gitignore로 `.env`/`*.key`/`secrets*.yaml` 차단,
  `.env.example`(실제 값 없는 템플릿), `scripts/check_secrets.sh`(커밋 전 시크릿 패턴 스캔).
- Consumes: 없음 (최초 태스크).

- [x] **Step 1: `pyproject.toml` 작성** — 05-dbt-poc의 것을 기반으로, `sqlalchemy<2.0`(Airflow
      호환), `pymongo>=4.8`, `dbt-postgres>=1.7,<2.0`, `alembic>=1.13`, `python-dotenv>=1.0`,
      dev: `pytest>=8.0`, `pyyaml>=6.0`. `[tool.pytest.ini_options] pythonpath = ["."]`.

- [x] **Step 2: `.gitignore` 작성** — 최소한 다음을 차단:

  ```
  .env
  *.key
  *.crt
  *.pem
  k8s/01-secrets.yaml          # .example 만 커밋
  k8s/**/secrets*.yaml
  __pycache__/
  dbt/target/
  dbt/logs/
  *.egg-info/
  ```

- [x] **Step 3: `.env.example` 작성** — 실제 값 없는 템플릿. 스펙 5-4의 시크릿 목록을 키로:

  ```
  # dev MongoDB (읽기 전용) — 실제 값은 ~/.mcp.json 참조, 절대 커밋 금지
  MONGO_URI_GOORM_PAY=mongodb+srv://<user>:<pass>@<host>/goorm_pay?readPreference=secondary
  MONGO_URI_GOORM_IDE=mongodb+srv://<user>:<pass>@<host>/goorm_ide?readPreference=secondary
  # 클러스터 내 테스트 Mongo (k8s 서비스 DNS)
  MONGO_URI_LOCAL=mongodb://mongo.poc06.svc.cluster.local:27017/test_data
  POSTGRES_DSN=postgresql+psycopg2://poc:poc@postgres.poc06.svc.cluster.local:5432/poc_mart
  MART_READER_ENGINEER_PASSWORD=
  MART_READER_VIEWER_PASSWORD=
  KEYCLOAK_ADMIN_PASSWORD=
  TOKENHUB_CLIENT_ID=
  SLACK_WEBHOOK_URL=
  ```

- [x] **Step 4: `scripts/check_secrets.sh` 작성** — 스테이징된 파일에서 시크릿 패턴을 찾으면
      non-zero로 종료. 스펙 5-4에서 명시한 패턴 사용:
  ```bash
  #!/usr/bin/env bash
  set -euo pipefail
  # git diff --cached 는 경로를 저장소 루트 기준으로 반환하므로 루트로 이동한다
  # (안 그러면 서브디렉터리에서 실행 시 [ -f "$f" ] 가 전부 실패해 검사가 조용히 스킵됨 — 실제로 겪음).
  cd "$(git rev-parse --show-toplevel)"
  PATTERNS='hooks\.slack\.com/services/|mongodb\+srv://[^<]|-----BEGIN [A-Z ]*PRIVATE KEY-----'
  files=$(git diff --cached --name-only --diff-filter=ACM || true)
  hit=0
  for f in $files; do
    [ -f "$f" ] || continue
    case "$f" in *.example|*.md) continue;; esac
    if grep -nEI "$PATTERNS" "$f"; then
      echo "⚠️  시크릿 패턴 발견: $f" >&2; hit=1
    fi
  done
  [ "$hit" -eq 0 ] && echo "✓ 시크릿 없음" || exit 1
  ```
  `chmod +x`. 스캐너 자신의 주석에 `hooks.slack.com/services/` 같은 매칭 문자열을 넣으면
  자기 자신을 오탐하므로, 주석은 매칭 안 되게 표현한다(예: `/services/` 제외).

**Verification:**

- [x] `bash scripts/check_secrets.sh` 가 시크릿 없는 상태에서 `✓ 시크릿 없음` 출력하고 exit 0.
- [x] 임시로 `mongodb+srv://a:b@c` 를 스테이징한 파일에 넣으면 exit 1 나는지 확인 후 되돌린다.
- [x] `git check-ignore .env` 가 `.env` 를 출력(무시됨 확인).

---

### Task 2: k8s 네임스페이스 + Secret 템플릿

**Files:**

- Create: `06-poc/k8s/00-namespace.yaml`
- Create: `06-poc/k8s/01-secrets.example.yaml`

**Interfaces:**

- Produces: 네임스페이스 `poc06`. `Secret/poc06-secrets`(env), `Secret/poc06-tls`(TLS) 템플릿.
  실제 `01-secrets.yaml`은 `.example`을 복사해 값 채워 만들며 gitignore됨(Task 1).
- Consumes: 없음.

- [x] **Step 1: `00-namespace.yaml`** — `apiVersion: v1, kind: Namespace, metadata.name: poc06`.

- [x] **Step 2: `01-secrets.example.yaml`** — `stringData`로 스펙 5-4의 모든 키를 빈 값/플레이스홀더로:
  ```yaml
  apiVersion: v1
  kind: Secret
  metadata: { name: poc06-secrets, namespace: poc06 }
  type: Opaque
  stringData:
    MONGO_URI_GOORM_PAY: "REPLACE_ME"
    MONGO_URI_GOORM_IDE: "REPLACE_ME"
    MONGO_URI_LOCAL: "mongodb://mongo:27017/test_data"
    POSTGRES_DSN: "postgresql+psycopg2://poc:poc@postgres:5432/poc_mart"
    MART_READER_ENGINEER_PASSWORD: "REPLACE_ME"
    MART_READER_VIEWER_PASSWORD: "REPLACE_ME"
    KEYCLOAK_ADMIN_PASSWORD: "REPLACE_ME"
    TOKENHUB_CLIENT_ID: "REPLACE_ME"
    SLACK_WEBHOOK_URL: "" # 미설정 시 no-op (스펙 3-4-3)
  ```
  클러스터 내부 DNS 단축명(`postgres`, `mongo`)을 쓴다 — 같은 네임스페이스라 FQDN 불필요.

**Verification:**

- [x] `kubectl apply -f k8s/00-namespace.yaml` 후 `kubectl get ns poc06` 가 Active.
- [x] `01-secrets.example.yaml` 에 실제 자격증명이 없는지 `bash scripts/check_secrets.sh` 로 확인
      (`.example`은 스캔에서 제외되지만, 육안으로도 `REPLACE_ME`만 있는지 확인).

---

### Task 3: Postgres StatefulSet (DB 3개 + 스키마 5개 + role)

**Files:**

- Create: `06-poc/k8s/10-postgres.yaml`

**Interfaces:**

- Produces: `StatefulSet/postgres`(PVC 1Gi), `Service/postgres`(ClusterIP, 5432),
  `ConfigMap/postgres-init`(DB `poc_mart`/`keycloak`/`airflow` 생성). Alembic(Task 5)이 스키마·role을
  올리므로 여기서는 **DB 생성까지만**.
- Consumes: `poc06` 네임스페이스(Task 2).

- [x] **Step 1: init ConfigMap** — `docker-entrypoint-initdb.d`에 마운트할 SQL:

  ```sql
  CREATE DATABASE keycloak;
  CREATE DATABASE airflow;
  -- poc_mart 는 POSTGRES_DB 로 자동 생성. 스키마/role 은 Alembic(Task 5)이 담당.
  ```

- [x] **Step 2: StatefulSet** — `postgres:16`, env `POSTGRES_USER/PASSWORD=poc`, `POSTGRES_DB=poc_mart`,
      `volumeClaimTemplates`(1Gi, 기본 StorageClass — 6-2에서 존재 확인됨), init ConfigMap을
      `/docker-entrypoint-initdb.d`에 마운트, `readinessProbe: exec pg_isready -U poc`.

- [x] **Step 3: Service** — headless 불필요(복제본 1). `ClusterIP`, port 5432.

**Verification:**

- [x] `kubectl apply -f k8s/10-postgres.yaml -n poc06` 후 Pod Running·Ready.
- [x] `kubectl exec sts/postgres -n poc06 -- psql -U poc -l` 에 `poc_mart`,`keycloak`,`airflow` 존재.

---

### Task 4: MongoDB StatefulSet + 테스트 데이터 seed

**Files:**

- Create: `06-poc/k8s/11-mongo.yaml`
- Create: `06-poc/seed/seed_test_data.py`

**Interfaces:**

- Produces: `StatefulSet/mongo`(PVC 1Gi), `Service/mongo`(27017). `seed_test_data.py`가 클러스터 내
  Mongo `test_data` DB에 스펙 3-2의 5개 테스트 케이스를 삽입.
- Consumes: `poc06` 네임스페이스. **dev Mongo는 건드리지 않는다**(읽기 전용 원칙).

- [x] **Step 1: `11-mongo.yaml`** — `mongo:7`, `volumeClaimTemplates`(1Gi), `Service` 27017,
      `readinessProbe: exec mongosh --eval "db.adminCommand('ping')"`.

- [x] **Step 2: `seed_test_data.py`** — 스펙 3-2 표의 5개 케이스를 `pay_logs`/`users`/`lectures`에
      삽입. 각 문서에 실데이터와 구분되는 `_id` 접두어(`test_`)를 준다. 반드시 포함할 케이스:
  - `serviceType='ide'` 결제 1건 (dev는 전부 edu)
  - `productOwner=None` 결제 1건
  - `CANCEL` 후 같은 `productId` 재구매(`COMPLETE`) 2건
  - 같은 `productId`를 서로 다른 `userId` 2명이 구매
  - **`users.id` 중복 2건**(같은 user_id, 다른 `last_login_date`) + 그 user의 결제 1건
    → dedup 회귀 테스트(스펙 8)의 입력이 됨
  - 위 결제들의 `productId`에 대응하는 `lectures` 문서(`index`=productId, `id`=owner)도 삽입해
    조인이 실제로 성립하게 한다.
    `MONGO_URI_LOCAL` 환경변수로 접속. `if __name__ == "__main__"` 진입점.

**Verification:**

- [x] `kubectl apply -f k8s/11-mongo.yaml -n poc06` 후 Ready.
- [x] `kubectl port-forward svc/mongo 27021:27017 -n poc06` + `MONGO_URI_LOCAL=mongodb://localhost:27021/test_data uv run python -m seed.seed_test_data` 실행 → 삽입 건수 로그.
- [x] `mongosh`로 `db.pay_logs.countDocuments({_id: /^test_/})` 가 기대 건수와 일치.

---

### Task 5: Alembic 마이그레이션 (staging + intermediate/marts 스키마 + role)

**Files:**

- Create: `06-poc/mart/alembic.ini`
- Create: `06-poc/mart/alembic/env.py`
- Create: `06-poc/mart/alembic/__init__.py`
- Create: `06-poc/mart/alembic/versions/__init__.py`
- Create: `06-poc/mart/alembic/versions/0001_initial_schema.py`

**Interfaces:**

- Produces: 스키마 `staging`/`intermediate`/`marts_core`/`marts_finance`/`marts_education` 생성,
  staging 테이블 4개(`raw_pay_logs`/`raw_products`/`raw_users`/`raw_lectures`, 각 `source_env` 컬럼 포함),
  `mart.pipeline_state`(watermark+skipped_count), role `mart_reader_engineer`/`mart_reader_viewer`,
  `mart_writer`. **mart 테이블(fact/dim)은 dbt가 소유하므로 여기서 안 만든다** — 스키마만 생성.
- Consumes: Postgres(Task 3).

- [x] **Step 1: `alembic.ini` + `env.py`** — 05-dbt-poc의 것을 복사. `env.py`는 `POSTGRES_DSN`을
      환경변수에서 읽는다(05와 동일).

- [x] **Step 2: `0001_initial_schema.py`** — 05-dbt-poc의 0001을 기반으로 확장:
  - `CREATE SCHEMA IF NOT EXISTS` × 6 (`staging`, `intermediate`, `marts_core`, `marts_finance`,
    `marts_education`, 그리고 `pipeline_state`를 담을 `mart` 또는 `staging`에 배치 — 05처럼 `mart` 유지).
  - staging 4개 테이블. 각각 원본 컬럼명 유지(`product_id`,`user_id`,`product_owner`,`status`,
    `total_pay_amount`,`unit`,`service_type`,`created_at`,`updated_at` 등) + **`source_env TEXT NOT NULL`**.
    `raw_lectures`는 `index`,`id`,`subject`,`type`,`contents_type`,`origin_channel_index`,`is_started`,`create_time`.
    `raw_products`는 정규화된 형태(`product_code`,`name`,`service_type`,`price`,`pricing_type`).
  - `pipeline_state`(`collection_name` PK, `last_extracted_at` nullable, `skipped_count` default 0).
  - role 3개 생성 + GRANT. `mart_reader_engineer`는 `marts_core`/`marts_finance`/`marts_education`
    전체 SELECT, `mart_reader_viewer`는 `marts_finance`만 SELECT(스펙 3-3-3의 스키마 단위 권한 시연).
    `mart_writer`는 staging/intermediate/marts*\* INSERT/UPDATE + `CREATE ON SCHEMA marts*\*`
    (dbt가 테이블 생성하려면 필요 — 05-dbt-poc 0001과 동일 패턴). role 비밀번호는 env override 가능.

**Verification:**

- [x] `kubectl port-forward svc/postgres 55436:5432 -n poc06` + `POSTGRES_DSN=...localhost:55436/poc_mart uv run alembic -c mart/alembic.ini upgrade head`.
- [x] `\dn` 에 6개 스키마, `\dt staging.*` 에 4개 테이블, `\du` 에 role 3개.
- [x] `downgrade base` → `upgrade head` 재실행이 깨끗이 되는지(재현성).

---

### Task 6: Extract — 설정 주도 화이트리스트

**Files:**

- Create: `06-poc/extract/__init__.py`
- Create: `06-poc/extract/config.py`
- Create: `06-poc/extract/db.py`
- Create: `06-poc/extract/runner.py`
- Create: `06-poc/extract/__main__.py`

**Interfaces:**

- Produces: `python -m extract --collection <name> --etl-mode <mode> [--start-date --end-date]`.
  컬렉션별 화이트리스트 projection·소스·타깃을 `config.py`에 선언으로 두고, `runner.py`가 하나의
  코드 경로로 4개 컬렉션 전부 처리(스펙 3-4-4: 팩토리가 코드를 줄인다). staging에 upsert하며
  `source_env`를 채운다.
- Consumes: dev Mongo(읽기 전용), 로컬 Mongo, Postgres staging(Task 5), Secret(Task 2).

- [x] **Step 1: `config.py`** — 컬렉션 선언 딕셔너리. 스펙 3-1 표를 그대로 코드화:

  ```python
  from dataclasses import dataclass, field

  @dataclass(frozen=True)
  class CollectionSpec:
      name: str
      mongo_env_var: str            # MONGO_URI_GOORM_PAY | MONGO_URI_GOORM_IDE
      mongo_db: str
      projection: dict              # 화이트리스트 — 여기 없는 필드는 절대 안 들어옴
      target_table: str             # staging.raw_*
      incremental_field: str | None # createdAt 등, None이면 항상 full
      normalize: str | None = None  # 'products' 등 특수 정규화 훅 이름

  USERS_PROJECTION = {"id":1,"name":1,"email":1,"signup_date":1,
                      "last_login_date":1,"state":1,"level":1}
  # google_token/githubAccessToken/pw/image 는 의도적으로 제외 (스펙 3-1, 1-5)

  COLLECTIONS = {
      "pay_logs": CollectionSpec("pay_logs","MONGO_URI_GOORM_PAY","goorm_pay",
          {"userId":1,"productId":1,"productOwner":1,"status":1,"statusCode":1,
           "totalPayAmount":1,"unit":1,"serviceType":1,"createdAt":1,"updatedAt":1},
          "staging.raw_pay_logs","createdAt"),
      "products": CollectionSpec("products","MONGO_URI_GOORM_PAY","goorm_pay",
          {"id":1,"product_id":1,"name":1,"product_name":1,"price":1,"product_price":1,
           "serviceType":1,"service_type":1,"pricingType":1,"pricing_type":1},
          "staging.raw_products", None, normalize="products"),
      "users": CollectionSpec("users","MONGO_URI_GOORM_IDE","goorm_ide",
          USERS_PROJECTION, "staging.raw_users","last_login_date"),
      "lectures": CollectionSpec("lectures","MONGO_URI_GOORM_IDE","goorm_ide",
          {"index":1,"id":1,"subject":1,"type":1,"contentsType":1,
           "origin_channel_index":1,"is_started":1,"create_time":1},
          "staging.raw_lectures","create_time"),
  }
  ```

- [x] **Step 2: `db.py`** — 05-dbt-poc `extract/db.py`에서 `get_pg_engine`, `get_watermark`,
      `set_watermark` 재사용. 추가로 `get_mongo_client(env_var)`가 env에서 URI를 읽어 연결
      (dev 두 개 + 로컬 하나). 로컬 테스트 Mongo는 별도 함수 `get_local_mongo()`.

- [x] **Step 3: `runner.py`** — `run_extract(spec, etl_mode, start_date, end_date)`:
  - `etl_mode`에 따라 Mongo 쿼리 필터 구성: `incremental`→`incremental_field > watermark`,
    `full_refresh`→필터 없음, `backfill`→`start_date <= field <= end_date`(스펙 3-4-2).
  - **projection은 항상 `spec.projection` 강제** — 화이트리스트가 유일한 필드 통제 지점.
  - dev(해당 env_var)와 로컬 테스트 Mongo **둘 다** 읽어 각각 `source_env='dev'`/`'local_test'`로
    태깅해 합친다(스펙 3-1 마지막 문단).
  - `normalize=='products'`면 v2/레거시 필드를 `product_code/name/price/service_type/pricing_type`로
    통일(스펙 1-4의 camelCase/snake_case 혼재 처리).
  - staging 테이블에 upsert(PK 충돌 시 update). incremental이면 watermark 갱신.

- [x] **Step 4: `__main__.py`** — argparse로 `--collection --etl-mode --start-date --end-date`
      받아 `COLLECTIONS[collection]` 찾아 `run_extract` 호출. Airflow KubernetesPodOperator가 이
      인터페이스로 부른다(스펙 3-4-2).

**Verification:**

- [x] port-forward(Postgres 55436, Mongo 27021 로컬 seed 완료 상태)에서
      `python -m extract --collection users --etl-mode full_refresh` 실행 → `staging.raw_users` 적재.
- [x] `SELECT * FROM staging.raw_users LIMIT 1` 에 `google_token`/`pw`/`image` **컬럼 자체가 없음**.
- [x] `SELECT DISTINCT source_env FROM staging.raw_users` 에 `dev`, `local_test` 둘 다.
- [x] `pay_logs` 적재 후 `productId` 값이 seed한 `lectures.index` 와 실제로 일치(조인 준비 확인).

---

### Task 7: Extract 파이썬 테스트 + Dockerfile

**Files:**

- Create: `06-poc/tests/__init__.py`
- Create: `06-poc/tests/conftest.py`
- Create: `06-poc/tests/test_extract.py`
- Create: `06-poc/docker/Dockerfile.extract`

**Interfaces:**

- Produces: extract 로직 smoke 테스트(화이트리스트 준수, 정규화, etl_mode 필터), `poc06-extract:latest`
  이미지(pymongo+sqlalchemy+alembic).
- Consumes: Task 6.

- [x] **Step 1: `conftest.py`** — 05-dbt-poc 패턴 재사용. 테스트용 Postgres/Mongo는 port-forward된
      로컬 접속 or 가벼운 mock. smoke-level이므로 실제 seed 데이터 대상 통합 테스트 위주.

- [x] **Step 2: `test_extract.py`** — 스펙 8의 검증 중 extract 관련:
  - `test_projection_excludes_secrets`: `USERS_PROJECTION`에 `google_token`/`pw`/`githubAccessToken`/
    `image` 키가 **없음**(설정 단계에서 구조적으로 차단됨을 코드로 못박음).
  - `test_products_normalize`: v2 문서(`serviceType`)와 레거시 문서(`service_type`) 둘 다
    `service_type` 단일 컬럼으로 정규화됨.
  - `test_backfill_filter`: `etl_mode=backfill`이 `start_date<=field<=end_date` Mongo 필터를 만드는지.

- [x] **Step 3: `Dockerfile.extract`** — `python:3.12-slim`, `uv` or pip로 extract 의존성만 설치,
      `COPY extract/ mart/ ./`, `ENTRYPOINT ["python","-m","extract"]`. dbt/airflow 의존성 미포함
      (스펙 6-3: task별 이미지 = 충돌 불가능).

**Verification:**

- [x] `uv run pytest tests/test_extract.py -q` 전부 통과.
- [x] `eval $(minikube docker-env) && docker build -f docker/Dockerfile.extract -t poc06-extract:latest .` 성공.
- [x] `kubectl run t --rm -it --image=poc06-extract:latest --image-pull-policy=Never -n poc06 -- --help` 가 argparse usage 출력.

---

### Task 8: dbt 프로젝트 뼈대 + staging 계층

**Files:**

- Create: `06-poc/dbt/dbt_project.yml`
- Create: `06-poc/dbt/profiles.yml`
- Create: `06-poc/dbt/macros/generate_schema_name.sql`
- Create: `06-poc/dbt/models/staging/_sources.yml`
- Create: `06-poc/dbt/models/staging/stg_{pay_logs,products,users,lectures}.sql`
- Create: `06-poc/dbt/models/staging/_staging.yml`

**Interfaces:**

- Produces: dbt 프로젝트(3계층 디렉터리), 05-dbt-poc의 `generate_schema_name` 오버라이드 재사용
  (스펙 3-3-3), staging 뷰 4개(원본 1:1 정제, 이름 유지 — 추적성). `_sources.yml`이 staging 테이블을
  source로 선언.
- Consumes: staging 테이블(Task 5/6).

- [x] **Step 1: `dbt_project.yml`** — `models: 06_poc: staging: +materialized: view;
intermediate: +materialized: view; marts: core/finance/education 각 +materialized: table`
      (스펙 3-3 표). `+schema:` 는 macro가 처리.

- [x] **Step 2: `generate_schema_name.sql`** — 05-dbt-poc 것 그대로 복사. `custom_schema_name`을
      그대로 스키마명으로 쓰도록 오버라이드(prefix 없이 `staging`/`intermediate`/`marts_core`...).

- [x] **Step 3: staging 모델 4개** — `SELECT`로 타입 캐스팅·컬럼 정제만. **개명하지 않는다**
      (스펙 3-3-2: staging은 원본 이름 유지). 예 `stg_lectures`는 `index`,`id`,`subject`를 그대로 노출.

- [x] **Step 4: `_staging.yml`** — 각 stg 모델의 컬럼 문서화(`not_null` on 키 정도만, smoke-level).

**Verification:**

- [x] port-forward Postgres에서 `dbt deps && dbt parse` 성공(프로젝트 유효).
- [x] `dbt run --select staging` 후 `staging.stg_pay_logs` 뷰 존재, 원본 컬럼명 유지 확인.

---

### Task 9: dbt intermediate 계층 (dedup + 조인)

**Files:**

- Create: `06-poc/dbt/models/intermediate/int_users_deduplicated.sql`
- Create: `06-poc/dbt/models/intermediate/int_purchase_lecture_joined.sql`
- Create: `06-poc/dbt/models/intermediate/_intermediate.yml`

**Interfaces:**

- Produces: dedup·조인을 **단 한 곳에서만** 정의(스펙 3-3-1). 하위 mart는 여기 결과만 소비.
- Consumes: staging 모델(Task 8).

- [x] **Step 1: `int_users_deduplicated.sql`** — `users.id` 중복 제거(스펙 1-4, 3-3-1):

  ```sql
  with ranked as (
    select *, row_number() over (
      partition by id order by last_login_date desc nulls last
    ) as rn
    from {{ ref('stg_users') }}
  )
  select id as user_id, name, email, signup_date, last_login_date, state, level, source_env
  from ranked where rn = 1
  ```

  여기서 `id`→`user_id` 개명(스펙 3-3-2). 이 모델이 dedup의 유일한 지점이므로 fan-out에 의한
  매출 뻥튀기가 구조적으로 불가능해진다.

- [x] **Step 2: `int_purchase_lecture_joined.sql`** — 까다로운 조인을 여기서만 정의(스펙 1-2, 3-3-1):

  ```sql
  select
    p.user_id       as buyer_user_id,     -- pay_logs.userId
    p.product_id    as lecture_id,        -- pay_logs.productId = lectures.index (스펙 1-1)
    p.product_owner as seller_user_id,
    p.status, p.total_pay_amount, p.unit, p.service_type,
    p.created_at, p.source_env,
    l.subject       as lecture_title,     -- lectures.subject
    l.type          as lecture_type
  from {{ ref('stg_pay_logs') }} p
  left join {{ ref('stg_lectures') }} l
    on p.product_id = l.index             -- ← 함정: l.id 가 아니라 l.index
  ```

  `LEFT JOIN`이라 미매칭 결제(스펙 3-2의 `ide` 결제)도 조용히 누락되지 않고 남는다.

- [x] **Step 3: `_intermediate.yml`** — `int_purchase_lecture_joined`에 조인 정확성 검증용 문서화.
      (실 19건 매칭 테스트는 marts 단계 test에서 — Task 10.)

**Verification:**

- [x] `dbt run --select intermediate` 후 두 뷰 생성.
- [x] `SELECT count(*) FROM intermediate.int_purchase_lecture_joined WHERE lecture_title IS NOT NULL`
      가 seed+dev 데이터에서 **19건 이상**(dev 19 매칭 + seed 매칭분). 0이면 조인 함정에 빠진 것.
      → **시뮬레이션 데이터에선 matched=8/9(ide 미매칭 1)**. 잘못된 키 l.id 조인 시 0건으로 함정 증명.
- [x] `SELECT user_id, count(*) FROM intermediate.int_users_deduplicated GROUP BY 1 HAVING count(*)>1`
      가 0행(중복 제거됨). test_u_dup×2 → 8행→7행.

---

### Task 10: dbt marts 계층 (core + finance + education) + 테스트

**Files:**

- Create: `06-poc/dbt/models/marts/core/{fact_purchase,dim_user,dim_lecture}.sql`
- Create: `06-poc/dbt/models/marts/core/_core.yml`
- Create: `06-poc/dbt/models/marts/finance/{daily_revenue,revenue_by_lecture}.sql`
- Create: `06-poc/dbt/models/marts/finance/_finance.yml`
- Create: `06-poc/dbt/models/marts/education/{instructor_revenue,lecture_sales_summary}.sql`
- Create: `06-poc/dbt/models/marts/education/_education.yml`

**Interfaces:**

- Produces: core fact/dim(개명된 정직한 이름), 도메인별 사전 집계(스펙 4-2 — 흔한 질문은 조인 불필요).
  dbt 테스트로 스펙 8의 조인·dedup·정합성 주장을 검증.
- Consumes: intermediate(Task 9).

- [x] **Step 1: core 모델** — `fact_purchase`(int_purchase_lecture_joined 소비, 원자 단위 구매),
      `dim_user`(int_users_deduplicated 소비), `dim_lecture`(stg_lectures에서 `index`→`lecture_id`,
      `id`→`owner_user_id`,`subject`→`lecture_title` 개명, 스펙 3-3-2). **`dim_product`는 만들지 않는다**
      (스펙 1-3/3-3-2).

- [x] **Step 2: finance 모델** — `daily_revenue`(날짜별, `status='COMPLETE'`만 합산 — 스펙 4-3 필터),
      `revenue_by_lecture`(강의별). education: `instructor_revenue`(`seller_user_id`별),
      `lecture_sales_summary`(강의별 판매수·매출).

- [x] **Step 3: 테스트 YAML** — 스펙 8의 핵심 검증을 dbt test로:
  - `dim_user.user_id`: `unique` + `not_null` (dedup 깨지면 즉시 실패).
  - `fact_purchase.lecture_id`: `relationships` to `dim_lecture.lecture_id`(매칭 강제).
  - `dim_lecture.lecture_id`: `unique`.
  - **커스텀 singular 테스트** `tests/assert_join_matches.sql`:
    `fact_purchase`↔`dim_lecture` 매칭이 19건 미만이면 실패(스펙 8 조인 정확성).
  - **커스텀 singular 테스트** `tests/assert_revenue_consistency.sql`:
    `daily_revenue` 합계 = `fact_purchase`(COMPLETE) 직접 집계 합계(스펙 8 도메인 정합성).
  - **커스텀 singular 테스트** `tests/assert_no_secret_columns.sql`:
    `information_schema.columns`에 `google_token`/`pw`/`githubaccesstoken` 컬럼이 staging·marts 어디에도
    없으면 통과(스펙 8 화이트리스트).

**Verification:**

- [x] `dbt build --select marts+` (run+test) 전부 통과.
      → 7 table + 25 test: **24 PASS, 1 WARN**(의도된 ide 고아 relationships severity:warn), ERROR 0.
- [x] dedup 회귀: seed의 중복 user 결제가 `daily_revenue`에서 2배로 안 잡히는지 —
      중복 user_id의 매출이 1건분만 집계되는지 SQL로 확인.
      → dim_user에 test_u_dup 1행, daily_revenue=104,950(COMPLETE만) vs fact 전체 144,900(CANCEL 포함).
- [x] `assert_no_secret_columns` 가 실제로 존재(green)하고, 일부러 staging에 `pw` 컬럼을 추가하면
      red 되는지 1회 확인 후 되돌린다(테스트가 진짜 동작하는지).
      → pw 추가 시 ERROR(red) 확인, 드롭 후 green 복구 완료.

---

### Task 11: dbt Dockerfile + Cosmos 프로파일

**Files:**

- Create: `06-poc/docker/Dockerfile.dbt`
- Create: `06-poc/dbt/profiles.k8s.yml`

**Interfaces:**

- Produces: `poc06-dbt:latest` 이미지(dbt-postgres만), 클러스터 내 Postgres를 가리키는 profiles.
  Cosmos(Task 13)가 이 이미지로 모델별 Pod을 띄운다(스펙 6-3).
- Consumes: Task 8~10, Postgres(Task 3).

- [ ] **Step 1: `profiles.k8s.yml`** — host `postgres`(서비스 DNS), user `mart_writer`,
      password from env(Secret), dbname `poc_mart`, schema `staging`(기본, macro가 계층별 오버라이드).

- [ ] **Step 2: `Dockerfile.dbt`** — `python:3.12-slim`, `pip install dbt-postgres`,
      `COPY dbt/ /dbt`, `WORKDIR /dbt`, `ENTRYPOINT ["dbt"]`. **Airflow/pymongo 미포함**(격리).

**Verification:**

- [ ] `eval $(minikube docker-env) && docker build -f docker/Dockerfile.dbt -t poc06-dbt:latest .` 성공.
- [ ] `kubectl run d --rm -it --image=poc06-dbt:latest --image-pull-policy=Never -n poc06
--env POSTGRES... -- run --select staging` 가 클러스터 내에서 dbt 실행(로그 수집 확인).

---

### Task 12: Airflow custom_package (Slack 알람 + 유틸 + extract 팩토리)

**Files:**

- Create: `06-poc/airflow/dags/custom_package/__init__.py`
- Create: `06-poc/airflow/dags/custom_package/slack_alarm.py`
- Create: `06-poc/airflow/dags/custom_package/custom_function.py`
- Create: `06-poc/airflow/dags/custom_package/etl_mongo.py`

**Interfaces:**

- Produces: `create_dag_etl_mongo(...)` 팩토리(스펙 3-4), `SlackAlarm`(웹훅 POST + no-op fallback,
  스펙 3-4-3), backfill 날짜 파싱 등 공용 유틸(스펙 3-4-2).
- Consumes: `poc06-extract` 이미지(Task 7), Secret(Task 2), Airflow 2.10+.

- [ ] **Step 1: `slack_alarm.py`** — 사내 레포 `SlackAlarm`의 Block Kit 페이로드 구조 재사용하되
      전송은 Incoming Webhook(스펙 3-4-3 표):

  ```python
  class SlackAlarm:
      def __init__(self, webhook_url: str | None):
          self.webhook_url = webhook_url
      def fail_msg(self, context):
          if not self.webhook_url:            # 스펙 3-4-3: 미설정 시 no-op
              logging.warning("SLACK_WEBHOOK_URL 미설정 — 알림 생략(no-op)")
              return
          ti = context["task_instance"]
          blocks = [...]  # dag_id, task_id, 실행시각, log_url 버튼
          requests.post(self.webhook_url, json={"blocks": blocks}, timeout=5)
  ```

  `on_failure_callback`으로 DAG에 건다.

- [ ] **Step 2: `custom_function.py`** — `parse_backfill_dates(params)` 등(스펙 3-4-2). Param 값
      검증(형식 `YYYY-MM-DD`), full_refresh/incremental/backfill 분기 헬퍼.

- [ ] **Step 3: `etl_mongo.py`** — `create_dag_etl_mongo(collection, mongo_db, source, dag_owner,
outlet_dataset)`:
  - `DAG(dag_id=f"etl-mongo-{mongo_db}-{collection}", schedule=None, params={...})` — 스펙 3-4-2의
    `etl_mode`/`backfill_start_date`/`backfill_end_date` Param.
  - `KubernetesPodOperator`(image `poc06-extract:latest`, `image_pull_policy="Never"`,
    `arguments=["--collection", collection, "--etl-mode","{{ params.etl_mode }}",
"--start-date","{{ params.backfill_start_date }}","--end-date","{{ params.backfill_end_date }}"]`,
    `env_from` Secret, `namespace="poc06"`).
  - task의 `outlets=[outlet_dataset]`(스펙 3-4-1 Dataset 방출).
  - `default_args`에 `on_failure_callback=SlackAlarm(os.getenv("SLACK_WEBHOOK_URL")).fail_msg`.

**Verification:**

- [ ] `python -c "from custom_package.etl_mongo import create_dag_etl_mongo"` import 에러 없음
      (Airflow 설치 환경에서 — Task 14 이미지 or 로컬 venv).
- [ ] `test_custom_package.py`(Task 13 아래): 웹훅 `None`일 때 `fail_msg`가 예외 없이 no-op,
      웹훅 있을 때 `requests.post` 호출됨(mock)을 검증.

---

### Task 13: custom_dags (extract 4개 + dbt Cosmos) + Dataset 연결 + 테스트

**Files:**

- Create: `06-poc/airflow/dags/custom_dags/dag-mongo-goorm_pay-pay_logs.py`
- Create: `06-poc/airflow/dags/custom_dags/dag-mongo-goorm_pay-products.py`
- Create: `06-poc/airflow/dags/custom_dags/dag-mongo-goorm_ide-users.py`
- Create: `06-poc/airflow/dags/custom_dags/dag-mongo-goorm_ide-lectures.py`
- Create: `06-poc/airflow/dags/custom_dags/dag-dbt-transform.py`
- Create: `06-poc/tests/test_custom_package.py`

**Interfaces:**

- Produces: 컬렉션당 8줄 DAG 4개(스펙 3-4-1), dbt DAG(Cosmos `ExecutionMode.KUBERNETES` +
  `TestBehavior.AFTER_ALL`, 스펙 3-3-4/6-3), 4개 Dataset이 모두 방출돼야 dbt 트리거(스펙 3-4-1).
- Consumes: custom_package(Task 12), `poc06-dbt` 이미지(Task 11).

- [ ] **Step 1: extract DAG 4개** — 각각 스펙 3-4의 8줄 형태:

  ```python
  from airflow.datasets import Dataset
  from custom_package.etl_mongo import create_dag_etl_mongo
  dag = create_dag_etl_mongo(
      source="mongo", mongo_db="goorm_pay", collection="pay_logs",
      dag_owner="poc06",
      outlet_dataset=Dataset("postgres://staging/raw_pay_logs"),
  )
  ```

- [ ] **Step 2: `dag-dbt-transform.py`** — Cosmos `DbtDag`:
  - `schedule=[Dataset("postgres://staging/raw_pay_logs"), ...4개]`(스펙 3-4-1: 4개 다 끝나야 트리거).
  - `ExecutionConfig(execution_mode=ExecutionMode.KUBERNETES)`, `RenderConfig(test_behavior=
TestBehavior.AFTER_ALL)`(스펙 3-3-4: 26→14 Pod).
  - `ProfileConfig`가 `poc06-dbt` 이미지 + Secret 기반 Postgres 접속. `image="poc06-dbt:latest"`,
    `image_pull_policy="Never"`.

- [ ] **Step 3: `test_custom_package.py`** — 스펙 8 중 DAG/팩토리/Slack:
  - `test_factory_creates_dag`: 선언 하나로 DAG 객체가 생기고 dag_id가 규칙대로(팩토리 존재 이유).
  - `test_slack_noop_without_webhook`: 웹훅 없으면 no-op(스펙 3-4-3 (b) — 더 중요).
  - `test_slack_posts_with_webhook`: 웹훅 있으면 POST(mock, 스펙 3-4-3 (a)).
  - `test_dbt_dag_requires_all_four_datasets`: dbt DAG의 schedule에 Dataset 4개가 다 걸려있는지.

**Verification:**

- [ ] `uv run pytest tests/test_custom_package.py -q` 통과(Airflow import 가능한 환경 필요 —
      로컬 venv에 apache-airflow 설치 or Task 14 이미지 안에서 실행).
- [ ] Airflow 배포(Task 14) 후 UI에 5개 DAG 파싱 에러 없이 표시.
- [ ] (Dataset 연결) extract 3개만 수동 실행 → dbt DAG 트리거 **안 됨**, 4개째 실행 → 트리거됨.

---

### Task 14: Airflow 이미지 + k8s 배포 (RBAC 포함)

**Files:**

- Create: `06-poc/docker/Dockerfile.airflow`
- Create: `06-poc/k8s/30-airflow-rbac.yaml`
- Create: `06-poc/k8s/31-airflow.yaml`

**Interfaces:**

- Produces: `poc06-airflow:latest`(Airflow 2.10+ + cosmos + kubernetes provider + custom_package/dbt
  프로젝트 COPY), scheduler/webserver Deployment, KubernetesPodOperator가 Pod 생성할 수 있는
  ServiceAccount/Role/RoleBinding(스펙 6-3: in-cluster 인증), `Service/airflow-webserver`.
- Consumes: Postgres `airflow` DB(Task 3), extract/dbt 이미지(Task 7/11), custom_dags(Task 13).

- [ ] **Step 1: `Dockerfile.airflow`** — `apache/airflow:2.10.x-python3.12` 베이스,
      `apache-airflow-providers-cncf-kubernetes`, `astronomer-cosmos[kubernetes]` 설치.
      `COPY airflow/dags /opt/airflow/dags`, `COPY dbt /opt/airflow/dbt`(Cosmos 파싱용). **dbt-postgres는
      이미지에 설치하지 않는다** — 실행은 `poc06-dbt` Pod에서(스펙 6-3, protobuf 충돌 구조적 제거).

- [ ] **Step 2: `30-airflow-rbac.yaml`** — `ServiceAccount/airflow`,
      `Role`(verbs create/get/list/watch/delete on `pods`, `pods/log` in `poc06`), `RoleBinding`.
      KubernetesPodOperator가 task Pod을 만들려면 필수.

- [ ] **Step 3: `31-airflow.yaml`** — scheduler/webserver Deployment(`serviceAccountName: airflow`),
      env `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`(postgres airflow DB), `AIRFLOW__CORE__EXECUTOR=
LocalExecutor`, `envFrom` Secret(SLACK_WEBHOOK_URL 등), `Service/airflow-webserver` 8080.
      initContainer로 `airflow db migrate` + admin user 생성.

**Verification:**

- [ ] `eval $(minikube docker-env) && docker build -f docker/Dockerfile.airflow -t poc06-airflow:latest .` 성공.
- [ ] `kubectl apply -f k8s/30-airflow-rbac.yaml -f k8s/31-airflow.yaml -n poc06` 후 scheduler/webserver Ready.
- [ ] `kubectl port-forward svc/airflow-webserver 8084:8080 -n poc06` → UI 접속, 5개 DAG 파싱 OK.
- [ ] `users` DAG 1개 트리거 → **별도 Pod**(`poc06-extract`)이 뜨고 로그가 Airflow에 수집(스펙 8 KPO).

---

### Task 15: Keycloak (realm + aud mapper + 5분 토큰) + k8s 배포

**Files:**

- Create: `06-poc/keycloak/realm-export.json`
- Create: `06-poc/k8s/20-keycloak.yaml`

**Interfaces:**

- Produces: realm `mart-poc`(03-mcp-poc realm 기반) + **audience mapper**(`aud: mcp-server`, 스펙 5-1)
  - **액세스 토큰 수명 5분**(스펙 5-2), Keycloak Deployment(프로덕션 모드, Postgres `keycloak` DB,
    realm은 ConfigMap `--import-realm`), `Service/keycloak`.
- Consumes: Postgres `keycloak` DB(Task 3), Secret(admin 비밀번호).

- [ ] **Step 1: `realm-export.json`** — 03-mcp-poc `keycloak/realm-export.json` 복사 후 변경:
  - client `mcp-server`에 audience protocol mapper 추가 → 토큰 `aud`에 `mcp-server` 포함(스펙 5-1).
  - `accessTokenLifespan: 300`(5분, 스펙 5-2).
  - realm role `mart-engineer`/`mart-viewer`, 유저 `engineer1`/`viewer1` 유지.
  - client `web-chat`(PKCE public, redirect `http://localhost:8085/*` 계열 — 스펙 2 네트워크 주의).

- [ ] **Step 2: `20-keycloak.yaml`** — realm JSON을 ConfigMap으로, Deployment는
      `quay.io/keycloak/keycloak:26` `start --import-realm`, env `KC_DB=postgres`,
      `KC_DB_URL=jdbc:postgresql://postgres:5432/keycloak`, `KC_HOSTNAME`/`KC_HOSTNAME_STRICT=false`
      (브라우저·서버 양쪽 같은 issuer 해석 — 스펙 2), admin 비밀번호는 Secret. `readinessProbe`
      `/health/ready`. `Service/keycloak` 8080. Postgres Ready 후 기동(스펙 6-1).

**Verification:**

- [ ] `kubectl apply -f k8s/20-keycloak.yaml -n poc06` 후 Ready(Postgres keycloak DB에 테이블 생성됨).
- [ ] `kubectl port-forward svc/keycloak 8085:8080 -n poc06` → `/realms/mart-poc/.well-known/openid-configuration` 응답.
- [ ] `engineer1`로 토큰 발급 후 디코드 → `aud`에 `mcp-server` 포함, `exp-iat == 300`.

---

### Task 16: MCP 서버 — 복사 + aud 검증 + get_schema_guide

**Files:**

- Create: `06-poc/mcp/` (03-mcp-poc `src/` 전체 복사: app/auth/db/sqlGuard/audit/tools/server.ts)
- Create: `06-poc/mcp/src/schemaGuide.ts`
- Create: `06-poc/mcp/schema-guide.md`
- Create: `06-poc/mcp/tests/auth.test.ts`, `06-poc/mcp/tests/schemaGuide.test.ts`
- Modify(복사본): `06-poc/mcp/src/auth.ts`, `tools.ts`, `db.ts`

**Interfaces:**

- Produces: MCP 서버에 (a) `aud` 검증 추가(스펙 5-1), (b) `get_schema_guide` 도구 신규(스펙 4-3),
  (c) role→스키마 권한(스펙 3-3-3: viewer는 marts_finance만). 스키마 가이드 최신성 테스트(스펙 8).
- Consumes: 03-mcp-poc 소스, Keycloak(Task 15), Postgres role(Task 5).

- [ ] **Step 1: `src/` 복사** — 03-mcp-poc `src/*` 그대로 가져온다.

- [ ] **Step 2: `auth.ts`에 `aud` 검증 추가** — 현재 issuer+RS256만 검증. `jsonwebtoken.verify`에
      `audience: "mcp-server"` 옵션 추가(스펙 5-1). 불일치 시 403(스펙 7). 기존 issuer 검증 유지.

- [ ] **Step 3: `db.ts` role 매핑 갱신** — `mart_reader_viewer`가 `marts_finance` 스키마만 SELECT
      (Task 5 role과 일치). Role 타입/DSN 빌더는 03 패턴 재사용(lazy env 읽기 gotcha 유지).

- [ ] **Step 4: `schema-guide.md`** — 사람이 작성하는 업무 맥락(스펙 4-3):
      테이블 선택 가이드(기간별 매출→`marts_finance.daily_revenue`, 강의별→`revenue_by_lecture`,
      원자→`marts_core.fact_purchase`), 조인 맵(개명 후 same-name 조인), `status='COMPLETE'`만 실매출,
      `dim_product` 없는 이유(스펙 1-3), `source_env` 구분법, userId 형식 파싱 금지.

- [ ] **Step 5: `schemaGuide.ts` + `get_schema_guide` 도구** — `schema-guide.md`를 읽어 반환하는
      MCP 도구를 `tools.ts`에 등록. 인증 불필요/필요는 03의 다른 도구와 동일 정책.

- [ ] **Step 6: 테스트** — 스펙 8:
  - `auth.test.ts`: 다른 client(`aud`가 `mcp-server` 아님) 토큰으로 호출 시 거부(스펙 5-1/8).
  - `schemaGuide.test.ts` **최신성 테스트**: `schema-guide.md`에서 `스키마.테이블.컬럼` 패턴을
    추출해 `information_schema.columns`에 전부 존재하는지 검증. 하나라도 없으면 실패(스펙 4-3/8).
  - role 권한: `viewer1`이 `marts_core` 조회 시 거부, `marts_finance`는 허용(스펙 8).

**Verification:**

- [ ] `npm test`(vitest) 전부 통과.
- [ ] `schema-guide.md`에 존재하지 않는 컬럼을 일부러 넣으면 최신성 테스트가 red → 되돌린다.
- [ ] web-chat용 토큰(`aud` 다름)으로 MCP 직접 호출 시 403(스펙 5-1 구멍이 실제로 막혔는지).

---

### Task 17: MCP 서버 이미지 + k8s 배포 (ClusterIP)

**Files:**

- Create: `06-poc/mcp/Dockerfile`
- Create: `06-poc/k8s/40-mcp.yaml`

**Interfaces:**

- Produces: `poc06-mcp:latest`, `Deployment/mcp`(라벨 `app=mcp`), `Service/mcp`(ClusterIP, Ingress 없음
  — 스펙 5-3), TLS(자체 서명) Secret 마운트.
- Consumes: Task 16, Keycloak(JWKS), Postgres.

- [ ] **Step 1: `Dockerfile`** — `node:20-slim`, `npm ci && npm run build`, `CMD node dist/app.js`.

- [ ] **Step 2: `40-mcp.yaml`** — Deployment `image: poc06-mcp:latest`,`imagePullPolicy: Never`,
      `envFrom` Secret(Postgres role 비번, Keycloak issuer), TLS 인증서 Secret 마운트(스펙 5-3),
      `Service/mcp` ClusterIP 8091. 라벨 `app=mcp`(NetworkPolicy 대상, Task 20).

**Verification:**

- [ ] 이미지 빌드 성공 + `kubectl apply` 후 Ready.
- [ ] `kubectl port-forward svc/mcp 8091:8091 -n poc06`(개발자 디버깅 경로, 스펙 5-3) → 헬스 응답.

---

### Task 18: 웹 채팅 — 복사 + k8s 개조

**Files:**

- Create: `06-poc/web/` (04-web-chat-poc `src/` 복사: app/oidc/session/tokenhub/mcpBridge/chatHandler)
- Modify(복사본): `06-poc/web/src/config.ts`, `mcpBridge.ts`, `oidc.ts`

**Interfaces:**

- Produces: 웹 채팅 백엔드가 클러스터 내 Keycloak/MCP를 서비스 DNS로 호출, MCP 호출을 TLS 경유
  (스펙 5-3), Keycloak issuer/redirect를 `http://localhost:8085`로 통일(스펙 2 브라우저 리다이렉트).
- Consumes: 04-web-chat-poc 소스, Keycloak(Task 15), MCP(Task 17), TokenHub(클러스터 밖, 스펙 6-4).

- [ ] **Step 1: `src/` 복사** — 04-web-chat-poc `src/*` 그대로.

- [ ] **Step 2: `config.ts`/`oidc.ts` 개조** — Keycloak base를 `http://localhost:8085`(브라우저와
      서버가 같은 주소로 issuer 해석 — 스펙 2). redirect URI 동일 정책. TokenHub는 HTTPS 외부 호출 유지.

- [ ] **Step 3: `mcpBridge.ts` 개조** — MCP 엔드포인트를 `https://mcp.poc06.svc.cluster.local:8091`
      (서비스 DNS + TLS). 자체 서명 인증서 신뢰 설정(CA를 Secret으로 마운트).

**Verification:**

- [ ] 로컬에서 `npm test`(있다면) 통과 or `npm run build` 성공.
- [ ] (Task 19 배포 후) 로그인 리다이렉트가 `localhost:8085`로 정상 왕복(PKCE, 스펙 2).

---

### Task 19: 웹 채팅 이미지 + k8s 배포 (ClusterIP)

**Files:**

- Create: `06-poc/web/Dockerfile`
- Create: `06-poc/k8s/41-web-chat.yaml`

**Interfaces:**

- Produces: `poc06-web:latest`, `Deployment/web-chat`(라벨 `app=web-chat` — NetworkPolicy에서 MCP
  접근 허용 대상, 스펙 5-3), `Service/web-chat` ClusterIP 3001.
- Consumes: Task 18.

- [ ] **Step 1: `Dockerfile`** — node 빌드 + `CMD node dist/app.js`.
- [ ] **Step 2: `41-web-chat.yaml`** — Deployment(라벨 `app=web-chat`), `envFrom` Secret
      (TOKENHUB_CLIENT_ID, Keycloak), `Service/web-chat` 3001.

**Verification:**

- [ ] 빌드 + `kubectl apply` 후 Ready.
- [ ] `kubectl port-forward svc/web-chat 3001:3001 -n poc06` → 브라우저에서 로그인 →
      "이번 달 매출?" 질의 → MCP 경유 응답(스펙 8 k8s 통신).

---

### Task 20: NetworkPolicy + TLS 인증서

**Files:**

- Create: `06-poc/k8s/50-networkpolicy.yaml`
- Create: `06-poc/scripts/gen_tls_cert.sh`

**Interfaces:**

- Produces: NetworkPolicy로 `app=web-chat`만 MCP 접근 허용 + Airflow/MCP만 Postgres 접근 허용
  (스펙 5-3/6), egress에서 dev Mongo·TokenHub 허용(스펙 6-4), 자체 서명 TLS 생성 스크립트.
  **Calico 전제**(스펙 6-2 — 기본 CNI면 조용히 무효).
- Consumes: 모든 Pod 라벨(Task 17/19), Postgres/Airflow.

- [ ] **Step 1: `gen_tls_cert.sh`** — openssl로 자체 서명 인증서 생성 → `kubectl create secret tls
poc06-tls`. 생성물은 gitignore(Task 1).

- [ ] **Step 2: `50-networkpolicy.yaml`**:
  - MCP: ingress `from podSelector app=web-chat` (+ 개발자 port-forward는 kube-system 경유라 별도),
    나머지 deny.
  - Postgres: ingress `from` Airflow(scheduler/webserver + task Pod 라벨)와 `app=mcp`만 허용(스펙 6).
  - egress: extract task Pod과 web-chat이 클러스터 밖(dev Mongo, TokenHub) 나가는 것 허용(스펙 6-4).

**Verification (스펙 8 — A/B 필수, apply 성공만으로는 불충분):**

- [ ] `kubectl apply -f k8s/50-networkpolicy.yaml -n poc06`.
- [ ] **허용 경로**: web-chat Pod에서 MCP 접속 → 성공.
- [ ] **차단 경로**: 임시 Pod(라벨 `app=web-chat` 아님)에서 MCP 접속 → **timeout**(스펙 6-2 A/B).
- [ ] Postgres도 동일 A/B: `app=mcp`는 통하고 라벨 없는 Pod은 timeout.
- [ ] (Calico 확인) `kubectl get pods -n kube-system | grep calico` 로 CNI가 Calico인지 재확인.

---

### Task 21: Makefile 통합 + README + 전체 e2e 검증

**Files:**

- Create: `06-poc/Makefile`
- Create: `06-poc/README.md`
- Create: `06-poc/tests/test_end_to_end.py`

**Interfaces:**

- Produces: `make cluster`(calico로 minikube 기동 — 스펙 6-2 고정), `make build`(4개 이미지 빌드),
  `make deploy`(k8s apply 순서대로), `make seed`, `make e2e`, `make down`. README에 전체 실행 절차·
  port-forward 표·트레이드오프(스펙 10). 전체 파이프라인 e2e 스모크.
- Consumes: 모든 이전 태스크.

- [ ] **Step 1: `Makefile`**:
  - `cluster`: `minikube start --cpus=2 --memory=6144 --cni=calico`(스펙 6-2/Prerequisites 고정).
    **`--cni=calico` 누락 방지가 이 타깃의 존재 이유**(NetworkPolicy 조용한 무효화 방지).
  - `build`: `eval $(minikube docker-env)` 후 extract/dbt/airflow/mcp/web 이미지 빌드.
  - `deploy`: namespace→secret→postgres→mongo→(alembic)→keycloak→airflow→mcp→web→networkpolicy 순.
  - `down`: `minikube delete` + 안내(기존 01~05 compose down은 Prerequisites에서 이미 수행).

- [ ] **Step 2: `README.md`** — 전체 실행 절차, port-forward 표(스펙 2), 스코프 한계(스펙 10:
      Calico 전제·단일 노드·5분 토큰 완화·dim_product 없음·레지스트리 미사용 등)를 명시.

- [ ] **Step 3: `test_end_to_end.py`** — 스펙 8의 통합 스모크(port-forward 전제): extract→dbt→
      MCP 질의 한 사이클이 실제 값(19건 조인, dedup된 매출)을 내는지 최소 1개 시나리오로 검증.

**Verification (전체 통합 — 스펙 8 총괄):**

- [ ] clean 상태에서 `make cluster && make build && make deploy && make seed` 성공.
- [ ] Airflow UI에서 4개 extract 트리거 → Dataset으로 dbt DAG 자동 트리거 → `dbt build` green.
- [ ] 웹 채팅에서 "이번 달 매출/강의별 매출" 질의 → 조인 정확(0건 아님)·매출 2배 아님.
- [ ] NetworkPolicy A/B(Task 20), aud 거부(Task 16), 화이트리스트 부재(Task 10) 최종 재확인.
- [ ] `kubectl get pods -n poc06` 전부 Running/Ready, 메모리 예산 내(스펙 6-0).

---

## 실행 순서 요약

인프라(1–5) → extract(6–7) → dbt(8–11) → Airflow(12–14) → 인증/앱(15–19) →
네트워크·마무리(20–21). 각 태스크의 Verification을 통과해야 다음으로 넘어간다. 인증·네트워크
태스크(16·20)는 스펙 8의 A/B 검증(aud 거부, NetworkPolicy 실차단)을 **반드시 실측**으로 확인한다 —
"매니페스트 apply 성공"은 검증이 아니다(스펙 6-2의 교훈).
