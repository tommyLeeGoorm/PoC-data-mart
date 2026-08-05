# 2차 POC: Airflow 배치 오케스트레이션 (`02-airflow-poc/`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `01-script-PoC/`와 동일한 incremental-extract + freshness-guard-UPSERT 패턴을, `goorm_pay` 실 스키마(`pay_logs`/`products`)에 맞춰 새 디렉터리 `02-airflow-poc/`에 재구현하고, Airflow(`LocalExecutor`) DAG로 오케스트레이션 + reconciliation 안전망을 추가한다.

**Architecture:** MongoDB(로컬, 실 스키마로 시딩) → `extract_pay_logs`/`extract_products`(watermark 기반 UPSERT, `products`는 레거시/v2 스키마 정규화 포함 전체 재동기화) → `staging.raw_*` → `transform`(freshness-guard UPSERT) → `mart.fact_purchase`/`mart.dim_product` → `reconcile`(count/watermark 감사, 불일치 시 비정상 종료). 전체 파이프라인은 Airflow DAG `poc_pipeline`이 `BashOperator` 체인으로 스케줄링한다.

**Tech Stack:** Python 3.11+, `uv`, `pymongo`, `SQLAlchemy 2.0`, `psycopg2-binary`, `alembic`, `python-dotenv`, `pytest`, Docker Compose, Apache Airflow(`LocalExecutor`, 공식 이미지 기반 커스텀 이미지).

## Global Constraints

- `01-script-PoC/`는 이 작업으로 **한 줄도 수정하지 않는다** — 완전히 독립된 새 디렉터리 `02-airflow-poc/`에서 작업한다.
- 실데이터 소스: [2026-08-03-goorm-pay-mongodb-schema.md](../specs/2026-08-03-goorm-pay-mongodb-schema.md)에 기록된 `pay_logs`/`products` 스키마를 그대로 반영한다. dev 클러스터에는 직접 연결하지 않고, 로컬 Mongo에 동일 스키마로 시딩한다(설계 스펙에서 확정된 결정).
- 테스트는 **smoke-level**을 유지한다 (1차 POC와 동일한 깊이 — 해피패스 + 멱등성 + 필수 필드 누락 스킵 정도). 80%-커버리지/TDD 글로벌 규칙에 대한 명시적 예외가 이번 POC에도 적용된다(설계 스펙에서 승인됨).
- PII 처리: `pay_logs`의 `pgRaw`(PG사 원본 응답), `cardNumber`(마스킹되어 있으나 추가 안전장치로 제외), `refundRequestUserId`는 extract projection 단계에서 원천 배제한다.
- `products`는 레거시(snake_case, timestamps 없음)와 v2(camelCase, Stripe 연동) 스키마가 한 컬렉션에 공존하므로, extract 단계에서 필드명을 정규화한다.
- `products`는 신뢰할 수 있는 watermark 필드가 없으므로(레거시 문서에 `updatedAt` 없음) **항상 full-refresh**로 추출한다. `pay_logs`만 `updatedAt` 기준 incremental watermark를 사용한다.
- 패키지 매니저는 `uv`를 사용한다 (1차 POC와 동일).

---

## File Structure

```
02-airflow-poc/
├── .env.example
├── .env                          (gitignore됨)
├── .gitignore
├── docker-compose.yml            (mongo, postgres[+airflow db init], airflow-init/webserver/scheduler)
├── Dockerfile.airflow             (커스텀 Airflow 이미지)
├── pyproject.toml
├── Makefile
├── schema_contract.yaml
├── init/
│   └── 001-create-airflow-db.sql
├── extract/
│   ├── __init__.py
│   ├── db.py
│   ├── extract_pay_logs.py
│   └── extract_products.py
├── transform/
│   ├── __init__.py
│   ├── 001_fact_purchase.sql
│   ├── 002_dim_product.sql
│   └── run_transform.py
├── reconcile/
│   ├── __init__.py
│   └── reconcile.py
├── mart/
│   ├── alembic.ini
│   └── alembic/
│       ├── env.py
│       └── versions/
│           ├── 0001_initial_schema.py
│           └── 0002_role_separation.py
├── seed/
│   ├── __init__.py
│   └── seed_real_schema_data.py
├── query/
│   ├── __init__.py
│   └── lookup_by_user.py
├── dags/
│   └── poc_pipeline.py
└── tests/
    ├── __init__.py
    ├── conftest.py
    ├── test_seed.py
    ├── test_extract.py
    ├── test_transform.py
    ├── test_reconcile.py
    ├── test_query.py
    └── test_end_to_end.py
```

---

### Task 1: 프로젝트 스캐폴딩 (docker-compose, .env, pyproject.toml, schema_contract.yaml)

**Files:**
- Create: `02-airflow-poc/docker-compose.yml`
- Create: `02-airflow-poc/init/001-create-airflow-db.sql`
- Create: `02-airflow-poc/.env.example`
- Create: `02-airflow-poc/.env`
- Create: `02-airflow-poc/.gitignore`
- Create: `02-airflow-poc/pyproject.toml`
- Create: `02-airflow-poc/schema_contract.yaml`

**Interfaces:**
- Produces: `MONGO_URI`, `POSTGRES_DSN`, `ETL_MODE` 환경변수 (이후 모든 Python 모듈이 `python-dotenv`로 로드). Postgres 컨테이너에 `poc_mart`와 `airflow` 두 개 database가 생성됨.

- [ ] **Step 1: `docker-compose.yml` 작성**

```yaml
services:
  mongo:
    image: mongo:7
    ports:
      - "27019:27017"
    healthcheck:
      test: ["CMD", "mongosh", "--eval", "db.adminCommand('ping')"]
      interval: 5s
      timeout: 5s
      retries: 10

  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: poc
      POSTGRES_PASSWORD: poc
      POSTGRES_DB: poc_mart
    ports:
      - "55433:5432"
    volumes:
      - ./init:/docker-entrypoint-initdb.d
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U poc -d poc_mart"]
      interval: 5s
      timeout: 5s
      retries: 10

  airflow-init:
    build:
      context: .
      dockerfile: Dockerfile.airflow
    depends_on:
      postgres:
        condition: service_healthy
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://poc:poc@postgres:5432/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    volumes:
      - ./dags:/opt/airflow/dags
      - ./extract:/opt/airflow/extract
      - ./transform:/opt/airflow/transform
      - ./reconcile:/opt/airflow/reconcile
      - ./.env:/opt/airflow/.env
    entrypoint: /bin/bash
    command: -c "airflow db migrate && airflow users create --username admin --password admin --firstname poc --lastname poc --role Admin --email admin@example.com"

  airflow-webserver:
    build:
      context: .
      dockerfile: Dockerfile.airflow
    depends_on:
      airflow-init:
        condition: service_completed_successfully
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://poc:poc@postgres:5432/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    volumes:
      - ./dags:/opt/airflow/dags
      - ./extract:/opt/airflow/extract
      - ./transform:/opt/airflow/transform
      - ./reconcile:/opt/airflow/reconcile
      - ./.env:/opt/airflow/.env
    ports:
      - "8081:8080"
    command: webserver

  airflow-scheduler:
    build:
      context: .
      dockerfile: Dockerfile.airflow
    depends_on:
      airflow-init:
        condition: service_completed_successfully
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://poc:poc@postgres:5432/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    volumes:
      - ./dags:/opt/airflow/dags
      - ./extract:/opt/airflow/extract
      - ./transform:/opt/airflow/transform
      - ./reconcile:/opt/airflow/reconcile
      - ./.env:/opt/airflow/.env
    command: scheduler
```

- [ ] **Step 2: Postgres 초기화 스크립트 작성 (`airflow` database 생성)**

`postgres:16` 이미지는 `POSTGRES_DB`로 지정한 database 하나만 자동 생성하므로, `airflow` database는 `docker-entrypoint-initdb.d`에 마운트한 스크립트로 추가 생성한다.

```sql
-- 02-airflow-poc/init/001-create-airflow-db.sql
CREATE DATABASE airflow;
```

- [ ] **Step 3: `.env.example`, `.env`, `.gitignore` 작성**

```bash
# 02-airflow-poc/.env.example
MONGO_URI=mongodb://localhost:27019/poc_mart
POSTGRES_DSN=postgresql+psycopg2://poc:poc@localhost:55433/poc_mart
ETL_MODE=full_refresh
```

`.env`는 `.env.example`과 동일한 내용으로 만든다 (로컬 개발용, 실제 시크릿 없음).

```
# 02-airflow-poc/.gitignore
.env
__pycache__/
*.pyc
.pytest_cache/
.venv/
```

- [ ] **Step 4: `pyproject.toml` 작성**

```toml
[project]
name = "airflow-poc"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
    "pymongo>=4.8",
    "sqlalchemy>=2.0",
    "psycopg2-binary>=2.9",
    "alembic>=1.13",
    "python-dotenv>=1.0",
]

[dependency-groups]
dev = [
    "pytest>=8.0",
]

[tool.pytest.ini_options]
pythonpath = ["."]
```

- [ ] **Step 5: `schema_contract.yaml` 작성 (실 스키마 반영)**

```yaml
# 실데이터 소스: docs/superpowers/specs/2026-08-03-goorm-pay-mongodb-schema.md
# (speedwagon-mongodb MCP, env dev_goorm_pay + goorm-pay-v2-develop 레포 모델 정의 대조)
#
# 1차 POC(01-script-PoC)의 mock 스키마(purchases/enrollments/users)와는 무관한 별도 계약이다.
# "결제 = 수강신청" 구조라 enrollments에 대응하는 컬렉션이 없어 그 개념은 폐기했다.

pay_logs:
  source_collection: mongo.pay_logs
  target_table: mart.fact_purchase
  extract_mode: incremental  # updatedAt 기준 watermark
  fields:
    _id: {target: id, type: text, note: "mongo _id, PK"}
    userId: {target: user_id, type: text, note: "구글 계정 기반 해시 식별자, 이미 익명화되어 있어 PII 아님"}
    productId: {target: product_id, type: text}
    status: {target: status, type: text, note: "COMPLETE | CANCEL | WILL_CANCEL"}
    totalPayAmount: {target: amount, type: numeric}
    unit: {target: currency, type: text}
    createdAt: {target: purchased_at, type: timestamptz}
    updatedAt: {target: last_update_date, type: timestamptz, note: "watermark field"}
  excluded_pii_fields: [pgRaw, cardNumber, refundRequestUserId]

products:
  source_collection: mongo.products
  target_table: mart.dim_product
  extract_mode: full_refresh  # 레거시 문서에 신뢰 가능한 watermark 필드가 없음
  fields:
    _id: {target: id, type: text, note: "mongo _id, PK"}
    id_or_product_id: {target: product_code, type: text, note: "v2: id / 레거시: product_id"}
    name_or_product_name: {target: name, type: text, note: "v2: name / 레거시: product_name"}
    serviceType_or_service_type: {target: service_type, type: text}
    price_or_product_price: {target: price, type: numeric}
    discountedPrice_or_discounted_price: {target: discounted_price, type: numeric}
    pricingType_or_pricing_type: {target: pricing_type, type: text}
    unit: {target: currency, type: text, note: "레거시 문서엔 없음 → 기본값 'krw'"}
  excluded_pii_fields: []
  note: "레거시(2018~, snake_case)/v2(2024~, camelCase) 필드 정규화는 extract_products.py에서 수행."

# 폐기된 개념: enrollments (별도 컬렉션 없음), users (실 스키마엔 없고 userId만 존재).
```

- [ ] **Step 6: 컨테이너가 뜨는지 수동 확인**

Run: `cd 02-airflow-poc && docker compose up -d mongo postgres && docker compose ps`
Expected: `mongo`, `postgres` 모두 `healthy` 상태.

- [ ] **Step 7: Commit**

```bash
git add 02-airflow-poc/docker-compose.yml 02-airflow-poc/init 02-airflow-poc/.env.example \
        02-airflow-poc/.gitignore 02-airflow-poc/pyproject.toml 02-airflow-poc/schema_contract.yaml
git commit -m "feat: scaffold 02-airflow-poc project (docker-compose, env, schema contract)"
```

---

### Task 2: Mart 스키마 (Alembic 마이그레이션)

**Files:**
- Create: `02-airflow-poc/mart/alembic.ini`
- Create: `02-airflow-poc/mart/alembic/env.py`
- Create: `02-airflow-poc/mart/alembic/versions/0001_initial_schema.py`
- Create: `02-airflow-poc/mart/alembic/versions/0002_role_separation.py`

**Interfaces:**
- Produces: `staging.raw_pay_logs`, `staging.raw_products`, `mart.fact_purchase`, `mart.dim_product`, `mart.pipeline_state` 테이블. `mart_reader`/`mart_writer` role.

- [ ] **Step 1: `alembic.ini` 작성**

```ini
[alembic]
script_location = mart/alembic
sqlalchemy.url =

[loggers]
keys = root,sqlalchemy,alembic

[handlers]
keys = console

[formatters]
keys = generic

[logger_root]
level = WARN
handlers = console
qualname =

[logger_sqlalchemy]
level = WARN
handlers =
qualname = sqlalchemy.engine

[logger_alembic]
level = INFO
handlers =
qualname = alembic

[handler_console]
class = StreamHandler
args = (sys.stderr,)
level = NOTSET
formatter = generic

[formatter_generic]
format = %(levelname)-5.5s [%(name)s] %(message)s
datefmt = %H:%M:%S
```

- [ ] **Step 2: `alembic/env.py` 작성**

```python
import os
from logging.config import fileConfig

from alembic import context
from dotenv import load_dotenv
from sqlalchemy import engine_from_config, pool

# Alembic runs standalone (doesn't import extract.db), so .env must be
# loaded here too. load_dotenv() with no path walks up from CWD looking
# for .env, which is correct since `make migrate` runs from the repo root.
load_dotenv()

config = context.config
fileConfig(config.config_file_name)

config.set_main_option("sqlalchemy.url", os.environ["POSTGRES_DSN"])

target_metadata = None


def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url")
    context.configure(url=url, target_metadata=target_metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
```

- [ ] **Step 3: `0001_initial_schema.py` 작성**

```python
from alembic import op
import sqlalchemy as sa

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


# pay_logs -> staging.raw_pay_logs -> mart.fact_purchase
# products -> staging.raw_products -> mart.dim_product (레거시/v2 정규화된 형태)
def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS staging")
    op.execute("CREATE SCHEMA IF NOT EXISTS mart")

    op.create_table(
        "raw_pay_logs",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("product_id", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("currency", sa.Text),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )
    op.create_table(
        "raw_products",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("product_code", sa.Text, nullable=False),
        sa.Column("name", sa.Text),
        sa.Column("service_type", sa.Text),
        sa.Column("price", sa.Numeric),
        sa.Column("discounted_price", sa.Numeric),
        sa.Column("pricing_type", sa.Text),
        sa.Column("currency", sa.Text),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )
    op.create_table(
        "fact_purchase",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("product_id", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("currency", sa.Text),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )
    op.create_index("ix_fact_purchase_user_id", "fact_purchase", ["user_id"], schema="mart")
    op.create_table(
        "dim_product",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("product_code", sa.Text, nullable=False),
        sa.Column("name", sa.Text),
        sa.Column("service_type", sa.Text),
        sa.Column("price", sa.Numeric),
        sa.Column("discounted_price", sa.Numeric),
        sa.Column("pricing_type", sa.Text),
        sa.Column("currency", sa.Text),
        schema="mart",
    )
    op.create_index("ix_dim_product_product_code", "dim_product", ["product_code"], schema="mart")
    op.create_table(
        "pipeline_state",
        sa.Column("collection_name", sa.Text, primary_key=True),
        sa.Column("last_extracted_at", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )


def downgrade() -> None:
    op.drop_table("pipeline_state", schema="mart")
    op.drop_table("dim_product", schema="mart")
    op.drop_table("fact_purchase", schema="mart")
    op.drop_table("raw_products", schema="staging")
    op.drop_table("raw_pay_logs", schema="staging")
    op.execute("DROP SCHEMA IF EXISTS mart CASCADE")
    op.execute("DROP SCHEMA IF EXISTS staging CASCADE")
```

- [ ] **Step 4: `0002_role_separation.py` 작성 (1차 POC와 동일 패턴)**

```python
import os

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

# POC-local Docker only, not production secrets. Overridable via env vars
# so a local operator can rotate them without editing the migration.
MART_READER_PASSWORD = os.environ.get("MART_READER_PASSWORD", "mart_reader_pw")
MART_WRITER_PASSWORD = os.environ.get("MART_WRITER_PASSWORD", "mart_writer_pw")


def upgrade() -> None:
    op.execute(f"CREATE ROLE mart_reader LOGIN PASSWORD '{MART_READER_PASSWORD}'")
    op.execute(f"CREATE ROLE mart_writer LOGIN PASSWORD '{MART_WRITER_PASSWORD}'")

    op.execute("GRANT USAGE ON SCHEMA mart TO mart_reader")
    op.execute("GRANT SELECT ON ALL TABLES IN SCHEMA mart TO mart_reader")
    op.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA mart GRANT SELECT ON TABLES TO mart_reader")

    op.execute("GRANT USAGE ON SCHEMA staging, mart TO mart_writer")
    op.execute("GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA staging TO mart_writer")
    op.execute("GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA mart TO mart_writer")
    op.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA staging GRANT SELECT, INSERT, UPDATE ON TABLES TO mart_writer")
    op.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA mart GRANT SELECT, INSERT, UPDATE ON TABLES TO mart_writer")


def downgrade() -> None:
    op.execute("DROP OWNED BY mart_reader")
    op.execute("DROP OWNED BY mart_writer")
    op.execute("DROP ROLE IF EXISTS mart_reader")
    op.execute("DROP ROLE IF EXISTS mart_writer")
```

- [ ] **Step 5: 마이그레이션 적용해서 확인**

Run: `cd 02-airflow-poc && uv run alembic -c mart/alembic.ini upgrade head`
Expected: 에러 없이 종료. `psql`로 `\dt staging.*`, `\dt mart.*` 확인 시 5개 테이블 모두 존재.

- [ ] **Step 6: Commit**

```bash
git add 02-airflow-poc/mart
git commit -m "feat: add mart alembic schema for pay_logs/products fact+dim tables"
```

---

### Task 3: Seed 스크립트 (실 스키마 형태 샘플 데이터)

**Files:**
- Create: `02-airflow-poc/seed/__init__.py`
- Create: `02-airflow-poc/seed/seed_real_schema_data.py`
- Test: `02-airflow-poc/tests/conftest.py`
- Test: `02-airflow-poc/tests/test_seed.py`

**Interfaces:**
- Produces: `seed() -> None` — `pay_logs`/`products` 컬렉션을 실 스키마 형태(레거시+v2 혼재)로 채운다.
- Consumes: 없음 (최초 fixture).

- [ ] **Step 1: `conftest.py` 작성**

```python
import os

import pytest
from sqlalchemy import text

os.environ.setdefault("MONGO_URI", "mongodb://localhost:27019/poc_mart")
os.environ.setdefault("POSTGRES_DSN", "postgresql+psycopg2://poc:poc@localhost:55433/poc_mart")

from extract.db import get_mongo_client, get_pg_engine  # noqa: E402


@pytest.fixture
def mongo_db():
    return get_mongo_client().get_default_database()


@pytest.fixture
def pg_engine():
    engine = get_pg_engine()
    with engine.begin() as conn:
        conn.execute(
            text(
                "TRUNCATE staging.raw_pay_logs, staging.raw_products, "
                "mart.fact_purchase, mart.dim_product, mart.pipeline_state"
            )
        )
    yield engine
    engine.dispose()
```

- [ ] **Step 2: `db.py`를 미리 작성해야 conftest가 import 가능 — Task 4의 Step 1을 먼저 실행**

(다음 Task에서 `extract/db.py`를 만든다. `conftest.py`가 이를 import하므로, 이 Task의 테스트를 실행하려면 Task 4 Step 1까지 완료돼 있어야 한다. 구현 시 Task 3과 Task 4의 첫 스텝을 함께 진행한다.)

- [ ] **Step 3: `seed/seed_real_schema_data.py` 작성 — 레거시+v2 `products` 혼재 반영**

```python
from datetime import datetime, timezone

from extract.db import get_mongo_client

T0 = datetime(2026, 7, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 7, 2, tzinfo=timezone.utc)

# 실 스키마(docs/superpowers/specs/2026-08-03-goorm-pay-mongodb-schema.md) 기준.
# userId는 이미 익명화된 구글 계정 해시 형태를 흉내낸다.
PAY_LOGS = [
    {
        "_id": "pl1",
        "invoiceId": "inv_seed_1",
        "orderId": "odr_seed_1",
        "pgService": "bootpay",
        "pg": "danal",
        "pgRaw": {"receipt_id": "seed-raw-1"},
        "userId": "u1_google",
        "productId": "lec_seed_1",
        "productOwner": "owner_seed",
        "refundPossible": True,
        "serviceType": "edu",
        "status": "COMPLETE",
        "statusCode": 1,
        "unit": "krw",
        "totalPayAmount": 19950,
        "cardNumber": "4045 77** **** 4606",
        "createdAt": T0,
        "updatedAt": T0,
    },
    {
        "_id": "pl2",
        "invoiceId": "inv_seed_2",
        "orderId": "odr_seed_2",
        "pgService": "bootpay",
        "pg": "토스",
        "pgRaw": {"receipt_id": "seed-raw-2"},
        "userId": "u1_google",
        "productId": "lec_seed_2",
        "productOwner": "owner_seed",
        "refundPossible": True,
        "serviceType": "edu",
        "status": "COMPLETE",
        "statusCode": 1,
        "unit": "KRW",
        "totalPayAmount": 100,
        "cardNumber": "",
        "createdAt": T1,
        "updatedAt": T1,
    },
    {
        "_id": "pl3",
        "invoiceId": "inv_seed_3",
        "orderId": "odr_seed_3",
        "pgService": "naver",
        "pg": "naver",
        "pgRaw": {"paymentId": "seed-raw-3"},
        "userId": "u2_google",
        "productId": "lec_seed_1",
        "productOwner": "owner_seed",
        "refundPossible": True,
        "serviceType": "edu",
        "status": "CANCEL",
        "statusCode": 3,
        "unit": "usd",
        "totalPayAmount": 10,
        "cardNumber": "1111-****-****-4444",
        "createdAt": T1,
        "updatedAt": T1,
    },
]

# v2 스키마 (camelCase, Stripe 연동)
PRODUCTS_V2 = [
    {
        "_id": "prod_v2_1",
        "v2": True,
        "id": "lec_seed_1",
        "name": "Credit",
        "serviceType": "ide",
        "price": 2,
        "discountedPrice": 2,
        "pricingType": "credit",
        "unit": "usd",
        "selling": True,
        "stripe": {"productId": "prod_seed_1", "priceId": "price_seed_1"},
    },
]

# 레거시 스키마 (snake_case, 2018~, timestamps 없음)
PRODUCTS_LEGACY = [
    {
        "_id": "prod_legacy_1",
        "pay_id": "447392164467254236",
        "product_id": "lec_seed_2",
        "product_price": 10000,
        "service_type": "ide",
        "product_name": "BASIC",
        "discount": 0,
        "discounted_price": 10000,
        "period_type": "per_month",
        "date": "2018-04-19T01:01:27.724Z",
        "pricing_type": "basic",
        "selling": False,
    },
]


def seed() -> None:
    db = get_mongo_client().get_default_database()
    db.pay_logs.delete_many({})
    db.pay_logs.insert_many(PAY_LOGS)
    db.products.delete_many({})
    db.products.insert_many(PRODUCTS_V2 + PRODUCTS_LEGACY)


if __name__ == "__main__":
    seed()
```

- [ ] **Step 4: `seed/__init__.py` 작성 (빈 파일)**

```python
```

- [ ] **Step 5: `tests/test_seed.py` 작성**

```python
from seed.seed_real_schema_data import seed


def test_seed_creates_expected_documents(mongo_db):
    seed()

    assert mongo_db.pay_logs.count_documents({}) == 3
    assert mongo_db.products.count_documents({}) == 2


def test_seed_products_has_legacy_and_v2_shapes(mongo_db):
    seed()

    v2_doc = mongo_db.products.find_one({"_id": "prod_v2_1"})
    legacy_doc = mongo_db.products.find_one({"_id": "prod_legacy_1"})
    assert v2_doc["id"] == "lec_seed_1"
    assert legacy_doc["product_id"] == "lec_seed_2"
    assert "id" not in legacy_doc
```

- [ ] **Step 6: 테스트 실행 (Task 4 완료 후)**

Run: `cd 02-airflow-poc && uv run pytest tests/test_seed.py -v`
Expected: 2개 테스트 모두 PASS.

- [ ] **Step 7: Commit**

```bash
git add 02-airflow-poc/seed 02-airflow-poc/tests/conftest.py 02-airflow-poc/tests/test_seed.py 02-airflow-poc/tests/__init__.py
git commit -m "feat: seed real-schema (pay_logs/products, legacy+v2) sample data"
```

---

### Task 4: `extract/db.py` — 공통 Mongo/Postgres 연결 + watermark 유틸

**Files:**
- Create: `02-airflow-poc/extract/__init__.py`
- Create: `02-airflow-poc/extract/db.py`

**Interfaces:**
- Produces: `get_mongo_client() -> MongoClient`, `get_pg_engine() -> Engine`, `get_watermark(pg_engine, collection_name) -> datetime | None`, `set_watermark(pg_engine, collection_name, ts) -> None`.

- [ ] **Step 1: `extract/db.py` 작성 (1차 POC와 동일 — 스키마 독립적인 순수 인프라 코드)**

```python
import os
from datetime import datetime

from dotenv import load_dotenv
from pymongo import MongoClient
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

# Loaded once at import time so any script that imports from extract.db
# (CLI entrypoints, tests, etc.) gets .env picked up automatically.
load_dotenv()


def get_mongo_client() -> MongoClient:
    return MongoClient(os.environ["MONGO_URI"])


def get_pg_engine() -> Engine:
    return create_engine(os.environ["POSTGRES_DSN"], future=True)


def get_watermark(pg_engine: Engine, collection_name: str) -> datetime | None:
    with pg_engine.begin() as conn:
        row = conn.execute(
            text("SELECT last_extracted_at FROM mart.pipeline_state WHERE collection_name = :name"),
            {"name": collection_name},
        ).fetchone()
    return row[0] if row else None


def set_watermark(pg_engine: Engine, collection_name: str, ts: datetime) -> None:
    with pg_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO mart.pipeline_state (collection_name, last_extracted_at) "
                "VALUES (:name, :ts) "
                "ON CONFLICT (collection_name) DO UPDATE SET last_extracted_at = EXCLUDED.last_extracted_at"
            ),
            {"name": collection_name, "ts": ts},
        )
```

- [ ] **Step 2: `extract/__init__.py` 작성 (빈 파일)**

```python
```

- [ ] **Step 3: import가 되는지 확인**

Run: `cd 02-airflow-poc && uv run python -c "from extract.db import get_mongo_client, get_pg_engine; print('ok')"`
Expected: `ok` 출력.

- [ ] **Step 4: Task 3의 seed 테스트를 지금 실행해서 통과 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_seed.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add 02-airflow-poc/extract/__init__.py 02-airflow-poc/extract/db.py
git commit -m "feat: add mongo/postgres connection + watermark utils"
```

---

### Task 5: `extract_pay_logs.py` — incremental extract + PII 제외

**Files:**
- Create: `02-airflow-poc/extract/extract_pay_logs.py`
- Test: `02-airflow-poc/tests/test_extract.py`

**Interfaces:**
- Consumes: `extract.db.get_mongo_client`, `get_pg_engine`, `get_watermark`, `set_watermark`
- Produces: `ExtractResult(extracted: int, skipped: int, max_last_update_date: datetime | None)`, `extract_pay_logs(mongo_db, pg_engine, mode: str, since: datetime | None) -> ExtractResult`. `ExtractResult`는 Task 6에서 재사용된다.

- [ ] **Step 1: 실패하는 테스트 먼저 작성 (`tests/test_extract.py` 신규 생성)**

```python
from datetime import datetime, timezone

from sqlalchemy import text

from extract.db import get_watermark, set_watermark
from extract.extract_pay_logs import extract_pay_logs
from seed.seed_real_schema_data import seed


def test_extract_pay_logs_happy_path(mongo_db, pg_engine):
    seed()

    result = extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 0
    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_pay_logs")).scalar_one()
        first_row = conn.execute(text("SELECT * FROM staging.raw_pay_logs LIMIT 1")).mappings().first()
    assert count == 3
    assert "pgRaw" not in first_row
    assert "cardNumber" not in first_row


def test_extract_pay_logs_is_idempotent(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_pay_logs")).scalar_one()
    assert count == 3


def test_extract_pay_logs_skips_malformed_documents(mongo_db, pg_engine):
    seed()
    mongo_db.pay_logs.insert_one(
        {
            "_id": "pl_bad",
            "userId": "u3_google",
            "productId": None,
            "status": "COMPLETE",
            "totalPayAmount": 100,
            "createdAt": datetime(2026, 7, 3, tzinfo=timezone.utc),
            "updatedAt": datetime(2026, 7, 3, tzinfo=timezone.utc),
        }
    )

    result = extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 1


def test_extract_pay_logs_incremental_uses_watermark(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    watermark = datetime.now(timezone.utc)
    set_watermark(pg_engine, "pay_logs", watermark)

    result = extract_pay_logs(
        mongo_db, pg_engine, mode="incremental", since=get_watermark(pg_engine, "pay_logs")
    )

    assert result.extracted == 0
    assert result.skipped == 0
```

- [ ] **Step 2: 테스트가 실패하는지 확인 (모듈이 아직 없음)**

Run: `cd 02-airflow-poc && uv run pytest tests/test_extract.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'extract.extract_pay_logs'`

- [ ] **Step 3: `extract/extract_pay_logs.py` 구현**

```python
import logging
import os
from dataclasses import dataclass
from datetime import datetime

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import get_mongo_client, get_pg_engine, get_watermark, set_watermark

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = ("userId", "productId", "status", "totalPayAmount", "createdAt", "updatedAt")
SKIP_RATE_THRESHOLD = 0.05
SKIP_RATE_MIN_SAMPLE = 20

UPSERT_SQL = text(
    "INSERT INTO staging.raw_pay_logs (id, user_id, product_id, status, amount, currency, purchased_at, last_update_date) "
    "VALUES (:id, :user_id, :product_id, :status, :amount, :currency, :purchased_at, :last_update_date) "
    "ON CONFLICT (id) DO UPDATE SET "
    "user_id = EXCLUDED.user_id, product_id = EXCLUDED.product_id, status = EXCLUDED.status, "
    "amount = EXCLUDED.amount, currency = EXCLUDED.currency, "
    "purchased_at = EXCLUDED.purchased_at, last_update_date = EXCLUDED.last_update_date"
)


@dataclass
class ExtractResult:
    extracted: int
    skipped: int
    max_last_update_date: datetime | None = None


def extract_pay_logs(mongo_db: Database, pg_engine: Engine, mode: str, since: datetime | None) -> ExtractResult:
    query: dict = {}
    if mode == "incremental" and since is not None:
        query["updatedAt"] = {"$gt": since}

    # pgRaw(PG사 원본 응답)와 cardNumber는 projection 단계에서 원천 배제한다.
    cursor = mongo_db.pay_logs.find(
        query,
        projection={
            "userId": 1,
            "productId": 1,
            "status": 1,
            "totalPayAmount": 1,
            "unit": 1,
            "createdAt": 1,
            "updatedAt": 1,
        },
    )

    extracted = 0
    skipped = 0
    max_last_update_date: datetime | None = None
    with pg_engine.begin() as conn:
        for doc in cursor:
            if any(doc.get(field) is None for field in REQUIRED_FIELDS):
                logger.warning("skipping pay_log %s: missing required field", doc.get("_id"))
                skipped += 1
                continue
            conn.execute(
                UPSERT_SQL,
                {
                    "id": str(doc["_id"]),
                    "user_id": doc["userId"],
                    "product_id": doc["productId"],
                    "status": doc["status"],
                    "amount": doc["totalPayAmount"],
                    "currency": doc.get("unit"),
                    "purchased_at": doc["createdAt"],
                    "last_update_date": doc["updatedAt"],
                },
            )
            extracted += 1
            doc_last_update_date = doc["updatedAt"]
            if max_last_update_date is None or doc_last_update_date > max_last_update_date:
                max_last_update_date = doc_last_update_date

    total = extracted + skipped
    if total >= SKIP_RATE_MIN_SAMPLE and skipped / total > SKIP_RATE_THRESHOLD:
        raise RuntimeError(f"skip rate {skipped}/{total} exceeds {SKIP_RATE_THRESHOLD:.0%} threshold")

    return ExtractResult(extracted=extracted, skipped=skipped, max_last_update_date=max_last_update_date)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    mode = os.environ.get("ETL_MODE", "incremental")
    mongo_db = get_mongo_client().get_default_database()
    pg_engine = get_pg_engine()

    since = get_watermark(pg_engine, "pay_logs") if mode == "incremental" else None

    result = extract_pay_logs(mongo_db, pg_engine, mode, since)
    logger.info("pay_logs: extracted=%d skipped=%d", result.extracted, result.skipped)

    if result.extracted > 0 and result.max_last_update_date is not None:
        set_watermark(pg_engine, "pay_logs", result.max_last_update_date)


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_extract.py -v`
Expected: 4개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 02-airflow-poc/extract/extract_pay_logs.py 02-airflow-poc/tests/test_extract.py
git commit -m "feat: add extract_pay_logs with incremental watermark + PII exclusion"
```

---

### Task 6: `extract_products.py` — 레거시/v2 스키마 정규화 + full-refresh

**Files:**
- Modify: `02-airflow-poc/tests/test_extract.py`
- Create: `02-airflow-poc/extract/extract_products.py`

**Interfaces:**
- Consumes: `extract.extract_pay_logs.ExtractResult`, `extract.db.get_mongo_client`, `get_pg_engine`
- Produces: `extract_products(mongo_db, pg_engine) -> ExtractResult` (mode/watermark 없음 — 항상 full-refresh)

- [ ] **Step 1: 실패하는 테스트 추가 (`tests/test_extract.py`에 이어서 작성)**

`test_extract.py`는 Task 5에서 이미 `from seed.seed_real_schema_data import seed`를 파일 상단에 import해뒀다. 아래 함수들을 그 아래(Task 5의 4개 테스트 뒤)에 이어서 추가하고, 파일 상단에 `from extract.extract_products import extract_products`를 추가한다.

```python
from extract.extract_products import extract_products


def test_extract_products_normalizes_legacy_and_v2(mongo_db, pg_engine):
    seed()

    result = extract_products(mongo_db, pg_engine)

    assert result.extracted == 2
    assert result.skipped == 0
    with pg_engine.begin() as conn:
        v2_row = conn.execute(
            text("SELECT * FROM staging.raw_products WHERE id = 'prod_v2_1'")
        ).mappings().first()
        legacy_row = conn.execute(
            text("SELECT * FROM staging.raw_products WHERE id = 'prod_legacy_1'")
        ).mappings().first()
    assert v2_row["product_code"] == "lec_seed_1"
    assert v2_row["currency"] == "usd"
    assert legacy_row["product_code"] == "lec_seed_2"
    assert legacy_row["currency"] == "krw"  # 레거시엔 unit 필드가 없어 기본값 사용
    assert legacy_row["price"] == 10000


def test_extract_products_is_full_refresh_idempotent(mongo_db, pg_engine):
    seed()
    extract_products(mongo_db, pg_engine)
    extract_products(mongo_db, pg_engine)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_products")).scalar_one()
    assert count == 2


def test_extract_products_skips_documents_without_code_or_price(mongo_db, pg_engine):
    seed()
    mongo_db.products.insert_one({"_id": "prod_bad", "name": "no code or price"})

    result = extract_products(mongo_db, pg_engine)

    assert result.extracted == 2
    assert result.skipped == 1
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_extract.py -v -k products`
Expected: FAIL — `ModuleNotFoundError: No module named 'extract.extract_products'`

- [ ] **Step 3: `extract/extract_products.py` 구현 (레거시/v2 필드 정규화)**

```python
import logging
import os

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import get_mongo_client, get_pg_engine
from extract.extract_pay_logs import ExtractResult

logger = logging.getLogger(__name__)

SKIP_RATE_THRESHOLD = 0.05
SKIP_RATE_MIN_SAMPLE = 20

UPSERT_SQL = text(
    "INSERT INTO staging.raw_products (id, product_code, name, service_type, price, discounted_price, pricing_type, currency) "
    "VALUES (:id, :product_code, :name, :service_type, :price, :discounted_price, :pricing_type, :currency) "
    "ON CONFLICT (id) DO UPDATE SET "
    "product_code = EXCLUDED.product_code, name = EXCLUDED.name, service_type = EXCLUDED.service_type, "
    "price = EXCLUDED.price, discounted_price = EXCLUDED.discounted_price, "
    "pricing_type = EXCLUDED.pricing_type, currency = EXCLUDED.currency"
)


def _normalize(doc: dict) -> dict:
    """레거시(snake_case)와 v2(camelCase) product 문서를 하나의 형태로 합친다."""
    return {
        "product_code": doc.get("id") or doc.get("product_id"),
        "name": doc.get("name") or doc.get("product_name"),
        "service_type": doc.get("serviceType") or doc.get("service_type"),
        "price": doc.get("price") if doc.get("price") is not None else doc.get("product_price"),
        "discounted_price": (
            doc.get("discountedPrice") if doc.get("discountedPrice") is not None else doc.get("discounted_price")
        ),
        "pricing_type": doc.get("pricingType") or doc.get("pricing_type"),
        # 레거시 문서엔 unit 필드가 없다 — 레거시 가격은 전부 KRW로 확인되어 기본값을 krw로 둔다.
        "currency": doc.get("unit") or "krw",
    }


def extract_products(mongo_db: Database, pg_engine: Engine) -> ExtractResult:
    # products는 레거시 문서에 신뢰 가능한 watermark 필드가 없어 항상 전체를 다시 읽는다.
    cursor = mongo_db.products.find({})

    extracted = 0
    skipped = 0
    with pg_engine.begin() as conn:
        for doc in cursor:
            normalized = _normalize(doc)
            if normalized["product_code"] is None or normalized["price"] is None:
                logger.warning("skipping product %s: missing product_code or price", doc.get("_id"))
                skipped += 1
                continue
            conn.execute(UPSERT_SQL, {"id": str(doc["_id"]), **normalized})
            extracted += 1

    total = extracted + skipped
    if total >= SKIP_RATE_MIN_SAMPLE and skipped / total > SKIP_RATE_THRESHOLD:
        raise RuntimeError(f"skip rate {skipped}/{total} exceeds {SKIP_RATE_THRESHOLD:.0%} threshold")

    return ExtractResult(extracted=extracted, skipped=skipped, max_last_update_date=None)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    mongo_db = get_mongo_client().get_default_database()
    pg_engine = get_pg_engine()

    result = extract_products(mongo_db, pg_engine)
    logger.info("products: extracted=%d skipped=%d", result.extracted, result.skipped)


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_extract.py -v`
Expected: 7개 테스트(pay_logs 4개 + products 3개) 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 02-airflow-poc/extract/extract_products.py 02-airflow-poc/tests/test_extract.py
git commit -m "feat: add extract_products with legacy/v2 schema normalization"
```

---

### Task 7: Transform (freshness-guard UPSERT → mart)

**Files:**
- Create: `02-airflow-poc/transform/__init__.py`
- Create: `02-airflow-poc/transform/001_fact_purchase.sql`
- Create: `02-airflow-poc/transform/002_dim_product.sql`
- Create: `02-airflow-poc/transform/run_transform.py`
- Create: `02-airflow-poc/tests/test_transform.py`

**Interfaces:**
- Consumes: `staging.raw_pay_logs`, `staging.raw_products` (Task 5, 6에서 채워짐)
- Produces: `run_transform(pg_engine, sql_dir=SQL_DIR) -> None` — `mart.fact_purchase`, `mart.dim_product`를 채운다.

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```python
# 02-airflow-poc/tests/test_transform.py
from datetime import datetime, timezone

from sqlalchemy import text

from extract.extract_pay_logs import extract_pay_logs
from extract.extract_products import extract_products
from seed.seed_real_schema_data import seed
from transform.run_transform import run_transform


def test_transform_populates_fact_purchase(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM mart.fact_purchase")).scalar_one()
    assert count == 3


def test_transform_populates_dim_product(mongo_db, pg_engine):
    seed()
    extract_products(mongo_db, pg_engine)

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM mart.dim_product")).scalar_one()
    assert count == 2


def test_transform_does_not_overwrite_with_stale_data(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        conn.execute(
            text("UPDATE staging.raw_pay_logs SET amount = 1, last_update_date = :old WHERE id = 'pl1'"),
            {"old": datetime(2020, 1, 1, tzinfo=timezone.utc)},
        )

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        amount = conn.execute(text("SELECT amount FROM mart.fact_purchase WHERE id = 'pl1'")).scalar_one()
    assert amount == 19950
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_transform.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'transform.run_transform'`

- [ ] **Step 3: SQL + `run_transform.py` 구현**

```sql
-- 02-airflow-poc/transform/001_fact_purchase.sql
INSERT INTO mart.fact_purchase (id, user_id, product_id, status, amount, currency, purchased_at, last_update_date)
SELECT id, user_id, product_id, status, amount, currency, purchased_at, last_update_date
FROM staging.raw_pay_logs
ON CONFLICT (id) DO UPDATE SET
    user_id = EXCLUDED.user_id,
    product_id = EXCLUDED.product_id,
    status = EXCLUDED.status,
    amount = EXCLUDED.amount,
    currency = EXCLUDED.currency,
    purchased_at = EXCLUDED.purchased_at,
    last_update_date = EXCLUDED.last_update_date
WHERE mart.fact_purchase.last_update_date < EXCLUDED.last_update_date;
```

```sql
-- 02-airflow-poc/transform/002_dim_product.sql
-- products는 신뢰 가능한 watermark가 없어 항상 최신 staging 값으로 덮어쓴다 (freshness guard 없음).
INSERT INTO mart.dim_product (id, product_code, name, service_type, price, discounted_price, pricing_type, currency)
SELECT id, product_code, name, service_type, price, discounted_price, pricing_type, currency
FROM staging.raw_products
ON CONFLICT (id) DO UPDATE SET
    product_code = EXCLUDED.product_code,
    name = EXCLUDED.name,
    service_type = EXCLUDED.service_type,
    price = EXCLUDED.price,
    discounted_price = EXCLUDED.discounted_price,
    pricing_type = EXCLUDED.pricing_type,
    currency = EXCLUDED.currency;
```

```python
# 02-airflow-poc/transform/run_transform.py
import logging
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).parent


def run_transform(pg_engine: Engine, sql_dir: Path = SQL_DIR) -> None:
    sql_files = sorted(sql_dir.glob("*.sql"))
    for sql_file in sql_files:
        sql = sql_file.read_text()
        with pg_engine.begin() as conn:
            conn.execute(text(sql))
        logger.info("applied transform: %s", sql_file.name)


def main() -> None:
    from extract.db import get_pg_engine

    logging.basicConfig(level=logging.INFO)
    run_transform(get_pg_engine())


if __name__ == "__main__":
    main()
```

```python
# 02-airflow-poc/transform/__init__.py
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_transform.py -v`
Expected: 3개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 02-airflow-poc/transform 02-airflow-poc/tests/test_transform.py
git commit -m "feat: add transform SQL for fact_purchase/dim_product"
```

---

### Task 8: `query/lookup_by_user.py` — 개인조회

**Files:**
- Create: `02-airflow-poc/query/__init__.py`
- Create: `02-airflow-poc/query/lookup_by_user.py`
- Create: `02-airflow-poc/tests/test_query.py`

**Interfaces:**
- Consumes: `mart.fact_purchase` (Task 7 산출물)
- Produces: `lookup_by_user(pg_engine, user_id: str) -> dict` (키: `"purchases"`)

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```python
# 02-airflow-poc/tests/test_query.py
from extract.extract_pay_logs import extract_pay_logs
from query.lookup_by_user import lookup_by_user
from seed.seed_real_schema_data import seed
from transform.run_transform import run_transform


def test_lookup_by_user_returns_purchases(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    result = lookup_by_user(pg_engine, "u1_google")

    assert len(result["purchases"]) == 2
    assert result["purchases"][0]["product_id"] in ("lec_seed_1", "lec_seed_2")


def test_lookup_by_user_returns_empty_for_unknown_user(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    result = lookup_by_user(pg_engine, "unknown_user")

    assert result["purchases"] == []
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_query.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'query.lookup_by_user'`

- [ ] **Step 3: `query/lookup_by_user.py` 구현**

```python
from sqlalchemy import text
from sqlalchemy.engine import Engine

PURCHASE_SQL = text(
    "SELECT id, product_id, status, amount, currency, purchased_at FROM mart.fact_purchase "
    "WHERE user_id = :user_id ORDER BY purchased_at"
)


def lookup_by_user(pg_engine: Engine, user_id: str) -> dict:
    with pg_engine.begin() as conn:
        purchases = conn.execute(PURCHASE_SQL, {"user_id": user_id}).mappings().all()

    return {"purchases": [dict(row) for row in purchases]}


def main() -> None:
    import json
    import sys

    from extract.db import get_pg_engine

    if len(sys.argv) != 2:
        print("usage: python -m query.lookup_by_user <user_id>", file=sys.stderr)
        raise SystemExit(1)

    result = lookup_by_user(get_pg_engine(), sys.argv[1])
    print(json.dumps(result, default=str, indent=2))


if __name__ == "__main__":
    main()
```

```python
# 02-airflow-poc/query/__init__.py
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_query.py -v`
Expected: 2개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 02-airflow-poc/query 02-airflow-poc/tests/test_query.py
git commit -m "feat: add lookup_by_user query"
```

---

### Task 9: `reconcile/reconcile.py` — Mongo vs mart 정합성 감사

**Files:**
- Create: `02-airflow-poc/reconcile/__init__.py`
- Create: `02-airflow-poc/reconcile/reconcile.py`
- Create: `02-airflow-poc/tests/test_reconcile.py`

**Interfaces:**
- Consumes: `mongo_db.pay_logs`, `mongo_db.products`, `staging.raw_pay_logs`, `staging.raw_products`
- Produces: `reconcile_pay_logs(mongo_db, pg_engine) -> None` (불일치 시 `ReconciliationError` raise), `reconcile_products(mongo_db, pg_engine) -> None` (불일치 시 `ReconciliationError` raise), `main()` — 둘 다 실행 후 실패 시 `sys.exit(1)` (BashOperator가 종료 코드로 성공/실패 판정).

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```python
# 02-airflow-poc/tests/test_reconcile.py
import pytest
from sqlalchemy import text

from extract.extract_pay_logs import extract_pay_logs
from extract.extract_products import extract_products
from reconcile.reconcile import ReconciliationError, reconcile_pay_logs, reconcile_products
from seed.seed_real_schema_data import seed


def test_reconcile_pay_logs_passes_when_in_sync(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    reconcile_pay_logs(mongo_db, pg_engine)  # raise하지 않으면 통과


def test_reconcile_pay_logs_fails_on_count_drift(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    with pg_engine.begin() as conn:
        conn.execute(text("DELETE FROM staging.raw_pay_logs WHERE id = 'pl1'"))

    with pytest.raises(ReconciliationError):
        reconcile_pay_logs(mongo_db, pg_engine)


def test_reconcile_products_passes_when_in_sync(mongo_db, pg_engine):
    seed()
    extract_products(mongo_db, pg_engine)

    reconcile_products(mongo_db, pg_engine)


def test_reconcile_products_fails_on_count_drift(mongo_db, pg_engine):
    seed()
    extract_products(mongo_db, pg_engine)
    with pg_engine.begin() as conn:
        conn.execute(text("DELETE FROM staging.raw_products WHERE id = 'prod_v2_1'"))

    with pytest.raises(ReconciliationError):
        reconcile_products(mongo_db, pg_engine)
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_reconcile.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'reconcile.reconcile'`

- [ ] **Step 3: `reconcile/reconcile.py` 구현**

```python
import logging
import sys

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import get_mongo_client, get_pg_engine

logger = logging.getLogger(__name__)


class ReconciliationError(Exception):
    """Mongo 원본과 staging/mart 사이에 드리프트가 발견됐을 때 발생시킨다."""


def reconcile_pay_logs(mongo_db: Database, pg_engine: Engine) -> None:
    mongo_count = mongo_db.pay_logs.count_documents({})
    mongo_max_updated = mongo_db.pay_logs.find_one(sort=[("updatedAt", -1)])
    mongo_max_updated_at = mongo_max_updated["updatedAt"] if mongo_max_updated else None

    with pg_engine.begin() as conn:
        staging_count = conn.execute(text("SELECT count(*) FROM staging.raw_pay_logs")).scalar_one()
        staging_max_updated_at = conn.execute(
            text("SELECT max(last_update_date) FROM staging.raw_pay_logs")
        ).scalar_one()

    if mongo_count != staging_count:
        raise ReconciliationError(
            f"pay_logs count drift: mongo={mongo_count} staging={staging_count}"
        )
    if mongo_max_updated_at is not None and mongo_max_updated_at != staging_max_updated_at:
        raise ReconciliationError(
            f"pay_logs watermark drift: mongo_max_updatedAt={mongo_max_updated_at} "
            f"staging_max_last_update_date={staging_max_updated_at}"
        )
    logger.info("pay_logs reconciled OK: count=%d", mongo_count)


def reconcile_products(mongo_db: Database, pg_engine: Engine) -> None:
    mongo_count = mongo_db.products.count_documents({})

    with pg_engine.begin() as conn:
        staging_count = conn.execute(text("SELECT count(*) FROM staging.raw_products")).scalar_one()

    if mongo_count != staging_count:
        raise ReconciliationError(
            f"products count drift: mongo={mongo_count} staging={staging_count}"
        )
    logger.info("products reconciled OK: count=%d", mongo_count)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    mongo_db = get_mongo_client().get_default_database()
    pg_engine = get_pg_engine()

    try:
        reconcile_pay_logs(mongo_db, pg_engine)
        reconcile_products(mongo_db, pg_engine)
    except ReconciliationError as exc:
        logger.error("reconciliation failed: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
```

```python
# 02-airflow-poc/reconcile/__init__.py
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_reconcile.py -v`
Expected: 4개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 02-airflow-poc/reconcile 02-airflow-poc/tests/test_reconcile.py
git commit -m "feat: add mongo-vs-mart reconciliation task"
```

---

### Task 10: Airflow 인프라 (커스텀 이미지 + DAG)

**Files:**
- Create: `02-airflow-poc/Dockerfile.airflow`
- Create: `02-airflow-poc/dags/poc_pipeline.py`

**Interfaces:**
- Consumes: `extract.extract_pay_logs`, `extract.extract_products`, `transform.run_transform`, `reconcile.reconcile` (CLI 엔트리포인트, `python -m` 형태로 BashOperator에서 실행)
- Produces: Airflow DAG `poc_pipeline` (스케줄 `@daily`, task: `extract_pay_logs >> extract_products >> transform >> reconcile`)

- [ ] **Step 1: `Dockerfile.airflow` 작성**

```dockerfile
FROM apache/airflow:2.9.3-python3.11

USER airflow

COPY --chown=airflow:root pyproject.toml /opt/airflow/pyproject.toml

RUN pip install --no-cache-dir \
    pymongo>=4.8 \
    sqlalchemy>=2.0 \
    psycopg2-binary>=2.9 \
    python-dotenv>=1.0

ENV PYTHONPATH=/opt/airflow
```

- [ ] **Step 2: `dags/poc_pipeline.py` 작성**

```python
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="poc_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={"retries": 0},
) as dag:
    extract_pay_logs = BashOperator(
        task_id="extract_pay_logs",
        bash_command="cd /opt/airflow && python -m extract.extract_pay_logs",
    )

    extract_products = BashOperator(
        task_id="extract_products",
        bash_command="cd /opt/airflow && python -m extract.extract_products",
    )

    transform = BashOperator(
        task_id="transform",
        bash_command="cd /opt/airflow && python -m transform.run_transform",
    )

    reconcile = BashOperator(
        task_id="reconcile",
        bash_command="cd /opt/airflow && python -m reconcile.reconcile",
    )

    extract_pay_logs >> extract_products >> transform >> reconcile
```

- [ ] **Step 3: docker-compose 볼륨에 `mart`/`seed`/`query`/`schema_contract.yaml`도 마운트하도록 Task 1의 `docker-compose.yml`을 보완**

`extract`/`transform`/`reconcile`만 마운트되어 있으면 DAG 실행에는 충분하지만(`mart`/`seed`/`query`는 DAG task가 직접 호출하지 않음), `extract.db`가 `.env`를 프로젝트 루트 기준으로 탐색하므로 `.env`가 `/opt/airflow/.env`에 마운트되어 있어야 한다 (Task 1에서 이미 반영됨). 추가 변경 없음 — 확인만 한다.

Run: `cd 02-airflow-poc && grep -c "\.env" docker-compose.yml`
Expected: `0`보다 큰 값 (이미 3개 서비스에 `.env` 볼륨 마운트가 있어야 함).

- [ ] **Step 4: Airflow 컨테이너 빌드 + 기동**

Run: `cd 02-airflow-poc && docker compose up -d --build`
Expected: `airflow-init`이 `exited (0)`으로 완료되고, `airflow-webserver`/`airflow-scheduler`가 `running` 상태.

- [ ] **Step 5: DAG를 1회성으로 실행해 4개 task가 순서대로 성공하는지 확인**

Run: `docker compose exec airflow-scheduler airflow dags test poc_pipeline 2026-08-03`
Expected: 로그에 `extract_pay_logs`, `extract_products`, `transform`, `reconcile` 4개 task가 순서대로 `Marking task as SUCCESS`로 표시됨.

- [ ] **Step 6: 드리프트 주입 후 reconcile이 실제로 실패하는지 확인**

Run:
```bash
docker compose exec postgres psql -U poc -d poc_mart -c "DELETE FROM staging.raw_pay_logs WHERE id = (SELECT id FROM staging.raw_pay_logs LIMIT 1);"
docker compose exec airflow-scheduler airflow tasks test poc_pipeline reconcile 2026-08-03
```
Expected: 로그에 `pay_logs count drift` 에러와 함께 task가 실패로 표시됨(0이 아닌 종료 코드).

- [ ] **Step 7: Commit**

```bash
git add 02-airflow-poc/Dockerfile.airflow 02-airflow-poc/dags
git commit -m "feat: add Airflow poc_pipeline DAG (extract_pay_logs >> extract_products >> transform >> reconcile)"
```

---

### Task 11: End-to-end 테스트, Makefile, README

**Files:**
- Create: `02-airflow-poc/tests/test_end_to_end.py`
- Create: `02-airflow-poc/Makefile`
- Create: `02-airflow-poc/README.md`

**Interfaces:**
- Consumes: Task 3~9의 모든 함수 (`seed`, `extract_pay_logs`, `extract_products`, `run_transform`, `lookup_by_user`, `reconcile_pay_logs`, `reconcile_products`)

- [ ] **Step 1: `tests/test_end_to_end.py` 작성**

```python
from extract.extract_pay_logs import extract_pay_logs
from extract.extract_products import extract_products
from query.lookup_by_user import lookup_by_user
from reconcile.reconcile import reconcile_pay_logs, reconcile_products
from seed.seed_real_schema_data import seed
from transform.run_transform import run_transform


def test_full_pipeline_end_to_end(mongo_db, pg_engine):
    seed()

    pl_result = extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    p_result = extract_products(mongo_db, pg_engine)
    run_transform(pg_engine)

    assert pl_result.extracted == 3
    assert p_result.extracted == 2

    reconcile_pay_logs(mongo_db, pg_engine)
    reconcile_products(mongo_db, pg_engine)

    u1 = lookup_by_user(pg_engine, "u1_google")
    u2 = lookup_by_user(pg_engine, "u2_google")
    u3 = lookup_by_user(pg_engine, "unknown_user")

    assert len(u1["purchases"]) == 2
    assert len(u2["purchases"]) == 1
    assert u3["purchases"] == []
```

- [ ] **Step 2: 테스트 실행해서 통과 확인**

Run: `cd 02-airflow-poc && uv run pytest tests/test_end_to_end.py -v`
Expected: PASS.

- [ ] **Step 3: `Makefile` 작성**

```makefile
.PHONY: up down seed migrate extract transform reconcile query test airflow-up airflow-down dag-test

up:
	docker compose up -d mongo postgres

down:
	docker compose down -v

seed:
	uv run python -m seed.seed_real_schema_data

migrate:
	uv run alembic -c mart/alembic.ini upgrade head

extract:
	uv run python -m extract.extract_pay_logs
	uv run python -m extract.extract_products

transform:
	uv run python -m transform.run_transform

reconcile:
	uv run python -m reconcile.reconcile

query:
	uv run python -m query.lookup_by_user $(USER_ID)

test:
	uv run pytest -v

airflow-up:
	docker compose up -d --build

airflow-down:
	docker compose down -v

dag-test:
	docker compose exec airflow-scheduler airflow dags test poc_pipeline $(shell date +%Y-%m-%d)
```

- [ ] **Step 4: `README.md` 작성**

```markdown
# 2차 POC: Airflow 배치 오케스트레이션

1차 POC(`../01-script-PoC/`)와 동일한 incremental-extract + freshness-guard-UPSERT 패턴을
`goorm_pay` 실 스키마(`pay_logs`/`products`)에 맞춰 재구현하고, Airflow(`LocalExecutor`)로
스케줄링 + reconciliation 안전망을 검증하는 POC.

설계 스펙: `../docs/superpowers/specs/2026-08-03-airflow-batch-poc-design.md`
실 스키마 조사 결과: `../docs/superpowers/specs/2026-08-03-goorm-pay-mongodb-schema.md`

## 로컬(스크립트만) 실행

\`\`\`bash
cp .env.example .env
make up          # mongo + postgres
make migrate      # mart 스키마 생성
make seed         # 실 스키마 형태 샘플 데이터 시딩
make extract
make transform
make reconcile
make query USER_ID=u1_google
make test
\`\`\`

## Airflow로 실행

\`\`\`bash
make airflow-up   # mongo + postgres + airflow-init/webserver/scheduler
make dag-test     # poc_pipeline DAG을 1회성으로 실행
\`\`\`

webserver: http://localhost:8081 (admin/admin)

## 1차 POC와의 차이

- 데이터 소스: mock(`purchases`/`enrollments`) → 실 스키마(`pay_logs`/`products`, `goorm_pay` DB 기준)
- `enrollments` 개념 폐기 ("결제 완료 = 수강 시작" 구조라 별도 컬렉션이 없음)
- `products`는 레거시(2018~, snake_case)/v2(2024~, camelCase) 스키마가 공존 — extract 단계에서 정규화
- 사람이 `make`로 수동 실행하던 것을 Airflow DAG(`poc_pipeline`)이 `@daily`로 스케줄링
- `reconcile` task 추가 — Mongo 원본과 mart 사이 드리프트를 감사하고, 발견 시 실패로 표면화
```

- [ ] **Step 5: 전체 테스트 스위트 실행**

Run: `cd 02-airflow-poc && uv run pytest -v`
Expected: 모든 테스트(seed 2 + extract 7 + transform 3 + query 2 + reconcile 4 + end_to_end 1 = 19개) PASS.

- [ ] **Step 6: Commit**

```bash
git add 02-airflow-poc/tests/test_end_to_end.py 02-airflow-poc/Makefile 02-airflow-poc/README.md
git commit -m "feat: add end-to-end test, Makefile targets, and README for 02-airflow-poc"
```

---

## Self-Review

**Spec coverage:**
- 실 스키마 반영(`pay_logs`/`products`, 레거시/v2 정규화) → Task 3, 6
- `enrollments` 폐기 → 전 태스크에서 `pay_logs`/`products`만 다룸(반영됨)
- Airflow LocalExecutor, 기존 Postgres에 `airflow` DB 추가(컨테이너 새로 안 띄움) → Task 1, 10
- DAG `poc_pipeline` (`extract_pay_logs >> extract_products >> transform >> reconcile`), `@daily` → Task 10
- Reconciliation(count + watermark 비교, 실패 시 비정상 종료) → Task 9
- 01-script-PoC 미수정 → Global Constraints에 명시, 전 태스크에서 `02-airflow-poc/`만 건드림
- PII 제외(`pgRaw`/`cardNumber`/`refundRequestUserId`) → Task 5
- 로컬 시딩(실 dev 클러스터 미접속) → Task 3
- smoke-level 테스트 → 각 태스크 3~4개 테스트로 제한, 커버리지 강제 없음

**Placeholder scan:** 전 태스크 코드 블록에 실제 동작하는 코드 포함, "TODO"/"similar to" 문구 없음.

**Type consistency:** `ExtractResult`는 Task 5에서 정의되어 Task 6·9·11에서 동일한 필드(`extracted`, `skipped`, `max_last_update_date`)로 일관되게 사용됨. `lookup_by_user`의 반환 키(`"purchases"`)는 Task 8·11에서 동일.
