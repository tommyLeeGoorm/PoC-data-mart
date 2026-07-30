# 구름EDU 데이터 마트 POC Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** MongoDB(mock) → PostgreSQL 마트로 구매/수강 데이터를 멱등하게 적재하고, `user_id` 기준 개인 조회를 로컬 Docker 환경에서 검증한다.

**Architecture:** docker-compose(mongo + postgres) 위에서 Python(uv) 스크립트가 순차 실행된다: seed → extract(PII 제외, staging UPSERT) → transform(순수 .sql, mart UPSERT with freshness guard) → query(개인 조회). transform은 `.sql` 파일 + 얇은 러너로 분리해 향후 dbt로 이관하기 쉽게 만든다.

**Tech Stack:** Python 3.11+, uv, PyMongo, SQLAlchemy 2.0 (Core, `text()` 기반), psycopg2-binary, Alembic, pytest, Docker Compose (mongo:7, postgres:16).

## Global Constraints

- 언어/도구는 Python + uv로 통일한다 (스펙 §기술 스택 결정).
- `user_id`(mongo `_id`)는 PII가 아니므로 해시/익명화 없이 그대로 사용한다 (스펙 §PII 처리 원칙).
- email 등 PII 필드는 extract 단계의 select에서부터 제외한다. 어떤 staging/mart 테이블에도 들어가지 않는다.
- 멱등성 3원칙을 모든 extract/transform 코드가 지켜야 한다: (1) staging은 `id` 기준 UPSERT, (2) mart는 `last_update_date`가 더 최신일 때만 UPSERT, (3) `pipeline_state` watermark는 extract 성공 시에만 갱신 (스펙 §데이터 흐름).
- CDC(`op` c/u/d), 삭제 처리, 집계 마트, Keycloak, dbt 전환 실행은 이번 스코프에 포함하지 않는다 (스펙 §스코프 아웃).
- 테스트는 스모크 수준으로 완화되어 있다: 컴포넌트당 happy path + 멱등성 재실행 확인 정도면 충분하다. 80% 커버리지 요구는 이번 POC엔 적용하지 않는다 (스펙 §테스트 범위, 사용자 승인 2026-07-30).
- 레포 위치: `/Users/taek/Desktop/goorm/poc-data-mart/` (신규 독립 디렉토리, git 루트).

---

## File Structure

```
poc-data-mart/
├── pyproject.toml
├── docker-compose.yml
├── .env.example
├── Makefile
├── README.md
├── schema_contract.yaml
├── seed/
│   ├── __init__.py
│   └── seed_mock_data.py
├── extract/
│   ├── __init__.py
│   ├── db.py
│   ├── extract_purchases.py
│   └── extract_enrollments.py
├── transform/
│   ├── __init__.py
│   ├── run_transform.py
│   ├── 001_fact_purchase.sql
│   └── 002_fact_enrollment.sql
├── query/
│   ├── __init__.py
│   └── lookup_by_user.py
├── mart/
│   ├── alembic.ini
│   └── alembic/
│       ├── env.py
│       └── versions/
│           └── 0001_initial_schema.py
└── tests/
    ├── conftest.py
    ├── test_schema.py
    ├── test_seed.py
    ├── test_extract.py
    ├── test_transform.py
    └── test_query.py
```

---

### Task 1: 프로젝트 스캐폴드 (docker-compose, uv, Makefile)

**Files:**
- Create: `pyproject.toml`
- Create: `docker-compose.yml`
- Create: `.env.example`
- Create: `Makefile`
- Create: `seed/__init__.py`, `extract/__init__.py`, `transform/__init__.py`, `query/__init__.py`, `tests/__init__.py` (빈 파일)

**Interfaces:**
- Produces: `docker compose up -d`로 mongo(27018), postgres(55432) 컨테이너 기동. 이후 모든 태스크가 이 컨테이너에 접속한다.

- [ ] **Step 1: pyproject.toml 작성**

```toml
[project]
name = "poc-data-mart"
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

- [ ] **Step 2: docker-compose.yml 작성**

```yaml
services:
  mongo:
    image: mongo:7
    ports:
      - "27018:27017"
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
      - "55432:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U poc -d poc_mart"]
      interval: 5s
      timeout: 5s
      retries: 10
```

- [ ] **Step 3: .env.example 작성**

```
MONGO_URI=mongodb://localhost:27018/poc_mart
POSTGRES_DSN=postgresql+psycopg2://poc:poc@localhost:55432/poc_mart
ETL_MODE=full_refresh
```

- [ ] **Step 4: Makefile 작성**

```makefile
.PHONY: up down seed migrate extract transform query test

up:
	docker compose up -d

down:
	docker compose down -v

seed:
	uv run python -m seed.seed_mock_data

migrate:
	uv run alembic -c mart/alembic.ini upgrade head

extract:
	uv run python -m extract.extract_purchases
	uv run python -m extract.extract_enrollments

transform:
	uv run python -m transform.run_transform

query:
	uv run python -m query.lookup_by_user $(USER_ID)

test:
	uv run pytest -v
```

- [ ] **Step 5: 패키지 디렉토리 생성**

```bash
mkdir -p seed extract transform query mart/alembic/versions tests
touch seed/__init__.py extract/__init__.py transform/__init__.py query/__init__.py tests/__init__.py
```

- [ ] **Step 6: uv 초기화 및 컨테이너 기동 검증**

```bash
cp .env.example .env
uv sync
docker compose up -d
sleep 5
docker compose ps
```

Expected: `mongo`, `postgres` 서비스 모두 `Up (healthy)` 상태.

- [ ] **Step 7: Commit**

```bash
git add pyproject.toml docker-compose.yml .env.example Makefile seed extract transform query tests .gitignore 2>/dev/null
echo -e ".env\n.venv\n__pycache__/\n*.pyc" > .gitignore
git add .gitignore
git commit -m "chore: scaffold POC project (docker-compose, uv, Makefile)"
```

---

### Task 2: DB 스키마 마이그레이션 + 테스트 픽스처

**Files:**
- Create: `mart/alembic.ini`
- Create: `mart/alembic/env.py`
- Create: `mart/alembic/versions/0001_initial_schema.py`
- Create: `schema_contract.yaml`
- Create: `tests/conftest.py`
- Test: `tests/test_schema.py`

**Interfaces:**
- Consumes: Task 1의 `docker compose up -d`로 기동된 postgres (`localhost:55432`)
- Produces: `staging.raw_purchases`, `staging.raw_enrollments`, `mart.fact_purchase`, `mart.fact_enrollment`, `mart.pipeline_state` 테이블. 이후 모든 태스크가 이 스키마에 의존한다.
- Produces: `tests/conftest.py`의 `mongo_db`, `pg_engine` fixture — 이후 모든 테스트가 이 fixture를 사용한다.

- [ ] **Step 1: alembic.ini 작성**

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

- [ ] **Step 2: alembic/env.py 작성**

```python
import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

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

- [ ] **Step 3: 초기 마이그레이션 작성** (`mart/alembic/versions/0001_initial_schema.py`)

```python
from alembic import op
import sqlalchemy as sa

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS staging")
    op.execute("CREATE SCHEMA IF NOT EXISTS mart")

    op.create_table(
        "raw_purchases",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("course_id", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )
    op.create_table(
        "raw_enrollments",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("course_id", sa.Text, nullable=False),
        sa.Column("progress", sa.Numeric, nullable=False),
        sa.Column("enrolled_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )
    op.create_table(
        "fact_purchase",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("course_id", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )
    op.create_index("ix_fact_purchase_user_id", "fact_purchase", ["user_id"], schema="mart")
    op.create_table(
        "fact_enrollment",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("course_id", sa.Text, nullable=False),
        sa.Column("progress", sa.Numeric, nullable=False),
        sa.Column("enrolled_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )
    op.create_index("ix_fact_enrollment_user_id", "fact_enrollment", ["user_id"], schema="mart")
    op.create_table(
        "pipeline_state",
        sa.Column("collection_name", sa.Text, primary_key=True),
        sa.Column("last_extracted_at", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )


def downgrade() -> None:
    op.drop_table("pipeline_state", schema="mart")
    op.drop_table("fact_enrollment", schema="mart")
    op.drop_table("fact_purchase", schema="mart")
    op.drop_table("raw_enrollments", schema="staging")
    op.drop_table("raw_purchases", schema="staging")
    op.execute("DROP SCHEMA IF EXISTS mart CASCADE")
    op.execute("DROP SCHEMA IF EXISTS staging CASCADE")
```

- [ ] **Step 4: 마이그레이션 적용**

```bash
uv run alembic -c mart/alembic.ini upgrade head
```

Expected: `Running upgrade -> 0001, initial schema` 로그 출력, 에러 없음.

- [ ] **Step 5: schema_contract.yaml 작성**

```yaml
purchases:
  source_collection: mongo.purchases
  target_table: mart.fact_purchase
  fields:
    _id: {target: id, type: text, note: "mongo _id, not PII, used as PK"}
    user_id: {target: user_id, type: text}
    course_id: {target: course_id, type: text}
    amount: {target: amount, type: numeric}
    purchased_at: {target: purchased_at, type: timestamptz}
    last_update_date: {target: last_update_date, type: timestamptz, note: "watermark field for incremental extract + upsert ordering"}
  excluded_pii_fields: []

enrollments:
  source_collection: mongo.enrollments
  target_table: mart.fact_enrollment
  fields:
    _id: {target: id, type: text}
    user_id: {target: user_id, type: text}
    course_id: {target: course_id, type: text}
    progress: {target: progress, type: numeric}
    enrolled_at: {target: enrolled_at, type: timestamptz}
    last_update_date: {target: last_update_date, type: timestamptz}
  excluded_pii_fields: []

users:
  source_collection: mongo.users
  target_table: null
  note: "users 컬렉션은 mart로 동기화하지 않는다. user_id(mongo _id)는 FK로만 참조되고, email 등 PII는 MongoDB replica 밖으로 나가지 않는다."
  excluded_pii_fields: [email]
```

- [ ] **Step 6: 실패하는 스키마 테스트 작성** (`tests/test_schema.py`)

```python
from sqlalchemy import inspect


def test_migration_creates_expected_tables(pg_engine):
    inspector = inspect(pg_engine)
    assert "raw_purchases" in inspector.get_table_names(schema="staging")
    assert "raw_enrollments" in inspector.get_table_names(schema="staging")
    assert "fact_purchase" in inspector.get_table_names(schema="mart")
    assert "fact_enrollment" in inspector.get_table_names(schema="mart")
    assert "pipeline_state" in inspector.get_table_names(schema="mart")
```

- [ ] **Step 7: conftest.py 작성** (fixture가 없으므로 test_schema는 이 시점에 IMPORT ERROR로 실패)

```python
import os

import pytest
from sqlalchemy import text

os.environ.setdefault("MONGO_URI", "mongodb://localhost:27018/poc_mart")
os.environ.setdefault("POSTGRES_DSN", "postgresql+psycopg2://poc:poc@localhost:55432/poc_mart")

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
                "TRUNCATE staging.raw_purchases, staging.raw_enrollments, "
                "mart.fact_purchase, mart.fact_enrollment, mart.pipeline_state"
            )
        )
    yield engine
    engine.dispose()
```

이 시점엔 `extract/db.py`가 아직 없으므로 (Task 4에서 생성) 테스트는 `ModuleNotFoundError`로 실패한다 — 이것이 이 태스크의 "RED" 상태다. 이 태스크는 스키마 검증까지만 하고, `extract/db.py`는 Task 4에서 만든다. 따라서 **Task 2에서는 conftest.py 대신 test_schema.py 전용의 최소 엔진 헬퍼를 임시로 두지 않고, Task 4 완료 후 test_schema.py가 통과하도록 순서를 조정한다** — 아래 Step 8 참고.

- [ ] **Step 8: extract/db.py를 이 태스크에서 최소 버전으로 먼저 생성** (Task 4에서 watermark 함수 추가로 확장)

```python
# extract/db.py
import os

from pymongo import MongoClient
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine


def get_mongo_client() -> MongoClient:
    return MongoClient(os.environ["MONGO_URI"])


def get_pg_engine() -> Engine:
    return create_engine(os.environ["POSTGRES_DSN"], future=True)
```

- [ ] **Step 9: 테스트 실행 확인**

```bash
uv run pytest tests/test_schema.py -v
```

Expected: PASS (5개 assert 모두 통과).

- [ ] **Step 10: Commit**

```bash
git add mart schema_contract.yaml tests/conftest.py tests/test_schema.py extract/db.py
git commit -m "feat: add mart/staging schema migration and test fixtures"
```

---

### Task 3: Mock 데이터 시드 스크립트

**Files:**
- Create: `seed/seed_mock_data.py`
- Test: `tests/test_seed.py`

**Interfaces:**
- Consumes: `extract.db.get_mongo_client` (Task 2)
- Produces: `seed.seed_mock_data.seed() -> None` — mongo에 `users`(3), `purchases`(3), `enrollments`(3) 문서 생성. 이후 모든 extract 테스트가 이 함수를 호출한다.

- [ ] **Step 1: 실패하는 테스트 작성** (`tests/test_seed.py`)

```python
from seed.seed_mock_data import seed


def test_seed_creates_expected_documents(mongo_db):
    seed()

    assert mongo_db.users.count_documents({}) == 3
    assert mongo_db.purchases.count_documents({}) == 3
    assert mongo_db.enrollments.count_documents({}) == 3
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
uv run pytest tests/test_seed.py -v
```

Expected: FAIL — `ModuleNotFoundError: No module named 'seed.seed_mock_data'` (또는 `ImportError`).

- [ ] **Step 3: 시드 스크립트 구현** (`seed/seed_mock_data.py`)

```python
from datetime import datetime, timezone

from extract.db import get_mongo_client

T0 = datetime(2026, 7, 1, tzinfo=timezone.utc)

USERS = [
    {"_id": "u1", "email": "sohee@example.com", "created_at": T0},
    {"_id": "u2", "email": "minwoo@example.com", "created_at": T0},
    {"_id": "u3", "email": "jiho@example.com", "created_at": T0},
]

PURCHASES = [
    {"_id": "p1", "user_id": "u1", "course_id": "c1", "amount": 150000, "purchased_at": T0, "last_update_date": T0},
    {"_id": "p2", "user_id": "u1", "course_id": "c2", "amount": 90000, "purchased_at": T0, "last_update_date": T0},
    {"_id": "p3", "user_id": "u2", "course_id": "c1", "amount": 150000, "purchased_at": T0, "last_update_date": T0},
]

ENROLLMENTS = [
    {"_id": "e1", "user_id": "u1", "course_id": "c1", "progress": 40, "enrolled_at": T0, "last_update_date": T0},
    {"_id": "e2", "user_id": "u1", "course_id": "c2", "progress": 10, "enrolled_at": T0, "last_update_date": T0},
    {"_id": "e3", "user_id": "u2", "course_id": "c1", "progress": 100, "enrolled_at": T0, "last_update_date": T0},
]


def seed() -> None:
    db = get_mongo_client().get_default_database()
    for name, docs in (("users", USERS), ("purchases", PURCHASES), ("enrollments", ENROLLMENTS)):
        collection = db[name]
        collection.delete_many({})
        collection.insert_many(docs)


if __name__ == "__main__":
    seed()
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
uv run pytest tests/test_seed.py -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add seed/seed_mock_data.py tests/test_seed.py
git commit -m "feat: add mock data seed script for purchases/enrollments"
```

---

### Task 4: extract_purchases (PII 제외, UPSERT, watermark)

**Files:**
- Modify: `extract/db.py` (watermark 함수 추가)
- Create: `extract/extract_purchases.py`
- Test: `tests/test_extract.py`

**Interfaces:**
- Consumes: `seed.seed_mock_data.seed()` (Task 3), `staging.raw_purchases` 테이블 (Task 2)
- Produces:
  - `extract.db.get_watermark(pg_engine, collection_name: str) -> datetime | None`
  - `extract.db.set_watermark(pg_engine, collection_name: str, ts: datetime) -> None`
  - `extract.extract_purchases.ExtractResult` (dataclass: `extracted: int`, `skipped: int`)
  - `extract.extract_purchases.extract_purchases(mongo_db, pg_engine, mode: str, since: datetime | None) -> ExtractResult` — Task 5, 6, 7이 이 시그니처를 그대로 재사용한다.

- [ ] **Step 1: 실패하는 테스트 작성** (`tests/test_extract.py`)

```python
from datetime import datetime, timezone

from sqlalchemy import text

from extract.extract_purchases import extract_purchases
from seed.seed_mock_data import seed


def test_extract_purchases_happy_path(mongo_db, pg_engine):
    seed()

    result = extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 0
    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_purchases")).scalar_one()
        first_row = conn.execute(text("SELECT * FROM staging.raw_purchases LIMIT 1")).mappings().first()
    assert count == 3
    assert "email" not in first_row


def test_extract_purchases_is_idempotent(mongo_db, pg_engine):
    seed()
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_purchases")).scalar_one()
    assert count == 3


def test_extract_purchases_skips_malformed_documents(mongo_db, pg_engine):
    seed()
    mongo_db.purchases.insert_one(
        {
            "_id": "p_bad",
            "user_id": "u3",
            "course_id": "c1",
            "amount": None,
            "purchased_at": datetime(2026, 7, 1, tzinfo=timezone.utc),
            "last_update_date": datetime(2026, 7, 1, tzinfo=timezone.utc),
        }
    )

    result = extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 1
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
uv run pytest tests/test_extract.py -v
```

Expected: FAIL — `ModuleNotFoundError: No module named 'extract.extract_purchases'`.

- [ ] **Step 3: extract/db.py에 watermark 함수 추가**

```python
# extract/db.py 전체 (기존 내용에 아래 함수 추가)
import os
from datetime import datetime

from pymongo import MongoClient
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine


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

- [ ] **Step 4: extract_purchases.py 구현**

```python
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timezone

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import get_mongo_client, get_pg_engine, get_watermark, set_watermark

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = ("user_id", "course_id", "amount", "purchased_at", "last_update_date")
SKIP_RATE_THRESHOLD = 0.05

UPSERT_SQL = text(
    "INSERT INTO staging.raw_purchases (id, user_id, course_id, amount, purchased_at, last_update_date) "
    "VALUES (:id, :user_id, :course_id, :amount, :purchased_at, :last_update_date) "
    "ON CONFLICT (id) DO UPDATE SET "
    "user_id = EXCLUDED.user_id, course_id = EXCLUDED.course_id, amount = EXCLUDED.amount, "
    "purchased_at = EXCLUDED.purchased_at, last_update_date = EXCLUDED.last_update_date"
)


@dataclass
class ExtractResult:
    extracted: int
    skipped: int


def extract_purchases(mongo_db: Database, pg_engine: Engine, mode: str, since: datetime | None) -> ExtractResult:
    query: dict = {}
    if mode == "incremental" and since is not None:
        query["last_update_date"] = {"$gt": since}

    # PII(email 등)는 애초에 projection에 없으므로 select 단계에서 원천 배제된다.
    cursor = mongo_db.purchases.find(
        query,
        projection={"user_id": 1, "course_id": 1, "amount": 1, "purchased_at": 1, "last_update_date": 1},
    )

    extracted = 0
    skipped = 0
    with pg_engine.begin() as conn:
        for doc in cursor:
            if any(doc.get(field) is None for field in REQUIRED_FIELDS):
                logger.warning("skipping purchase %s: missing required field", doc.get("_id"))
                skipped += 1
                continue
            conn.execute(
                UPSERT_SQL,
                {
                    "id": str(doc["_id"]),
                    "user_id": doc["user_id"],
                    "course_id": doc["course_id"],
                    "amount": doc["amount"],
                    "purchased_at": doc["purchased_at"],
                    "last_update_date": doc["last_update_date"],
                },
            )
            extracted += 1

    total = extracted + skipped
    if total > 0 and skipped / total > SKIP_RATE_THRESHOLD:
        raise RuntimeError(f"skip rate {skipped}/{total} exceeds {SKIP_RATE_THRESHOLD:.0%} threshold")

    return ExtractResult(extracted=extracted, skipped=skipped)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    mode = os.environ.get("ETL_MODE", "incremental")
    mongo_db = get_mongo_client().get_default_database()
    pg_engine = get_pg_engine()

    since = get_watermark(pg_engine, "purchases") if mode == "incremental" else None
    result = extract_purchases(mongo_db, pg_engine, mode, since)
    logger.info("purchases: extracted=%d skipped=%d", result.extracted, result.skipped)

    set_watermark(pg_engine, "purchases", datetime.now(timezone.utc))


if __name__ == "__main__":
    main()
```

- [ ] **Step 5: 테스트 통과 확인**

```bash
uv run pytest tests/test_extract.py -v
```

Expected: PASS (3개 테스트 모두).

- [ ] **Step 6: Commit**

```bash
git add extract/db.py extract/extract_purchases.py tests/test_extract.py
git commit -m "feat: add extract_purchases with PII exclusion and idempotent upsert"
```

---

### Task 5: extract_enrollments (동일 패턴)

**Files:**
- Create: `extract/extract_enrollments.py`
- Modify: `tests/test_extract.py` (enrollment 테스트 추가)

**Interfaces:**
- Consumes: Task 4의 `extract.db` 함수들
- Produces: `extract.extract_enrollments.extract_enrollments(mongo_db, pg_engine, mode: str, since: datetime | None) -> ExtractResult` — Task 7에서 함께 호출된다.

- [ ] **Step 1: 실패하는 테스트 추가** (`tests/test_extract.py` 끝에 추가)

```python
from extract.extract_enrollments import extract_enrollments


def test_extract_enrollments_happy_path(mongo_db, pg_engine):
    seed()

    result = extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 0
    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_enrollments")).scalar_one()
    assert count == 3


def test_extract_enrollments_is_idempotent(mongo_db, pg_engine):
    seed()
    extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)
    extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_enrollments")).scalar_one()
    assert count == 3
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
uv run pytest tests/test_extract.py -v -k enrollment
```

Expected: FAIL — `ModuleNotFoundError: No module named 'extract.extract_enrollments'`.

- [ ] **Step 3: extract_enrollments.py 구현**

```python
import logging
import os
from datetime import datetime, timezone

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import get_mongo_client, get_pg_engine, get_watermark, set_watermark
from extract.extract_purchases import ExtractResult

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = ("user_id", "course_id", "progress", "enrolled_at", "last_update_date")
SKIP_RATE_THRESHOLD = 0.05

UPSERT_SQL = text(
    "INSERT INTO staging.raw_enrollments (id, user_id, course_id, progress, enrolled_at, last_update_date) "
    "VALUES (:id, :user_id, :course_id, :progress, :enrolled_at, :last_update_date) "
    "ON CONFLICT (id) DO UPDATE SET "
    "user_id = EXCLUDED.user_id, course_id = EXCLUDED.course_id, progress = EXCLUDED.progress, "
    "enrolled_at = EXCLUDED.enrolled_at, last_update_date = EXCLUDED.last_update_date"
)


def extract_enrollments(mongo_db: Database, pg_engine: Engine, mode: str, since: datetime | None) -> ExtractResult:
    query: dict = {}
    if mode == "incremental" and since is not None:
        query["last_update_date"] = {"$gt": since}

    cursor = mongo_db.enrollments.find(
        query,
        projection={"user_id": 1, "course_id": 1, "progress": 1, "enrolled_at": 1, "last_update_date": 1},
    )

    extracted = 0
    skipped = 0
    with pg_engine.begin() as conn:
        for doc in cursor:
            if any(doc.get(field) is None for field in REQUIRED_FIELDS):
                logger.warning("skipping enrollment %s: missing required field", doc.get("_id"))
                skipped += 1
                continue
            conn.execute(
                UPSERT_SQL,
                {
                    "id": str(doc["_id"]),
                    "user_id": doc["user_id"],
                    "course_id": doc["course_id"],
                    "progress": doc["progress"],
                    "enrolled_at": doc["enrolled_at"],
                    "last_update_date": doc["last_update_date"],
                },
            )
            extracted += 1

    total = extracted + skipped
    if total > 0 and skipped / total > SKIP_RATE_THRESHOLD:
        raise RuntimeError(f"skip rate {skipped}/{total} exceeds {SKIP_RATE_THRESHOLD:.0%} threshold")

    return ExtractResult(extracted=extracted, skipped=skipped)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    mode = os.environ.get("ETL_MODE", "incremental")
    mongo_db = get_mongo_client().get_default_database()
    pg_engine = get_pg_engine()

    since = get_watermark(pg_engine, "enrollments") if mode == "incremental" else None
    result = extract_enrollments(mongo_db, pg_engine, mode, since)
    logger.info("enrollments: extracted=%d skipped=%d", result.extracted, result.skipped)

    set_watermark(pg_engine, "enrollments", datetime.now(timezone.utc))


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: 테스트 통과 확인**

```bash
uv run pytest tests/test_extract.py -v
```

Expected: PASS (5개 테스트 전체: purchases 3개 + enrollments 2개).

- [ ] **Step 5: Commit**

```bash
git add extract/extract_enrollments.py tests/test_extract.py
git commit -m "feat: add extract_enrollments mirroring extract_purchases pattern"
```

---

### Task 6: transform (staging → mart, freshness guard)

**Files:**
- Create: `transform/001_fact_purchase.sql`
- Create: `transform/002_fact_enrollment.sql`
- Create: `transform/run_transform.py`
- Test: `tests/test_transform.py`

**Interfaces:**
- Consumes: `staging.raw_purchases`, `staging.raw_enrollments` (Task 4, 5)
- Produces: `transform.run_transform.run_transform(pg_engine) -> None` — Task 7이 이 함수를 호출해 조회 전 mart를 채운다.

- [ ] **Step 1: 실패하는 테스트 작성** (`tests/test_transform.py`)

```python
from datetime import datetime, timezone

from sqlalchemy import text

from extract.extract_purchases import extract_purchases
from seed.seed_mock_data import seed
from transform.run_transform import run_transform


def test_transform_populates_mart(mongo_db, pg_engine):
    seed()
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM mart.fact_purchase")).scalar_one()
    assert count == 3


def test_transform_does_not_overwrite_with_stale_data(mongo_db, pg_engine):
    seed()
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        conn.execute(
            text("UPDATE staging.raw_purchases SET amount = 1, last_update_date = :old WHERE id = 'p1'"),
            {"old": datetime(2020, 1, 1, tzinfo=timezone.utc)},
        )

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        amount = conn.execute(text("SELECT amount FROM mart.fact_purchase WHERE id = 'p1'")).scalar_one()
    assert amount == 150000
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
uv run pytest tests/test_transform.py -v
```

Expected: FAIL — `ModuleNotFoundError: No module named 'transform.run_transform'`.

- [ ] **Step 3: transform SQL 파일 작성** (`transform/001_fact_purchase.sql`)

```sql
INSERT INTO mart.fact_purchase (id, user_id, course_id, amount, purchased_at, last_update_date)
SELECT id, user_id, course_id, amount, purchased_at, last_update_date
FROM staging.raw_purchases
ON CONFLICT (id) DO UPDATE SET
    user_id = EXCLUDED.user_id,
    course_id = EXCLUDED.course_id,
    amount = EXCLUDED.amount,
    purchased_at = EXCLUDED.purchased_at,
    last_update_date = EXCLUDED.last_update_date
WHERE mart.fact_purchase.last_update_date < EXCLUDED.last_update_date;
```

- [ ] **Step 4: transform SQL 파일 작성** (`transform/002_fact_enrollment.sql`)

```sql
INSERT INTO mart.fact_enrollment (id, user_id, course_id, progress, enrolled_at, last_update_date)
SELECT id, user_id, course_id, progress, enrolled_at, last_update_date
FROM staging.raw_enrollments
ON CONFLICT (id) DO UPDATE SET
    user_id = EXCLUDED.user_id,
    course_id = EXCLUDED.course_id,
    progress = EXCLUDED.progress,
    enrolled_at = EXCLUDED.enrolled_at,
    last_update_date = EXCLUDED.last_update_date
WHERE mart.fact_enrollment.last_update_date < EXCLUDED.last_update_date;
```

- [ ] **Step 5: run_transform.py 구현**

```python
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
    import os

    from extract.db import get_pg_engine

    logging.basicConfig(level=logging.INFO)
    run_transform(get_pg_engine())


if __name__ == "__main__":
    main()
```

- [ ] **Step 6: 테스트 통과 확인**

```bash
uv run pytest tests/test_transform.py -v
```

Expected: PASS (2개 테스트 모두 — 특히 stale 데이터가 mart를 덮어쓰지 않는지 확인하는 두 번째 테스트가 멱등성 원칙 #2를 직접 검증한다).

- [ ] **Step 7: Commit**

```bash
git add transform/001_fact_purchase.sql transform/002_fact_enrollment.sql transform/run_transform.py tests/test_transform.py
git commit -m "feat: add staging-to-mart transform with freshness guard"
```

---

### Task 7: 개인 조회 (lookup_by_user)

**Files:**
- Create: `query/lookup_by_user.py`
- Test: `tests/test_query.py`

**Interfaces:**
- Consumes: `mart.fact_purchase`, `mart.fact_enrollment` (Task 6)
- Produces: `query.lookup_by_user.lookup_by_user(pg_engine, user_id: str) -> dict` — `{"purchases": [...], "enrollments": [...]}`. 이 함수가 나중에 MCP 서버가 감쌀 대상이다.

- [ ] **Step 1: 실패하는 테스트 작성** (`tests/test_query.py`)

```python
from extract.extract_enrollments import extract_enrollments
from extract.extract_purchases import extract_purchases
from query.lookup_by_user import lookup_by_user
from seed.seed_mock_data import seed
from transform.run_transform import run_transform


def test_lookup_by_user_returns_purchases_and_enrollments(mongo_db, pg_engine):
    seed()
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)
    extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    result = lookup_by_user(pg_engine, "u1")

    assert len(result["purchases"]) == 2
    assert len(result["enrollments"]) == 2
    assert all("course_id" in p for p in result["purchases"])
    assert all("email" not in p for p in result["purchases"])


def test_lookup_by_user_unknown_user_returns_empty(pg_engine):
    result = lookup_by_user(pg_engine, "nonexistent")

    assert result == {"purchases": [], "enrollments": []}
```

- [ ] **Step 2: 테스트 실패 확인**

```bash
uv run pytest tests/test_query.py -v
```

Expected: FAIL — `ModuleNotFoundError: No module named 'query.lookup_by_user'`.

- [ ] **Step 3: lookup_by_user.py 구현**

```python
from sqlalchemy import text
from sqlalchemy.engine import Engine

PURCHASE_SQL = text(
    "SELECT id, course_id, amount, purchased_at FROM mart.fact_purchase "
    "WHERE user_id = :user_id ORDER BY purchased_at"
)
ENROLLMENT_SQL = text(
    "SELECT id, course_id, progress, enrolled_at FROM mart.fact_enrollment "
    "WHERE user_id = :user_id ORDER BY enrolled_at"
)


def lookup_by_user(pg_engine: Engine, user_id: str) -> dict:
    with pg_engine.begin() as conn:
        purchases = conn.execute(PURCHASE_SQL, {"user_id": user_id}).mappings().all()
        enrollments = conn.execute(ENROLLMENT_SQL, {"user_id": user_id}).mappings().all()

    return {
        "purchases": [dict(row) for row in purchases],
        "enrollments": [dict(row) for row in enrollments],
    }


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

- [ ] **Step 4: 테스트 통과 확인**

```bash
uv run pytest tests/test_query.py -v
```

Expected: PASS (2개 테스트 모두).

- [ ] **Step 5: Commit**

```bash
git add query/lookup_by_user.py tests/test_query.py
git commit -m "feat: add personal lookup query for purchases and enrollments"
```

---

### Task 8: End-to-end 검증 + README

**Files:**
- Create: `README.md`
- Test: `tests/test_end_to_end.py`

**Interfaces:**
- Consumes: 모든 이전 태스크의 함수 (`seed`, `extract_purchases`, `extract_enrollments`, `run_transform`, `lookup_by_user`)
- Produces: 없음 (최종 검증 태스크)

- [ ] **Step 1: 실패하는 end-to-end 테스트 작성** (`tests/test_end_to_end.py`)

```python
from extract.extract_enrollments import extract_enrollments
from extract.extract_purchases import extract_purchases
from query.lookup_by_user import lookup_by_user
from seed.seed_mock_data import seed
from transform.run_transform import run_transform


def test_full_pipeline_end_to_end(mongo_db, pg_engine):
    seed()

    p_result = extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)
    e_result = extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    assert p_result.extracted == 3
    assert e_result.extracted == 3

    u1 = lookup_by_user(pg_engine, "u1")
    u2 = lookup_by_user(pg_engine, "u2")
    u3 = lookup_by_user(pg_engine, "u3")

    assert len(u1["purchases"]) == 2 and len(u1["enrollments"]) == 2
    assert len(u2["purchases"]) == 1 and len(u2["enrollments"]) == 1
    assert u3["purchases"] == [] and u3["enrollments"] == []
```

- [ ] **Step 2: 테스트 실행 확인 (이미 모든 컴포넌트가 존재하므로 바로 통과해야 함)**

```bash
uv run pytest tests/test_end_to_end.py -v
```

Expected: PASS. 만약 FAIL하면 이전 태스크 어딘가의 시그니처 불일치이므로, 실패 메시지를 보고 해당 태스크로 돌아가 수정한다.

- [ ] **Step 3: README.md 작성**

```markdown
# 구름EDU 데이터 마트 POC

## 빠른 시작

\`\`\`bash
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
\`\`\`

## 설계 문서

- 설계안: `docs/superpowers/specs/2026-07-30-poc-data-mart-design.md`
- 구현 계획: `docs/superpowers/plans/2026-07-30-poc-data-mart.md`

## 스코프

이번 POC는 개인 조회(user_id 기준 구매/수강 이력)만 검증한다. 집계 조회, CDC,
Keycloak 인증, dbt 전환은 다음 단계 과제다 — 자세한 내용은 설계 문서의
"스코프 아웃" 섹션 참고.
```

- [ ] **Step 4: Commit**

```bash
git add README.md tests/test_end_to_end.py
git commit -m "test: add end-to-end pipeline smoke test and quick-start README"
```

---

## Self-Review Notes

- **스펙 커버리지**: 아키텍처(Task 1,6), PII 원칙(Task 4,5 — projection에서 email 배제), 멱등성 3원칙(Task 4 UPSERT / Task 6 freshness guard / Task 4·5 watermark), 에러 처리(Task 4·5 skip rate), 테스트 스모크 범위(모든 태스크 1~2개 테스트), 기술 스택(Task 1 uv/pyproject) 모두 태스크로 매핑됨. 집계 마트/CDC/Keycloak/dbt 전환 실행은 스펙에서도 스코프 아웃이므로 태스크 없음 — 의도된 누락.
- **Placeholder 스캔**: TBD/TODO 없음. 모든 코드 블록은 실행 가능한 전체 내용.
- **타입 일관성 확인**: `extract_purchases`/`extract_enrollments`는 동일 시그니처 `(mongo_db, pg_engine, mode: str, since: datetime | None) -> ExtractResult`, `ExtractResult`는 Task 4에서 정의되고 Task 5가 import해서 재사용(중복 정의 없음). `run_transform(pg_engine) -> None`, `lookup_by_user(pg_engine, user_id: str) -> dict` 모두 태스크 간 일관되게 사용됨.
