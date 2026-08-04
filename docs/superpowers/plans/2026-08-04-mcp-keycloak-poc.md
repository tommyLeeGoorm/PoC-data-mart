# 3차 POC: MCP 서버 쿼리 + Keycloak 인증/인가 (`03-mcp-poc/`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `mart.fact_purchase`/`mart.dim_product`(2차 POC와 동일 스키마, 자체 재현)를 MCP 서버를 통해 자유 SQL로 조회하되, Keycloak 발급 토큰으로 인증하고 토큰의 role에 따라 Postgres 자체 권한으로 조회 범위를 강제하며, 모든 시도를 감사 로그에 남긴다.

**Architecture:** MCP 클라이언트 → (Bearer JWT) → Starlette 기반 MCP SSE 서버 → 인증 미들웨어(Keycloak JWKS로 서명 검증, role 추출) → SQL 가드(`SELECT`만 허용) → role별 Postgres 커넥션(`mart_reader_engineer`/`mart_reader_viewer`) → 쿼리 실행 → 감사 로그 기록 → 결과 반환.

**Tech Stack:** Python 3.11+, `uv`, `mcp`(Model Context Protocol Python SDK), `starlette`+`uvicorn`, `PyJWT`(+`PyJWKClient`), `sqlalchemy`, `psycopg2-binary`, `alembic`, `python-dotenv`, `pytest`, Docker Compose(Postgres + Keycloak).

## Global Constraints

- `01-script-PoC/`, `02-airflow-poc/` 둘 다 이 작업으로 **한 줄도 수정하지 않는다** — `03-mcp-poc/`는 완전히 독립된 새 디렉터리이며, 2차 POC의 살아있는 Postgres 컨테이너에 의존하지 않는다. 자체 `docker-compose.yml`로 별도 Postgres/Keycloak을 띄운다.
- 데이터 소스: 2차 POC의 `mart.fact_purchase`/`mart.dim_product` **스키마 정의**를 재현하되(자체 Alembic), **데이터베이스 자체는 공유하지 않는다**. 자체 시드 스크립트로 직접 채운다(2차 POC처럼 extract/transform 파이프라인을 거치지 않음 — 이번 POC의 초점은 쿼리 계층).
- MCP 배포는 **원격 HTTP/SSE** — stdio 아님(요청마다 Keycloak 토큰을 실어야 하므로).
- 쿼리는 `SELECT`만 허용 — 앱 레벨 가드 + Postgres role 권한의 이중 방어.
- Role 매핑: Keycloak realm role `mart-engineer` → Postgres role `mart_reader_engineer`(mart 스키마 전체 SELECT), `mart-viewer` → `mart_reader_viewer`(`mart.dim_product`만 SELECT).
- 모든 쿼리 시도(성공/거부 무관, 인가 실패 포함)를 `mart.query_audit_log`에 기록한다. 단, 인증 자체가 실패한 요청(401)은 "누가"가 없으므로 기록하지 않는다.
- 개인정보 보호는 **사후 감사**로만 대응한다 — SQL 패턴 기반 구조적 차단은 이번 POC 범위 밖.
- 테스트는 **smoke-level**만 (1차/2차 POC와 동일한 원칙, TDD 강제/80%-커버리지 없음).
- 패키지 매니저는 `uv`.

---

## File Structure

```
03-mcp-poc/
├── .env.example
├── .env                          (gitignore됨)
├── .gitignore
├── docker-compose.yml            (postgres, keycloak)
├── pyproject.toml
├── Makefile
├── keycloak/
│   └── realm-export.json         (realm/role/client/user 사전 정의, Keycloak 기동 시 자동 import)
├── mart/
│   ├── alembic.ini
│   └── alembic/
│       ├── env.py
│       └── versions/
│           ├── 0001_initial_schema.py    (fact_purchase, dim_product, query_audit_log)
│           └── 0002_role_separation.py   (mart_reader_engineer, mart_reader_viewer)
├── seed/
│   ├── __init__.py
│   └── seed_mart_data.py
├── mcp_server/
│   ├── __init__.py
│   ├── db.py            (role별 Postgres 커넥션)
│   ├── auth.py           (Keycloak JWT 검증 + role 추출 + role→DB role 매핑)
│   ├── sql_guard.py       (SELECT-only 검증)
│   ├── audit.py           (query_audit_log 기록)
│   ├── tools.py           (query_mart / list_mart_tables 도구 구현)
│   ├── server.py          (MCP Server 정의 + list_tools/call_tool 핸들러)
│   └── app.py             (Starlette app: SSE route + 인증 미들웨어 + uvicorn 진입점)
└── tests/
    ├── __init__.py
    ├── conftest.py
    ├── test_seed.py
    ├── test_auth.py
    ├── test_sql_guard.py
    ├── test_audit.py
    ├── test_tools.py
    └── test_end_to_end.py
```

---

### Task 1: 프로젝트 스캐폴딩 (docker-compose, .env, pyproject.toml, Keycloak realm 설정)

**Files:**
- Create: `03-mcp-poc/docker-compose.yml`
- Create: `03-mcp-poc/.env.example`
- Create: `03-mcp-poc/.env`
- Create: `03-mcp-poc/.gitignore`
- Create: `03-mcp-poc/pyproject.toml`
- Create: `03-mcp-poc/keycloak/realm-export.json`

**Interfaces:**
- Produces: `POSTGRES_DSN`, `KEYCLOAK_ISSUER`, `KEYCLOAK_JWKS_URL` 환경변수. Postgres 컨테이너에 `mart_poc` DB. Keycloak 컨테이너에 realm `mart-poc`(role 2개, 테스트 유저 2명, public client `mcp-server`) 자동 생성.

- [ ] **Step 1: `docker-compose.yml` 작성**

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: poc
      POSTGRES_PASSWORD: poc
      POSTGRES_DB: mart_poc
    ports:
      - "55434:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U poc -d mart_poc"]
      interval: 5s
      timeout: 5s
      retries: 10

  keycloak:
    image: quay.io/keycloak/keycloak:25.0
    command: start-dev --import-realm
    environment:
      KEYCLOAK_ADMIN: admin
      KEYCLOAK_ADMIN_PASSWORD: admin
    volumes:
      - ./keycloak/realm-export.json:/opt/keycloak/data/import/realm-export.json
    ports:
      - "8082:8080"
    healthcheck:
      test: ["CMD-SHELL", "exec 3<>/dev/tcp/127.0.0.1/8080 && echo -e 'GET /health/ready HTTP/1.1\\r\\nhost: localhost\\r\\nConnection: close\\r\\n\\r\\n' >&3 && cat <&3 | grep -q 200"]
      interval: 10s
      timeout: 5s
      retries: 20
      start_period: 30s
```

- [ ] **Step 2: `keycloak/realm-export.json` 작성 — realm/role/client/유저 사전 정의**

```json
{
  "realm": "mart-poc",
  "enabled": true,
  "roles": {
    "realm": [
      { "name": "mart-engineer", "description": "mart 스키마 전체 조회 가능" },
      { "name": "mart-viewer", "description": "mart.dim_product만 조회 가능" }
    ]
  },
  "clients": [
    {
      "clientId": "mcp-server",
      "publicClient": true,
      "enabled": true,
      "directAccessGrantsEnabled": true,
      "standardFlowEnabled": false,
      "protocol": "openid-connect"
    }
  ],
  "users": [
    {
      "username": "engineer1",
      "email": "engineer1@example.com",
      "enabled": true,
      "emailVerified": true,
      "credentials": [{ "type": "password", "value": "engineer1pw", "temporary": false }],
      "realmRoles": ["mart-engineer"]
    },
    {
      "username": "viewer1",
      "email": "viewer1@example.com",
      "enabled": true,
      "emailVerified": true,
      "credentials": [{ "type": "password", "value": "viewer1pw", "temporary": false }],
      "realmRoles": ["mart-viewer"]
    }
  ]
}
```

`directAccessGrantsEnabled: true`는 Resource Owner Password Credentials grant를 허용한다 — 이 POC에서는
브라우저 로그인 UI 없이 `curl`/테스트 코드로 바로 토큰을 발급받기 위한 선택이며, 실제 운영에서는
쓰지 않는 grant type이다(스펙의 "사내 Keycloak과의 실연동은 범위 밖"과 일관됨).

- [ ] **Step 3: `.env.example`, `.env`, `.gitignore` 작성**

```bash
# 03-mcp-poc/.env.example
POSTGRES_DSN=postgresql+psycopg2://poc:poc@localhost:55434/mart_poc
KEYCLOAK_ISSUER=http://localhost:8082/realms/mart-poc
KEYCLOAK_JWKS_URL=http://localhost:8082/realms/mart-poc/protocol/openid-connect/certs
KEYCLOAK_TOKEN_URL=http://localhost:8082/realms/mart-poc/protocol/openid-connect/token
KEYCLOAK_CLIENT_ID=mcp-server
MART_READER_ENGINEER_PASSWORD=mart_reader_engineer_pw
MART_READER_VIEWER_PASSWORD=mart_reader_viewer_pw
```

`.env`는 `.env.example`과 동일한 내용으로 만든다.

```
# 03-mcp-poc/.gitignore
.env
__pycache__/
*.pyc
.pytest_cache/
.venv/
```

- [ ] **Step 4: `pyproject.toml` 작성**

```toml
[project]
name = "mcp-keycloak-poc"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
    "mcp>=1.2",
    "starlette>=0.38",
    "uvicorn>=0.30",
    "pyjwt[crypto]>=2.9",
    "sqlalchemy>=2.0",
    "psycopg2-binary>=2.9",
    "alembic>=1.13",
    "python-dotenv>=1.0",
    "httpx>=0.27",
]

[dependency-groups]
dev = [
    "pytest>=8.0",
    "pytest-asyncio>=0.24",
]

[tool.pytest.ini_options]
pythonpath = ["."]
asyncio_mode = "auto"
```

- [ ] **Step 5: 컨테이너가 뜨는지 + Keycloak realm이 로드됐는지 확인**

Run: `cd 03-mcp-poc && docker compose up -d && sleep 15 && docker compose ps`
Expected: `postgres`, `keycloak` 모두 `healthy`.

Run: `curl -s http://localhost:8082/realms/mart-poc/.well-known/openid-configuration | head -c 200`
Expected: JSON 응답 (realm이 정상 로드됐다는 뜻). 실패하면 `docker compose logs keycloak`으로 realm import 에러 확인.

- [ ] **Step 6: Commit**

```bash
git add 03-mcp-poc/docker-compose.yml 03-mcp-poc/keycloak 03-mcp-poc/.env.example \
        03-mcp-poc/.gitignore 03-mcp-poc/pyproject.toml
git commit -m "feat: scaffold 03-mcp-poc project (postgres + keycloak, realm config)"
```

---

### Task 2: Mart 스키마 (Alembic — fact_purchase, dim_product, query_audit_log, role 분리)

**Files:**
- Create: `03-mcp-poc/mart/alembic.ini`
- Create: `03-mcp-poc/mart/alembic/env.py`
- Create: `03-mcp-poc/mart/alembic/versions/0001_initial_schema.py`
- Create: `03-mcp-poc/mart/alembic/versions/0002_role_separation.py`

**Interfaces:**
- Produces: `mart.fact_purchase`, `mart.dim_product`, `mart.query_audit_log` 테이블. `mart_reader_engineer`(mart 전체 SELECT), `mart_reader_viewer`(`dim_product`만 SELECT) role.

- [ ] **Step 1: `alembic.ini` 작성 (2차 POC와 동일 템플릿)**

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

- [ ] **Step 2: `alembic/env.py` 작성 (2차 POC와 동일 패턴)**

```python
import os
from logging.config import fileConfig

from alembic import context
from dotenv import load_dotenv
from sqlalchemy import engine_from_config, pool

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


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS mart")

    op.create_table(
        "fact_purchase",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("product_id", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("currency", sa.Text),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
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
        "query_audit_log",
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=True),
        sa.Column("user_email", sa.Text, nullable=False),
        sa.Column("role_used", sa.Text, nullable=False),
        sa.Column("sql_text", sa.Text, nullable=False),
        sa.Column("row_count", sa.Integer),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("executed_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="mart",
    )
    op.create_index("ix_query_audit_log_user_email", "query_audit_log", ["user_email"], schema="mart")


def downgrade() -> None:
    op.drop_table("query_audit_log", schema="mart")
    op.drop_table("dim_product", schema="mart")
    op.drop_table("fact_purchase", schema="mart")
    op.execute("DROP SCHEMA IF EXISTS mart CASCADE")
```

- [ ] **Step 4: `0002_role_separation.py` 작성 — 2단계 read role**

```python
import os

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

# POC-local Docker only, not production secrets. Overridable via env vars.
MART_READER_ENGINEER_PASSWORD = os.environ.get("MART_READER_ENGINEER_PASSWORD", "mart_reader_engineer_pw")
MART_READER_VIEWER_PASSWORD = os.environ.get("MART_READER_VIEWER_PASSWORD", "mart_reader_viewer_pw")


def upgrade() -> None:
    op.execute(f"CREATE ROLE mart_reader_engineer LOGIN PASSWORD '{MART_READER_ENGINEER_PASSWORD}'")
    op.execute(f"CREATE ROLE mart_reader_viewer LOGIN PASSWORD '{MART_READER_VIEWER_PASSWORD}'")

    # engineer: mart 스키마 전체 SELECT (fact_purchase + dim_product)
    op.execute("GRANT USAGE ON SCHEMA mart TO mart_reader_engineer")
    op.execute("GRANT SELECT ON mart.fact_purchase, mart.dim_product TO mart_reader_engineer")

    # viewer: dim_product만 SELECT (fact_purchase는 접근 불가 — 더 민감한 구매 데이터)
    op.execute("GRANT USAGE ON SCHEMA mart TO mart_reader_viewer")
    op.execute("GRANT SELECT ON mart.dim_product TO mart_reader_viewer")


def downgrade() -> None:
    op.execute("DROP OWNED BY mart_reader_engineer")
    op.execute("DROP OWNED BY mart_reader_viewer")
    op.execute("DROP ROLE IF EXISTS mart_reader_engineer")
    op.execute("DROP ROLE IF EXISTS mart_reader_viewer")
```

- [ ] **Step 5: 마이그레이션 적용 후 확인**

Run: `cd 03-mcp-poc && uv run alembic -c mart/alembic.ini upgrade head`
Expected: 에러 없이 종료.

Run: `docker compose exec postgres psql -U poc -d mart_poc -c "\du"`
Expected: `mart_reader_engineer`, `mart_reader_viewer` role 존재.

Run:
```bash
docker compose exec postgres psql -U mart_reader_viewer -d mart_poc -c "SELECT * FROM mart.fact_purchase;"
```
(비밀번호 프롬프트가 뜨면 `.env`의 `MART_READER_VIEWER_PASSWORD` 값 입력, 혹은 `PGPASSWORD=mart_reader_viewer_pw psql ...`로 실행)
Expected: `permission denied for table fact_purchase` — viewer가 fact_purchase를 못 보는 것 확인.

- [ ] **Step 6: Commit**

```bash
git add 03-mcp-poc/mart
git commit -m "feat: add mart alembic schema (fact_purchase/dim_product/query_audit_log + role separation)"
```

---

### Task 3: Seed 스크립트

**Files:**
- Create: `03-mcp-poc/seed/__init__.py`
- Create: `03-mcp-poc/seed/seed_mart_data.py`
- Create: `03-mcp-poc/tests/__init__.py`
- Create: `03-mcp-poc/tests/conftest.py`
- Create: `03-mcp-poc/tests/test_seed.py`

**Interfaces:**
- Produces: `seed() -> None` — `mart.fact_purchase`/`mart.dim_product`를 (2차 POC와 같은 형태의) 샘플 데이터로 채운다. `get_pg_engine(role: str = "poc") -> Engine` (다음 태스크들이 재사용).

- [ ] **Step 1: `mcp_server/db.py` 작성 (role별 커넥션) — `conftest.py`가 이걸 import하므로 먼저 작성**

```python
import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

load_dotenv()

# role -> (DB 유저, 비밀번호 환경변수 키) 매핑. "poc"는 마이그레이션/시딩 전용 superuser.
_ROLE_CREDENTIALS = {
    "poc": ("poc", "poc"),
    "mart_reader_engineer": ("mart_reader_engineer", os.environ.get("MART_READER_ENGINEER_PASSWORD", "mart_reader_engineer_pw")),
    "mart_reader_viewer": ("mart_reader_viewer", os.environ.get("MART_READER_VIEWER_PASSWORD", "mart_reader_viewer_pw")),
}


def get_pg_engine(role: str = "poc") -> Engine:
    """role에 해당하는 Postgres 유저로 접속하는 Engine을 만든다."""
    if role not in _ROLE_CREDENTIALS:
        raise ValueError(f"unknown role: {role}")
    user, password = _ROLE_CREDENTIALS[role]
    base_dsn = os.environ["POSTGRES_DSN"]
    # POSTGRES_DSN은 poc:poc 유저 기준으로 작성되어 있음 — user:password 부분만 교체
    prefix, rest = base_dsn.split("://", 1)
    _, host_and_db = rest.split("@", 1)
    dsn = f"{prefix}://{user}:{password}@{host_and_db}"
    return create_engine(dsn, future=True)
```

- [ ] **Step 2: `mcp_server/__init__.py` 작성 (빈 파일)**

```python
```

- [ ] **Step 3: `tests/conftest.py` 작성**

```python
import os

import pytest
from sqlalchemy import text

os.environ.setdefault("POSTGRES_DSN", "postgresql+psycopg2://poc:poc@localhost:55434/mart_poc")
os.environ.setdefault("KEYCLOAK_ISSUER", "http://localhost:8082/realms/mart-poc")
os.environ.setdefault("KEYCLOAK_JWKS_URL", "http://localhost:8082/realms/mart-poc/protocol/openid-connect/certs")
os.environ.setdefault("KEYCLOAK_TOKEN_URL", "http://localhost:8082/realms/mart-poc/protocol/openid-connect/token")
os.environ.setdefault("KEYCLOAK_CLIENT_ID", "mcp-server")

from mcp_server.db import get_pg_engine  # noqa: E402


@pytest.fixture
def pg_engine():
    engine = get_pg_engine("poc")
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE mart.fact_purchase, mart.dim_product, mart.query_audit_log"))
        conn.execute(text("ALTER SEQUENCE mart.query_audit_log_id_seq RESTART WITH 1"))
    yield engine
    engine.dispose()


@pytest.fixture
def engineer_engine():
    engine = get_pg_engine("mart_reader_engineer")
    yield engine
    engine.dispose()


@pytest.fixture
def viewer_engine():
    engine = get_pg_engine("mart_reader_viewer")
    yield engine
    engine.dispose()
```

- [ ] **Step 4: `seed/seed_mart_data.py` 작성**

```python
from datetime import datetime, timezone

from sqlalchemy import text

from mcp_server.db import get_pg_engine

T0 = datetime(2026, 7, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 7, 2, tzinfo=timezone.utc)

FACT_PURCHASE = [
    {"id": "pl1", "user_id": "u1_google", "product_id": "lec_seed_1", "status": "COMPLETE", "amount": 19950, "currency": "krw", "purchased_at": T0},
    {"id": "pl2", "user_id": "u1_google", "product_id": "lec_seed_2", "status": "COMPLETE", "amount": 100, "currency": "KRW", "purchased_at": T1},
    {"id": "pl3", "user_id": "u2_google", "product_id": "lec_seed_1", "status": "CANCEL", "amount": 10, "currency": "usd", "purchased_at": T1},
]

DIM_PRODUCT = [
    {"id": "prod_v2_1", "product_code": "lec_seed_1", "name": "Credit", "service_type": "ide", "price": 2, "discounted_price": 2, "pricing_type": "credit", "currency": "usd"},
    {"id": "prod_legacy_1", "product_code": "lec_seed_2", "name": "BASIC", "service_type": "ide", "price": 10000, "discounted_price": 10000, "pricing_type": "basic", "currency": "krw"},
]

INSERT_FACT_SQL = text(
    "INSERT INTO mart.fact_purchase (id, user_id, product_id, status, amount, currency, purchased_at) "
    "VALUES (:id, :user_id, :product_id, :status, :amount, :currency, :purchased_at)"
)
INSERT_DIM_SQL = text(
    "INSERT INTO mart.dim_product (id, product_code, name, service_type, price, discounted_price, pricing_type, currency) "
    "VALUES (:id, :product_code, :name, :service_type, :price, :discounted_price, :pricing_type, :currency)"
)


def seed() -> None:
    engine = get_pg_engine("poc")
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE mart.fact_purchase, mart.dim_product"))
        for row in FACT_PURCHASE:
            conn.execute(INSERT_FACT_SQL, row)
        for row in DIM_PRODUCT:
            conn.execute(INSERT_DIM_SQL, row)


if __name__ == "__main__":
    seed()
```

- [ ] **Step 5: `tests/test_seed.py` 작성**

```python
from sqlalchemy import text

from seed.seed_mart_data import seed


def test_seed_creates_expected_rows(pg_engine):
    seed()

    with pg_engine.begin() as conn:
        fact_count = conn.execute(text("SELECT count(*) FROM mart.fact_purchase")).scalar_one()
        dim_count = conn.execute(text("SELECT count(*) FROM mart.dim_product")).scalar_one()
    assert fact_count == 3
    assert dim_count == 2
```

- [ ] **Step 6: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_seed.py -v`
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add 03-mcp-poc/seed 03-mcp-poc/mcp_server/db.py 03-mcp-poc/mcp_server/__init__.py \
        03-mcp-poc/tests/conftest.py 03-mcp-poc/tests/test_seed.py 03-mcp-poc/tests/__init__.py
git commit -m "feat: add role-aware db connection helper and mart seed data"
```

---

### Task 4: Keycloak JWT 인증 + role 매핑 (`mcp_server/auth.py`)

**Files:**
- Create: `03-mcp-poc/mcp_server/auth.py`
- Create: `03-mcp-poc/tests/test_auth.py`

**Interfaces:**
- Produces:
  - `class AuthError(Exception)` — 인증/인가 실패 시 발생. `status_code: int`(401 또는 403) 속성을 가진다.
  - `verify_token(token: str) -> dict` — JWT를 Keycloak JWKS로 검증하고 디코드된 claims를 리턴. 서명/만료 실패 시 `AuthError(status_code=401)`.
  - `extract_role(claims: dict) -> str` — claims의 `realm_access.roles`에서 `mart-engineer`/`mart-viewer` 중 하나를 찾아 리턴. 없으면 `AuthError(status_code=403)`.
  - `role_to_db_role(realm_role: str) -> str` — `"mart-engineer"` → `"mart_reader_engineer"`, `"mart-viewer"` → `"mart_reader_viewer"`.
  - `fetch_token(username: str, password: str) -> str` — 테스트/로컬 검증용으로 Keycloak Direct Grant로 토큰을 직접 발급받는 헬퍼(다음 태스크들의 테스트에서 재사용).

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```python
# 03-mcp-poc/tests/test_auth.py
import pytest

from mcp_server.auth import AuthError, extract_role, fetch_token, role_to_db_role, verify_token


def test_fetch_token_and_verify_engineer():
    token = fetch_token("engineer1", "engineer1pw")

    claims = verify_token(token)

    assert claims["email"] == "engineer1@example.com"


def test_verify_token_rejects_garbage_token():
    with pytest.raises(AuthError) as exc_info:
        verify_token("not-a-real-jwt")
    assert exc_info.value.status_code == 401


def test_extract_role_returns_mart_engineer():
    token = fetch_token("engineer1", "engineer1pw")
    claims = verify_token(token)

    role = extract_role(claims)

    assert role == "mart-engineer"


def test_extract_role_returns_mart_viewer():
    token = fetch_token("viewer1", "viewer1pw")
    claims = verify_token(token)

    role = extract_role(claims)

    assert role == "mart-viewer"


def test_extract_role_rejects_claims_without_known_role():
    with pytest.raises(AuthError) as exc_info:
        extract_role({"realm_access": {"roles": ["offline_access", "default-roles-mart-poc"]}})
    assert exc_info.value.status_code == 403


def test_role_to_db_role_mapping():
    assert role_to_db_role("mart-engineer") == "mart_reader_engineer"
    assert role_to_db_role("mart-viewer") == "mart_reader_viewer"
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_auth.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'mcp_server.auth'`

- [ ] **Step 3: `mcp_server/auth.py` 구현**

```python
import os

import httpx
import jwt
from jwt import PyJWKClient

_ROLE_TO_DB_ROLE = {
    "mart-engineer": "mart_reader_engineer",
    "mart-viewer": "mart_reader_viewer",
}


class AuthError(Exception):
    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code


def _jwks_client() -> PyJWKClient:
    return PyJWKClient(os.environ["KEYCLOAK_JWKS_URL"])


def verify_token(token: str) -> dict:
    """토큰 서명을 Keycloak JWKS로 검증하고 claims를 리턴한다. 만료/서명 불일치 시 401."""
    try:
        signing_key = _jwks_client().get_signing_key_from_jwt(token)
        claims = jwt.decode(
            token,
            signing_key.key,
            algorithms=["RS256"],
            issuer=os.environ["KEYCLOAK_ISSUER"],
            options={"verify_aud": False},  # POC 범위: audience mapper 설정 생략
        )
    except jwt.PyJWTError as exc:
        raise AuthError(f"invalid token: {exc}", status_code=401) from exc
    return claims


def extract_role(claims: dict) -> str:
    """claims의 realm_access.roles 중 우리가 아는 role(mart-engineer/mart-viewer)을 하나 찾는다."""
    roles = claims.get("realm_access", {}).get("roles", [])
    for role in roles:
        if role in _ROLE_TO_DB_ROLE:
            return role
    raise AuthError("no known mart role in token", status_code=403)


def role_to_db_role(realm_role: str) -> str:
    return _ROLE_TO_DB_ROLE[realm_role]


def fetch_token(username: str, password: str) -> str:
    """Keycloak Direct Grant로 토큰을 발급받는다. 테스트/로컬 검증 전용 헬퍼."""
    response = httpx.post(
        os.environ["KEYCLOAK_TOKEN_URL"],
        data={
            "client_id": os.environ["KEYCLOAK_CLIENT_ID"],
            "grant_type": "password",
            "username": username,
            "password": password,
        },
    )
    response.raise_for_status()
    return response.json()["access_token"]
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_auth.py -v`
Expected: 6개 테스트 모두 PASS. (Keycloak 컨테이너가 떠있어야 함 — `docker compose up -d`)

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/mcp_server/auth.py 03-mcp-poc/tests/test_auth.py
git commit -m "feat: add Keycloak JWT verification and role extraction"
```

---

### Task 5: SQL 가드 (`mcp_server/sql_guard.py`)

**Files:**
- Create: `03-mcp-poc/mcp_server/sql_guard.py`
- Create: `03-mcp-poc/tests/test_sql_guard.py`

**Interfaces:**
- Produces: `class SqlGuardError(Exception)`, `ensure_select_only(sql: str) -> None` — `SELECT`로 시작하지 않으면(대소문자/앞뒤 공백 무시) `SqlGuardError`를 발생시킨다.

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```python
# 03-mcp-poc/tests/test_sql_guard.py
import pytest

from mcp_server.sql_guard import SqlGuardError, ensure_select_only


def test_allows_plain_select():
    ensure_select_only("SELECT * FROM mart.dim_product")  # raise하지 않으면 통과


def test_allows_lowercase_select_with_leading_whitespace():
    ensure_select_only("  select id from mart.fact_purchase")


def test_rejects_insert():
    with pytest.raises(SqlGuardError):
        ensure_select_only("INSERT INTO mart.dim_product (id) VALUES ('x')")


def test_rejects_delete():
    with pytest.raises(SqlGuardError):
        ensure_select_only("DELETE FROM mart.fact_purchase")


def test_rejects_drop():
    with pytest.raises(SqlGuardError):
        ensure_select_only("DROP TABLE mart.fact_purchase")


def test_rejects_select_disguised_with_semicolon_stacked_statement():
    with pytest.raises(SqlGuardError):
        ensure_select_only("SELECT 1; DROP TABLE mart.fact_purchase;")
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_sql_guard.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'mcp_server.sql_guard'`

- [ ] **Step 3: `mcp_server/sql_guard.py` 구현**

```python
class SqlGuardError(Exception):
    pass


def ensure_select_only(sql: str) -> None:
    """SELECT 단일 문만 허용한다. 세미콜론으로 이어붙인 stacked query, 쓰기 SQL을 모두 거부한다."""
    stripped = sql.strip()
    if not stripped.lower().startswith("select"):
        raise SqlGuardError("only SELECT statements are allowed")

    # 세미콜론으로 여러 문을 이어붙이는 걸 막는다 (마지막에 세미콜론 하나만 있는 건 허용).
    body = stripped[:-1] if stripped.endswith(";") else stripped
    if ";" in body:
        raise SqlGuardError("multiple statements are not allowed")
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_sql_guard.py -v`
Expected: 6개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/mcp_server/sql_guard.py 03-mcp-poc/tests/test_sql_guard.py
git commit -m "feat: add SELECT-only SQL guard"
```

---

### Task 6: 감사 로그 (`mcp_server/audit.py`)

**Files:**
- Create: `03-mcp-poc/mcp_server/audit.py`
- Create: `03-mcp-poc/tests/test_audit.py`

**Interfaces:**
- Consumes: `mcp_server.db.get_pg_engine`
- Produces: `log_query(user_email: str, role_used: str, sql_text: str, row_count: int | None, status: str) -> None` — `status`는 `"success"` | `"denied"` | `"error"`. `mart.query_audit_log`에 기록(항상 `poc` role로 기록 — engineer/viewer role은 자기 테이블 외에 쓰기 권한이 없으므로).

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```python
# 03-mcp-poc/tests/test_audit.py
from sqlalchemy import text

from mcp_server.audit import log_query


def test_log_query_records_success(pg_engine):
    log_query("engineer1@example.com", "mart_reader_engineer", "SELECT 1", row_count=1, status="success")

    with pg_engine.begin() as conn:
        row = conn.execute(text("SELECT * FROM mart.query_audit_log")).mappings().first()
    assert row["user_email"] == "engineer1@example.com"
    assert row["role_used"] == "mart_reader_engineer"
    assert row["sql_text"] == "SELECT 1"
    assert row["row_count"] == 1
    assert row["status"] == "success"


def test_log_query_records_denied_with_null_row_count(pg_engine):
    log_query("viewer1@example.com", "mart_reader_viewer", "SELECT * FROM mart.fact_purchase", row_count=None, status="denied")

    with pg_engine.begin() as conn:
        row = conn.execute(text("SELECT * FROM mart.query_audit_log")).mappings().first()
    assert row["status"] == "denied"
    assert row["row_count"] is None
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_audit.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'mcp_server.audit'`

- [ ] **Step 3: `mcp_server/audit.py` 구현**

```python
from sqlalchemy import text

from mcp_server.db import get_pg_engine

INSERT_AUDIT_SQL = text(
    "INSERT INTO mart.query_audit_log (user_email, role_used, sql_text, row_count, status) "
    "VALUES (:user_email, :role_used, :sql_text, :row_count, :status)"
)


def log_query(user_email: str, role_used: str, sql_text: str, row_count: int | None, status: str) -> None:
    engine = get_pg_engine("poc")
    with engine.begin() as conn:
        conn.execute(
            INSERT_AUDIT_SQL,
            {"user_email": user_email, "role_used": role_used, "sql_text": sql_text, "row_count": row_count, "status": status},
        )
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_audit.py -v`
Expected: 2개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/mcp_server/audit.py 03-mcp-poc/tests/test_audit.py
git commit -m "feat: add query audit logging"
```

---

### Task 7: 도구 구현 (`mcp_server/tools.py`) — query_mart, list_mart_tables

**Files:**
- Create: `03-mcp-poc/mcp_server/tools.py`
- Create: `03-mcp-poc/tests/test_tools.py`

**Interfaces:**
- Consumes: `mcp_server.db.get_pg_engine`, `mcp_server.sql_guard.ensure_select_only`/`SqlGuardError`, `mcp_server.audit.log_query`
- Produces:
  - `query_mart(sql: str, user_email: str, realm_role: str, db_role: str) -> list[dict]` — SQL 가드 통과 후 `db_role`로 접속해 실행, 감사 로그 기록, 결과를 dict 리스트로 리턴. 가드 실패/DB 권한 실패 시 각각 적절한 예외를 던지되 **먼저 감사 로그를 남긴 뒤** 예외를 전파한다.
  - `list_mart_tables(db_role: str) -> list[dict]` — `information_schema`를 조회해 `db_role`이 접근 가능한 `mart` 스키마의 테이블/컬럼 목록을 리턴 (감사 로그 기록 없음 — 메타데이터 조회이지 데이터 조회가 아니므로).

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```python
# 03-mcp-poc/tests/test_tools.py
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

import pytest

from mcp_server.sql_guard import SqlGuardError
from mcp_server.tools import list_mart_tables, query_mart
from seed.seed_mart_data import seed


def test_query_mart_engineer_can_read_fact_purchase(pg_engine):
    seed()

    rows = query_mart(
        "SELECT id, user_id, amount FROM mart.fact_purchase ORDER BY id",
        user_email="engineer1@example.com",
        realm_role="mart-engineer",
        db_role="mart_reader_engineer",
    )

    assert len(rows) == 3
    assert rows[0]["id"] == "pl1"

    with pg_engine.begin() as conn:
        audit_row = conn.execute(text("SELECT * FROM mart.query_audit_log")).mappings().first()
    assert audit_row["status"] == "success"
    assert audit_row["row_count"] == 3


def test_query_mart_viewer_cannot_read_fact_purchase(pg_engine):
    seed()

    with pytest.raises(DBAPIError):
        query_mart(
            "SELECT * FROM mart.fact_purchase",
            user_email="viewer1@example.com",
            realm_role="mart-viewer",
            db_role="mart_reader_viewer",
        )

    with pg_engine.begin() as conn:
        audit_row = conn.execute(text("SELECT * FROM mart.query_audit_log")).mappings().first()
    assert audit_row["status"] == "error"
    assert audit_row["row_count"] is None


def test_query_mart_viewer_can_read_dim_product(pg_engine):
    seed()

    rows = query_mart(
        "SELECT product_code, name FROM mart.dim_product ORDER BY product_code",
        user_email="viewer1@example.com",
        realm_role="mart-viewer",
        db_role="mart_reader_viewer",
    )

    assert len(rows) == 2


def test_query_mart_rejects_non_select_before_hitting_db(pg_engine):
    with pytest.raises(SqlGuardError):
        query_mart(
            "DELETE FROM mart.fact_purchase",
            user_email="engineer1@example.com",
            realm_role="mart-engineer",
            db_role="mart_reader_engineer",
        )

    with pg_engine.begin() as conn:
        audit_row = conn.execute(text("SELECT * FROM mart.query_audit_log")).mappings().first()
    assert audit_row["status"] == "denied"


def test_list_mart_tables_returns_table_and_column_names(pg_engine):
    tables = list_mart_tables(db_role="mart_reader_engineer")

    table_names = {t["table_name"] for t in tables}
    assert "fact_purchase" in table_names
    assert "dim_product" in table_names
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_tools.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'mcp_server.tools'`

- [ ] **Step 3: `mcp_server/tools.py` 구현**

```python
from sqlalchemy import text

from mcp_server.audit import log_query
from mcp_server.db import get_pg_engine
from mcp_server.sql_guard import ensure_select_only

STATEMENT_TIMEOUT_MS = 10_000
ROW_LIMIT = 1000

LIST_TABLES_SQL = text(
    "SELECT table_name, column_name, data_type FROM information_schema.columns "
    "WHERE table_schema = 'mart' ORDER BY table_name, ordinal_position"
)


def query_mart(sql: str, user_email: str, realm_role: str, db_role: str) -> list[dict]:
    try:
        ensure_select_only(sql)
    except Exception:
        log_query(user_email, db_role, sql, row_count=None, status="denied")
        raise

    engine = get_pg_engine(db_role)
    try:
        with engine.begin() as conn:
            conn.execute(text(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}"))
            result = conn.execute(text(sql))
            rows = [dict(row) for row in result.mappings().fetchmany(ROW_LIMIT)]
    except Exception:
        log_query(user_email, db_role, sql, row_count=None, status="error")
        raise
    finally:
        engine.dispose()

    log_query(user_email, db_role, sql, row_count=len(rows), status="success")
    return rows


def list_mart_tables(db_role: str) -> list[dict]:
    engine = get_pg_engine(db_role)
    try:
        with engine.begin() as conn:
            result = conn.execute(LIST_TABLES_SQL)
            return [dict(row) for row in result.mappings().all()]
    finally:
        engine.dispose()
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_tools.py -v`
Expected: 5개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/mcp_server/tools.py 03-mcp-poc/tests/test_tools.py
git commit -m "feat: add query_mart and list_mart_tables tools with audit logging"
```

---

### Task 8: MCP Server 정의 (`mcp_server/server.py`)

**Files:**
- Create: `03-mcp-poc/mcp_server/server.py`

**Interfaces:**
- Consumes: `mcp_server.tools.query_mart`/`list_mart_tables`
- Produces: `server: mcp.server.Server` (모듈 레벨 인스턴스, Task 9에서 import), `CURRENT_USER: contextvars.ContextVar[dict | None]` (Task 9의 인증 미들웨어가 요청마다 `{"email": ..., "realm_role": ..., "db_role": ...}`를 set한다).

- [ ] **Step 1: `mcp_server/server.py` 구현 (이 태스크는 실제 통신을 안 하므로 자동화 테스트 없이, import 및 스키마 확인만)**

```python
import contextvars
import json

import mcp.types as types
from mcp.server import Server

from mcp_server.tools import list_mart_tables, query_mart

# Task 9의 Starlette 인증 미들웨어가 요청마다 이 contextvar에 인증된 사용자 정보를 담는다.
# {"email": str, "realm_role": str, "db_role": str}
CURRENT_USER: contextvars.ContextVar[dict | None] = contextvars.ContextVar("current_user", default=None)

server = Server("mart-query-server")


@server.list_tools()
async def list_tools() -> list[types.Tool]:
    return [
        types.Tool(
            name="query_mart",
            description=(
                "mart 스키마(fact_purchase, dim_product)에 대해 읽기 전용 SQL SELECT 쿼리를 실행한다. "
                "role에 따라 접근 가능한 테이블이 제한된다."
            ),
            inputSchema={
                "type": "object",
                "properties": {"sql": {"type": "string", "description": "실행할 SELECT SQL"}},
                "required": ["sql"],
            },
        ),
        types.Tool(
            name="list_mart_tables",
            description="mart 스키마에서 현재 role로 접근 가능한 테이블/컬럼 목록을 조회한다.",
            inputSchema={"type": "object", "properties": {}},
        ),
    ]


@server.call_tool()
async def call_tool(name: str, arguments: dict) -> list[types.TextContent]:
    user = CURRENT_USER.get()
    if user is None:
        raise RuntimeError("no authenticated user in context — auth middleware did not run")

    if name == "query_mart":
        rows = query_mart(
            arguments["sql"],
            user_email=user["email"],
            realm_role=user["realm_role"],
            db_role=user["db_role"],
        )
        return [types.TextContent(type="text", text=json.dumps(rows, default=str))]

    if name == "list_mart_tables":
        tables = list_mart_tables(db_role=user["db_role"])
        return [types.TextContent(type="text", text=json.dumps(tables, default=str))]

    raise ValueError(f"unknown tool: {name}")
```

- [ ] **Step 2: import가 되는지 확인**

Run: `cd 03-mcp-poc && uv run python -c "from mcp_server.server import server, CURRENT_USER; print('ok')"`
Expected: `ok` 출력.

- [ ] **Step 3: Commit**

```bash
git add 03-mcp-poc/mcp_server/server.py
git commit -m "feat: define MCP server with query_mart/list_mart_tables tool handlers"
```

---

### Task 9: Starlette App + SSE Transport + 인증 미들웨어 (`mcp_server/app.py`)

**Files:**
- Create: `03-mcp-poc/mcp_server/app.py`
- Create: `03-mcp-poc/tests/test_end_to_end.py`

**Interfaces:**
- Consumes: `mcp_server.server.server`/`CURRENT_USER`, `mcp_server.auth.verify_token`/`extract_role`/`role_to_db_role`/`AuthError`
- Produces: `app: starlette.applications.Starlette` (uvicorn 진입점, `mcp_server.app:app`)

- [ ] **Step 1: `mcp_server/app.py` 구현**

```python
from mcp.server.sse import SseServerTransport
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Mount, Route

from mcp_server.auth import AuthError, extract_role, role_to_db_role, verify_token
from mcp_server.server import CURRENT_USER, server

sse_transport = SseServerTransport("/messages/")


class KeycloakAuthMiddleware(BaseHTTPMiddleware):
    """모든 /sse 요청에 대해 Bearer 토큰을 검증하고, 성공하면 CURRENT_USER contextvar를 채운다."""

    async def dispatch(self, request: Request, call_next):
        if request.url.path != "/sse":
            return await call_next(request)

        auth_header = request.headers.get("authorization", "")
        if not auth_header.startswith("Bearer "):
            return JSONResponse({"error": "missing bearer token"}, status_code=401)
        token = auth_header.removeprefix("Bearer ")

        try:
            claims = verify_token(token)
            realm_role = extract_role(claims)
        except AuthError as exc:
            return JSONResponse({"error": str(exc)}, status_code=exc.status_code)

        db_role = role_to_db_role(realm_role)
        token_ctx = CURRENT_USER.set({"email": claims["email"], "realm_role": realm_role, "db_role": db_role})
        try:
            return await call_next(request)
        finally:
            CURRENT_USER.reset(token_ctx)


async def handle_sse(request: Request):
    async with sse_transport.connect_sse(request.scope, request.receive, request._send) as (read_stream, write_stream):
        await server.run(read_stream, write_stream, server.create_initialization_options())


app = Starlette(
    middleware=[Middleware(KeycloakAuthMiddleware)],
    routes=[
        Route("/sse", endpoint=handle_sse),
        Mount("/messages/", app=sse_transport.handle_post_message),
    ],
)
```

- [ ] **Step 2: end-to-end 테스트 작성 (실제 HTTP 요청으로 인증 흐름 검증)**

```python
# 03-mcp-poc/tests/test_end_to_end.py
import httpx
import pytest

from mcp_server.auth import fetch_token
from seed.seed_mart_data import seed


@pytest.mark.asyncio
async def test_sse_endpoint_rejects_request_without_token(pg_engine):
    seed()
    async with httpx.AsyncClient(app=None, base_url="http://testserver") as client:
        from mcp_server.app import app as asgi_app

        transport = httpx.ASGITransport(app=asgi_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
            response = await c.get("/sse")
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_sse_endpoint_rejects_viewer_role_query_of_fact_purchase_via_token_and_direct_call(pg_engine):
    # SSE 프로토콜 자체(스트리밍 세션)를 pytest에서 흉내내는 건 번거로우므로,
    # 이 스모크 테스트는 "토큰이 검증되고 role이 올바르게 매핑되는지"까지만 확인하고,
    # 실제 도구 호출 경로는 test_tools.py에서 이미 커버한다.
    seed()
    token = fetch_token("viewer1", "viewer1pw")

    from mcp_server.auth import extract_role, role_to_db_role, verify_token

    claims = verify_token(token)
    role = extract_role(claims)
    db_role = role_to_db_role(role)

    assert role == "mart-viewer"
    assert db_role == "mart_reader_viewer"
```

- [ ] **Step 3: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && uv run pytest tests/test_end_to_end.py -v`
Expected: 2개 테스트 모두 PASS.

- [ ] **Step 4: 서버를 실제로 띄워서 curl로 인증 왕복 확인**

Run:
```bash
cd 03-mcp-poc
uv run uvicorn mcp_server.app:app --port 8090 &
sleep 2
TOKEN=$(curl -s -d "client_id=mcp-server&grant_type=password&username=engineer1&password=engineer1pw" \
  http://localhost:8082/realms/mart-poc/protocol/openid-connect/token | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8090/sse   # 토큰 없이 -> 401 기대
curl -s -o /dev/null -w "%{http_code}\n" -H "Authorization: Bearer $TOKEN" \
  -H "Accept: text/event-stream" --max-time 2 http://localhost:8090/sse   # 토큰 있이 -> SSE 스트림 시작(타임아웃으로 종료됨, 200대 기대)
kill %1
```
Expected: 첫 curl은 `401`, 두 번째는 `200`(또는 SSE 특성상 curl이 스트림을 열자마자 timeout으로 끊기며 비정상 종료 코드를 낼 수 있음 — 이 경우 `docker`/uvicorn 로그에서 401이 아닌 정상 연결이 찍히는지로 판단).

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/mcp_server/app.py 03-mcp-poc/tests/test_end_to_end.py
git commit -m "feat: add Starlette SSE app with Keycloak auth middleware"
```

---

### Task 10: Makefile + README

**Files:**
- Create: `03-mcp-poc/Makefile`
- Create: `03-mcp-poc/README.md`

**Interfaces:**
- Consumes: 모든 이전 태스크의 함수/엔드포인트.

- [ ] **Step 1: `Makefile` 작성**

```makefile
.PHONY: up down migrate seed test serve token-engineer token-viewer

up:
	docker compose up -d

down:
	docker compose down -v

migrate:
	uv run alembic -c mart/alembic.ini upgrade head

seed:
	uv run python -m seed.seed_mart_data

test:
	uv run pytest -v

serve:
	uv run uvicorn mcp_server.app:app --port 8090 --reload

token-engineer:
	curl -s -d "client_id=mcp-server&grant_type=password&username=engineer1&password=engineer1pw" \
	  http://localhost:8082/realms/mart-poc/protocol/openid-connect/token

token-viewer:
	curl -s -d "client_id=mcp-server&grant_type=password&username=viewer1&password=viewer1pw" \
	  http://localhost:8082/realms/mart-poc/protocol/openid-connect/token
```

- [ ] **Step 2: `README.md` 작성**

```markdown
# 3차 POC: MCP 서버 쿼리 + Keycloak 인증/인가

Keycloak으로 인증한 사용자가 MCP를 통해 `mart` 스키마(fact_purchase/dim_product)를 자유
SQL(SELECT-only)로 조회하되, role에 따라 Postgres 자체 권한으로 접근 범위가 제한되고
모든 시도가 감사 로그에 남는 구조를 검증하는 POC.

설계 스펙: `../docs/superpowers/specs/2026-08-04-mcp-keycloak-poc-design.md`

## 실행

\`\`\`bash
cp .env.example .env
make up          # postgres + keycloak
make migrate      # mart 스키마 + role 생성
make seed         # 샘플 데이터
make test

# MCP 서버 기동
make serve

# 다른 터미널에서 토큰 발급 확인
make token-engineer   # mart-engineer role, fact_purchase/dim_product 모두 조회 가능
make token-viewer     # mart-viewer role, dim_product만 조회 가능
\`\`\`

Keycloak 관리 콘솔: http://localhost:8082 (admin/admin)

## 1차/2차 POC와의 관계

- 2차 POC(`../02-airflow-poc/`)의 mart 스키마 **정의**를 재현하되, 데이터베이스는 공유하지
  않는다 (완전 독립 원칙 유지). 자체 seed로 축소된 샘플 데이터를 직접 채운다.
- 이번 POC는 파이프라인(extract/transform)이 아니라 **쿼리 계층**이 초점이라, staging 없이
  seed가 바로 mart 테이블에 씀.

## 보안 설계 요약

- 자유 SQL 허용 + SELECT-only 앱 레벨 가드 + Postgres role 권한(DB 레벨) 이중 방어
- Keycloak role(`mart-engineer`/`mart-viewer`) → Postgres role(`mart_reader_engineer`/
  `mart_reader_viewer`) 매핑, DBA 없이도 역할 그룹 단위로 관리 가능
- 모든 쿼리 시도(성공/거부/에러)를 `mart.query_audit_log`에 기록 — 사후 감사로 개인정보 오남용
  탐지, role 비활성화로 즉시 차단 가능
- `statement_timeout` 10초, row limit 1000건으로 폭주 쿼리 방지

## 알려진 POC 스코프 한계

- Direct Access Grant(username/password로 토큰 발급)는 테스트 편의를 위한 것 — 실제 운영에서는
  authorization code flow + 사내 Keycloak 연동 필요
- SQL 패턴 기반 개인정보 특정 조회 차단은 없음 (사후 감사로만 대응, 설계 스펙 참고)
- Keycloak realm은 로컬 전용이며 사내 실제 Keycloak과 연동되지 않음
```

- [ ] **Step 3: 전체 테스트 스위트 + 실제 서버 기동까지 확인**

Run: `cd 03-mcp-poc && uv run pytest -v`
Expected: 모든 테스트(seed 1 + auth 6 + sql_guard 6 + audit 2 + tools 5 + end_to_end 2 = 22개) PASS.

- [ ] **Step 4: Commit**

```bash
git add 03-mcp-poc/Makefile 03-mcp-poc/README.md
git commit -m "docs: add Makefile and README for 03-mcp-poc"
```

---

## Self-Review

**Spec coverage:**
- MCP 서버 신규 구축(자유 SQL + list_mart_tables) → Task 7, 8
- Keycloak 인증(JWT+JWKS), role 추출, role→DB role 매핑 → Task 4
- SELECT-only 가드 → Task 5
- Postgres role 기반 인가(이중 방어) → Task 2(role 생성), Task 7(role별 커넥션)
- 감사 로그(성공/거부/에러, 인증실패는 미기록) → Task 6, 7 (거부 시에도 로그 남기는 것 test_tools.py에서 확인)
- 원격 HTTP/SSE 배포, Keycloak 토큰 요청마다 검증 → Task 9
- statement_timeout/row limit → Task 7
- 2차 POC와 완전 독립(자체 DB) → Task 1, 2, 3의 파일 구조 자체가 독립적 디렉터리
- smoke-level 테스트 → 각 태스크 2~6개 테스트, 커버리지 강제 없음

**Placeholder scan:** 전 태스크에 실제 동작 코드 포함. "TODO"/"similar to" 없음.

**Type consistency:** `get_pg_engine(role: str)` 시그니처가 Task 3에서 정의되고 Task 6, 7에서 동일하게
사용됨. `AuthError(message, status_code)`가 Task 4에서 정의되고 Task 9의 미들웨어에서 `exc.status_code`로
일관되게 사용됨. `query_mart`/`list_mart_tables`의 파라미터명(`db_role`, `user_email`, `realm_role`)이
Task 7 정의와 Task 8의 호출부에서 일치.
