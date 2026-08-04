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
