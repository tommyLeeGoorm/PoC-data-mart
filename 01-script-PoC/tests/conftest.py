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
