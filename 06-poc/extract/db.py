"""DB 연결 헬퍼. Postgres 부분은 05-dbt-poc/extract/db.py 재사용.

Mongo 는 세 곳을 다룬다:
  - dev goorm_pay  (MONGO_URI_GOORM_PAY, 읽기 전용 실데이터)
  - dev goorm_ide  (MONGO_URI_GOORM_IDE, 읽기 전용 실데이터)
  - 로컬 test_data (MONGO_URI_LOCAL, 클러스터 내 테스트 데이터)

dev 접속은 graceful 하다: env 가 없거나(플레이스홀더 포함) 접속 실패 시 None 을
반환한다 → 프로덕션에서 dev 가 일시 장애여도 로컬 파이프라인이 통째로 죽지 않는다.
"""

import logging
import os
from datetime import datetime

from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.database import Database
from pymongo.errors import PyMongoError
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

load_dotenv()

logger = logging.getLogger(__name__)

# dev 접속을 오래 붙들지 않도록 짧게. 안 되면 빠르게 로컬만으로 진행.
_DEV_TIMEOUT_MS = 3000


def get_pg_engine() -> Engine:
    return create_engine(os.environ["POSTGRES_DSN"], future=True)


def get_dev_db(env_var: str, db_name: str) -> Database | None:
    """dev Mongo DB 핸들을 반환한다. env 미설정/플레이스홀더/접속실패 시 None."""
    uri = os.environ.get(env_var)
    if not uri or "<" in uri:
        # '<user>' 같은 플레이스홀더는 미설정으로 취급.
        logger.warning("dev Mongo %s 미설정 — dev 소스 건너뜀", env_var)
        return None
    try:
        client: MongoClient = MongoClient(uri, serverSelectionTimeoutMS=_DEV_TIMEOUT_MS)
        client.admin.command("ping")
    except PyMongoError as exc:
        logger.warning("dev Mongo %s 접속 실패(%s) — dev 소스 건너뜀", env_var, exc)
        return None
    return client[db_name]


def get_local_db() -> Database:
    """클러스터 내 테스트 Mongo(test_data) 핸들."""
    return MongoClient(os.environ["MONGO_URI_LOCAL"]).get_default_database()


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
