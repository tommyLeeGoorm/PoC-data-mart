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


def get_skipped_count(pg_engine: Engine, collection_name: str) -> int:
    """extract가 legitimately skip한 누적 문서 수를 반환한다 (기록이 없으면 0)."""
    with pg_engine.begin() as conn:
        row = conn.execute(
            text("SELECT skipped_count FROM mart.pipeline_state WHERE collection_name = :name"),
            {"name": collection_name},
        ).fetchone()
    return row[0] if row else 0


def set_skipped_count(pg_engine: Engine, collection_name: str, skipped_count: int) -> None:
    """skipped_count를 절대값으로 덮어쓴다. 매번 컬렉션 전체를 다시 읽는
    full_refresh 계열 extract(예: products, pay_logs의 첫 full_refresh 실행)에 사용한다."""
    with pg_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO mart.pipeline_state (collection_name, skipped_count) "
                "VALUES (:name, :skipped) "
                "ON CONFLICT (collection_name) DO UPDATE SET skipped_count = EXCLUDED.skipped_count"
            ),
            {"name": collection_name, "skipped": skipped_count},
        )


def increment_skipped_count(pg_engine: Engine, collection_name: str, delta: int) -> None:
    """skipped_count에 delta만큼 누적한다. incremental extract는 매번 새 문서(watermark 이후)만
    보므로, 이전에 이미 기록된 skip과 합산해야 누적 총량이 정확하다."""
    with pg_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO mart.pipeline_state (collection_name, skipped_count) "
                "VALUES (:name, :delta) "
                "ON CONFLICT (collection_name) DO UPDATE SET "
                "skipped_count = mart.pipeline_state.skipped_count + EXCLUDED.skipped_count"
            ),
            {"name": collection_name, "delta": delta},
        )
