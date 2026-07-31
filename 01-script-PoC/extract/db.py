import os
from datetime import datetime

from dotenv import load_dotenv
from pymongo import MongoClient
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

# Loaded once at import time so any script that imports from extract.db
# (CLI entrypoints, tests, etc.) gets .env picked up automatically.
# load_dotenv() with no path argument walks up from CWD looking for .env,
# which is correct since all `make` targets run from the repo root.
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
