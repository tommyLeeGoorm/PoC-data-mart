import logging
import os
from dataclasses import dataclass
from datetime import datetime

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import (
    get_mongo_client,
    get_pg_engine,
    get_watermark,
    increment_skipped_count,
    set_skipped_count,
    set_watermark,
)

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

    # incremental 모드(watermark 이후 delta만 읽음)에서는 이번에 새로 skip된 문서만 보이므로
    # 기존 누적치에 더해야 한다. full_refresh(또는 watermark 없는 첫 incremental 실행)는
    # 컬렉션 전체를 다시 읽으므로 이번 skip 수가 곧 전체 skip 수 — 덮어쓴다.
    is_incremental_delta = mode == "incremental" and since is not None
    if is_incremental_delta:
        increment_skipped_count(pg_engine, "pay_logs", skipped)
    else:
        set_skipped_count(pg_engine, "pay_logs", skipped)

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
