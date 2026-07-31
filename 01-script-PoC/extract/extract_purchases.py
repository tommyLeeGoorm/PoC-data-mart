import logging
import os
from dataclasses import dataclass
from datetime import datetime

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import get_mongo_client, get_pg_engine, get_watermark, set_watermark

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = ("user_id", "course_id", "amount", "purchased_at", "last_update_date")
SKIP_RATE_THRESHOLD = 0.05
# Below this batch size, a single skip can swing the percentage past the
# threshold with no real signal (e.g. 1/4 = 25%). Only enforce the rate
# check once there's enough volume for it to mean something.
SKIP_RATE_MIN_SAMPLE = 20

# ON CONFLICT DO UPDATE를 사용하여 중복된 id가 들어오면 기존 레코드를 업데이트한다.
# id가 mongo의 _id라서, 같은 문서를 두 번 추출해도 ON CONFLICT에 걸려서 새로 INSERT되는 게 아니라 덮어쓰기(UPDATE)만 됩니다. 그래서 이 스크립트를 몇 번을 돌려도 staging 테이블 행 개수가 늘어나지 않음.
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
    max_last_update_date: datetime | None = None


def extract_purchases(mongo_db: Database, pg_engine: Engine, mode: str, since: datetime | None) -> ExtractResult:
    query: dict = {}
    if mode == "incremental" and since is not None:
        query["last_update_date"] = {"$gt": since}

    # PII(email 등)는 애초에 projection에 없으므로 select 단계에서 원천 배제된다.
    # 1. 원본인 몽고 DB에서 last_update_date 기준으로 incremental하게 추출한다.
    cursor = mongo_db.purchases.find(
        query,
        projection={"user_id": 1, "course_id": 1, "amount": 1, "purchased_at": 1, "last_update_date": 1},
    )

    extracted = 0
    skipped = 0
    max_last_update_date: datetime | None = None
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
            doc_last_update_date = doc["last_update_date"]
            if max_last_update_date is None or doc_last_update_date > max_last_update_date:
                max_last_update_date = doc_last_update_date

    total = extracted + skipped

    # Skip rate가 일정 비율 이상이면 에러를 발생시켜서 ETL을 중단한다. (데이터 품질 문제)
    if total >= SKIP_RATE_MIN_SAMPLE and skipped / total > SKIP_RATE_THRESHOLD:
        raise RuntimeError(f"skip rate {skipped}/{total} exceeds {SKIP_RATE_THRESHOLD:.0%} threshold")

    return ExtractResult(extracted=extracted, skipped=skipped, max_last_update_date=max_last_update_date)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    mode = os.environ.get("ETL_MODE", "incremental")
    mongo_db = get_mongo_client().get_default_database()
    pg_engine = get_pg_engine()

    since = get_watermark(pg_engine, "purchases") if mode == "incremental" else None

    # 실제 추출 수행
    result = extract_purchases(mongo_db, pg_engine, mode, since)
    logger.info("purchases: extracted=%d skipped=%d", result.extracted, result.skipped)

    if result.extracted > 0 and result.max_last_update_date is not None:
        set_watermark(pg_engine, "purchases", result.max_last_update_date)


if __name__ == "__main__":
    main()
