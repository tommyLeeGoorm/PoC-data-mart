import logging
import os
from datetime import datetime

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import get_mongo_client, get_pg_engine, get_watermark, set_watermark
from extract.extract_purchases import ExtractResult

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = ("user_id", "course_id", "progress", "enrolled_at", "last_update_date")
SKIP_RATE_THRESHOLD = 0.05
# Below this batch size, a single skip can swing the percentage past the
# threshold with no real signal (e.g. 1/4 = 25%). Only enforce the rate
# check once there's enough volume for it to mean something.
SKIP_RATE_MIN_SAMPLE = 20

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
    max_last_update_date: datetime | None = None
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
            doc_last_update_date = doc["last_update_date"]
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

    since = get_watermark(pg_engine, "enrollments") if mode == "incremental" else None
    result = extract_enrollments(mongo_db, pg_engine, mode, since)
    logger.info("enrollments: extracted=%d skipped=%d", result.extracted, result.skipped)

    # See extract_purchases.main() for why we use the max observed
    # last_update_date instead of datetime.now() as the watermark, and why
    # we skip advancing it when nothing was extracted.
    if result.extracted > 0 and result.max_last_update_date is not None:
        set_watermark(pg_engine, "enrollments", result.max_last_update_date)


if __name__ == "__main__":
    main()
