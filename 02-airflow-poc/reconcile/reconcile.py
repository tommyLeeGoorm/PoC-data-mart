import logging
import sys
from datetime import datetime, timezone

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import get_mongo_client, get_pg_engine, get_skipped_count

logger = logging.getLogger(__name__)


class ReconciliationError(Exception):
    """Mongo 원본과 staging/mart 사이에 드리프트가 발견됐을 때 발생시킨다."""


def _as_utc(dt: datetime | None) -> datetime | None:
    """PyMongo는 naive UTC datetime을, psycopg2(timestamptz)는 tz-aware UTC datetime을
    반환한다. 두 값을 동일 기준으로 비교하기 위해 항상 tz-aware UTC로 정규화한다."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def reconcile_pay_logs(mongo_db: Database, pg_engine: Engine) -> None:
    mongo_count = mongo_db.pay_logs.count_documents({})
    mongo_max_updated = mongo_db.pay_logs.find_one(sort=[("updatedAt", -1)])
    mongo_max_updated_at = mongo_max_updated["updatedAt"] if mongo_max_updated else None

    with pg_engine.begin() as conn:
        staging_count = conn.execute(text("SELECT count(*) FROM staging.raw_pay_logs")).scalar_one()
        staging_max_updated_at = conn.execute(
            text("SELECT max(last_update_date) FROM staging.raw_pay_logs")
        ).scalar_one()

    # skipped_count는 extract가 REQUIRED_FIELDS 누락으로 legitimately skip한 누적 문서 수
    # (skip-tolerance, 최대 5%). 그 문서들은 애초에 staging에 들어올 수 없으므로, mongo와
    # staging의 완전 일치가 아니라 skipped_count만큼의 gap을 허용해야 한다.
    skipped_count = get_skipped_count(pg_engine, "pay_logs")
    if mongo_count != staging_count + skipped_count:
        raise ReconciliationError(
            f"pay_logs count drift: mongo={mongo_count} staging={staging_count} "
            f"skipped={skipped_count} (expected mongo == staging + skipped)"
        )
    if _as_utc(mongo_max_updated_at) != _as_utc(staging_max_updated_at):
        raise ReconciliationError(
            f"pay_logs watermark drift: mongo_max_updatedAt={mongo_max_updated_at} "
            f"staging_max_last_update_date={staging_max_updated_at}"
        )
    logger.info("pay_logs reconciled OK: count=%d", mongo_count)


def reconcile_products(mongo_db: Database, pg_engine: Engine) -> None:
    mongo_count = mongo_db.products.count_documents({})

    with pg_engine.begin() as conn:
        staging_count = conn.execute(text("SELECT count(*) FROM staging.raw_products")).scalar_one()

    skipped_count = get_skipped_count(pg_engine, "products")
    if mongo_count != staging_count + skipped_count:
        raise ReconciliationError(
            f"products count drift: mongo={mongo_count} staging={staging_count} "
            f"skipped={skipped_count} (expected mongo == staging + skipped)"
        )
    logger.info("products reconciled OK: count=%d", mongo_count)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    mongo_db = get_mongo_client().get_default_database()
    pg_engine = get_pg_engine()

    try:
        reconcile_pay_logs(mongo_db, pg_engine)
        reconcile_products(mongo_db, pg_engine)
    except ReconciliationError as exc:
        logger.error("reconciliation failed: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
