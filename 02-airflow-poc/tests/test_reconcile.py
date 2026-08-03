from datetime import datetime, timezone

import pytest
from sqlalchemy import text

from extract.extract_pay_logs import extract_pay_logs
from extract.extract_products import extract_products
from reconcile.reconcile import ReconciliationError, reconcile_pay_logs, reconcile_products
from seed.seed_real_schema_data import seed


def test_reconcile_pay_logs_passes_when_in_sync(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    reconcile_pay_logs(mongo_db, pg_engine)  # raise하지 않으면 통과


def test_reconcile_pay_logs_fails_on_count_drift(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    with pg_engine.begin() as conn:
        conn.execute(text("DELETE FROM staging.raw_pay_logs WHERE id = 'pl1'"))

    with pytest.raises(ReconciliationError):
        reconcile_pay_logs(mongo_db, pg_engine)


def test_reconcile_products_passes_when_in_sync(mongo_db, pg_engine):
    seed()
    extract_products(mongo_db, pg_engine)

    reconcile_products(mongo_db, pg_engine)


def test_reconcile_products_fails_on_count_drift(mongo_db, pg_engine):
    seed()
    extract_products(mongo_db, pg_engine)
    with pg_engine.begin() as conn:
        conn.execute(text("DELETE FROM staging.raw_products WHERE id = 'prod_v2_1'"))

    with pytest.raises(ReconciliationError):
        reconcile_products(mongo_db, pg_engine)


def test_reconcile_pay_logs_does_not_fail_on_legitimate_skip(mongo_db, pg_engine):
    """extract가 malformed 문서를 skip-tolerance로 허용한 경우, mongo에는 있지만
    staging에는 없는 문서가 생긴다 — 이건 드리프트가 아니라 예상된 gap이므로
    reconcile은 실패하면 안 된다."""
    seed()
    mongo_db.pay_logs.insert_one(
        {
            "_id": "pl_bad",
            "userId": "u3_google",
            "productId": None,  # required field 누락 -> extract가 skip
            "status": "COMPLETE",
            "totalPayAmount": 100,
            "createdAt": datetime(2026, 6, 30, tzinfo=timezone.utc),
            "updatedAt": datetime(2026, 6, 30, tzinfo=timezone.utc),
        }
    )
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    reconcile_pay_logs(mongo_db, pg_engine)  # raise하지 않으면 통과


def test_reconcile_pay_logs_still_fails_on_drift_beyond_legitimate_skip(mongo_db, pg_engine):
    """legitimately skip된 문서로 인한 gap은 허용하지만, 그 이상의 진짜 드리프트는
    여전히 잡아야 한다."""
    seed()
    mongo_db.pay_logs.insert_one(
        {
            "_id": "pl_bad",
            "userId": "u3_google",
            "productId": None,
            "status": "COMPLETE",
            "totalPayAmount": 100,
            "createdAt": datetime(2026, 6, 30, tzinfo=timezone.utc),
            "updatedAt": datetime(2026, 6, 30, tzinfo=timezone.utc),
        }
    )
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    # skip과 무관하게 staging에서 정상 row를 하나 더 지워서 "진짜" 드리프트를 만든다.
    with pg_engine.begin() as conn:
        conn.execute(text("DELETE FROM staging.raw_pay_logs WHERE id = 'pl1'"))

    with pytest.raises(ReconciliationError):
        reconcile_pay_logs(mongo_db, pg_engine)


def test_reconcile_products_does_not_fail_on_legitimate_skip(mongo_db, pg_engine):
    seed()
    mongo_db.products.insert_one({"_id": "prod_bad", "name": "no code or price"})
    extract_products(mongo_db, pg_engine)

    reconcile_products(mongo_db, pg_engine)  # raise하지 않으면 통과
