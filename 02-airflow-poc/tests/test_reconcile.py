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
