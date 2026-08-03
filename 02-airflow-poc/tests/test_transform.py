from datetime import datetime, timezone

from sqlalchemy import text

from extract.extract_pay_logs import extract_pay_logs
from extract.extract_products import extract_products
from seed.seed_real_schema_data import seed
from transform.run_transform import run_transform


def test_transform_populates_fact_purchase(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM mart.fact_purchase")).scalar_one()
    assert count == 3


def test_transform_populates_dim_product(mongo_db, pg_engine):
    seed()
    extract_products(mongo_db, pg_engine)

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM mart.dim_product")).scalar_one()
    assert count == 2


def test_transform_does_not_overwrite_with_stale_data(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        conn.execute(
            text("UPDATE staging.raw_pay_logs SET amount = 1, last_update_date = :old WHERE id = 'pl1'"),
            {"old": datetime(2020, 1, 1, tzinfo=timezone.utc)},
        )

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        amount = conn.execute(text("SELECT amount FROM mart.fact_purchase WHERE id = 'pl1'")).scalar_one()
    assert amount == 19950
