from datetime import datetime, timezone

from sqlalchemy import text

from extract.extract_purchases import extract_purchases
from seed.seed_mock_data import seed
from transform.run_transform import run_transform


def test_transform_populates_mart(mongo_db, pg_engine):
    seed()
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM mart.fact_purchase")).scalar_one()
    assert count == 3


def test_transform_does_not_overwrite_with_stale_data(mongo_db, pg_engine):
    seed()
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        conn.execute(
            text("UPDATE staging.raw_purchases SET amount = 1, last_update_date = :old WHERE id = 'p1'"),
            {"old": datetime(2020, 1, 1, tzinfo=timezone.utc)},
        )

    run_transform(pg_engine)

    with pg_engine.begin() as conn:
        amount = conn.execute(text("SELECT amount FROM mart.fact_purchase WHERE id = 'p1'")).scalar_one()
    assert amount == 150000
