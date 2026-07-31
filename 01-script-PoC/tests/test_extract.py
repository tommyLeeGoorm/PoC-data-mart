from datetime import datetime, timezone

from sqlalchemy import text

from extract.db import get_watermark, set_watermark
from extract.extract_enrollments import extract_enrollments
from extract.extract_purchases import extract_purchases
from seed.seed_mock_data import seed


def test_extract_purchases_happy_path(mongo_db, pg_engine):
    seed()

    result = extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 0
    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_purchases")).scalar_one()
        first_row = conn.execute(text("SELECT * FROM staging.raw_purchases LIMIT 1")).mappings().first()
    assert count == 3
    assert "email" not in first_row


def test_extract_purchases_is_idempotent(mongo_db, pg_engine):
    seed()
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_purchases")).scalar_one()
    assert count == 3


def test_extract_purchases_skips_malformed_documents(mongo_db, pg_engine):
    seed()
    mongo_db.purchases.insert_one(
        {
            "_id": "p_bad",
            "user_id": "u3",
            "course_id": "c1",
            "amount": None,
            "purchased_at": datetime(2026, 7, 1, tzinfo=timezone.utc),
            "last_update_date": datetime(2026, 7, 1, tzinfo=timezone.utc),
        }
    )

    result = extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 1


def test_extract_purchases_incremental_uses_watermark(mongo_db, pg_engine):
    seed()
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)
    watermark = datetime.now(timezone.utc)
    set_watermark(pg_engine, "purchases", watermark)

    result = extract_purchases(
        mongo_db, pg_engine, mode="incremental", since=get_watermark(pg_engine, "purchases")
    )

    assert result.extracted == 0
    assert result.skipped == 0


def test_extract_enrollments_happy_path(mongo_db, pg_engine):
    seed()

    result = extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 0
    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_enrollments")).scalar_one()
    assert count == 3


def test_extract_enrollments_is_idempotent(mongo_db, pg_engine):
    seed()
    extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)
    extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_enrollments")).scalar_one()
    assert count == 3
