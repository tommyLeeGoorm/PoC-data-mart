from datetime import datetime, timezone

from sqlalchemy import text

from extract.db import get_watermark, set_watermark
from extract.extract_pay_logs import extract_pay_logs
from extract.extract_products import extract_products
from seed.seed_real_schema_data import seed


def test_extract_pay_logs_happy_path(mongo_db, pg_engine):
    seed()

    result = extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 0
    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_pay_logs")).scalar_one()
        first_row = conn.execute(text("SELECT * FROM staging.raw_pay_logs LIMIT 1")).mappings().first()
    assert count == 3
    assert "pgRaw" not in first_row
    assert "cardNumber" not in first_row


def test_extract_pay_logs_is_idempotent(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_pay_logs")).scalar_one()
    assert count == 3


def test_extract_pay_logs_skips_malformed_documents(mongo_db, pg_engine):
    seed()
    mongo_db.pay_logs.insert_one(
        {
            "_id": "pl_bad",
            "userId": "u3_google",
            "productId": None,
            "status": "COMPLETE",
            "totalPayAmount": 100,
            "createdAt": datetime(2026, 7, 3, tzinfo=timezone.utc),
            "updatedAt": datetime(2026, 7, 3, tzinfo=timezone.utc),
        }
    )

    result = extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)

    assert result.extracted == 3
    assert result.skipped == 1


def test_extract_pay_logs_incremental_uses_watermark(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    watermark = datetime.now(timezone.utc)
    set_watermark(pg_engine, "pay_logs", watermark)

    result = extract_pay_logs(
        mongo_db, pg_engine, mode="incremental", since=get_watermark(pg_engine, "pay_logs")
    )

    assert result.extracted == 0
    assert result.skipped == 0


def test_extract_products_normalizes_legacy_and_v2(mongo_db, pg_engine):
    seed()

    result = extract_products(mongo_db, pg_engine)

    assert result.extracted == 2
    assert result.skipped == 0
    with pg_engine.begin() as conn:
        v2_row = conn.execute(
            text("SELECT * FROM staging.raw_products WHERE id = 'prod_v2_1'")
        ).mappings().first()
        legacy_row = conn.execute(
            text("SELECT * FROM staging.raw_products WHERE id = 'prod_legacy_1'")
        ).mappings().first()
    assert v2_row["product_code"] == "lec_seed_1"
    assert v2_row["currency"] == "usd"
    assert legacy_row["product_code"] == "lec_seed_2"
    assert legacy_row["currency"] == "krw"  # 레거시엔 unit 필드가 없어 기본값 사용
    assert legacy_row["price"] == 10000


def test_extract_products_is_full_refresh_idempotent(mongo_db, pg_engine):
    seed()
    extract_products(mongo_db, pg_engine)
    extract_products(mongo_db, pg_engine)

    with pg_engine.begin() as conn:
        count = conn.execute(text("SELECT count(*) FROM staging.raw_products")).scalar_one()
    assert count == 2


def test_extract_products_skips_documents_without_code_or_price(mongo_db, pg_engine):
    seed()
    mongo_db.products.insert_one({"_id": "prod_bad", "name": "no code or price"})

    result = extract_products(mongo_db, pg_engine)

    assert result.extracted == 2
    assert result.skipped == 1
