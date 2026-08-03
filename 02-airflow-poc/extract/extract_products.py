import logging
import os

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.db import get_mongo_client, get_pg_engine, set_skipped_count
from extract.extract_pay_logs import ExtractResult

logger = logging.getLogger(__name__)

SKIP_RATE_THRESHOLD = 0.05
SKIP_RATE_MIN_SAMPLE = 20

UPSERT_SQL = text(
    "INSERT INTO staging.raw_products (id, product_code, name, service_type, price, discounted_price, pricing_type, currency) "
    "VALUES (:id, :product_code, :name, :service_type, :price, :discounted_price, :pricing_type, :currency) "
    "ON CONFLICT (id) DO UPDATE SET "
    "product_code = EXCLUDED.product_code, name = EXCLUDED.name, service_type = EXCLUDED.service_type, "
    "price = EXCLUDED.price, discounted_price = EXCLUDED.discounted_price, "
    "pricing_type = EXCLUDED.pricing_type, currency = EXCLUDED.currency"
)


def _normalize(doc: dict) -> dict:
    """레거시(snake_case)와 v2(camelCase) product 문서를 하나의 형태로 합친다."""
    return {
        "product_code": doc.get("id") or doc.get("product_id"),
        "name": doc.get("name") or doc.get("product_name"),
        "service_type": doc.get("serviceType") or doc.get("service_type"),
        "price": doc.get("price") if doc.get("price") is not None else doc.get("product_price"),
        "discounted_price": (
            doc.get("discountedPrice") if doc.get("discountedPrice") is not None else doc.get("discounted_price")
        ),
        "pricing_type": doc.get("pricingType") or doc.get("pricing_type"),
        # 레거시 문서엔 unit 필드가 없다 — 레거시 가격은 전부 KRW로 확인되어 기본값을 krw로 둔다.
        "currency": doc.get("unit") or "krw",
    }


def extract_products(mongo_db: Database, pg_engine: Engine) -> ExtractResult:
    # products는 레거시 문서에 신뢰 가능한 watermark 필드가 없어 항상 전체를 다시 읽는다.
    cursor = mongo_db.products.find({})

    extracted = 0
    skipped = 0
    with pg_engine.begin() as conn:
        for doc in cursor:
            normalized = _normalize(doc)
            if normalized["product_code"] is None or normalized["price"] is None:
                logger.warning("skipping product %s: missing product_code or price", doc.get("_id"))
                skipped += 1
                continue
            conn.execute(UPSERT_SQL, {"id": str(doc["_id"]), **normalized})
            extracted += 1

    total = extracted + skipped
    if total >= SKIP_RATE_MIN_SAMPLE and skipped / total > SKIP_RATE_THRESHOLD:
        raise RuntimeError(f"skip rate {skipped}/{total} exceeds {SKIP_RATE_THRESHOLD:.0%} threshold")

    # products는 항상 전체 컬렉션을 다시 읽으므로(full-refresh), 이번 skip 수가 곧 현재 전체
    # skip 수 — 매번 덮어쓴다 (pay_logs의 incremental 누적과는 다름).
    set_skipped_count(pg_engine, "products", skipped)

    return ExtractResult(extracted=extracted, skipped=skipped, max_last_update_date=None)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    mongo_db = get_mongo_client().get_default_database()
    pg_engine = get_pg_engine()

    result = extract_products(mongo_db, pg_engine)
    logger.info("products: extracted=%d skipped=%d", result.extracted, result.skipped)


if __name__ == "__main__":
    main()
