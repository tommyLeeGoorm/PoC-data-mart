from datetime import datetime, timezone

from sqlalchemy import text

from mcp_server.db import get_pg_engine

T0 = datetime(2026, 7, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 7, 2, tzinfo=timezone.utc)

FACT_PURCHASE = [
    {"id": "pl1", "user_id": "u1_google", "product_id": "lec_seed_1", "status": "COMPLETE", "amount": 19950, "currency": "krw", "purchased_at": T0},
    {"id": "pl2", "user_id": "u1_google", "product_id": "lec_seed_2", "status": "COMPLETE", "amount": 100, "currency": "KRW", "purchased_at": T1},
    {"id": "pl3", "user_id": "u2_google", "product_id": "lec_seed_1", "status": "CANCEL", "amount": 10, "currency": "usd", "purchased_at": T1},
]

DIM_PRODUCT = [
    {"id": "prod_v2_1", "product_code": "lec_seed_1", "name": "Credit", "service_type": "ide", "price": 2, "discounted_price": 2, "pricing_type": "credit", "currency": "usd"},
    {"id": "prod_legacy_1", "product_code": "lec_seed_2", "name": "BASIC", "service_type": "ide", "price": 10000, "discounted_price": 10000, "pricing_type": "basic", "currency": "krw"},
]

INSERT_FACT_SQL = text(
    "INSERT INTO mart.fact_purchase (id, user_id, product_id, status, amount, currency, purchased_at) "
    "VALUES (:id, :user_id, :product_id, :status, :amount, :currency, :purchased_at)"
)
INSERT_DIM_SQL = text(
    "INSERT INTO mart.dim_product (id, product_code, name, service_type, price, discounted_price, pricing_type, currency) "
    "VALUES (:id, :product_code, :name, :service_type, :price, :discounted_price, :pricing_type, :currency)"
)


def seed() -> None:
    engine = get_pg_engine("poc")
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE mart.fact_purchase, mart.dim_product"))
        for row in FACT_PURCHASE:
            conn.execute(INSERT_FACT_SQL, row)
        for row in DIM_PRODUCT:
            conn.execute(INSERT_DIM_SQL, row)


if __name__ == "__main__":
    seed()
