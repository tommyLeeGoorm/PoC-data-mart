from datetime import datetime, timezone

from extract.db import get_mongo_client

T0 = datetime(2026, 7, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 7, 2, tzinfo=timezone.utc)

# 실 스키마(docs/superpowers/specs/2026-08-03-goorm-pay-mongodb-schema.md) 기준.
# userId는 이미 익명화된 구글 계정 해시 형태를 흉내낸다.
PAY_LOGS = [
    {
        "_id": "pl1",
        "invoiceId": "inv_seed_1",
        "orderId": "odr_seed_1",
        "pgService": "bootpay",
        "pg": "danal",
        "pgRaw": {"receipt_id": "seed-raw-1"},
        "userId": "u1_google",
        "productId": "lec_seed_1",
        "productOwner": "owner_seed",
        "refundPossible": True,
        "serviceType": "edu",
        "status": "COMPLETE",
        "statusCode": 1,
        "unit": "krw",
        "totalPayAmount": 19950,
        "cardNumber": "4045 77** **** 4606",
        "createdAt": T0,
        "updatedAt": T0,
    },
    {
        "_id": "pl2",
        "invoiceId": "inv_seed_2",
        "orderId": "odr_seed_2",
        "pgService": "bootpay",
        "pg": "토스",
        "pgRaw": {"receipt_id": "seed-raw-2"},
        "userId": "u1_google",
        "productId": "lec_seed_2",
        "productOwner": "owner_seed",
        "refundPossible": True,
        "serviceType": "edu",
        "status": "COMPLETE",
        "statusCode": 1,
        "unit": "KRW",
        "totalPayAmount": 100,
        "cardNumber": "",
        "createdAt": T1,
        "updatedAt": T1,
    },
    {
        "_id": "pl3",
        "invoiceId": "inv_seed_3",
        "orderId": "odr_seed_3",
        "pgService": "naver",
        "pg": "naver",
        "pgRaw": {"paymentId": "seed-raw-3"},
        "userId": "u2_google",
        "productId": "lec_seed_1",
        "productOwner": "owner_seed",
        "refundPossible": True,
        "serviceType": "edu",
        "status": "CANCEL",
        "statusCode": 3,
        "unit": "usd",
        "totalPayAmount": 10,
        "cardNumber": "1111-****-****-4444",
        "createdAt": T1,
        "updatedAt": T1,
    },
]

# v2 스키마 (camelCase, Stripe 연동)
PRODUCTS_V2 = [
    {
        "_id": "prod_v2_1",
        "v2": True,
        "id": "lec_seed_1",
        "name": "Credit",
        "serviceType": "ide",
        "price": 2,
        "discountedPrice": 2,
        "pricingType": "credit",
        "unit": "usd",
        "selling": True,
        "stripe": {"productId": "prod_seed_1", "priceId": "price_seed_1"},
    },
]

# 레거시 스키마 (snake_case, 2018~, timestamps 없음)
PRODUCTS_LEGACY = [
    {
        "_id": "prod_legacy_1",
        "pay_id": "447392164467254236",
        "product_id": "lec_seed_2",
        "product_price": 10000,
        "service_type": "ide",
        "product_name": "BASIC",
        "discount": 0,
        "discounted_price": 10000,
        "period_type": "per_month",
        "date": "2018-04-19T01:01:27.724Z",
        "pricing_type": "basic",
        "selling": False,
    },
]


def seed() -> None:
    db = get_mongo_client().get_default_database()
    db.pay_logs.delete_many({})
    db.pay_logs.insert_many(PAY_LOGS)
    db.products.delete_many({})
    db.products.insert_many(PRODUCTS_V2 + PRODUCTS_LEGACY)


if __name__ == "__main__":
    seed()
