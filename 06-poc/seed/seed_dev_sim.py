"""dev Mongo 시뮬레이션 seed (실 dev 접속 정보가 없을 때의 정직한 대체).

실 dev(goorm_pay/goorm_ide)에 접속할 수 없는 로컬 환경에서, 클러스터 내 Mongo 의
goorm_pay/goorm_ide DB 에 'dev 처럼 생긴' 데이터를 심어 extract 의 dev+local 병합
경로를 실제로 검증한다. runner 가 이 데이터를 source_env='dev' 로 태깅한다.

⚠️ 핵심: users/pay_logs 에 민감 필드(google_token, pw, image, cardNumber, pgRaw)를
일부러 넣는다 → extract 의 화이트리스트 projection 이 이것들을 정말로 걸러내는지
증명하는 회귀 입력이 된다. (스펙 1-5)
"""

import os
from datetime import datetime, timezone

from pymongo import MongoClient

T0 = datetime(2026, 6, 1, tzinfo=timezone.utc)
T1 = datetime(2026, 6, 15, tzinfo=timezone.utc)

# dev 는 전부 edu (스펙 1-4). productId 는 lectures.index 와 조인된다.
DEV_PAY_LOGS = [
    {"_id": "dev_pl_1", "userId": "dev_u1", "productId": "dev_lec_1", "productOwner": "dev_owner",
     "status": "COMPLETE", "statusCode": 1, "totalPayAmount": 19950, "unit": "krw",
     "serviceType": "edu", "createdAt": T0, "updatedAt": T0,
     "cardNumber": "4045-77**-****-4606", "pgRaw": {"receipt_id": "should-not-leak"}},
    {"_id": "dev_pl_2", "userId": "dev_u2", "productId": "dev_lec_2", "productOwner": "dev_owner",
     "status": "COMPLETE", "statusCode": 1, "totalPayAmount": 30000, "unit": "krw",
     "serviceType": "edu", "createdAt": T1, "updatedAt": T1,
     "cardNumber": "1111-****-****-4444", "pgRaw": {"receipt_id": "should-not-leak-2"}},
    {"_id": "dev_pl_3", "userId": "dev_u1", "productId": "dev_lec_1", "productOwner": "dev_owner",
     "status": "CANCEL", "statusCode": 3, "totalPayAmount": 19950, "unit": "krw",
     "serviceType": "edu", "createdAt": T1, "updatedAt": T1,
     "cardNumber": "", "pgRaw": {}},
]

# v2(camelCase) + 레거시(snake_case) 혼재 → 정규화 검증 (스펙 1-4)
DEV_PRODUCTS = [
    {"_id": "dev_prod_v2", "v2": True, "id": "dev_lec_1", "name": "Pro 강의",
     "serviceType": "edu", "price": 19950, "pricingType": "one_time"},
    {"_id": "dev_prod_legacy", "product_id": "dev_lec_2", "product_name": "Basic 강의",
     "service_type": "edu", "product_price": 30000, "pricing_type": "basic"},
]

# users 에 민감 필드 포함 → 화이트리스트가 걸러내야 함
DEV_USERS = [
    {"_id": "dev_user_1", "id": "dev_u1", "name": "dev사용자1", "email": "dev1@goorm.io",
     "signup_date": T0, "last_login_date": T1, "state": "active", "level": 3,
     "google_token": "ya29.SHOULD_NOT_LEAK", "githubAccessToken": "ghp_SHOULD_NOT_LEAK",
     "pw": "hashed_should_not_leak", "image": "https://cdn/should_not_leak.png"},
    {"_id": "dev_user_2", "id": "dev_u2", "name": "dev사용자2", "email": "dev2@goorm.io",
     "signup_date": T0, "last_login_date": T1, "state": "active", "level": 1,
     "google_token": "ya29.SHOULD_NOT_LEAK_2", "pw": "hashed2", "image": "x.png"},
    {"_id": "dev_user_owner", "id": "dev_owner", "name": "dev강사", "email": "owner@goorm.io",
     "signup_date": T0, "last_login_date": T1, "state": "active", "level": 9,
     "google_token": "ya29.OWNER", "pw": "ownerpw", "image": "o.png"},
]

# lectures: index=진짜 강의ID(= pay_logs.productId), id=강사 userId
DEV_LECTURES = [
    {"_id": "dev_lecture_1", "index": "dev_lec_1", "id": "dev_owner", "subject": "dev 강의 1",
     "type": "vod", "contentsType": "edu", "origin_channel_index": 1,
     "is_started": True, "create_time": T0},
    {"_id": "dev_lecture_2", "index": "dev_lec_2", "id": "dev_owner", "subject": "dev 강의 2",
     "type": "live", "contentsType": "edu", "origin_channel_index": 2,
     "is_started": True, "create_time": T0},
]


def seed() -> dict[str, int]:
    """goorm_pay/goorm_ide DB 에 dev-sim 데이터를 멱등 삽입한다."""
    pay_client: MongoClient = MongoClient(os.environ["MONGO_URI_GOORM_PAY"])
    ide_client: MongoClient = MongoClient(os.environ["MONGO_URI_GOORM_IDE"])
    pay_db = pay_client["goorm_pay"]
    ide_db = ide_client["goorm_ide"]

    counts: dict[str, int] = {}
    for db, name, docs in (
        (pay_db, "pay_logs", DEV_PAY_LOGS),
        (pay_db, "products", DEV_PRODUCTS),
        (ide_db, "users", DEV_USERS),
        (ide_db, "lectures", DEV_LECTURES),
    ):
        coll = db[name]
        coll.delete_many({"_id": {"$regex": "^dev_"}})
        coll.insert_many(docs)
        counts[name] = len(docs)
    return counts


if __name__ == "__main__":
    result = seed()
    for name, n in result.items():
        print(f"  {name}: {n}건 삽입")
    print("✓ dev 시뮬레이션 seed 완료")
