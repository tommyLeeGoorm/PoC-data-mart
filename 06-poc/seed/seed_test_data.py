"""클러스터 내 MongoDB(test_data)에 스펙 3-2의 검증용 테스트 데이터를 심는다.

dev Mongo는 읽기 전용이라 만들 수 없는 5개 케이스를 로컬에 재현한다:
  1. serviceType='ide' 결제 → 강의와 매칭 안 되는 결제(dim_lecture 조인 미매칭)
  2. productOwner=null 결제 → null 판매자가 조인에서 조용히 누락되지 않는지
  3. CANCEL 후 같은 강의 재구매(COMPLETE) → 매출 집계 시 status 필터 검증
  4. 같은 강의를 서로 다른 2명이 구매 → GROUP BY 정확성
  5. users.id 중복(같은 id, 다른 last_login_date) + 그 유저의 결제
     → dedup이 없으면 매출이 2배 뻥튀기되는 실측 버그(스펙 1-4)를 재현

조인 키(스펙 3-1): pay_logs.productId = lectures.index, lectures.id = 강사(owner) userId.
모든 문서의 _id 는 실데이터와 구분되도록 'test_' 접두어를 붙인다.
MONGO_URI_LOCAL 환경변수로 접속한다(클러스터 내 mongo, dev 아님).
"""

import os
from datetime import datetime, timezone

from pymongo import MongoClient

# 시간 순서가 의미 있는 케이스(dedup, 재구매)를 위해 서로 다른 타임스탬프.
T_OLD = datetime(2026, 7, 1, tzinfo=timezone.utc)
T_MID = datetime(2026, 7, 15, tzinfo=timezone.utc)
T_NEW = datetime(2026, 8, 1, tzinfo=timezone.utc)

# ── users (goorm_ide 스키마) : id, name, email, signup_date, last_login_date, state, level
#    test_u_dup 은 같은 id 로 2번 등장(마지막 케이스). last_login_date 가 최신인 문서만
#    남기는 dedup 규칙(스펙 1-4)의 입력이 된다.
USERS = [
    {"_id": "test_user_a", "id": "test_u_a", "name": "구매자A",
     "email": "a@test.local", "signup_date": T_OLD, "last_login_date": T_MID,
     "state": "active", "level": 1},
    {"_id": "test_user_b", "id": "test_u_b", "name": "구매자B",
     "email": "b@test.local", "signup_date": T_OLD, "last_login_date": T_MID,
     "state": "active", "level": 1},
    {"_id": "test_user_owner", "id": "test_owner", "name": "강사",
     "email": "owner@test.local", "signup_date": T_OLD, "last_login_date": T_NEW,
     "state": "active", "level": 9},
    # ↓ dedup 케이스: 같은 id="test_u_dup", 다른 last_login_date. 최신(T_NEW) 문서가 승자.
    {"_id": "test_user_dup_old", "id": "test_u_dup", "name": "중복유저(구)",
     "email": "dup@test.local", "signup_date": T_OLD, "last_login_date": T_OLD,
     "state": "dormant", "level": 1},
    {"_id": "test_user_dup_new", "id": "test_u_dup", "name": "중복유저(신)",
     "email": "dup@test.local", "signup_date": T_OLD, "last_login_date": T_NEW,
     "state": "active", "level": 2},
]

# ── lectures (goorm_ide 스키마) : index(진짜 강의ID, 조인키), id(=강사 userId), subject ...
#    ide 결제(test_prod_ide)에는 대응 강의를 일부러 안 만들어 "미매칭"을 재현한다.
LECTURES = [
    {"_id": "test_lecture_1", "index": "test_lec_1", "id": "test_owner",
     "subject": "테스트 강의 1", "type": "vod", "contentsType": "edu",
     "origin_channel_index": 1, "is_started": True, "create_time": T_OLD},
    {"_id": "test_lecture_2", "index": "test_lec_2", "id": "test_owner",
     "subject": "테스트 강의 2", "type": "live", "contentsType": "edu",
     "origin_channel_index": 2, "is_started": True, "create_time": T_OLD},
]

# ── pay_logs (goorm_pay 스키마) : userId, productId, productOwner, status, statusCode,
#    totalPayAmount, unit, serviceType, createdAt, updatedAt
PAY_LOGS = [
    # 케이스 1: serviceType='ide' + productId 에 대응 강의 없음 → 조인 미매칭
    {"_id": "test_pay_ide", "userId": "test_u_a", "productId": "test_prod_ide",
     "productOwner": "test_owner", "status": "COMPLETE", "statusCode": 1,
     "totalPayAmount": 5000, "unit": "krw", "serviceType": "ide",
     "createdAt": T_MID, "updatedAt": T_MID},
    # 케이스 2: productOwner=null (판매자 없음)
    {"_id": "test_pay_null_owner", "userId": "test_u_a", "productId": "test_lec_1",
     "productOwner": None, "status": "COMPLETE", "statusCode": 1,
     "totalPayAmount": 10000, "unit": "krw", "serviceType": "edu",
     "createdAt": T_MID, "updatedAt": T_MID},
    # 케이스 3a: 환불(CANCEL) — 매출 집계에서 제외돼야 함
    {"_id": "test_pay_cancel", "userId": "test_u_a", "productId": "test_lec_2",
     "productOwner": "test_owner", "status": "CANCEL", "statusCode": 3,
     "totalPayAmount": 20000, "unit": "krw", "serviceType": "edu",
     "createdAt": T_MID, "updatedAt": T_MID},
    # 케이스 3b: 같은 강의 재구매(COMPLETE) — 이건 매출에 포함
    {"_id": "test_pay_rebuy", "userId": "test_u_a", "productId": "test_lec_2",
     "productOwner": "test_owner", "status": "COMPLETE", "statusCode": 1,
     "totalPayAmount": 20000, "unit": "krw", "serviceType": "edu",
     "createdAt": T_NEW, "updatedAt": T_NEW},
    # 케이스 4: test_lec_1 을 다른 유저(test_u_b)도 구매 (위 null_owner 건은 test_u_a)
    {"_id": "test_pay_other_buyer", "userId": "test_u_b", "productId": "test_lec_1",
     "productOwner": "test_owner", "status": "COMPLETE", "statusCode": 1,
     "totalPayAmount": 10000, "unit": "krw", "serviceType": "edu",
     "createdAt": T_NEW, "updatedAt": T_NEW},
    # 케이스 5: 중복 유저(test_u_dup)의 결제 — dedup 없으면 이 유저가 2번 조인돼 매출 뻥튀기
    {"_id": "test_pay_dup_user", "userId": "test_u_dup", "productId": "test_lec_1",
     "productOwner": "test_owner", "status": "COMPLETE", "statusCode": 1,
     "totalPayAmount": 10000, "unit": "krw", "serviceType": "edu",
     "createdAt": T_NEW, "updatedAt": T_NEW},
]


def seed() -> dict[str, int]:
    """test_ 접두어 문서만 지우고 다시 삽입한다(멱등). 삽입 건수를 반환한다."""
    client = MongoClient(os.environ["MONGO_URI_LOCAL"])
    db = client.get_default_database()

    counts: dict[str, int] = {}
    for name, docs in (("users", USERS), ("lectures", LECTURES), ("pay_logs", PAY_LOGS)):
        coll = db[name]
        coll.delete_many({"_id": {"$regex": "^test_"}})
        coll.insert_many(docs)
        counts[name] = len(docs)
    return counts


if __name__ == "__main__":
    result = seed()
    for name, n in result.items():
        print(f"  {name}: {n}건 삽입")
    print("✓ 테스트 데이터 seed 완료")
