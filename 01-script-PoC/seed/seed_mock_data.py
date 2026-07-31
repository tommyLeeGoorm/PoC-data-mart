from datetime import datetime, timezone

from extract.db import get_mongo_client

T0 = datetime(2026, 7, 1, tzinfo=timezone.utc)

# mongoDB에 해당 원본 데이터를 넣어두고, ETL을 수행하면 mart 스키마에 fact 테이블이 생성된다.
USERS = [
    {"_id": "u1", "email": "sohee@example.com", "created_at": T0},
    {"_id": "u2", "email": "minwoo@example.com", "created_at": T0},
    {"_id": "u3", "email": "jiho@example.com", "created_at": T0},
]

PURCHASES = [
    {"_id": "p1", "user_id": "u1", "course_id": "c1", "amount": 150000, "purchased_at": T0, "last_update_date": T0},
    {"_id": "p2", "user_id": "u1", "course_id": "c2", "amount": 90000, "purchased_at": T0, "last_update_date": T0},
    {"_id": "p3", "user_id": "u2", "course_id": "c1", "amount": 150000, "purchased_at": T0, "last_update_date": T0},
]

ENROLLMENTS = [
    {"_id": "e1", "user_id": "u1", "course_id": "c1", "progress": 40, "enrolled_at": T0, "last_update_date": T0},
    {"_id": "e2", "user_id": "u1", "course_id": "c2", "progress": 10, "enrolled_at": T0, "last_update_date": T0},
    {"_id": "e3", "user_id": "u2", "course_id": "c1", "progress": 100, "enrolled_at": T0, "last_update_date": T0},
]


def seed() -> None:
    db = get_mongo_client().get_default_database()
    for name, docs in (("users", USERS), ("purchases", PURCHASES), ("enrollments", ENROLLMENTS)):
        collection = db[name]
        collection.delete_many({})
        collection.insert_many(docs)


if __name__ == "__main__":
    seed()
