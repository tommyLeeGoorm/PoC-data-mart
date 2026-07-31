from extract.extract_enrollments import extract_enrollments
from extract.extract_purchases import extract_purchases
from query.lookup_by_user import lookup_by_user
from seed.seed_mock_data import seed
from transform.run_transform import run_transform


def test_lookup_by_user_returns_purchases_and_enrollments(mongo_db, pg_engine):
    seed()
    extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)
    extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    result = lookup_by_user(pg_engine, "u1")

    assert len(result["purchases"]) == 2
    assert len(result["enrollments"]) == 2
    assert all("course_id" in p for p in result["purchases"])
    assert all("email" not in p for p in result["purchases"])


def test_lookup_by_user_unknown_user_returns_empty(pg_engine):
    result = lookup_by_user(pg_engine, "nonexistent")

    assert result == {"purchases": [], "enrollments": []}
