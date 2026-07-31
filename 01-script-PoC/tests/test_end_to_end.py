from extract.extract_enrollments import extract_enrollments
from extract.extract_purchases import extract_purchases
from query.lookup_by_user import lookup_by_user
from seed.seed_mock_data import seed
from transform.run_transform import run_transform


def test_full_pipeline_end_to_end(mongo_db, pg_engine):
    seed()

    p_result = extract_purchases(mongo_db, pg_engine, mode="full_refresh", since=None)
    e_result = extract_enrollments(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    assert p_result.extracted == 3
    assert e_result.extracted == 3

    u1 = lookup_by_user(pg_engine, "u1")
    u2 = lookup_by_user(pg_engine, "u2")
    u3 = lookup_by_user(pg_engine, "u3")

    assert len(u1["purchases"]) == 2 and len(u1["enrollments"]) == 2
    assert len(u2["purchases"]) == 1 and len(u2["enrollments"]) == 1
    assert u3["purchases"] == [] and u3["enrollments"] == []
