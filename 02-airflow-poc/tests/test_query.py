from extract.extract_pay_logs import extract_pay_logs
from query.lookup_by_user import lookup_by_user
from seed.seed_real_schema_data import seed
from transform.run_transform import run_transform


def test_lookup_by_user_returns_purchases(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    result = lookup_by_user(pg_engine, "u1_google")

    assert len(result["purchases"]) == 2
    assert result["purchases"][0]["product_id"] in ("lec_seed_1", "lec_seed_2")


def test_lookup_by_user_returns_empty_for_unknown_user(mongo_db, pg_engine):
    seed()
    extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    run_transform(pg_engine)

    result = lookup_by_user(pg_engine, "unknown_user")

    assert result["purchases"] == []
