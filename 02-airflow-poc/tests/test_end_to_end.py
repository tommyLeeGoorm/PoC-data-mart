from extract.extract_pay_logs import extract_pay_logs
from extract.extract_products import extract_products
from query.lookup_by_user import lookup_by_user
from reconcile.reconcile import reconcile_pay_logs, reconcile_products
from seed.seed_real_schema_data import seed
from transform.run_transform import run_transform


def test_full_pipeline_end_to_end(mongo_db, pg_engine):
    seed()

    pl_result = extract_pay_logs(mongo_db, pg_engine, mode="full_refresh", since=None)
    p_result = extract_products(mongo_db, pg_engine)
    run_transform(pg_engine)

    assert pl_result.extracted == 3
    assert p_result.extracted == 2

    reconcile_pay_logs(mongo_db, pg_engine)
    reconcile_products(mongo_db, pg_engine)

    u1 = lookup_by_user(pg_engine, "u1_google")
    u2 = lookup_by_user(pg_engine, "u2_google")
    u3 = lookup_by_user(pg_engine, "unknown_user")

    assert len(u1["purchases"]) == 2
    assert len(u2["purchases"]) == 1
    assert u3["purchases"] == []
