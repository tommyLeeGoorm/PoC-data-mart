from sqlalchemy import text

from seed.seed_mart_data import seed


def test_seed_creates_expected_rows(pg_engine):
    seed()

    with pg_engine.begin() as conn:
        fact_count = conn.execute(text("SELECT count(*) FROM mart.fact_purchase")).scalar_one()
        dim_count = conn.execute(text("SELECT count(*) FROM mart.dim_product")).scalar_one()
    assert fact_count == 3
    assert dim_count == 2
