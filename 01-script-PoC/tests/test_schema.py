from sqlalchemy import inspect


def test_migration_creates_expected_tables(pg_engine):
    inspector = inspect(pg_engine)
    assert "raw_purchases" in inspector.get_table_names(schema="staging")
    assert "raw_enrollments" in inspector.get_table_names(schema="staging")
    assert "fact_purchase" in inspector.get_table_names(schema="mart")
    assert "fact_enrollment" in inspector.get_table_names(schema="mart")
    assert "pipeline_state" in inspector.get_table_names(schema="mart")
