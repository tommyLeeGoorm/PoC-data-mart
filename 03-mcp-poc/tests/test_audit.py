from sqlalchemy import text

from mcp_server.audit import log_query


def test_log_query_records_success(pg_engine):
    log_query("engineer1@example.com", "mart_reader_engineer", "SELECT 1", row_count=1, status="success")

    with pg_engine.begin() as conn:
        row = conn.execute(text("SELECT * FROM mart.query_audit_log")).mappings().first()
    assert row["user_email"] == "engineer1@example.com"
    assert row["role_used"] == "mart_reader_engineer"
    assert row["sql_text"] == "SELECT 1"
    assert row["row_count"] == 1
    assert row["status"] == "success"


def test_log_query_records_denied_with_null_row_count(pg_engine):
    log_query("viewer1@example.com", "mart_reader_viewer", "SELECT * FROM mart.fact_purchase", row_count=None, status="denied")

    with pg_engine.begin() as conn:
        row = conn.execute(text("SELECT * FROM mart.query_audit_log")).mappings().first()
    assert row["status"] == "denied"
    assert row["row_count"] is None
