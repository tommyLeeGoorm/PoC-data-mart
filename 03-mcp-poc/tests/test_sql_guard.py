import pytest

from mcp_server.sql_guard import SqlGuardError, ensure_select_only


def test_allows_plain_select():
    ensure_select_only("SELECT * FROM mart.dim_product")  # raise하지 않으면 통과


def test_allows_lowercase_select_with_leading_whitespace():
    ensure_select_only("  select id from mart.fact_purchase")


def test_rejects_insert():
    with pytest.raises(SqlGuardError):
        ensure_select_only("INSERT INTO mart.dim_product (id) VALUES ('x')")


def test_rejects_delete():
    with pytest.raises(SqlGuardError):
        ensure_select_only("DELETE FROM mart.fact_purchase")


def test_rejects_drop():
    with pytest.raises(SqlGuardError):
        ensure_select_only("DROP TABLE mart.fact_purchase")


def test_rejects_select_disguised_with_semicolon_stacked_statement():
    with pytest.raises(SqlGuardError):
        ensure_select_only("SELECT 1; DROP TABLE mart.fact_purchase;")
