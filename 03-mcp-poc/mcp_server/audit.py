from sqlalchemy import text

from mcp_server.db import get_pg_engine

INSERT_AUDIT_SQL = text(
    "INSERT INTO mart.query_audit_log (user_email, role_used, sql_text, row_count, status) "
    "VALUES (:user_email, :role_used, :sql_text, :row_count, :status)"
)


def log_query(user_email: str, role_used: str, sql_text: str, row_count: int | None, status: str) -> None:
    engine = get_pg_engine("poc")
    with engine.begin() as conn:
        conn.execute(
            INSERT_AUDIT_SQL,
            {"user_email": user_email, "role_used": role_used, "sql_text": sql_text, "row_count": row_count, "status": status},
        )
