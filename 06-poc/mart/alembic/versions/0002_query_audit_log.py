"""0002 query_audit_log — MCP 서버(Task 16)의 쿼리 감사 로그 테이블.

03-mcp-poc의 mart.query_audit_log를 그대로 가져온다. MCP 서버는 이 테이블에
'poc' 슈퍼유저 커넥션으로 쓴다(audit.ts, 03-mcp-poc 원본 설계 그대로) — 별도
role GRANT가 필요 없다.
"""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "query_audit_log",
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=True),
        sa.Column("user_email", sa.Text, nullable=False),
        sa.Column("role_used", sa.Text, nullable=False),
        sa.Column("sql_text", sa.Text, nullable=False),
        sa.Column("row_count", sa.Integer, nullable=True),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("executed_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=sa.text("now()")),
        schema="mart",
    )
    op.create_index(
        "ix_query_audit_log_user_email",
        "query_audit_log",
        ["user_email"],
        schema="mart",
    )


def downgrade() -> None:
    op.drop_index("ix_query_audit_log_user_email", table_name="query_audit_log", schema="mart")
    op.drop_table("query_audit_log", schema="mart")
