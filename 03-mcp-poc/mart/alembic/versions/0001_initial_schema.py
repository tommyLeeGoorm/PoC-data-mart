from alembic import op
import sqlalchemy as sa

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS mart")

    op.create_table(
        "fact_purchase",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("product_id", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("currency", sa.Text),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )
    op.create_index("ix_fact_purchase_user_id", "fact_purchase", ["user_id"], schema="mart")

    op.create_table(
        "dim_product",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("product_code", sa.Text, nullable=False),
        sa.Column("name", sa.Text),
        sa.Column("service_type", sa.Text),
        sa.Column("price", sa.Numeric),
        sa.Column("discounted_price", sa.Numeric),
        sa.Column("pricing_type", sa.Text),
        sa.Column("currency", sa.Text),
        schema="mart",
    )
    op.create_index("ix_dim_product_product_code", "dim_product", ["product_code"], schema="mart")

    op.create_table(
        "query_audit_log",
        sa.Column("id", sa.Integer, primary_key=True, autoincrement=True),
        sa.Column("user_email", sa.Text, nullable=False),
        sa.Column("role_used", sa.Text, nullable=False),
        sa.Column("sql_text", sa.Text, nullable=False),
        sa.Column("row_count", sa.Integer),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("executed_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="mart",
    )
    op.create_index("ix_query_audit_log_user_email", "query_audit_log", ["user_email"], schema="mart")


def downgrade() -> None:
    op.drop_table("query_audit_log", schema="mart")
    op.drop_table("dim_product", schema="mart")
    op.drop_table("fact_purchase", schema="mart")
    op.execute("DROP SCHEMA IF EXISTS mart CASCADE")
