from alembic import op
import os
import sqlalchemy as sa

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

MART_READER_PASSWORD = os.environ.get("MART_READER_PASSWORD", "mart_reader_pw")
MART_WRITER_PASSWORD = os.environ.get("MART_WRITER_PASSWORD", "mart_writer_pw")


# 05-dbt-poc Alembic scope:
#   - staging.raw_pay_logs   (extract가 소유)
#   - staging.raw_products   (extract가 소유)
#   - mart.pipeline_state    (extract/reconcile이 소유)
#
# mart.fact_purchase / mart.dim_product 는 dbt가 CREATE 한다.
# dbt가 CREATE 하려면 mart 스키마가 미리 존재해야 하므로 여기서 스키마만 만든다.
def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS staging")
    op.execute("CREATE SCHEMA IF NOT EXISTS mart")

    op.create_table(
        "raw_pay_logs",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("product_id", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("currency", sa.Text),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )
    op.create_table(
        "raw_products",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("product_code", sa.Text, nullable=False),
        sa.Column("name", sa.Text),
        sa.Column("service_type", sa.Text),
        sa.Column("price", sa.Numeric),
        sa.Column("discounted_price", sa.Numeric),
        sa.Column("pricing_type", sa.Text),
        sa.Column("currency", sa.Text),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )
    op.create_table(
        "pipeline_state",
        sa.Column("collection_name", sa.Text, primary_key=True),
        sa.Column("last_extracted_at", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("skipped_count", sa.Integer, nullable=False, server_default="0"),
        schema="mart",
    )

    # Roles — grant CREATE ON SCHEMA mart so dbt (running as poc) can create tables.
    op.execute(f"CREATE ROLE mart_reader LOGIN PASSWORD '{MART_READER_PASSWORD}'")
    op.execute(f"CREATE ROLE mart_writer LOGIN PASSWORD '{MART_WRITER_PASSWORD}'")

    op.execute("GRANT USAGE ON SCHEMA mart TO mart_reader")
    op.execute("GRANT SELECT ON ALL TABLES IN SCHEMA mart TO mart_reader")
    op.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA mart GRANT SELECT ON TABLES TO mart_reader")

    op.execute("GRANT USAGE ON SCHEMA staging, mart TO mart_writer")
    op.execute("GRANT CREATE ON SCHEMA mart TO mart_writer")
    op.execute("GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA staging TO mart_writer")
    op.execute("GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA mart TO mart_writer")
    op.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA staging GRANT SELECT, INSERT, UPDATE ON TABLES TO mart_writer")
    op.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA mart GRANT SELECT, INSERT, UPDATE ON TABLES TO mart_writer")


def downgrade() -> None:
    op.execute("DROP OWNED BY mart_reader")
    op.execute("DROP OWNED BY mart_writer")
    op.execute("DROP ROLE IF EXISTS mart_reader")
    op.execute("DROP ROLE IF EXISTS mart_writer")
    op.drop_table("pipeline_state", schema="mart")
    op.drop_table("raw_products", schema="staging")
    op.drop_table("raw_pay_logs", schema="staging")
