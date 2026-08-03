from alembic import op
import sqlalchemy as sa

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


# pay_logs -> staging.raw_pay_logs -> mart.fact_purchase
# products -> staging.raw_products -> mart.dim_product (레거시/v2 정규화된 형태)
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
        "fact_purchase",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("product_id", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("currency", sa.Text),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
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
        "pipeline_state",
        sa.Column("collection_name", sa.Text, primary_key=True),
        sa.Column("last_extracted_at", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )


def downgrade() -> None:
    op.drop_table("pipeline_state", schema="mart")
    op.drop_table("dim_product", schema="mart")
    op.drop_table("fact_purchase", schema="mart")
    op.drop_table("raw_products", schema="staging")
    op.drop_table("raw_pay_logs", schema="staging")
    op.execute("DROP SCHEMA IF EXISTS mart CASCADE")
    op.execute("DROP SCHEMA IF EXISTS staging CASCADE")
