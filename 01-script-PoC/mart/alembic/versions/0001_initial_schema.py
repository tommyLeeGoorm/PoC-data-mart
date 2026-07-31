from alembic import op
import sqlalchemy as sa

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

# 테스트를 위해 스키마를 설정한다.
# purchases, enrollments 테이블을 staging 스키마에 raw 테이블로 생성하고
# mart 스키마에 fact 테이블로 생성한다.
def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS staging")
    op.execute("CREATE SCHEMA IF NOT EXISTS mart")

    op.create_table(
        "raw_purchases",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("course_id", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )
    op.create_table(
        "raw_enrollments",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("course_id", sa.Text, nullable=False),
        sa.Column("progress", sa.Numeric, nullable=False),
        sa.Column("enrolled_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )
    op.create_table(
        "fact_purchase",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("course_id", sa.Text, nullable=False),
        sa.Column("amount", sa.Numeric, nullable=False),
        sa.Column("purchased_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )
    op.create_index("ix_fact_purchase_user_id", "fact_purchase", ["user_id"], schema="mart")
    op.create_table(
        "fact_enrollment",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("user_id", sa.Text, nullable=False),
        sa.Column("course_id", sa.Text, nullable=False),
        sa.Column("progress", sa.Numeric, nullable=False),
        sa.Column("enrolled_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("last_update_date", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )
    op.create_index("ix_fact_enrollment_user_id", "fact_enrollment", ["user_id"], schema="mart")
    op.create_table(
        "pipeline_state",
        sa.Column("collection_name", sa.Text, primary_key=True),
        sa.Column("last_extracted_at", sa.TIMESTAMP(timezone=True), nullable=False),
        schema="mart",
    )


def downgrade() -> None:
    op.drop_table("pipeline_state", schema="mart")
    op.drop_table("fact_enrollment", schema="mart")
    op.drop_table("fact_purchase", schema="mart")
    op.drop_table("raw_enrollments", schema="staging")
    op.drop_table("raw_purchases", schema="staging")
    op.execute("DROP SCHEMA IF EXISTS mart CASCADE")
    op.execute("DROP SCHEMA IF EXISTS staging CASCADE")
