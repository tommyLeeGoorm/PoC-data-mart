import os

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

# POC-local Docker only, not production secrets. Overridable via env vars.
MART_READER_ENGINEER_PASSWORD = os.environ.get("MART_READER_ENGINEER_PASSWORD", "mart_reader_engineer_pw")
MART_READER_VIEWER_PASSWORD = os.environ.get("MART_READER_VIEWER_PASSWORD", "mart_reader_viewer_pw")


def upgrade() -> None:
    op.execute(f"CREATE ROLE mart_reader_engineer LOGIN PASSWORD '{MART_READER_ENGINEER_PASSWORD}'")
    op.execute(f"CREATE ROLE mart_reader_viewer LOGIN PASSWORD '{MART_READER_VIEWER_PASSWORD}'")

    # engineer: mart 스키마 전체 SELECT (fact_purchase + dim_product)
    op.execute("GRANT USAGE ON SCHEMA mart TO mart_reader_engineer")
    op.execute("GRANT SELECT ON mart.fact_purchase, mart.dim_product TO mart_reader_engineer")

    # viewer: dim_product만 SELECT (fact_purchase는 접근 불가 — 더 민감한 구매 데이터)
    op.execute("GRANT USAGE ON SCHEMA mart TO mart_reader_viewer")
    op.execute("GRANT SELECT ON mart.dim_product TO mart_reader_viewer")


def downgrade() -> None:
    op.execute("DROP OWNED BY mart_reader_engineer")
    op.execute("DROP OWNED BY mart_reader_viewer")
    op.execute("DROP ROLE IF EXISTS mart_reader_engineer")
    op.execute("DROP ROLE IF EXISTS mart_reader_viewer")
