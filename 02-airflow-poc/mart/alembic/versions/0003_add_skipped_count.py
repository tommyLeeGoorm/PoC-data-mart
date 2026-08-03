from alembic import op
import sqlalchemy as sa

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


# reconcile.py는 mongo_count == staging_count 완전 일치를 요구했는데, extract가
# 최대 5%까지 malformed 문서를 정상적으로 skip하는 것과 모순됐다 (skip된 문서가 하나라도
# 있으면 이후 매 reconcile이 영구히 실패). skipped_count를 pipeline_state에 함께 기록해
# reconcile이 "mongo_count == staging_count + skipped_count"로 비교할 수 있게 한다.
#
# products는 watermark 개념이 없어 last_extracted_at을 쓴 적이 없었다 (row 자체가 없었음).
# 이제 skipped_count만 기록하는 row도 생길 수 있으므로 last_extracted_at을 nullable로 바꾼다.
def upgrade() -> None:
    op.add_column(
        "pipeline_state",
        sa.Column("skipped_count", sa.Integer, nullable=False, server_default="0"),
        schema="mart",
    )
    op.alter_column(
        "pipeline_state",
        "last_extracted_at",
        nullable=True,
        schema="mart",
    )


def downgrade() -> None:
    op.alter_column(
        "pipeline_state",
        "last_extracted_at",
        nullable=False,
        schema="mart",
    )
    op.drop_column("pipeline_state", "skipped_count", schema="mart")
