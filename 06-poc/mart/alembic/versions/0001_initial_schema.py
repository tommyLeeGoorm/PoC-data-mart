"""0001 초기 스키마 — 6차 POC.

Alembic이 소유하는 범위(인프라·계약):
  - 스키마 6개: staging / intermediate / marts_core / marts_finance / marts_education / mart
  - staging 테이블 4개: raw_pay_logs / raw_products / raw_users / raw_lectures
    (Mongo 문서 1:1 미러. 각 테이블에 source_env 로 'dev' | 'local_test' 를 구분)
  - mart.pipeline_state: extract watermark + skipped_count
  - role 3개: mart_reader_engineer / mart_reader_viewer / mart_writer

dbt가 소유하는 것(여기서 만들지 않음):
  intermediate / marts_* 의 실제 테이블(fact/dim). dbt가 CREATE 하므로 스키마 껍데기만 만든다.

권한 설계 데모(스펙 3-3-3): viewer 는 marts_finance 만, engineer 는 3개 도메인 전체.
"""

import os

import sqlalchemy as sa
from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

ENGINEER_PASSWORD = os.environ.get("MART_READER_ENGINEER_PASSWORD", "engineer_pw")
VIEWER_PASSWORD = os.environ.get("MART_READER_VIEWER_PASSWORD", "viewer_pw")
WRITER_PASSWORD = os.environ.get("MART_WRITER_PASSWORD", "writer_pw")

SCHEMAS = ["staging", "intermediate", "marts_core", "marts_finance", "marts_education", "mart"]
MARTS_SCHEMAS = ["marts_core", "marts_finance", "marts_education"]


def upgrade() -> None:
    for schema in SCHEMAS:
        op.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

    # ── staging 테이블: Mongo 문서를 원본 이름 그대로 미러링한다.
    #    개명(정직한 이름)은 dbt intermediate 계층에서 한다(스펙 3-3-2).
    #    모든 테이블에 source_env: 'dev'(읽기전용 실데이터) | 'local_test'(클러스터 내 테스트).

    # pay_logs: _id 가 고유하므로 id 를 PK 로.
    op.create_table(
        "raw_pay_logs",
        sa.Column("id", sa.Text, primary_key=True),          # Mongo _id
        sa.Column("user_id", sa.Text, nullable=False),        # userId (구매자)
        sa.Column("product_id", sa.Text, nullable=False),     # productId (= lectures.index)
        sa.Column("product_owner", sa.Text, nullable=True),   # productOwner (판매자, null 가능)
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("status_code", sa.Integer, nullable=True),
        sa.Column("total_pay_amount", sa.Numeric, nullable=False),
        sa.Column("unit", sa.Text, nullable=True),
        sa.Column("service_type", sa.Text, nullable=True),
        sa.Column("created_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("updated_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("source_env", sa.Text, nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )

    # products: v2/레거시를 정규화한 형태(스펙 3-1).
    op.create_table(
        "raw_products",
        sa.Column("id", sa.Text, primary_key=True),           # Mongo _id
        sa.Column("product_code", sa.Text, nullable=False),   # id / product_id 정규화
        sa.Column("name", sa.Text, nullable=True),
        sa.Column("service_type", sa.Text, nullable=True),
        sa.Column("price", sa.Numeric, nullable=True),
        sa.Column("pricing_type", sa.Text, nullable=True),
        sa.Column("source_env", sa.Text, nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )

    # users: 업무 키(user_id)가 중복될 수 있으므로(스펙 1-4 실측 버그) Mongo _id 를 PK 로 둔다.
    #        중복 제거(dedup)는 dbt intermediate 에서 last_login_date 기준으로 한다.
    op.create_table(
        "raw_users",
        sa.Column("mongo_id", sa.Text, primary_key=True),     # Mongo _id (고유)
        sa.Column("user_id", sa.Text, nullable=False),        # id (중복 가능!)
        sa.Column("name", sa.Text, nullable=True),
        sa.Column("email", sa.Text, nullable=True),
        sa.Column("signup_date", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("last_login_date", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("state", sa.Text, nullable=True),
        sa.Column("level", sa.Integer, nullable=True),
        sa.Column("source_env", sa.Text, nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )

    # lectures: 원본 이름 유지(index=진짜 강의ID, id=강사 userId). 개명은 dbt에서.
    op.create_table(
        "raw_lectures",
        sa.Column("mongo_id", sa.Text, primary_key=True),     # Mongo _id
        sa.Column("index", sa.Text, nullable=False),          # 진짜 강의 식별자(= pay_logs.product_id)
        sa.Column("id", sa.Text, nullable=True),              # 실제로는 강사(owner) userId
        sa.Column("subject", sa.Text, nullable=True),
        sa.Column("type", sa.Text, nullable=True),
        sa.Column("contents_type", sa.Text, nullable=True),
        sa.Column("origin_channel_index", sa.Integer, nullable=True),
        sa.Column("is_started", sa.Boolean, nullable=True),
        sa.Column("create_time", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("source_env", sa.Text, nullable=False),
        sa.Column("extracted_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()")),
        schema="staging",
    )

    # extract 진행 상태(watermark) + 정당하게 스킵한 문서 수.
    op.create_table(
        "pipeline_state",
        sa.Column("collection_name", sa.Text, primary_key=True),
        sa.Column("last_extracted_at", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("skipped_count", sa.Integer, nullable=False, server_default="0"),
        schema="mart",
    )

    # ── role 3개. 비밀번호는 env override 가능(기본값은 로컬 전용).
    op.execute(f"CREATE ROLE mart_reader_engineer LOGIN PASSWORD '{ENGINEER_PASSWORD}'")
    op.execute(f"CREATE ROLE mart_reader_viewer LOGIN PASSWORD '{VIEWER_PASSWORD}'")
    op.execute(f"CREATE ROLE mart_writer LOGIN PASSWORD '{WRITER_PASSWORD}'")

    # engineer: 3개 도메인 마트 전체 SELECT (현재 테이블 + 앞으로 dbt가 만들 테이블).
    for schema in MARTS_SCHEMAS:
        op.execute(f"GRANT USAGE ON SCHEMA {schema} TO mart_reader_engineer")
        op.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO mart_reader_engineer")
        op.execute(
            f"ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} "
            f"GRANT SELECT ON TABLES TO mart_reader_engineer"
        )

    # viewer: marts_finance 만 SELECT (스키마 단위 최소권한 시연).
    op.execute("GRANT USAGE ON SCHEMA marts_finance TO mart_reader_viewer")
    op.execute("GRANT SELECT ON ALL TABLES IN SCHEMA marts_finance TO mart_reader_viewer")
    op.execute(
        "ALTER DEFAULT PRIVILEGES IN SCHEMA marts_finance "
        "GRANT SELECT ON TABLES TO mart_reader_viewer"
    )

    # writer(dbt/extract 용): staging INSERT/UPDATE + 모든 계층 스키마 CREATE.
    for schema in ["staging", "intermediate", *MARTS_SCHEMAS]:
        op.execute(f"GRANT USAGE ON SCHEMA {schema} TO mart_writer")
    op.execute("GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA staging TO mart_writer")
    op.execute(
        "ALTER DEFAULT PRIVILEGES IN SCHEMA staging "
        "GRANT SELECT, INSERT, UPDATE ON TABLES TO mart_writer"
    )
    # staging 도 CREATE 필요: dbt stg_* 모델이 staging 스키마에 뷰를 생성한다
    # (raw_* 원본 테이블과 stg_* 뷰가 같은 staging 스키마에 공존). extract 만
    # INSERT 한다는 초기 가정으로 staging CREATE 를 뺐다가 Task 11 통합 실행에서
    # "permission denied for schema staging" 으로 드러났다.
    for schema in ["staging", "intermediate", *MARTS_SCHEMAS]:
        op.execute(f"GRANT CREATE ON SCHEMA {schema} TO mart_writer")


def downgrade() -> None:
    # role 이 소유/부여받은 것부터 정리해야 DROP ROLE 이 가능하다.
    for role in ("mart_reader_engineer", "mart_reader_viewer", "mart_writer"):
        op.execute(f"DROP OWNED BY {role}")
        op.execute(f"DROP ROLE IF EXISTS {role}")

    op.drop_table("pipeline_state", schema="mart")
    op.drop_table("raw_lectures", schema="staging")
    op.drop_table("raw_users", schema="staging")
    op.drop_table("raw_products", schema="staging")
    op.drop_table("raw_pay_logs", schema="staging")

    for schema in reversed(SCHEMAS):
        op.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
