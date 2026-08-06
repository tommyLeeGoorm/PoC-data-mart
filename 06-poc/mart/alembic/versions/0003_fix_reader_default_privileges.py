"""0003 fix reader default privileges — ALTER DEFAULT PRIVILEGES scope bug.

0001의 `ALTER DEFAULT PRIVILEGES IN SCHEMA ...`는 `FOR ROLE`을 지정하지 않아
실행 role(poc, 마이그레이션 슈퍼유저)의 미래 객체에만 적용됐다. 정작 marts_*
테이블은 dbt가 mart_writer로 만드므로, mart_reader_engineer/viewer는 dbt가 만든
테이블을 하나도 못 읽었다(Task 16 MCP 테스트에서 "permission denied" 로 실측).

FOR ROLE mart_writer로 다시 걸고, 이미 dbt가 만들어놓은 기존 테이블에는
default privilege가 소급 적용되지 않으므로 직접 GRANT도 함께 실행한다.
"""

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

MARTS_SCHEMAS = ["marts_core", "marts_finance", "marts_education"]


def upgrade() -> None:
    for schema in MARTS_SCHEMAS:
        op.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO mart_reader_engineer")
        op.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE mart_writer IN SCHEMA {schema} "
            f"GRANT SELECT ON TABLES TO mart_reader_engineer"
        )

    op.execute("GRANT SELECT ON ALL TABLES IN SCHEMA marts_finance TO mart_reader_viewer")
    op.execute(
        "ALTER DEFAULT PRIVILEGES FOR ROLE mart_writer IN SCHEMA marts_finance "
        "GRANT SELECT ON TABLES TO mart_reader_viewer"
    )


def downgrade() -> None:
    op.execute(
        "ALTER DEFAULT PRIVILEGES FOR ROLE mart_writer IN SCHEMA marts_finance "
        "REVOKE SELECT ON TABLES FROM mart_reader_viewer"
    )
    op.execute("REVOKE SELECT ON ALL TABLES IN SCHEMA marts_finance FROM mart_reader_viewer")
    for schema in MARTS_SCHEMAS:
        op.execute(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE mart_writer IN SCHEMA {schema} "
            f"REVOKE SELECT ON TABLES FROM mart_reader_engineer"
        )
        op.execute(f"REVOKE SELECT ON ALL TABLES IN SCHEMA {schema} FROM mart_reader_engineer")
