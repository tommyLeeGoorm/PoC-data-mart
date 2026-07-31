import os

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

# POC-local Docker only, not production secrets. Overridable via env vars
# so a local operator can rotate them without editing the migration.
MART_READER_PASSWORD = os.environ.get("MART_READER_PASSWORD", "mart_reader_pw")
MART_WRITER_PASSWORD = os.environ.get("MART_WRITER_PASSWORD", "mart_writer_pw")


def upgrade() -> None:
    op.execute(f"CREATE ROLE mart_reader LOGIN PASSWORD '{MART_READER_PASSWORD}'")
    op.execute(f"CREATE ROLE mart_writer LOGIN PASSWORD '{MART_WRITER_PASSWORD}'")

    op.execute("GRANT USAGE ON SCHEMA mart TO mart_reader")
    op.execute("GRANT SELECT ON ALL TABLES IN SCHEMA mart TO mart_reader")
    op.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA mart GRANT SELECT ON TABLES TO mart_reader")

    op.execute("GRANT USAGE ON SCHEMA staging, mart TO mart_writer")
    op.execute("GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA staging TO mart_writer")
    op.execute("GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA mart TO mart_writer")
    op.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA staging GRANT SELECT, INSERT, UPDATE ON TABLES TO mart_writer")
    op.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA mart GRANT SELECT, INSERT, UPDATE ON TABLES TO mart_writer")


def downgrade() -> None:
    op.execute("DROP OWNED BY mart_reader")
    op.execute("DROP OWNED BY mart_writer")
    op.execute("DROP ROLE IF EXISTS mart_reader")
    op.execute("DROP ROLE IF EXISTS mart_writer")
