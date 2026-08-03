import os
from logging.config import fileConfig

from alembic import context
from dotenv import load_dotenv
from sqlalchemy import engine_from_config, pool

load_dotenv()

config = context.config
fileConfig(config.config_file_name)

config.set_main_option("sqlalchemy.url", os.environ["POSTGRES_DSN"])

target_metadata = None


# DB에 연결하지 않고, 어떤 SQL이 수행될지 출력만 한다. (offline mode)
# DBA에게 SQL을 전달하여 직접 수행하도록 할 때 유용하다.
def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url")
    context.configure(url=url, target_metadata=target_metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()

# DB에 실제로 커넥션을 연결해서 SQL을 수행한다.
def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool, # 커넥션 풀을 사용하지 않고, 매번 새 커넥션을 생성한다. (테스트 환경에서는 커넥션 풀링이 필요없음)
    )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()


# alembic upgrade head --sql
if context.is_offline_mode():
    run_migrations_offline()
# alembic upgrade head
else:
    run_migrations_online()
