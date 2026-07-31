import logging
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).parent


def run_transform(pg_engine: Engine, sql_dir: Path = SQL_DIR) -> None:
    sql_files = sorted(sql_dir.glob("*.sql"))
    for sql_file in sql_files:
        sql = sql_file.read_text()
        with pg_engine.begin() as conn:
            conn.execute(text(sql))
        logger.info("applied transform: %s", sql_file.name)


def main() -> None:
    import os

    from extract.db import get_pg_engine

    logging.basicConfig(level=logging.INFO)
    run_transform(get_pg_engine())


if __name__ == "__main__":
    main()
