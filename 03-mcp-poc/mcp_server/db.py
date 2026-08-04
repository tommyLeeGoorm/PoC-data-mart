import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

load_dotenv()

# role -> (DB 유저, 비밀번호 환경변수 키) 매핑. "poc"는 마이그레이션/시딩 전용 superuser.
_ROLE_CREDENTIALS = {
    "poc": ("poc", "poc"),
    "mart_reader_engineer": ("mart_reader_engineer", os.environ.get("MART_READER_ENGINEER_PASSWORD", "mart_reader_engineer_pw")),
    "mart_reader_viewer": ("mart_reader_viewer", os.environ.get("MART_READER_VIEWER_PASSWORD", "mart_reader_viewer_pw")),
}


def get_pg_engine(role: str = "poc") -> Engine:
    """role에 해당하는 Postgres 유저로 접속하는 Engine을 만든다."""
    if role not in _ROLE_CREDENTIALS:
        raise ValueError(f"unknown role: {role}")
    user, password = _ROLE_CREDENTIALS[role]
    base_dsn = os.environ["POSTGRES_DSN"]
    # POSTGRES_DSN은 poc:poc 유저 기준으로 작성되어 있음 — user:password 부분만 교체
    prefix, rest = base_dsn.split("://", 1)
    _, host_and_db = rest.split("@", 1)
    dsn = f"{prefix}://{user}:{password}@{host_and_db}"
    return create_engine(dsn, future=True)
