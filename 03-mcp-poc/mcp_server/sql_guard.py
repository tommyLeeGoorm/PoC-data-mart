class SqlGuardError(Exception):
    pass


def ensure_select_only(sql: str) -> None:
    """SELECT 단일 문만 허용한다. 세미콜론으로 이어붙인 stacked query, 쓰기 SQL을 모두 거부한다."""
    stripped = sql.strip()
    if not stripped.lower().startswith("select"):
        raise SqlGuardError("only SELECT statements are allowed")

    # 세미콜론으로 여러 문을 이어붙이는 걸 막는다 (마지막에 세미콜론 하나만 있는 건 허용).
    body = stripped[:-1] if stripped.endswith(";") else stripped
    if ";" in body:
        raise SqlGuardError("multiple statements are not allowed")
