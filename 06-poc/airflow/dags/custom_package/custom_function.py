"""Param 기반 런타임 제어를 위한 공용 유틸(스펙 3-4-2)."""

from __future__ import annotations

from datetime import date

DATE_FORMAT = "%Y-%m-%d"


def validate_backfill_date(value: str) -> None:
    """`YYYY-MM-DD` 형식이 아니거나 실존하지 않는 날짜면 ValueError."""
    try:
        date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"backfill 날짜는 YYYY-MM-DD 형식이어야 합니다: {value!r}") from exc


def parse_backfill_dates(params: dict) -> tuple[str, str | None, str | None]:
    """etl_mode 에 따라 backfill 날짜를 검증하고 (mode, start, end) 를 돌려준다.

    full_refresh/incremental 은 날짜를 쓰지 않으므로 (mode, None, None).
    backfill 은 start/end 모두 필수이며 형식을 검증한다.
    """
    etl_mode = params["etl_mode"]
    if etl_mode not in ("full_refresh", "incremental", "backfill"):
        raise ValueError(f"알 수 없는 etl_mode: {etl_mode!r}")

    if etl_mode != "backfill":
        return etl_mode, None, None

    start_date = params["backfill_start_date"]
    end_date = params["backfill_end_date"]
    validate_backfill_date(start_date)
    validate_backfill_date(end_date)
    return etl_mode, start_date, end_date
