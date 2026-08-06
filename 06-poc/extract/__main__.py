"""CLI 진입점 — Airflow KubernetesPodOperator 가 이 인터페이스로 호출한다(스펙 3-4-2).

    python -m extract --collection pay_logs --etl-mode incremental
    python -m extract --collection users --etl-mode full_refresh
    python -m extract --collection pay_logs --etl-mode backfill \
        --start-date 2026-07-01 --end-date 2026-07-31
"""

import argparse
import logging
from datetime import datetime, timezone

from extract.config import COLLECTIONS
from extract.runner import run_extract


def _parse_date(value: str) -> datetime | None:
    # KubernetesPodOperator는 backfill이 아닐 때도 --start-date/--end-date를 항상 넘긴다
    # (Jinja로 조건부 인자 리스트를 만들려면 render_template_as_native_obj가 필요해 배보다
    # 배꼽이 커진다). 빈 문자열이면 미제공으로 취급 — backfill 모드 필수 검증은 runner가 한다.
    if not value:
        return None
    return datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=timezone.utc)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    parser = argparse.ArgumentParser(prog="extract")
    parser.add_argument("--collection", required=True, choices=sorted(COLLECTIONS))
    parser.add_argument(
        "--etl-mode", required=True, choices=("incremental", "full_refresh", "backfill")
    )
    parser.add_argument("--start-date", type=_parse_date, default=None)
    parser.add_argument("--end-date", type=_parse_date, default=None)
    args = parser.parse_args()

    spec = COLLECTIONS[args.collection]
    result = run_extract(spec, args.etl_mode, args.start_date, args.end_date)
    print(
        f"✓ {spec.name}: {result.extracted}건 적재 "
        f"(dev={result.from_dev}, local_test={result.from_local})"
    )


if __name__ == "__main__":
    main()
