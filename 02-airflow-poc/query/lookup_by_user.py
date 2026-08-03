from sqlalchemy import text
from sqlalchemy.engine import Engine

PURCHASE_SQL = text(
    "SELECT id, product_id, status, amount, currency, purchased_at FROM mart.fact_purchase "
    "WHERE user_id = :user_id ORDER BY purchased_at"
)


def lookup_by_user(pg_engine: Engine, user_id: str) -> dict:
    with pg_engine.begin() as conn:
        purchases = conn.execute(PURCHASE_SQL, {"user_id": user_id}).mappings().all()

    return {"purchases": [dict(row) for row in purchases]}


def main() -> None:
    import json
    import sys

    from extract.db import get_pg_engine

    if len(sys.argv) != 2:
        print("usage: python -m query.lookup_by_user <user_id>", file=sys.stderr)
        raise SystemExit(1)

    result = lookup_by_user(get_pg_engine(), sys.argv[1])
    print(json.dumps(result, default=str, indent=2))


if __name__ == "__main__":
    main()
