"""하나의 코드 경로로 4개 컬렉션을 모두 추출한다(설정 주도 팩토리, 스펙 3-4-4).

흐름:
  1. etl_mode 에 따라 Mongo 쿼리 필터 구성 (incremental/full_refresh/backfill)
  2. dev + 로컬 test Mongo 를 각각 읽어 source_env 태깅 후 합침
  3. projection 은 항상 spec.projection 강제 (화이트리스트가 유일한 필드 통제 지점)
  4. products 는 v2/레거시 필드를 정규화
  5. staging 테이블에 upsert. incremental 이면 watermark 갱신.
"""

import logging
from dataclasses import dataclass
from datetime import datetime

from pymongo.database import Database
from sqlalchemy import text
from sqlalchemy.engine import Engine

from extract.config import CollectionSpec
from extract.db import get_dev_db, get_local_db, get_pg_engine, get_watermark, set_watermark

logger = logging.getLogger(__name__)


@dataclass
class ExtractResult:
    extracted: int
    from_dev: int
    from_local: int
    max_watermark: datetime | None = None


def _build_query(
    spec: CollectionSpec,
    etl_mode: str,
    start_date: datetime | None,
    end_date: datetime | None,
    watermark: datetime | None,
) -> dict:
    """etl_mode 에 따른 Mongo 필터. incremental_field 가 없으면 항상 전체."""
    if etl_mode == "full_refresh" or spec.incremental_field is None:
        return {}
    if etl_mode == "incremental":
        return {spec.incremental_field: {"$gt": watermark}} if watermark else {}
    if etl_mode == "backfill":
        if start_date is None or end_date is None:
            raise ValueError("backfill 은 --start-date 와 --end-date 가 필요합니다")
        return {spec.incremental_field: {"$gte": start_date, "$lte": end_date}}
    raise ValueError(f"알 수 없는 etl_mode: {etl_mode}")


def _normalize_product(doc: dict) -> dict:
    """v2(camelCase)/레거시(snake_case) 상품을 하나의 형태로 통일 (스펙 1-4)."""
    return {
        "product_code": doc.get("id") or doc.get("product_id"),
        "name": doc.get("name") or doc.get("product_name"),
        "service_type": doc.get("serviceType") or doc.get("service_type"),
        "price": doc.get("price") or doc.get("product_price"),
        "pricing_type": doc.get("pricingType") or doc.get("pricing_type"),
    }


def _doc_to_row(spec: CollectionSpec, doc: dict, source_env: str) -> dict:
    """Mongo 문서 → staging 행 dict. _id, source_env 를 항상 채운다."""
    if spec.normalize == "products":
        row = _normalize_product(doc)
    else:
        row = {sql_col: doc.get(mongo_field) for mongo_field, sql_col in spec.column_map.items()}
    row[spec.id_column] = str(doc["_id"])
    row["source_env"] = source_env
    return row


def _read_source(db: Database, spec: CollectionSpec, query: dict, source_env: str) -> list[dict]:
    """한 소스에서 projection 을 강제해 읽어 행 리스트로 변환한다."""
    cursor = db[spec.name].find(query, projection=spec.projection)
    return [(_doc_to_row(spec, doc, source_env), doc) for doc in cursor]


def _upsert(conn, spec: CollectionSpec, rows: list[dict]) -> None:
    """제네릭 upsert. 컬럼은 첫 행의 키에서 도출. PK 충돌 시 나머지 컬럼 갱신."""
    if not rows:
        return
    cols = list(rows[0].keys())
    col_list = ", ".join(f'"{c}"' for c in cols)
    placeholders = ", ".join(f":{c}" for c in cols)
    updates = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in cols if c != spec.id_column)
    sql = text(
        f"INSERT INTO {spec.target_table} ({col_list}) VALUES ({placeholders}) "
        f'ON CONFLICT ("{spec.id_column}") DO UPDATE SET {updates}'
    )
    conn.execute(sql, rows)


def run_extract(
    spec: CollectionSpec,
    etl_mode: str,
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> ExtractResult:
    pg: Engine = get_pg_engine()
    watermark = get_watermark(pg, spec.name) if etl_mode == "incremental" else None
    query = _build_query(spec, etl_mode, start_date, end_date, watermark)

    # dev(graceful) + 로컬 을 각각 태깅해 읽는다.
    paired: list[tuple[dict, dict]] = []
    dev_db = get_dev_db(spec.mongo_env_var, spec.mongo_db)
    from_dev = 0
    if dev_db is not None:
        dev_pairs = _read_source(dev_db, spec, query, "dev")
        paired.extend(dev_pairs)
        from_dev = len(dev_pairs)

    local_pairs = _read_source(get_local_db(), spec, query, "local_test")
    paired.extend(local_pairs)
    from_local = len(local_pairs)

    rows = [row for row, _doc in paired]

    with pg.begin() as conn:
        _upsert(conn, spec, rows)

    # watermark: 이번에 읽은 문서들의 incremental_field 최댓값.
    max_wm: datetime | None = None
    if spec.incremental_field is not None:
        for _row, doc in paired:
            val = doc.get(spec.incremental_field)
            if isinstance(val, datetime) and (max_wm is None or val > max_wm):
                max_wm = val
        if etl_mode == "incremental" and max_wm is not None:
            set_watermark(pg, spec.name, max_wm)

    result = ExtractResult(
        extracted=len(rows), from_dev=from_dev, from_local=from_local, max_watermark=max_wm
    )
    logger.info(
        "%s: extracted=%d (dev=%d, local=%d) mode=%s",
        spec.name, result.extracted, from_dev, from_local, etl_mode,
    )
    return result
