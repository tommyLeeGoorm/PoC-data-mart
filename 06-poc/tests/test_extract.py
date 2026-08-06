"""extract smoke 테스트 (스펙 8): 화이트리스트 준수, 정규화, etl_mode 필터.

DB 없이 순수 함수만 검증한다. 실제 dev+local 병합/적재 검증은 Task 6 에서
port-forward + 실 seed 로 이미 수행했다.
"""

from datetime import datetime, timezone

import pytest

from extract.config import COLLECTIONS, USERS_PROJECTION
from extract.runner import _build_query, _doc_to_row, _normalize_product

SENSITIVE_KEYS = ("google_token", "githubAccessToken", "pw", "image")


# --- 1) 화이트리스트: 민감 필드가 projection 에 구조적으로 없음 ---

def test_projection_excludes_secrets() -> None:
    """users projection 에 민감 키가 하나도 없어야 한다(스펙 1-5)."""
    for key in SENSITIVE_KEYS:
        assert key not in USERS_PROJECTION


def test_all_projections_exclude_secrets() -> None:
    """어떤 컬렉션도 projection 에 민감 필드를 포함하지 않는다."""
    for name, spec in COLLECTIONS.items():
        leaked = [k for k in SENSITIVE_KEYS if k in spec.projection]
        assert leaked == [], f"{name} projection 에 민감 필드 유출: {leaked}"


# --- 2) 정규화: v2/레거시 모두 단일 컬럼으로 통일 ---

def test_products_normalize_v2(v2_product: dict) -> None:
    row = _normalize_product(v2_product)
    assert row["service_type"] == "edu"
    assert row["product_code"] == "lec_1"
    assert row["price"] == 19950
    assert row["pricing_type"] == "one_time"


def test_products_normalize_legacy(legacy_product: dict) -> None:
    row = _normalize_product(legacy_product)
    assert row["service_type"] == "edu"
    assert row["product_code"] == "lec_2"
    assert row["price"] == 30000
    assert row["pricing_type"] == "basic"


def test_products_normalize_same_shape(v2_product: dict, legacy_product: dict) -> None:
    """두 형태가 완전히 동일한 컬럼 집합을 만든다(합쳐도 스키마 일치)."""
    assert set(_normalize_product(v2_product)) == set(_normalize_product(legacy_product))


# --- 3) etl_mode → Mongo 필터 ---

def test_backfill_filter() -> None:
    """backfill 은 start<=field<=end 범위 필터를 만든다(스펙 3-4-2)."""
    spec = COLLECTIONS["pay_logs"]
    start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    end = datetime(2026, 6, 30, tzinfo=timezone.utc)
    q = _build_query(spec, "backfill", start, end, None)
    assert q == {"createdAt": {"$gte": start, "$lte": end}}


def test_backfill_requires_dates() -> None:
    spec = COLLECTIONS["pay_logs"]
    with pytest.raises(ValueError):
        _build_query(spec, "backfill", None, None, None)


def test_incremental_filter(watermark: datetime) -> None:
    spec = COLLECTIONS["pay_logs"]
    q = _build_query(spec, "incremental", None, None, watermark)
    assert q == {"createdAt": {"$gt": watermark}}


def test_full_refresh_empty_filter(watermark: datetime) -> None:
    spec = COLLECTIONS["pay_logs"]
    assert _build_query(spec, "full_refresh", None, None, watermark) == {}


def test_incremental_without_watermark_is_full() -> None:
    """watermark 없는 첫 incremental 은 전체를 읽는다(빈 필터)."""
    spec = COLLECTIONS["pay_logs"]
    assert _build_query(spec, "incremental", None, None, None) == {}


def test_products_always_full() -> None:
    """products 는 incremental_field 가 None → 어떤 mode 든 전체."""
    spec = COLLECTIONS["products"]
    wm = datetime(2026, 6, 1, tzinfo=timezone.utc)
    assert _build_query(spec, "incremental", None, None, wm) == {}


# --- 4) 행 변환: source_env / id_column 이 항상 채워짐 ---

def test_doc_to_row_tags_source_and_id() -> None:
    spec = COLLECTIONS["users"]
    doc = {"_id": "u1", "id": "user_a", "name": "홍길동", "email": "a@x.io",
           "google_token": "leak", "pw": "leak"}
    row = _doc_to_row(spec, doc, "dev")
    assert row["mongo_id"] == "u1"
    assert row["source_env"] == "dev"
    assert row["user_id"] == "user_a"
    # projection 을 거치지 않은 raw doc 이라도 column_map 에 없는 민감필드는 행에 안 담긴다.
    assert "google_token" not in row
    assert "pw" not in row
