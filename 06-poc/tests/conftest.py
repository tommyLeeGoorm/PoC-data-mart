"""extract 단위 테스트 공용 픽스처.

여기 테스트는 DB 없이 순수 함수(config 선언, 정규화, 쿼리 필터)만 검증하는
smoke-level 이다. 통합(실제 seed 대상)은 Task 6 검증에서 실 명령으로 수행했다.
"""

from datetime import datetime, timezone

import pytest


@pytest.fixture
def v2_product() -> dict:
    """신형(v2, camelCase) 상품 문서."""
    return {
        "_id": "p_v2",
        "id": "lec_1",
        "name": "Pro 강의",
        "serviceType": "edu",
        "price": 19950,
        "pricingType": "one_time",
    }


@pytest.fixture
def legacy_product() -> dict:
    """구형(레거시, snake_case) 상품 문서."""
    return {
        "_id": "p_legacy",
        "product_id": "lec_2",
        "product_name": "Basic 강의",
        "service_type": "edu",
        "product_price": 30000,
        "pricing_type": "basic",
    }


@pytest.fixture
def watermark() -> datetime:
    return datetime(2026, 6, 1, tzinfo=timezone.utc)
