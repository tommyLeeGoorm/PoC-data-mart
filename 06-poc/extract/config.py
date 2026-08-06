"""컬렉션별 추출 명세 — 스펙 3-1 표를 '선언'으로 코드화한다.

핵심 원칙(스펙 3-1, 1-5): projection 은 화이트리스트다.
여기 나열된 필드만 Mongo 에서 읽어오며, 토큰/비밀번호 같은 민감 필드는
원본에 있어도 애플리케이션 메모리에조차 올라오지 않는다. 원본에 새 민감
필드가 추가돼도 이 딕셔너리에 없으면 절대 유입되지 않는다.

runner.py 가 이 선언을 읽어 하나의 코드 경로로 4개 컬렉션을 모두 처리한다
(스펙 3-4-4: 팩토리가 컬렉션마다 중복 코드를 없앤다).
"""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class CollectionSpec:
    name: str                       # Mongo 컬렉션명 (= 로컬 test_data 컬렉션명)
    mongo_env_var: str              # dev URI 환경변수: MONGO_URI_GOORM_PAY | _IDE
    mongo_db: str                   # dev DB명: goorm_pay | goorm_ide
    projection: dict                # 화이트리스트 — 여기 없는 필드는 절대 안 들어옴
    target_table: str               # staging.raw_*
    id_column: str                  # Mongo _id 를 담을 staging 컬럼 (id | mongo_id)
    column_map: dict                # Mongo 필드 → staging 컬럼 (정규화 훅이 있으면 비어도 됨)
    incremental_field: str | None   # createdAt 등 watermark 기준 필드. None 이면 항상 full.
    normalize: str | None = None    # 특수 정규화 훅 이름 ('products')


# 사용자: 민감 필드(google_token/githubAccessToken/pw/image)를 의도적으로 제외 (스펙 1-5).
USERS_PROJECTION = {
    "id": 1, "name": 1, "email": 1,
    "signup_date": 1, "last_login_date": 1, "state": 1, "level": 1,
}

COLLECTIONS: dict[str, CollectionSpec] = {
    "pay_logs": CollectionSpec(
        name="pay_logs",
        mongo_env_var="MONGO_URI_GOORM_PAY",
        mongo_db="goorm_pay",
        projection={
            "userId": 1, "productId": 1, "productOwner": 1, "status": 1, "statusCode": 1,
            "totalPayAmount": 1, "unit": 1, "serviceType": 1, "createdAt": 1, "updatedAt": 1,
        },
        target_table="staging.raw_pay_logs",
        id_column="id",
        column_map={
            "userId": "user_id", "productId": "product_id", "productOwner": "product_owner",
            "status": "status", "statusCode": "status_code", "totalPayAmount": "total_pay_amount",
            "unit": "unit", "serviceType": "service_type",
            "createdAt": "created_at", "updatedAt": "updated_at",
        },
        incremental_field="createdAt",
    ),
    "products": CollectionSpec(
        name="products",
        mongo_env_var="MONGO_URI_GOORM_PAY",
        mongo_db="goorm_pay",
        projection={
            "id": 1, "product_id": 1, "name": 1, "product_name": 1,
            "price": 1, "product_price": 1, "serviceType": 1, "service_type": 1,
            "pricingType": 1, "pricing_type": 1,
        },
        target_table="staging.raw_products",
        id_column="id",
        column_map={},              # normalize 훅이 행을 직접 만든다(v2/레거시 혼재)
        incremental_field=None,     # products 는 항상 full_refresh (스펙 3-4)
        normalize="products",
    ),
    "users": CollectionSpec(
        name="users",
        mongo_env_var="MONGO_URI_GOORM_IDE",
        mongo_db="goorm_ide",
        projection=USERS_PROJECTION,
        target_table="staging.raw_users",
        id_column="mongo_id",
        column_map={
            "id": "user_id", "name": "name", "email": "email",
            "signup_date": "signup_date", "last_login_date": "last_login_date",
            "state": "state", "level": "level",
        },
        incremental_field="last_login_date",
    ),
    "lectures": CollectionSpec(
        name="lectures",
        mongo_env_var="MONGO_URI_GOORM_IDE",
        mongo_db="goorm_ide",
        projection={
            "index": 1, "id": 1, "subject": 1, "type": 1, "contentsType": 1,
            "origin_channel_index": 1, "is_started": 1, "create_time": 1,
        },
        target_table="staging.raw_lectures",
        id_column="mongo_id",
        column_map={
            "index": "index", "id": "id", "subject": "subject", "type": "type",
            "contentsType": "contents_type", "origin_channel_index": "origin_channel_index",
            "is_started": "is_started", "create_time": "create_time",
        },
        incremental_field="create_time",
    ),
}
