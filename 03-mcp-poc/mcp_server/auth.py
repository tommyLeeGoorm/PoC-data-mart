import os

import httpx
import jwt
from jwt import PyJWKClient

_ROLE_TO_DB_ROLE = {
    "mart-engineer": "mart_reader_engineer",
    "mart-viewer": "mart_reader_viewer",
}


class AuthError(Exception):
    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code


def _jwks_client() -> PyJWKClient:
    return PyJWKClient(os.environ["KEYCLOAK_JWKS_URL"])


def verify_token(token: str) -> dict:
    """토큰 서명을 Keycloak JWKS로 검증하고 claims를 리턴한다. 만료/서명 불일치 시 401."""
    try:
        signing_key = _jwks_client().get_signing_key_from_jwt(token)
        claims = jwt.decode(
            token,
            signing_key.key,
            algorithms=["RS256"],
            issuer=os.environ["KEYCLOAK_ISSUER"],
            options={"verify_aud": False},  # POC 범위: audience mapper 설정 생략
        )
    except jwt.PyJWTError as exc:
        raise AuthError(f"invalid token: {exc}", status_code=401) from exc
    return claims


def extract_role(claims: dict) -> str:
    """claims의 realm_access.roles 중 우리가 아는 role(mart-engineer/mart-viewer)을 하나 찾는다."""
    roles = claims.get("realm_access", {}).get("roles", [])
    for role in roles:
        if role in _ROLE_TO_DB_ROLE:
            return role
    raise AuthError("no known mart role in token", status_code=403)


def role_to_db_role(realm_role: str) -> str:
    return _ROLE_TO_DB_ROLE[realm_role]


def fetch_token(username: str, password: str) -> str:
    """Keycloak Direct Grant로 토큰을 발급받는다. 테스트/로컬 검증 전용 헬퍼."""
    response = httpx.post(
        os.environ["KEYCLOAK_TOKEN_URL"],
        data={
            "client_id": os.environ["KEYCLOAK_CLIENT_ID"],
            "grant_type": "password",
            "username": username,
            "password": password,
        },
    )
    response.raise_for_status()
    return response.json()["access_token"]
