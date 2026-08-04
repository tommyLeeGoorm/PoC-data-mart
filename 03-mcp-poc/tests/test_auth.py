import pytest

from mcp_server.auth import AuthError, extract_role, fetch_token, role_to_db_role, verify_token


def test_fetch_token_and_verify_engineer():
    token = fetch_token("engineer1", "engineer1pw")

    claims = verify_token(token)

    assert claims["email"] == "engineer1@example.com"


def test_verify_token_rejects_garbage_token():
    with pytest.raises(AuthError) as exc_info:
        verify_token("not-a-real-jwt")
    assert exc_info.value.status_code == 401


def test_extract_role_returns_mart_engineer():
    token = fetch_token("engineer1", "engineer1pw")
    claims = verify_token(token)

    role = extract_role(claims)

    assert role == "mart-engineer"


def test_extract_role_returns_mart_viewer():
    token = fetch_token("viewer1", "viewer1pw")
    claims = verify_token(token)

    role = extract_role(claims)

    assert role == "mart-viewer"


def test_extract_role_rejects_claims_without_known_role():
    with pytest.raises(AuthError) as exc_info:
        extract_role({"realm_access": {"roles": ["offline_access", "default-roles-mart-poc"]}})
    assert exc_info.value.status_code == 403


def test_role_to_db_role_mapping():
    assert role_to_db_role("mart-engineer") == "mart_reader_engineer"
    assert role_to_db_role("mart-viewer") == "mart_reader_viewer"
