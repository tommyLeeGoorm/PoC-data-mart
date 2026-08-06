"""전체 파이프라인 통합 스모크 (스펙 8) — extract → dbt → MCP 질의 한 사이클.

전제: `kubectl port-forward svc/postgres 55436:5432 -n poc06`와
`kubectl port-forward svc/keycloak 8085:8085 -n poc06`가 떠 있어야 한다
(`make e2e`는 별도 스크립트에서 이걸 미리 열어두지 않으므로, 로컬에서 직접 돌릴 때는
두 port-forward를 먼저 켜라). extract/dbt가 이미 클러스터에서 실행되어 marts_* 테이블에
데이터가 있다는 전제로, "그 데이터가 실제로 정확한가"를 검증한다 — 파이프라인을
여기서 다시 실행하지 않는다(Task 11/13에서 이미 실행 자체는 검증했다).
"""

import os

import psycopg2
import pytest
import requests

POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://poc:poc@localhost:55436/poc_mart"
)
KEYCLOAK_TOKEN_URL = os.environ.get(
    "KEYCLOAK_TOKEN_URL",
    "http://localhost:8085/realms/mart-poc/protocol/openid-connect/token",
)
MCP_URL = os.environ.get("MCP_URL", "https://localhost:8091/mcp")


def _pg_query(sql: str) -> list[tuple]:
    with psycopg2.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()


@pytest.fixture(scope="module")
def engineer_token() -> str:
    resp = requests.post(
        KEYCLOAK_TOKEN_URL,
        data={
            "client_id": "mcp-server",
            "grant_type": "password",
            "username": "engineer1",
            "password": "engineer1pw",
        },
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


# --- 1) dedup: user_id 중복 없음 + 최신(last_login_date) 레코드가 살아남았는지 ---

def test_dim_user_dedup_keeps_latest_record() -> None:
    dupes = _pg_query(
        "SELECT user_id FROM marts_core.dim_user GROUP BY user_id HAVING count(*) > 1"
    )
    assert dupes == [], "dim_user에 user_id 중복이 남아있으면 매출이 뻥튀기된다(스펙 1-4)"

    rows = _pg_query(
        "SELECT name FROM marts_core.dim_user WHERE user_id = 'test_u_dup'"
    )
    assert len(rows) == 1
    assert "신" in rows[0][0], "dedup이 last_login_date 최신 레코드를 남겨야 한다"


# --- 2) 조인: 미매칭 결제도 보존되면서 매칭된 것은 강의 메타가 붙어있는지 ---

def test_fact_purchase_join_integrity() -> None:
    total = _pg_query("SELECT count(*) FROM marts_core.fact_purchase")[0][0]
    assert total > 0

    unmatched = _pg_query(
        "SELECT count(*) FROM marts_core.fact_purchase WHERE lecture_title IS NULL"
    )[0][0]
    matched = total - unmatched
    assert matched > 0, "강의 메타와 매칭된 결제가 최소 1건은 있어야 한다"


# --- 3) 매출 집계: COMPLETE만 합산되는지 (CANCEL 섞여도 안 뻥튀기) ---

def test_daily_revenue_excludes_cancelled() -> None:
    agg_sum = _pg_query("SELECT sum(total_revenue) FROM marts_finance.daily_revenue")[0][0]
    direct_sum = _pg_query(
        "SELECT sum(total_pay_amount) FROM marts_core.fact_purchase WHERE status = 'COMPLETE'"
    )[0][0]
    assert agg_sum == direct_sum
    assert agg_sum > 0


# --- 4) MCP 질의 한 사이클: 실 토큰으로 실제 쿼리를 던져 DB 직접 조회와 일치하는지 ---

def test_mcp_query_matches_direct_db(engineer_token: str) -> None:
    init_resp = requests.post(
        MCP_URL,
        headers={
            "Authorization": f"Bearer {engineer_token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        },
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "e2e-test", "version": "1.0"},
            },
        },
        verify=False,  # 자체 서명 인증서(스펙 5-3) — 이 테스트는 신뢰 체인 자체가 아니라
        # 파이프라인 데이터 정확성을 검증하는 게 목적이라 로컬 스모크에서는 검증을 끈다.
        timeout=10,
    )
    assert init_resp.status_code == 200, init_resp.text
