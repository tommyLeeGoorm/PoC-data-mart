# 3차 POC: MCP 서버 쿼리 + Keycloak 인증/인가 (TypeScript/Node)

Keycloak으로 인증한 사용자가 MCP를 통해 `mart` 스키마(fact_purchase/dim_product)를 자유
SQL(SELECT-only)로 조회하되, role에 따라 Postgres 자체 권한으로 접근 범위가 제한되고
모든 시도가 감사 로그에 남는 구조를 검증하는 POC.

설계 스펙: `../docs/superpowers/specs/2026-08-04-mcp-keycloak-poc-design.md`
구현 계획: `../docs/superpowers/plans/2026-08-04-mcp-keycloak-poc-ts.md`
(이전 Python 버전 계획은 `../docs/superpowers/plans/2026-08-04-mcp-keycloak-poc.md`에 남아있으며,
인프라(docker-compose/Keycloak realm)만 그대로 재사용되고 애플리케이션 코드는 TypeScript로 전면 재작성됨)

## 실행

```bash
cp .env.example .env   # 이미 되어있다면 생략
docker compose up -d    # postgres + keycloak
npm install
npm run migrate         # mart 스키마 + role 생성
npm run seed             # 샘플 데이터
npm test

# MCP 서버 기동
npm run dev
```

Keycloak 관리 콘솔: http://localhost:8082 (admin/admin)

## 1차/2차 POC와의 관계

- 2차 POC(`../02-airflow-poc/`)의 mart 스키마 **정의**를 재현하되, 데이터베이스는 공유하지
  않는다 (완전 독립 원칙 유지).
- 이번 POC는 파이프라인(extract/transform)이 아니라 **쿼리 계층**이 초점이라, seed가 바로
  mart 테이블에 씀.

## 보안 설계 요약

- 자유 SQL 허용 + SELECT-only 앱 레벨 가드 + Postgres role 권한(DB 레벨) 이중 방어
- Keycloak role(`mart-engineer`/`mart-viewer`) → Postgres role(`mart_reader_engineer`/
  `mart_reader_viewer`) 매핑
- 모든 쿼리 시도(성공/거부/에러)를 `mart.query_audit_log`에 기록 — 사후 감사로 개인정보 오남용
  탐지, role 비활성화로 즉시 차단 가능
- `statement_timeout` 10초, row limit 1000건으로 폭주 쿼리 방지

## 알려진 POC 스코프 한계

- Direct Access Grant(username/password로 토큰 발급)는 테스트 편의를 위한 것 — 실제 운영에서는
  authorization code flow + 사내 Keycloak 연동 필요
- SQL 패턴 기반 개인정보 특정 조회 차단은 없음 (사후 감사로만 대응)
- Keycloak realm은 로컬 전용이며 사내 실제 Keycloak과 연동되지 않음
