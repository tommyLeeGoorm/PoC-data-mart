# 4차 POC: 웹 채팅 UI + TokenHub + MCP(03-mcp-poc) 연동

비개발자가 자연어로 mart 데이터를 물어보면, 백엔드가 TokenHub(사내 LLM 게이트웨이)를 호출하고
그 tool_calls를 03-mcp-poc의 MCP 서버로 실제 MCP 프로토콜 호출로 통역해 답을 주는 웹 채팅 POC.

- 설계 스펙: `../docs/superpowers/specs/2026-08-04-web-chat-tokenhub-poc-design.md`
- 구현 계획: `../docs/superpowers/plans/2026-08-04-web-chat-tokenhub-poc.md`

## 3차 POC와의 관계 (런타임 의존)

이 POC는 03-mcp-poc의 소스코드나 DB를 복사하지 않는다. **03-mcp-poc의 docker-compose 스택과
MCP 서버가 이미 떠 있어야** 동작한다 — 1~3차 POC 사이의 "완전 독립" 원칙과 달리, 이번엔
"MCP 프로토콜로 기존 서버를 재사용한다"는 것 자체가 스펙의 핵심이라 의도적으로 라이브 의존을
허용한다.

## 실행

```bash
# 1. 03-mcp-poc 스택 먼저 기동
cd ../03-mcp-poc
docker compose up -d
npm install && npm run migrate && npm run seed
npm run dev &   # MCP 서버, 127.0.0.1:8090

# 2. 04-web-chat-poc 설정
cd ../04-web-chat-poc
cp .env.example .env   # TOKENHUB_CLIENT_ID 등 실제 값으로 채우기
npm install
npm run setup:keycloak  # web-chat Keycloak client 등록 (최초 1회, 멱등)
npm test
npm run dev              # http://localhost:3000
```

브라우저에서 `http://localhost:3000` 접속 → 로그인 → `engineer1`/`engineer1pw` 또는
`viewer1`/`viewer1pw`로 로그인 → 채팅.

## 보안 설계 요약

- MCP 호출은 항상 로그인한 사용자 본인의 Keycloak 액세스 토큰으로만 이루어진다 — 백엔드가
  대신 상위 권한으로 조회하는 경로는 없다.
- TokenHub에는 사용자 개인 토큰을 보내지 않는다(`x-client-id`로 서비스 단위 인증만) — 사용자
  신원이 필요한 조회는 전부 MCP 호출 경로로만 이루어진다.
- SQL 안전성 검증, role별 Postgres 권한, 감사 로그는 전부 03-mcp-poc 안에 있고 이 레이어는
  그 로직을 새로 만들거나 우회하지 않는다.

## 알려진 POC 스코프 한계

- 세션이 인메모리라 서버 재시작 시 전 사용자 로그아웃됨
- 스트리밍 미지원
- Slack 봇은 이번 스코프에 없음
- TokenHub 장애 시 폴백 없음
