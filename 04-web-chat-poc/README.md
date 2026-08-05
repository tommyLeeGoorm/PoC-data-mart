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

## 요청 1건의 실제 흐름 — "올해 매출 몇 건이야?" 예시

사용자가 자연어로 물으면, 이 흐름을 거쳐 자연어 답으로 돌아온다. **자연어→SQL 변환은
TokenHub(LLM)가 하고, 이 백엔드는 그 SQL을 MCP 프로토콜로 03-mcp-poc에 전달만 한다** — SQL을
직접 생성하거나 검증하는 코드는 이 프로젝트 안에 없다.

```mermaid
sequenceDiagram
    participant U as 사용자(브라우저)
    participant BE as 04-web-chat-poc<br/>(chatHandler.ts)
    participant TH as TokenHub
    participant MCP as 03-mcp-poc<br/>MCP 서버

    U->>BE: POST /api/chat<br/>{"message": "올해 매출 몇 건이야?"}
    BE->>BE: 세션에서 로그인 사용자의<br/>Keycloak accessToken 조회
    BE->>MCP: (최초 1회만) tools/list<br/>→ query_mart/list_mart_tables 스키마 캐싱
    BE->>TH: chat/completions<br/>messages=[system, user], tools=[...]
    Note over TH: LLM이 "올해 매출"을 SQL로 변환
    TH-->>BE: tool_calls: query_mart(<br/>sql="SELECT count(*) FROM mart.fact_purchase<br/>WHERE extract(year FROM created_at)=2025")
    BE->>MCP: tools/call query_mart<br/>(Authorization: Bearer <사용자 토큰>)
    Note over MCP: SELECT-only 검증 → role별 Postgres 권한으로 실행<br/>→ 감사 로그 기록
    MCP-->>BE: {isError:false, text:"[{\"count\":3}]"}
    BE->>TH: chat/completions (재호출)<br/>messages에 tool 결과 추가
    Note over TH: 숫자 결과를 자연어로 정리
    TH-->>BE: "올해 매출은 총 3건입니다"
    BE-->>U: {"answer": "올해 매출은 총 3건입니다"}
```

단계별로 풀면:

1. **사용자 입력**: "올해 매출 몇 건이야?" → `POST /api/chat`
2. **백엔드가 세션에서 로그인 사용자의 Keycloak accessToken을 꺼낸다** (`chatHandler.ts`) — 이후
   모든 MCP 호출은 이 토큰으로만 이루어진다.
3. **TokenHub 1차 호출**: 시스템 프롬프트("mart 스키마를 쓸 땐 `mart.` 접두사를 붙여라" 등) +
   사용자 질문 + 사용 가능한 도구 목록(`query_mart`, `list_mart_tables`)을 함께 보낸다.
4. **TokenHub(LLM)가 자연어를 SQL로 변환**한다 — 예: `SELECT count(*) FROM mart.fact_purchase
   WHERE extract(year FROM created_at) = 2025`. 이 변환은 전적으로 LLM이 하고, 이 프로젝트는
   생성된 SQL을 그대로 다음 단계로 넘길 뿐 손대지 않는다.
5. **백엔드가 그 SQL을 MCP 프로토콜로 03-mcp-poc에 전달**한다(`tools/call query_mart`,
   `Authorization: Bearer <사용자 토큰>`). 여기서부터는 03-mcp-poc의 영역 — SELECT-only 검증,
   role별 Postgres 권한(engineer는 전체, viewer는 `dim_product`만), 감사 로그 기록이 전부
   그대로 적용된다. `viewer1`로 로그인해서 `fact_purchase`를 물으면 이 단계에서 실제 Postgres
   권한 거부(`permission denied`)가 발생하고, 그 에러 텍스트가 그대로 다음 단계로 넘어간다.
6. **결과(또는 에러)를 TokenHub에 다시 넘긴다** — 성공이든 실패든 백엔드는 판단하지 않고 그대로
   전달만 한다.
7. **TokenHub가 결과를 자연어로 정리**해서 최종 답을 만든다 — 숫자면 "올해 매출은 총 3건입니다"
   처럼, 권한 에러면 "현재 role로는 조회할 수 없습니다"처럼.
8. **사용자에게 반환**.

이 설계의 핵심은 4단계와 5단계 사이의 경계다: **"자연어→SQL"은 LLM의 일이고, "그 SQL이 안전한지
/ 이 사람이 봐도 되는지"는 03-mcp-poc가 이미 검증이 끝난 로직으로 판단한다.** 04-web-chat-poc는
그 사이를 MCP 프로토콜로 연결하는 통역기일 뿐이다.

### 실제 확인된 화면

로그인 → 채팅 → (세션 없이 접근 시) 로그인 페이지로 리다이렉트 → Keycloak 표준 로그인 폼까지
실제 브라우저에서 라운드트립 확인함. "이번 달 매출"(0건, 시드 데이터가 이번 달 범위 밖이라 정상)
→ "올해 매출"(3건) → "총 금액"(20,060, 통화 컬럼 존재 안내까지)으로 이어지는 멀티턴 대화도
실제로 동작.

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
