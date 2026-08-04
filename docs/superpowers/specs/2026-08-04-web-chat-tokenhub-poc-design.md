# 4차 POC 설계: 웹 채팅 UI + TokenHub + MCP(03-mcp-poc) 연동

## 배경 및 목적

3차 POC(`03-mcp-poc/`)는 `mart` 스키마를 자유 SQL(SELECT-only)로 조회하는 MCP 서버를 만들고
Keycloak 인증/역할별 Postgres 권한/감사 로그까지 검증을 마쳤다. 하지만 실사용자(CS팀/사업운영팀)는
비개발자라 MCP 클라이언트를 직접 다룰 수 없다. Claude Desktop의 원격 MCP("Connectors")를
검토했으나, 공식 문서상 Anthropic 클라우드가 공개 인터넷으로 우리 서버에 접속 가능해야 하고
OAuth 인증을 전제로 하여 "내부망만 오픈" 요구사항 및 3차 POC의 고정 Bearer 토큰 인증 방식과
정면으로 충돌함을 확인했다.

따라서 비개발자가 자연어로 질문하면 내부적으로 3차 POC의 MCP 서버를 호출해 답을 주는 **웹 채팅
UI**를 만든다. 로그인/사용자 신원 확인은 3차 POC와 동일한 Keycloak을 재사용하고, LLM 호출은
사내 LLM 게이트웨이 TokenHub를 통해서만 한다(Claude API 직접 호출 없음). 웹을 먼저 만들고
검증되면 동일 백엔드에 Slack 봇(Socket Mode, 인바운드 공개 노출 불필요)을 얹어 2번째 진입점으로
확장할 수 있으나, 이번 스코프는 **웹 채팅 UI까지만**이다.

## 범위

**포함:**
- 단일 페이지 채팅 UI (대화 기록 저장 없음 — 새로고침하면 대화 사라짐, 로그인 세션은 유지)
- Keycloak Authorization Code + PKCE 로그인
- 백엔드가 실제 MCP 프로토콜 클라이언트로 3차 POC의 MCP 서버(`03-mcp-poc`)를 호출
- TokenHub를 통한 LLM 호출 (OpenAI 호환 `tools`/`tool_choice` function calling)
- 로그인한 사용자의 role(`mart-engineer`/`mart-viewer`)이 MCP 호출까지 그대로 전달되어, 3차
  POC의 권한 제한과 감사 로그가 그대로 적용됨

**제외 (이번 POC 스코프 아님):**
- Slack 봇 (다음 단계, 이 설계에는 포함하지 않음)
- 대화 기록 영속 저장, 멀티턴 히스토리 UI
- 세션 저장소의 프로덕션급 영속성(Redis 등) — 인메모리로 충분
- 신규 Postgres 스키마/데이터 — 3차 POC의 `mart` DB를 그대로 씀 (완전 독립 원칙에 따라 실행 시
  3차 POC의 docker-compose 스택이 떠 있어야 함)

## 전체 아키텍처

```mermaid
flowchart LR
    Browser["브라우저<br/>(단일 페이지 채팅 UI)"]

    subgraph Web["04-web-chat-poc 백엔드"]
        Auth["OIDC 인증<br/>(Authorization Code + PKCE)"]
        Session["서버사이드 세션<br/>(인메모리 store,<br/>httpOnly 쿠키로 세션ID만 전달)"]
        Chat["채팅 API<br/>(/api/chat)"]
        Bridge["TokenHub↔MCP 브릿지<br/>(tool-call 통역)"]
    end

    KC["Keycloak<br/>(realm: mart-poc,<br/>client: web-chat 신규)"]
    TH["TokenHub<br/>(사내 LLM 게이트웨이)"]
    MCP["03-mcp-poc MCP 서버<br/>(query_mart / list_mart_tables)"]

    Browser -->|"로그인 리다이렉트"| Auth
    Auth <-->|"Authorization Code + PKCE"| KC
    Auth --> Session
    Browser -->|"메시지 전송"| Chat
    Chat --> Bridge
    Bridge -->|"chat/completions + tools"| TH
    TH -->|"tool_calls"| Bridge
    Bridge -->|"tools/call (사용자의 Keycloak 토큰)"| MCP
    MCP -->|"결과"| Bridge
    Bridge -->|"tool 결과 재전달"| TH
    TH -->|"최종 답변"| Chat
    Chat -->|"응답 스트림/JSON"| Browser
```

핵심 설계 원칙: 백엔드는 "TokenHub의 tool-call 신호를 MCP 프로토콜 호출로 통역"만 한다. SQL
안전성 검증, role별 접근 제한, 감사 로그는 전부 3차 POC의 MCP 서버 안에 이미 있으므로 이 레이어는
그 로직을 새로 만들거나 우회하지 않는다 — 재사용이 목적이다.

## 컴포넌트

### 1. Keycloak 클라이언트 (`web-chat`)

- 기존 realm `mart-poc`에 새 client `web-chat` 추가 (03-mcp-poc의 `mcp-server` client와는 별도)
- Public client, PKCE 필수 (`pkce.code.challenge.method=S256`)
- Redirect URI: `http://localhost:3000/callback`
- role/유저는 03-mcp-poc와 완전히 동일하게 재사용 (`mart-engineer`/`mart-viewer`, `engineer1`/`viewer1`)
- `keycloak/realm-export.json`은 03-mcp-poc 것을 이 POC 디렉터리로 복사해 `web-chat` client
  정의를 추가한 버전을 유지 (완전 독립 원칙 — 03-mcp-poc의 파일을 직접 수정하지 않음)

### 2. 인증 & 세션

- 브라우저가 `/login`으로 오면 Keycloak Authorization Code + PKCE 플로우로 리다이렉트
- 콜백에서 code를 access/refresh 토큰으로 교환, 서버사이드 세션(인메모리 Map, 세션ID → 토큰)에
  저장, 세션ID만 `httpOnly` 쿠키로 브라우저에 내려줌 (토큰 자체는 브라우저에 노출 안 함)
- 이후 모든 `/api/*` 요청은 쿠키의 세션ID로 세션을 찾아 토큰을 꺼내 씀
- Access 토큰 만료(기본 5분) 시 백엔드가 Refresh 토큰으로 조용히 갱신 — 프론트는 갱신 로직 모름
- 세션은 서버 재시작 시 소실 (POC 스코프 — 재로그인하면 됨, 영속 저장소 불필요)

### 3. TokenHub ↔ MCP 브릿지

- 백엔드 기동 시 MCP 서버에 `tools/list` 호출 → `query_mart`/`list_mart_tables`의 JSON Schema를
  OpenAI function-calling `tools` 배열 형식으로 변환해 메모리에 캐싱 (재기동 전까지 재사용)
- `/api/chat`이 사용자 메시지를 받으면: TokenHub `POST /v1/common/chat/completions`에
  `x-client-id` 헤더 + `messages` + 캐싱된 `tools`를 실어 호출
- 응답에 `tool_calls`가 있으면, 각 호출을 현재 세션의 사용자 Keycloak 액세스 토큰을 `Authorization:
  Bearer`로 실어 MCP 서버에 실제 `tools/call`로 실행 (3차 POC의 role별 Postgres 권한과 감사 로그가
  그대로 적용됨)
- MCP 호출 결과를 OpenAI tool-result 메시지 형식으로 감싸 TokenHub에 다시 전달, 최종 자연어 답변을
  받아 브라우저로 반환
- MCP가 에러(403/거부/SQL 에러)를 반환해도 그대로 tool 결과로 TokenHub에 넘겨 LLM이 사용자에게
  자연어로 설명하게 함 (백엔드가 에러를 삼키거나 임의 재작성하지 않음)

### 4. 채팅 UI

- 단일 페이지, 로그인 여부에 따라 로그인 버튼 또는 채팅창 표시
- 대화 기록은 클라이언트 상태로만 유지, 새로고침하면 사라짐 (서버에 저장 안 함)
- 메시지 전송 → `/api/chat` 호출 → 응답 렌더링. 로딩 상태만 표시, 스트리밍은 이번 스코프에서
  생략(POC 단순화 — TokenHub 스트리밍 지원 여부와 무관하게 request/response로 충분)

## 데이터 흐름 (요청 1건)

1. 사용자가 브라우저에서 로그인 → Keycloak PKCE 플로우 → 세션 생성, `web-chat` role
   (`mart-engineer`/`mart-viewer`)이 세션에 저장됨
2. 사용자가 채팅창에 "이번 달 매출 얼마야?" 입력 → `/api/chat` 호출
3. 백엔드가 TokenHub에 메시지 + tools 스키마 전달
4. TokenHub가 `query_mart` 호출이 필요하다고 판단해 `tool_calls`로 SQL을 제안
5. 백엔드가 세션의 사용자 토큰으로 MCP 서버에 `tools/call(query_mart, sql=...)` 실행 → 3차 POC
   내부에서 SELECT-only 검증 → role별 Postgres 커넥션으로 실행 → 감사 로그 기록 → 결과 반환
6. 백엔드가 결과를 TokenHub에 tool 결과로 재전달 → TokenHub가 자연어 답변 생성
7. 백엔드가 답변을 브라우저에 반환, 채팅창에 표시

## 에러 처리

- Keycloak 로그인 실패/거부 → 로그인 화면에 에러 메시지, 세션 생성 안 함
- 세션 없음/만료(Refresh도 실패) → `/api/chat` 401 → 프론트가 로그인 화면으로 전환
- TokenHub 호출 실패(네트워크/5xx) → `/api/chat`이 502로 응답, 프론트에 "잠시 후 다시 시도"
  안내만 표시(TokenHub 내부 에러 상세는 노출 안 함)
- MCP `tools/call` 결과가 에러(권한 거부, SQL 검증 실패 등)여도 이는 정상적인 tool 실행 결과로
  취급해 TokenHub에 그대로 전달 — LLM이 "권한이 없어서 조회할 수 없다"는 식으로 사용자에게
  설명하게 함

## PII / 보안

- 3차 POC의 audit-only 정책을 그대로 승계 — 이 레이어는 추가로 개인정보를 저장하지 않는다
  (대화 기록 미저장이 이 정책과도 일치)
- MCP 호출은 항상 로그인한 사용자 본인의 Keycloak 토큰으로만 이루어짐 — 백엔드가 대신 상위
  권한으로 조회하는 경로는 없음 (role 그대로 전달이 핵심 보안 불변식)
- TokenHub 호출에는 사용자 개인 토큰을 보내지 않음(TokenHub는 `x-client-id` 헤더로 서비스 단위
  인증만 하므로 사용자 신원이 TokenHub로 넘어가지 않음) — 사용자 신원이 필요한 조회는 전부 MCP
  호출 경로로만 이루어짐

## 테스트 범위

1~3차 POC와 동일하게 smoke-level 테스트만 수행 (TDD 아님):
- 로그인 플로우 e2e(코드 교환 → 세션 생성 확인)
- TokenHub 스키마 변환 함수의 유닛 테스트(입력 MCP tool 스키마 → 출력 OpenAI tools 스키마)
- 브릿지 로직의 통합 테스트: mock TokenHub 응답(tool_calls 포함) → 실제 MCP 서버 호출 → 결과
  재조합까지 실제로 동작하는지 (mock은 TokenHub만, MCP는 실제 03-mcp-poc 인스턴스 사용)
- `mart-viewer` role로 로그인해 `fact_purchase` 조회를 시도했을 때 거부되고 감사 로그에 남는지
  실제 확인 (3차 POC에서 검증한 권한 로직이 이 경로로도 똑같이 작동하는지가 핵심 검증 포인트)

## 1~3차 POC와의 관계

- 3차 POC(`03-mcp-poc/`)를 코드로 복사하지 않고 **런타임 의존**으로만 사용한다 — 이 POC 실행
  전에 `03-mcp-poc`의 docker-compose 스택(Postgres+Keycloak)과 MCP 서버가 떠 있어야 한다.
  (완전 독립 원칙의 예외: 이번엔 "MCP 프로토콜로 재사용"이 스펙 자체이므로 라이브 의존이 의도된
  설계다. 1~3차 POC 사이의 "DB/코드 공유 없음" 원칙과는 다른 층위의 결정.)
- Keycloak realm/role/유저는 03-mcp-poc의 것을 그대로 재사용, `web-chat` client만 추가
- mart 스키마/데이터는 새로 만들지 않음

## 알려진 POC 스코프 한계

- 세션이 인메모리라 서버 재시작 시 전 사용자 로그아웃됨 — 프로덕션이라면 Redis 등 필요
- 스트리밍 미지원 — 답변이 완성될 때까지 로딩 상태만 표시
- Slack 봇은 이번 스코프에 없음(다음 단계)
- TokenHub 장애 시 폴백 없음(단일 게이트웨이 의존)
