# 3차 POC: MCP 서버 쿼리 + Keycloak 인증/인가 (TypeScript/Node)

Keycloak으로 인증한 사용자가 MCP를 통해 `mart` 스키마(`fact_purchase`/`dim_product`)를 자유
SQL(SELECT-only)로 조회하되, role에 따라 Postgres 자체 권한으로 접근 범위가 제한되고 모든
시도가 감사 로그에 남는 구조를 검증하는 POC.

- 설계 스펙: [`../docs/superpowers/specs/2026-08-04-mcp-keycloak-poc-design.md`](../docs/superpowers/specs/2026-08-04-mcp-keycloak-poc-design.md)
- 구현 계획: [`../docs/superpowers/plans/2026-08-04-mcp-keycloak-poc-ts.md`](../docs/superpowers/plans/2026-08-04-mcp-keycloak-poc-ts.md)
- (이전 Python 버전 계획은 [`../docs/superpowers/plans/2026-08-04-mcp-keycloak-poc.md`](../docs/superpowers/plans/2026-08-04-mcp-keycloak-poc.md)에 남아있으며,
  인프라(docker-compose/Keycloak realm)만 그대로 재사용되고 애플리케이션 코드는 TypeScript로
  전면 재작성됨 — 아래 "왜 Python에서 TypeScript로 갈아엎었나" 참고)

## 전체 아키텍처

```mermaid
flowchart TB
    Client["MCP 클라이언트<br/>(Claude Code 등)"]

    subgraph App["Hono HTTP 서버 (127.0.0.1:8090)"]
        MW["인증 미들웨어<br/>(Keycloak JWKS 서명 검증,<br/>email/role 클레임 검증)"]
        ALS["AsyncLocalStorage<br/>(요청별 인증 컨텍스트)"]
        MCP["MCP 프로토콜 핸들러<br/>(@modelcontextprotocol/server + hono)"]
        Tools["query_mart / list_mart_tables"]
        Guard["SQL 가드<br/>(SELECT-only, 단일 문장만)"]
    end

    subgraph PG["Postgres — role별 커넥션"]
        Eng["mart_reader_engineer<br/>(fact_purchase + dim_product)"]
        View["mart_reader_viewer<br/>(dim_product만)"]
        Audit["mart.query_audit_log<br/>(poc role로만 기록)"]
    end

    KC["Keycloak<br/>(realm: mart-poc,<br/>role: mart-engineer/mart-viewer)"]

    Client -->|"Bearer JWT"| MW
    MW -->|"JWKS 검증"| KC
    MW -->|"userContext.run(user, next)"| ALS
    ALS --> MCP --> Tools --> Guard
    Guard -->|"SELECT만 통과"| Eng
    Guard -->|"SELECT만 통과"| View
    Tools -.->|"성공/거부/에러 모두 기록"| Audit

    style Guard fill:#3d1f1f,stroke:#e06c75
    style Audit fill:#1f2d3d,stroke:#61afef
```

핵심 설계 원칙: "필요한 것 외로는 조회 안 되게" 요구사항을 **SQL 파싱으로 애플리케이션 레벨에서만
막지 않고, Postgres 자체 권한 시스템으로 이중 강제**한다. MCP 서버는 `SELECT`인지만 가볍게
검증하고, 실제 "이 사람이 어떤 테이블을 볼 수 있는지"는 어떤 Postgres role로 커넥션을 맺었는지에
달려있다 — 설령 SQL 가드를 어떻게든 우회해도 Postgres가 최종 방어선 역할을 한다.

## 요청 1건의 전체 흐름

1. MCP 클라이언트가 `Authorization: Bearer <Keycloak JWT>` 헤더로 `/mcp`에 요청
2. Hono 미들웨어가 토큰을 Keycloak JWKS로 서명 검증하고, `email`/`realm_access.roles` 클레임을
   확인 — 토큰 없음/무효 → `401`, 알려진 role(`mart-engineer`/`mart-viewer`) 없음 → `403`
3. 검증된 사용자 정보(`email`, `realmRole`, `dbRole`)를 `AsyncLocalStorage`에 담아 이후 처리
   전체(MCP 프로토콜 핸들러 → 도구 콜백)에서 꺼내 쓸 수 있게 함
4. `query_mart` 도구가 호출되면: SQL이 `SELECT`인지 먼저 검증(아니면 즉시 거부 + 감사 로그) →
   해당 사용자의 `dbRole`로 Postgres에 접속 → 쿼리 실행 → 결과/에러와 무관하게 감사 로그 기록
5. `list_mart_tables`는 메타데이터 조회라 감사 로그를 남기지 않음

## 실행

```bash
cp .env.example .env   # 이미 되어있다면 생략
docker compose up -d    # postgres + keycloak
npm install
npm run migrate         # mart 스키마 + role 생성
npm run seed             # 샘플 데이터
npm test

npm run dev              # 개발 모드(파일 변경 감지)
# 또는
npm run build && npm run start   # 빌드된 걸로 실행 (127.0.0.1:8090)
```

Keycloak 관리 콘솔: http://localhost:8082 (admin/admin)

### 실제로 호출해보기

```bash
# 토큰 발급 (engineer1: 전체 조회 가능 / viewer1: dim_product만)
TOKEN=$(curl -s -d "client_id=mcp-server&grant_type=password&username=engineer1&password=engineer1pw" \
  http://localhost:8082/realms/mart-poc/protocol/openid-connect/token \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

curl -s -X POST http://localhost:8090/mcp \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -H "Accept: application/json, text/event-stream" -H "Host: localhost" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"query_mart","arguments":{"sql":"SELECT * FROM mart.fact_purchase"}}}'
```

![alt text](image.png)

## 1차/2차 POC와의 관계

- 2차 POC(`../02-airflow-poc/`)의 mart 스키마 **정의**를 재현하되, 데이터베이스는 공유하지 않는다
  (완전 독립 원칙 유지).
- 이번 POC는 파이프라인(extract/transform)이 아니라 **쿼리 계층**이 초점이라, seed가 바로 mart
  테이블에 씀 (staging 단계 없음).

## 보안 설계 요약

- 자유 SQL 허용 + SELECT-only 앱 레벨 가드 + Postgres role 권한(DB 레벨) 이중 방어
- Keycloak role(`mart-engineer`/`mart-viewer`) → Postgres role(`mart_reader_engineer`/
  `mart_reader_viewer`) 매핑
- 모든 쿼리 시도(성공/거부/에러)를 `mart.query_audit_log`에 기록 — 사후 감사로 개인정보 오남용
  탐지, role 비활성화로 즉시 차단 가능
- `statement_timeout` 10초, row limit 1000건으로 폭주 쿼리 방지

## 설계 상 고민점 (Open Design Considerations)

구현하면서 나온, 정답이 하나로 정해지지 않은 트레이드오프와 실제로 겪은 문제들을 기록해둔다.

### 왜 Python에서 TypeScript로 갈아엎었나

원래 이 POC는 Python으로 시작해서 Task 1~6(Keycloak/Postgres 인프라, Alembic 스키마,
`db.py`/`auth.py`/`sql_guard.py`/`audit.py`)까지 리뷰 클린 상태로 끝냈었다. 그런데 "MCP 서버는
TypeScript로 가자"는 결정이 중간에 나와서 애플리케이션 코드를 전부 버리고 다시 짰다 — 단,
언어와 무관한 인프라(`docker-compose.yml`, `keycloak/realm-export.json`)는 그대로 재사용했다.
이런 큰 방향 전환이 "이미 짠 코드가 아까워서" 늦게 나올수록 버리는 비용이 커지므로, 언어/프레임워크
선택은 구현 초반(브레인스토밍 단계)에 확정해두는 게 이상적이다 — 이번엔 실제로 중간에 바뀌었고,
다행히 인프라와 애플리케이션 레이어가 잘 분리되어 있어서 재작업 범위가 인프라를 뺀 나머지로
한정될 수 있었다.

### 자유 SQL을 허용할지, 미리 정의한 함수만 노출할지

처음엔 "미리 정의한 조회 함수 몇 개만 노출"하는 쪽으로 기울었었다 — 그게 더 안전해 보여서.
하지만 "사람들이 정확히 뭘 물어볼지 미리 알 수 없다"는 반박이 나왔고, 결국 **자유 SQL을
허용하되 SELECT-only + role별 DB 권한으로 위험을 관리**하는 쪽으로 결정했다. 대신 "누가 특정
유저를 콕 집어 조회하는 것"까지 막지는 못한다 — 이건 사후 감사(`query_audit_log`)로만 대응하기로
했다(아래 항목 참고). 자유도와 안전성은 트레이드오프이고, 이번 결정은 "완전 차단보다는 탐지
가능성"을 택한 것이다.

### Claude Desktop 연동을 시도하다가 발견한 근본적인 제약

이 서버를 Claude Desktop의 "Connectors"(원격 MCP) 기능에 바로 붙이려고 했는데, 안 되는 걸
확인했다: Claude Desktop의 원격 MCP는 **Anthropic 클라우드가 우리 서버에 공개 인터넷으로
접속 가능해야 한다**고 공식 문서에 명시되어 있다. 이건 회의록의 "내부망만 오픈" 요구사항과
정면으로 충돌한다. 게다가 인증도 OAuth 흐름을 전제로 해서, 지금 이 서버가 지원하는 "고정 Bearer
토큰" 방식과도 안 맞는다.

반면 **Claude Code(로컬 CLI 프로세스)는 `localhost`에 직접 붙을 수 있고 커스텀 헤더도 지원**해서
(`claude mcp add --transport http <name> <url> -H "Authorization: Bearer ..."`), 개발자 검증
목적으로는 이 방법을 실제로 썼다. 하지만 비개발자 대상 서비스로 가려면 Claude Desktop이 아니라
**우리가 직접 만든 웹앱(4차 POC)**이 필요하다는 결론에 이르렀다 — 자세한 내용은 4차 POC 설계
문서 참고.

### AsyncLocalStorage로 인증 정보를 MCP 도구까지 전파하는 게 실제로 되는가

`query_mart`/`list_mart_tables` 도구 콜백은 HTTP 요청 객체에 직접 접근할 수 없다(MCP SDK가
그 경계를 감춤). 그래서 Hono 미들웨어가 인증을 마친 뒤 `userContext.run(user, () => next())`로
Node의 `AsyncLocalStorage`에 사용자 정보를 담아두고, 도구 콜백이 `userContext.getStore()`로
꺼내 쓰는 구조를 만들었다. 이게 "타입은 맞는데 런타임에 안 될 수도 있는" 종류의 위험한
패턴이라(MCP SDK 내부가 다른 microtask/macrotask로 실행을 옮기면 컨텍스트가 끊길 수 있음),
코드 리뷰 단계에서 실제로 Keycloak 토큰을 발급받아 `engineer1`/`viewer1` 양쪽으로 `tools/call`을
직접 호출해서 role별로 다른 결과(viewer는 `fact_purchase` 거부, `dim_product`만 허용)가 나오는지
라이브로 검증했다 — 타입체크 통과만으로는 증명되지 않는 부분이라 실제 호출 검증이 필수였다.

### 최종 리뷰에서 잡힌 "타입은 맞는데 실제로는 깨지는" 버그들

전체 diff를 놓고 보는 최종 리뷰에서, 개별 태스크 리뷰로는 안 잡히던 문제 4개가 나왔다 — 전부
"각자는 맞는데 합쳐지면 깨지는" 종류였다:

1. **`.env` 로드 순서** — `db.ts`가 role별 비밀번호를 모듈 로드 시점에 상수로 얼려버렸는데,
   `dotenv`로 `.env`를 읽는 코드는 그보다 늦게 실행됐다. 지금까지 안 터진 건 순전히
   `.env.example`의 값이 하드코딩된 기본값과 우연히 똑같아서였다 — 비밀번호를 실제로 바꾸면
   조용히 틀린 값을 쓰다가 알아보기 힘든 Postgres 인증 에러만 났을 것이다.
2. **`npm start`가 실제로 안 됐음** — `tsconfig.json`의 빌드 결과 경로와 `package.json`의
   실행 경로가 어긋나 있었다. `npm run dev`(tsx로 TS를 바로 실행)만 써봐서 아무도 못 잡은 문제.
3. **호스트 바인딩 모순** — 서버는 `0.0.0.0`(모든 인터페이스)으로 떠있는데, MCP 프레임워크의
   기본 Host-헤더 검증은 `127.0.0.1`만 허용하고 있어서, 실제로는 거의 모든 요청이 인증 단계
   전에 403으로 막히는 상태였다.
4. **`email` 클레임 무검증** — Keycloak 토큰에 `email`이 없는 경우(설정에 따라 가능)를
   대비 안 해서, 그 경우 감사 로그 테이블의 `NOT NULL` 제약에 걸려 원래 에러가 감춰지는
   상황이 생길 수 있었다.

네 개 다 개별 태스크 시점엔 "그 태스크 스코프에서는" 문제가 안 보였고, 전체를 조합해서 실제로
빌드/기동/curl까지 해봐야 드러나는 종류였다 — 이게 "태스크별 리뷰 + 마지막에 전체 diff 리뷰"를
같이 하는 이유다.
