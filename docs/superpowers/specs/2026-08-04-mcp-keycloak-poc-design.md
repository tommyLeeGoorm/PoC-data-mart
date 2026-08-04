# 3차 POC: MCP 서버 쿼리 + Keycloak 인증/인가

**작성일**: 2026-08-04
**상태**: 브레인스토밍 완료, 승인 대기
**선행 문서**:
- [2026-07-30-poc-data-mart-design.md](./2026-07-30-poc-data-mart-design.md) (1차 POC)
- [2026-08-03-airflow-batch-poc-design.md](./2026-08-03-airflow-batch-poc-design.md) (2차 POC)

## 배경

콘텐츠팀/CS팀에서 제품팀을 경유하지 않고 데이터를 직접 조회하고 싶다는 요청이 반복적으로 발생했다.
1차/2차 POC에서 만든 `mart.fact_purchase`/`mart.dim_product`(2차 POC, `02-airflow-poc/`)를 실제로
사람들이 조회할 수 있게 하는 게 이번 POC의 목표다. 회의(2026-08-04 미팅노트) 논의 사항을 반영해
MCP 서버 + Keycloak 인증/인가로 스코프를 잡았다.

## 스코프

**포함**:
- MCP 서버 (mart 스키마 조회 전용, 신규 구축)
- Keycloak 인증/인가 (로컬 신규 기동)
- 감사 로그(audit trail)
- Role 기반 조회 권한 차등 (POC 데모용 2단계)

**제외 (다음 POC 후보)**:
- CDC/실시간 파이프라인 — 2차 POC 설계 시점부터 이미 "3차 POC 후보"로 명시적으로 미뤄둔 것, 이번에도 제외
- ETL/ELT 단계별 PII 제외 정책 재설계 — 2차 POC에서 이미 `pgRaw`/`cardNumber` 등 projection 단계 제외 처리됨, 필요 시만 보완
- Keycloak 자체 운영 구축 — 이번 POC에서는 로컬 개발용으로만 새로 띄움, 실제 사내 Keycloak과의 연동은 범위 밖
- CS 워크플로우 연동 — 회의록의 "2차 POC 목표"(내부 엔지니어 + CX 대상 MCP 자동화)에 해당, 이번 POC는 그 전 단계인 "내부 엔지니어 대상 조회"까지만

## 아키텍처

```
Claude (Desktop/Code) 등 MCP 클라이언트
   │  Bearer token (Keycloak에서 발급받은 OAuth 토큰)
   ▼
MCP 서버 (Python, HTTP/SSE transport, 내부망 전용)
   │  1. 토큰 검증 (Keycloak JWKS/introspection)
   │  2. 토큰의 role claim 확인 → DB role 결정
   │  3. SQL 검증 (SELECT만 허용)
   │  4. 쿼리 실행 + 감사로그 기록
   ▼
Postgres (2차 POC의 mart 스키마 재사용)
   - mart_reader 역할군 (Keycloak role별로 세분화된 DB role)
   - mart.query_audit_log (신규) — 누가, 언제, 무슨 SQL을, 몇 건 조회했는지 기록
```

핵심 설계 원칙: "필요한 것 외로는 조회 안 되게"라는 요구사항을, SQL 파싱으로 애플리케이션
레벨에서 막는 게 아니라 **Postgres 자체의 권한 시스템으로 강제**한다. MCP 서버는 SELECT 문인지만
가볍게 검증하고, 실제 "이 사람이 어떤 테이블/컬럼을 볼 수 있는지"는 DB 커넥션이 어떤 role로
붙었는지에 달려있다. 2차 POC에서 만들어뒀지만 아무도 안 쓰던 `mart_reader` role이 이번 POC에서
실제로 쓰이게 된다.

자유 SQL을 허용하는 이유: 조회자가 정확히 뭘 물어볼지 미리 알 수 없는 상황이라, 미리 정의한
함수 몇 개로 제한하면 탐색의 자유도가 크게 떨어진다. 대신 (1) 쓰기 금지, (2) role별 테이블
접근 제한, (3) 전량 감사 로깅의 3중 안전장치로 위험을 관리한다.

## MCP 배포 방식: 원격 HTTP/SSE (로컬 stdio 아님)

Keycloak으로 "누가 요청했는지"를 검증하려면 요청마다 신원이 실려 있어야 한다. 로컬 stdio
방식(Claude Desktop이 MCP 서버 프로세스를 직접 띄우는 방식)은 프로세스 자체에 사용자 신원이
없어서 이 요구사항과 맞지 않는다. 그래서 MCP 서버를 내부망에 상시 배포된 HTTP/SSE 서비스로
띄우고, 각 클라이언트가 Keycloak 로그인으로 발급받은 토큰을 요청마다 실어보내는 구조로 잡는다.

## 컴포넌트

### 0. 데이터 소스: 2차 POC와 완전히 독립 (라이브 의존 아님)

1차/2차 POC와 마찬가지로 "POC 간 완전 독립" 원칙을 유지한다. `03-mcp-poc/`는 2차 POC의
살아있는 Postgres 컨테이너에 접속하지 않는다 — 자기만의 `docker-compose.yml`로 별도 Postgres를
띄우고, 2차 POC와 동일한 `mart.fact_purchase`/`mart.dim_product` 스키마를 자체 Alembic
마이그레이션으로 재현한 뒤, 2차 POC의 시딩 데이터(또는 그 축소 버전)를 자체 시드 스크립트로
채운다. "mart 스키마 재사용"은 **스키마 정의를 재사용**한다는 뜻이지, 데이터베이스 자체를
공유한다는 뜻이 아니다. `mart.query_audit_log`도 이 자체 Postgres 안에 3차 POC 전용
마이그레이션으로 추가한다.

### 1. MCP 서버 (`03-mcp-poc/`, 2차 POC와 완전히 독립된 신규 디렉터리)

Python `mcp` SDK 기반, HTTP/SSE transport. 노출 도구:

- `query_mart(sql: str) -> rows` — 자유 SQL. 서버는 `SELECT`로 시작하는지만 가볍게 검증(진짜
  안전장치는 DB role).
- `list_mart_tables() -> schema info` — `mart` 스키마의 테이블/컬럼 목록. AI 에이전트가 스키마를
  모르고 시작해도 탐색 가능하게 한다.

요청 처리 순서: 토큰 검증 → role 확인 → 해당 role용 Postgres 커넥션 선택 → SQL 검증 → 쿼리
실행 → 감사로그 기록 → 결과 반환.

### 2. Keycloak (docker-compose에 신규 추가, 로컬 전용)

로컬 realm 하나, 테스트용 role 2개(`mart-engineer`, `mart-viewer`) + 각 role에 속한 테스트
유저 1~2명. MCP 서버가 이 realm에 OIDC client로 등록된다.

### 3. Postgres 권한 계층 (2차 POC의 `mart_reader`를 세분화)

- `mart_reader_engineer` — `mart` 스키마 전체 SELECT (기존 `mart_reader`와 동일 수준)
- `mart_reader_viewer` — 예: `mart.dim_product`만 SELECT 가능, `mart.fact_purchase`(구매 fact,
  더 민감)는 제외. 회의록에서 "CS팀은 추후 대상"이라는 뉘앙스를 반영해 더 제한적인 티어를
  하나 증명해두는 용도.

이 role 이름/범위는 POC 데모용이며, 실제 운영 도입 시엔 팀과 재설계가 필요하다.

### 4. 감사 로그 — `mart.query_audit_log` (신규 Alembic 마이그레이션)

컬럼: `id`, `user_email`(Keycloak 토큰의 email/sub claim), `role_used`, `sql_text`, `row_count`,
`status`(success/denied/error), `executed_at`.

"문제 생기면 즉시 컷오프" 요구사항 대응: 특정 유저의 Keycloak role을 지우면 다음 요청부터
바로 차단된다 (매 요청마다 토큰을 재검증하므로 세션이 살아있어도 즉시 반영).

## 데이터 흐름 (요청 1건의 전체 경로)

```
1. Claude가 query_mart("SELECT product_id, SUM(amount) FROM mart.fact_purchase GROUP BY product_id") 호출
2. MCP 서버가 요청 헤더의 Bearer 토큰을 Keycloak의 공개키(JWKS)로 서명 검증
   - 검증 실패 → 401, 여기서 종료 (감사로그도 안 남음 — 인증도 안 된 요청은 "누가"가 없음)
3. 토큰이 유효하면 role claim(예: "mart-engineer") 확인
4. role → Postgres role 매핑표에서 해당 커넥션 선택
   - 매핑 안 되는 role이면 → 403, 감사로그에는 "거부됨"으로 기록
5. SQL이 SELECT로 시작하는지 확인 (아니면 즉시 거부 + 감사로그 기록)
6. 선택된 role로 Postgres에 접속해서 쿼리 실행
   - Postgres 자체 권한 때문에, SQL이 SELECT여도 이 role이 접근 못 하는 테이블/스키마면
     Postgres가 알아서 거부 (예: mart_reader_viewer가 fact_purchase 조회 시도 시 permission denied)
7. 실행 결과(성공/실패 무관)와 SQL/소요시간/row 수를 mart.query_audit_log에 기록
8. 결과를 MCP 클라이언트에 반환
```

## 에러 처리

- **인증 실패(401)**: 토큰 없음/만료/서명 불일치 — 감사로그 안 남김
- **인가 실패(403)**: 토큰은 유효하나 role 매핑 없음, 또는 SELECT가 아닌 쿼리 — 감사로그에
  거부 사유와 함께 기록
- **DB 권한 거부**: Postgres가 테이블 접근을 거부 — 에러 메시지 그대로 반환 + 감사로그 기록.
  MCP 서버의 SQL 검증을 우회해도 Postgres 자체 권한이 최종 방어선 역할을 하는 이중 안전장치
- **쿼리 타임아웃/결과 과다**: `statement_timeout`(예: 10초), 결과 row 수 제한(예: 1000행)을
  Postgres 커넥션 레벨에서 설정

## 개인정보(PII) 보호 정책

자유 SQL을 허용하므로 "이 유저가 뭘 샀는지" 같은 개인 특정 조회를 구조적으로 완전히 막지는
않는다. 대신 **사후 감사**로 대응한다 — 모든 쿼리가 `query_audit_log`에 SQL 원문과 함께
남으므로, 탐지는 사람이(정기 감사 또는 이상 패턴 알림), 차단은 계정 role 비활성화로 즉시
처리한다. 이는 POC 스코프의 명시적 선택이며, 실제 운영 도입 시 SQL 패턴 검사(예: `user_id`가
`WHERE`절에 들어가는 쿼리는 특정 role만 허용) 같은 구조적 차단을 추가하는 게 다음 단계다.

## 테스트 전략 (smoke-level, TDD 아님 — 1차/2차 POC와 동일 원칙)

- 인증 성공 시 쿼리가 정상 실행되는지 (happy path)
- 토큰 없이/만료된 토큰으로 요청하면 401이 오는지
- `mart-viewer` role로 `fact_purchase`를 조회하면 거부되는지 (role 분리가 실제로 동작하는지
  증명하는 핵심 테스트)
- `INSERT`/`DROP` 같은 쓰기 SQL을 시도하면 거부되는지
- 감사로그에 실제로 기록이 남는지 (성공/거부 케이스 각각 1건씩)

## 성공 기준

- [ ] Keycloak에 로그인한 `mart-engineer` 유저가 Claude를 통해 `mart.fact_purchase`를 자유
      SQL로 조회할 수 있음
- [ ] `mart-viewer` 유저가 `mart.fact_purchase`를 조회하면 거부됨 (role 분리 증명)
- [ ] 쓰기 SQL(`INSERT`/`UPDATE`/`DELETE`/`DROP`)이 role과 무관하게 전부 거부됨
- [ ] 모든 쿼리 시도(성공/거부)가 `mart.query_audit_log`에 기록됨
- [ ] 토큰이 없거나 만료되면 401로 거부됨

## 범위 제외 (Scope-out)

- CDC/실시간 파이프라인 (계속 후보로 연기)
- ETL/ELT 단계별 PII 제외 정책 재설계
- 사내 Keycloak과의 실연동 (로컬 신규 기동만)
- CS 워크플로우 연동
- SQL 패턴 기반 구조적 PII 차단 (사후 감사로 대체)
- Rate limiting (쿼리 타임아웃/row 제한 정도만, 정교한 레이트리밋은 제외)
