# 6차 POC 설계: 실데이터 통합 + 인증 강화 + k8s 배포

**작성일:** 2026-08-05
**상태:** 브레인스토밍 완료, 승인 대기
**선행 POC:** 01-script-PoC, 02-airflow-poc, 03-mcp-poc, 04-web-chat-poc, 05-dbt-poc

## 목표

1~5차 POC를 하나의 시스템(`06-poc/`)으로 통합하되, **mock 데이터가 아닌 실제 dev 데이터**를
쓰고, 인증을 강화하고, 애플리케이션 계층을 로컬 k8s에 배포한다.

핵심 검증 질문: **"LLM이 우리 데이터의 조인 관계를 모르는 상태에서, 어떻게 틀린 답을 내지 않게
만들 것인가?"**

---

## 1. 실데이터 조사 결과 (이 설계의 근거)

설계 전에 speedwagon-mongodb MCP로 dev 실데이터를 직접 조사했다. **모든 조인 관계를 실제
`$lookup`/`$in` 쿼리로 검증**했으며, 그 결과가 이 설계 전체를 좌우한다.

### 1-1. 검증된 조인 관계

| From | To | 실측 결과 |
|---|---|---|
| `pay_logs.userId` | `users.id` | ✅ 매칭됨 |
| `pay_logs.productOwner` | `users.id` | ✅ 매칭됨 (단 null 1건 존재) |
| `pay_logs.productId` | **`lectures.index`** | ✅ **19/19 (100%)** |
| `pay_logs.productId` | `products.id` / `products.product_id` | ❌ **0/20 (전혀 안 맞음)** |

### 1-2. 이름이 실제 의미와 어긋나는 필드 (최대 함정)

```
lectures.id     = 강의 ID가 아니라 "강사(소유자)의 userId"
lectures.index  = 진짜 강의 식별자 (pay_logs.productId와 조인되는 키)
```

LLM에게 스키마만 주면 반드시 `ON pay.product_id = lecture.id`라고 쓴다. 결과는 **에러가 아니라
0건**이다. 사용자는 "이 강의는 판매가 없구나"라고 믿는다 — 조용히 틀린 답, 가장 위험한 실패.

### 1-3. `products`는 이 파이프라인에서 죽은 차원(dead dimension)

`products`(179건) 구성:
- 118건: v2, `serviceType='ide'`, id 형식 `prd_test_production1`
- 52건: 레거시, `service_type='edu'`, id 형식 `lec_Nfrgx_...`
- 9건: 레거시, `service_type='ide'`, id 형식 `ide_jhcgkz4nn`

레거시 edu 상품이 52건 있는데도 **dev의 pay_logs 20건 중 단 한 건도 매칭되지 않는다**($lookup
실측). 즉 dev 환경에서 "구매된 상품의 정보"를 알려면 `products`가 아니라 `lectures`를 봐야 한다.

→ **`dim_product`는 mart에 만들지 않는다.** 만들면 LLM이 "상품 정보니까 여기겠지" 하고 조인해서
또 0건을 받는다. 존재하지 않는 편이 안전하다. (`products`를 staging까지는 적재하되 mart로
승격하지 않고, 스키마 가이드에 "왜 없는지"를 명시한다.)

### 1-4. 데이터 품질 함정

| 문제 | 실측 | 영향 |
|---|---|---|
| **`users.id` 중복** | `109602436941116348526_n5rja_google` 2건 | 조인 시 fan-out → **매출 2배 뻥튀기** |
| `productOwner` null | 1건 | 조인 시 해당 구매 누락 |
| userId 형식 불일치 | `..._google`, `bion239_e2er39jjx`, `c9f9af1694e03ef7` 혼재 | 형식 가정하는 로직 금지 |
| `products` 스키마 혼재 | camelCase(v2) / snake_case(레거시) | extract에서 정규화 필요 |

`users.id` 중복 2건은 같은 email(`merry.lee@goorm.io`)에 이름만 다르고(`이민찬` vs
`Merry (이민찬)`) 가입일이 다르다(2022 vs 2023). soft-delete 플래그도 없다. 재가입/마이그레이션
잔재로 보인다. → **`last_login_date`가 최신인 문서 1건만 남기는 dedup 규칙**을 적용한다.

### 1-5. 보안: `users`에 살아있는 자격증명이 있음

`users` 문서에 다음이 평문/해시로 들어있다:
- `google_token` — 실제 Google OAuth 액세스 토큰
- `githubAccessToken` — 실제 GitHub 액세스 토큰
- `pw` — 비밀번호 해시(pbkdf2-sha256)
- `image` — base64 인코딩된 프로필 이미지(문서 크기 대부분을 차지)

이걸 mart에 적재하면 **살아있는 인증 토큰의 사본을 하나 더 만드는 것**이다. role 기반 권한으로도
못 막는다 — 애초에 넣으면 안 된다.

---

## 2. 아키텍처

```mermaid
flowchart TB
    subgraph Src["데이터 소스"]
        DevPay[("dev goorm_pay<br/>pay_logs, products<br/>읽기 전용")]
        DevIde[("dev goorm_ide<br/>users, lectures<br/>읽기 전용")]
        LocalMongo[("로컬 Mongo :27021<br/>테스트 데이터")]
    end

    subgraph Pipe["적재 파이프라인 (Airflow + Cosmos)"]
        Extract["extract (Python)<br/>화이트리스트 projection"]
        Staging[("staging 스키마<br/>raw_pay_logs, raw_products<br/>raw_users, raw_lectures")]
        Dbt["dbt 모델<br/>정직한 이름으로 개명 + dedup"]
        Mart[("mart 스키마<br/>fact_purchase<br/>dim_user, dim_lecture")]
    end

    subgraph K8s["로컬 k8s"]
        MCP["MCP 서버 (ClusterIP)<br/>query_mart / list_mart_tables<br/>get_schema_guide ★신규<br/>JWT(aud 검증) · role 권한 · 감사로그"]
        Web["웹 채팅 백엔드<br/>Keycloak PKCE · TokenHub 호출"]
    end

    UI["브라우저"]
    KC["Keycloak :8085"]
    TH["TokenHub<br/>(사내 LLM 게이트웨이)"]

    DevPay --> Extract
    DevIde --> Extract
    LocalMongo --> Extract
    Extract --> Staging --> Dbt --> Mart
    Mart --> MCP
    Web -->|"TLS · NetworkPolicy로<br/>이 경로만 허용"| MCP
    UI --> Web
    Web <-->|"Auth Code + PKCE"| KC
    MCP -->|"JWKS 검증"| KC
    Web <-->|"x-client-id"| TH

    style Dbt fill:#1f2d1f,stroke:#61af6c
    style MCP fill:#1f2d3d,stroke:#61afef
```

### 포트 배정 (기존 POC와 충돌 없음)

| 서비스 | 포트 | 기존 사용 중 |
|---|---|---|
| 로컬 Mongo | 27021 | 27018~27020 |
| Postgres | 55436 | 55432~55435 |
| Airflow | 8084 | 8081~8083 |
| Keycloak | 8085 | 8082 |
| MCP 서버 | 8091 | 8090 |
| 웹 채팅 | 3001 | 3000 |

---

## 3. 데이터 파이프라인

### 3-1. Extract: 화이트리스트 방식

**핵심 원칙: 필요한 필드만 명시적으로 나열해서 읽는다.** 블랙리스트(위험한 것만 제외)가 아니라
화이트리스트여야 하는 이유는, 나중에 원본에 새 민감 필드가 추가돼도 자동으로 유입되지 않기
때문이다.

MongoDB projection 단계에서부터 제한하므로, **토큰/비밀번호는 애플리케이션 메모리에조차 올라오지
않는다.**

```python
USERS_PROJECTION = {
    "id": 1, "name": 1, "email": 1,
    "signup_date": 1, "last_login_date": 1, "state": 1, "level": 1,
    # google_token, githubAccessToken, pw, image 는 의도적으로 제외 —
    # 새 필드가 원본에 추가돼도 여기 없으면 절대 안 들어온다
}
```

| 컬렉션 | 소스 | 적재 필드 |
|---|---|---|
| `pay_logs` | dev goorm_pay | userId, productId, productOwner, status, statusCode, totalPayAmount, unit, serviceType, createdAt, updatedAt |
| `products` | dev goorm_pay | id/product_id, name/product_name, price/product_price, serviceType/service_type, pricingType/pricing_type (v2/레거시 정규화) |
| `users` | dev goorm_ide | id, name, email, signup_date, last_login_date, state, level |
| `lectures` | dev goorm_ide | index, id, subject, type, contentsType, origin_channel_index, is_started, create_time |

**dev는 읽기 전용.** 테스트 데이터는 로컬 Mongo(:27021)에 넣고, extract가 양쪽을 읽어 staging에
합친다. staging의 모든 테이블에 `source_env` 컬럼(`dev` | `local_test`)을 둬서 어느 쪽에서 온
데이터인지 항상 구분 가능하게 한다.

### 3-2. 테스트 데이터 (로컬 Mongo)

dev에 없어서 검증이 불가능한 케이스를 로컬에 만든다:

| 테스트 케이스 | 검증 목적 |
|---|---|
| `serviceType='ide'`인 결제 (dev는 전부 `edu`) | 강의와 매칭 안 되는 결제가 파이프라인을 깨뜨리지 않고, `dim_lecture` 조인 시 정상적으로 미매칭 처리되는지 |
| `productOwner`가 null인 결제 | null 판매자 처리 (조인에서 조용히 누락되지 않는지) |
| 환불(`CANCEL`) 후 같은 강의 재구매 | 매출 집계 시 `status` 필터가 제대로 동작하는지 |
| 같은 강의를 여러 명이 구매 | 집계/GROUP BY 정확성 |
| `users.id`가 중복인 사용자의 결제 | dedup이 없으면 매출이 2배로 뻥튀기되는 것을 재현하고, dedup 후 정상이 되는지 |

마지막 케이스는 1-4에서 실측한 실제 버그를 로컬에서 의도적으로 재현하는 것으로, dedup 로직이
진짜 효과가 있는지 증명하는 회귀 테스트가 된다.

### 3-3. dbt: 정직한 이름으로 개명 + dedup

**staging 모델**은 원본 이름 그대로 두고(추적성), **mart 모델**에서 개명한다.

| staging | mart | 근거 |
|---|---|---|
| `raw_lectures.index` | `dim_lecture.lecture_id` | 진짜 강의 식별자 |
| `raw_lectures.id` | `dim_lecture.owner_user_id` | 실제로는 강사 userId |
| `raw_lectures.subject` | `dim_lecture.lecture_title` | |
| `raw_pay_logs.productId` | `fact_purchase.lecture_id` | 조인 상대와 같은 이름으로 |
| `raw_pay_logs.userId` | `fact_purchase.buyer_user_id` | |
| `raw_pay_logs.productOwner` | `fact_purchase.seller_user_id` | |
| `raw_users.id` | `dim_user.user_id` | |

개명 후에는 **LLM이 아무 문서도 안 읽고 자연스럽게 쓰는 SQL이 정답**이 된다:

```sql
FROM mart.fact_purchase p
JOIN mart.dim_lecture l ON p.lecture_id = l.lecture_id   -- 같은 이름끼리 = 정답
JOIN mart.dim_user   u ON p.buyer_user_id = u.user_id
```

**`dim_user` dedup**: `users.id` 중복이 실재하므로, `last_login_date` 최신 1건만 남긴다
(`ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY last_login_date DESC NULLS LAST)`).
dbt의 `unique` 테스트를 `dim_user.user_id`에 걸어 **dedup이 깨지면 즉시 실패**하게 한다.

**mart에 만들지 않는 것**: `dim_product`. 근거는 1-3 참고 — 조인이 0건이라 있으면 오히려 해롭다.

---

## 4. LLM에게 맥락을 주는 2계층 전략

### 계층 1 (구조): 개명 — 문서를 안 읽어도 맞게

3-3에서 설명. 이게 1차 방어선이며, LLM의 협조가 필요 없다는 점이 핵심이다.

### 계층 2 (업무 맥락): `get_schema_guide` MCP 도구

구조로 표현할 수 없는 것만 담는다:

- 각 테이블/컬럼의 업무적 의미
- **조인 맵** (개명했어도 명시적으로 한 번 더)
- `status='COMPLETE'`만 실매출, `CANCEL`은 환불 — 매출 집계 시 필터 필수
- `products`를 mart에 두지 않은 이유 (LLM이 "상품 테이블 없나요?" 물을 때 답이 됨)
- `source_env` 컬럼으로 dev/테스트 데이터 구분하는 법
- userId 형식이 여러 가지라 형식 파싱 금지

**가이드가 낡는 것을 막는 장치**: 가이드에 언급된 모든 `테이블.컬럼`이 실제 `information_schema`에
존재하는지 검증하는 자동 테스트를 둔다. 컬럼명을 바꾸고 가이드를 안 고치면 테스트가 깨진다.
문서와 코드가 따로 노는 전형적 문제를 구조적으로 막는다.

---

## 5. 인증 강화

### 5-1. 토큰 수신자(`aud`) 검증 — 기존 실제 구멍

3차 POC의 `verifyToken`은 `issuer`와 서명만 검증하고 `audience`를 안 본다. 즉 **realm 안의 아무
클라이언트용 토큰이나 MCP 서버에서 통과**한다(웹채팅용 토큰으로 MCP 직접 호출 가능).

→ Keycloak에 audience mapper를 추가해 MCP용 토큰에 `aud: mcp-server`를 넣고, MCP 서버가
`audience` 옵션으로 검증한다.

### 5-2. 토큰 수명 단축

액세스 토큰 수명을 5분으로 줄인다. Keycloak에 토큰 폐기(revocation) 즉시 반영 기능이 없으므로,
**노출 창(window)을 줄이는 것이 현실적인 완화책**이다. 웹 채팅은 이미 refresh token으로 자동
갱신하므로 사용자 체감 영향 없음.

이건 완전한 해결이 아니라 완화다 — 진짜 즉시 폐기가 필요하면 매 요청마다 Keycloak
introspection을 호출해야 하고, 그건 지연시간과 Keycloak 부하를 늘린다. POC 스코프에서는
트레이드오프를 문서화하고 짧은 수명을 택한다.

### 5-3. 서비스 간 통신

- MCP 서버를 **ClusterIP로만** 노출 (Ingress 없음) → 클러스터 외부에서 직접 접근 불가
- **NetworkPolicy**로 웹 채팅 Pod에서 오는 트래픽만 허용
- 그 구간도 **자체 서명 인증서로 TLS** 적용 (인증서는 k8s Secret으로 주입)

개발자가 직접 MCP를 테스트할 때는 `kubectl port-forward`를 쓴다.

### 5-4. 시크릿 관리

`.env` 평문 대신 k8s Secret으로 주입한다. 로컬 개발 편의를 위해 `.env`도 계속 지원하되,
k8s 매니페스트에는 실제 값이 들어가지 않도록 `Secret` 템플릿(`*.example`)만 커밋한다.

---

## 6. k8s 배포 범위

**배포 대상**: MCP 서버, 웹 채팅 백엔드(+정적 UI)
**배포 대상 아님**: Postgres, Keycloak, Airflow, Mongo — docker-compose 유지

이유: "앱이 k8s에서 뜨고 서로 통신하며 시크릿/네트워크 정책이 동작하는가"를 검증하는 게 목적이고,
상태 저장 컴포넌트(StatefulSet/PVC)까지 k8s로 옮기면 그것만으로 POC 하나 분량이 된다.

**k8s 런타임**: Docker Desktop 내장 Kubernetes를 기준으로 한다(개발 머신에 Docker Desktop이
이미 있으므로 추가 설치 불필요).

**k8s Pod → 호스트의 docker-compose 서비스 접근**: `host.docker.internal`을 쓴다. Docker
Desktop k8s에서 이 DNS 이름이 호스트를 가리키므로, Pod의 환경변수를
`POSTGRES_HOST=host.docker.internal`, `KEYCLOAK_BASE_URL=http://host.docker.internal:8085`로
주입한다. kind/minikube를 쓸 경우 이 값만 바꾸면 되도록 ConfigMap으로 분리하고, README에
대안(`kind`는 `host.docker.internal` 미지원 → `extraPortMappings` 또는 호스트 IP 직접 지정)을
명시한다.

---

## 7. 에러 처리

기존 POC의 정책을 승계하되, 이번에 새로 생기는 실패 유형을 추가한다:

| 상황 | 처리 |
|---|---|
| dev Mongo 연결 실패 | extract 태스크 실패, Airflow에서 재시도 |
| 화이트리스트에 없는 필드 요청 | 애초에 읽지 않으므로 발생 불가 |
| `dim_user` 중복 발생 | dbt `unique` 테스트 실패 → 파이프라인 중단 |
| 스키마 가이드가 실제 스키마와 불일치 | 전용 테스트 실패 |
| MCP 토큰 `aud` 불일치 | 403 |
| MCP 토큰 만료 | 401 → 웹 채팅이 refresh 후 재시도 |
| MCP tool 에러(권한 거부 등) | 정상 tool 결과로 LLM에 전달(4차 POC 정책 승계) |
| TokenHub 실패 | 502, 상세는 서버 로그에만 |

---

## 8. 테스트 범위

1~5차와 동일하게 smoke-level. 단, 이번 POC의 핵심 주장을 실제로 검증하는 테스트는 반드시 포함:

- **조인 정확성**: `fact_purchase` → `dim_lecture` 조인이 실제로 19건 매칭되는지 (0건이면 실패)
- **dedup**: `dim_user.user_id` 유일성 (dbt `unique` 테스트)
- **화이트리스트**: `raw_users`/`dim_user`에 `google_token`, `githubAccessToken`, `pw` 컬럼이
  **존재하지 않는지** 검증
- **스키마 가이드 최신성**: 가이드가 언급한 모든 테이블/컬럼이 실제 DB에 존재하는지
- **`aud` 검증**: 다른 클라이언트용 토큰으로 MCP 호출 시 거부되는지
- **role 권한**: `mart-viewer`가 `fact_purchase` 조회 시 거부되는지 (3차 POC에서 검증한 것 재확인)
- **k8s**: 두 Pod가 뜨고, 웹채팅→MCP 통신이 되며, 외부에서 MCP 직접 접근은 안 되는지

---

## 9. 1~5차 POC와의 관계

`06-poc/`는 기존 POC들을 **복사해서 통합**한다(런타임 의존 아님). 06이 독립적으로 완결되며,
기존 POC 디렉터리는 각 단계의 기록으로 그대로 보존한다.

| 출처 | 가져오는 것 |
|---|---|
| 02-airflow-poc | Airflow docker-compose, DAG 구조, extract 패턴 |
| 03-mcp-poc | MCP 서버(TS), Keycloak realm, role별 Postgres 권한, 감사 로그 |
| 04-web-chat-poc | 웹 채팅 백엔드, TokenHub 클라이언트, MCP 브릿지, PKCE 로그인 |
| 05-dbt-poc | dbt 프로젝트 구조, Cosmos 통합, incremental 패턴(lookback 포함) |

---

## 10. 알려진 스코프 한계

- 토큰 즉시 폐기 불가 (5분 수명으로 완화, 5-2 참고)
- Postgres/Keycloak/Airflow는 k8s 미배포
- mTLS 아님 — 자체 서명 TLS + NetworkPolicy 조합
- `dim_product` 없음 (의도적, 1-3 참고). 향후 `products`와 매칭되는 결제가 dev에 생기면 재검토
- 스키마 가이드는 사람이 작성 — 자동 생성이 아니라 최신성 테스트로만 보호
- dev 데이터 20건 규모라 성능 특성은 검증 불가
