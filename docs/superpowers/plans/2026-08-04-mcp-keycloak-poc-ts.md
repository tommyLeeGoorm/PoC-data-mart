# 3차 POC: MCP 서버 쿼리 + Keycloak 인증/인가 (TypeScript/Node, `03-mcp-poc/`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `docs/superpowers/plans/2026-08-04-mcp-keycloak-poc.md`(Python 버전)와 동일한 설계를 TypeScript/Node로 구현한다. `mart.fact_purchase`/`mart.dim_product`를 MCP 서버를 통해 자유 SQL로 조회하되, Keycloak 발급 토큰으로 인증하고 토큰의 role에 따라 Postgres 자체 권한으로 조회 범위를 강제하며, 모든 시도를 감사 로그에 남긴다.

**Architecture:** MCP 클라이언트 → (Bearer JWT) → Hono 기반 MCP HTTP 서버(`@modelcontextprotocol/hono` + `@modelcontextprotocol/server`) → 인증 미들웨어(Keycloak JWKS로 서명 검증, role 추출, `AsyncLocalStorage`로 tool 핸들러에 전파) → SQL 가드(`SELECT`만 허용) → role별 Postgres 커넥션(`mart_reader_engineer`/`mart_reader_viewer`) → 쿼리 실행 → 감사 로그 기록 → 결과 반환.

**Tech Stack:** Node.js 20+, TypeScript, `npm`, `@modelcontextprotocol/server`+`@modelcontextprotocol/hono`(공식 MCP TypeScript SDK, https://github.com/modelcontextprotocol/typescript-sdk), `hono`+`@hono/node-server`, `zod`, `jsonwebtoken`+`jwks-rsa`, `pg`, `node-pg-migrate`, `vitest`, Docker Compose(Postgres + Keycloak, 이미 Task 1로 완료됨).

## 배경 — 이전 계획과의 관계

이 플랜은 `docs/superpowers/plans/2026-08-04-mcp-keycloak-poc.md`(Python 버전)를 대체한다. 그 플랜의 Task 1(docker-compose.yml, Keycloak realm 설정)은 언어와 무관한 인프라라 **그대로 유지**되며 이미 완료/리뷰됨(커밋 `fb54b92`, 이후 Task 4에서 `realm-export.json`에 `firstName`/`lastName` 보완, 커밋 `2ac4eac`). Python으로 작성됐던 Task 2~6(Alembic 스키마, `db.py`, `auth.py`, `sql_guard.py`, `audit.py`)은 제거됐고(커밋 `132e0c5`), 이 플랜이 동일한 기능을 TypeScript로 재구현한다. 설계 스펙(`docs/superpowers/specs/2026-08-04-mcp-keycloak-poc-design.md`)의 아키텍처/데이터 흐름/에러 처리/보안 정책은 언어와 무관하게 그대로 유효하다.

## Global Constraints

- `01-script-PoC/`, `02-airflow-poc/` 둘 다 이 작업으로 **한 줄도 수정하지 않는다**.
- `03-mcp-poc/docker-compose.yml`, `03-mcp-poc/keycloak/realm-export.json`, `03-mcp-poc/.env`/`.env.example`/`.gitignore`는 **이미 완료되어 있다 — 수정하지 않는다** (Postgres 55434 포트, Keycloak 8082 포트, realm `mart-poc`, role `mart-engineer`/`mart-viewer`, 유저 `engineer1`/`viewer1`).
- 데이터 소스: 2차 POC와 스키마 정의만 유사하되 데이터베이스는 공유하지 않는다(완전 독립).
- MCP 배포는 원격 HTTP(Streamable HTTP, stateless) — stdio 아님. 요청마다 Keycloak 토큰을 검증한다.
- 쿼리는 `SELECT`만 허용 — 앱 레벨 가드 + Postgres role 권한의 이중 방어.
- Role 매핑: Keycloak realm role `mart-engineer` → Postgres role `mart_reader_engineer`(mart 스키마 전체 SELECT), `mart-viewer` → `mart_reader_viewer`(`mart.dim_product`만 SELECT).
- 모든 쿼리 시도(성공/거부 무관, 인가 실패 포함)를 `mart.query_audit_log`에 기록한다. 인증 자체가 실패한 요청(401)은 기록하지 않는다.
- 개인정보 보호는 사후 감사로만 대응한다 — SQL 패턴 기반 구조적 차단은 범위 밖.
- 테스트는 smoke-level만 (1차/2차/Python판 3차 POC와 동일 원칙, TDD 강제/커버리지 요구 없음).
- 패키지 매니저는 `npm`. TypeScript는 strict 모드.
- 이 플랜의 코드는 실제 npm 레지스트리에 있는 최신 패키지 버전을 가정하고 작성됐다. 만약 실제 설치된 패키지의 API가 플랜의 코드와 다르면(빠르게 변화하는 SDK이므로 가능성 있음), 구현자는 실제 동작에 맞게 고쳐 진행하고 리포트에 그 편차를 명확히 기록한다 — 이전 태스크들(Task 1의 헬스체크, Task 4의 Keycloak User Profile 이슈)에서도 이런 "브리프 가정 vs 실제 동작" 편차가 실제로 있었고 정상적으로 처리됐다.

---

## File Structure

```
03-mcp-poc/
├── docker-compose.yml            (완료됨, 수정 안 함)
├── keycloak/realm-export.json    (완료됨, 수정 안 함)
├── .env.example / .env / .gitignore  (완료됨, 이번 플랜에서 Node용 값만 추가)
├── package.json
├── tsconfig.json
├── vitest.config.ts
├── migrations/                     (node-pg-migrate, CommonJS 형식)
│   ├── 1735900000000_initial-schema.cjs
│   └── 1735900001000_role-separation.cjs
├── src/
│   ├── db.ts              (role별 Postgres Pool)
│   ├── auth.ts             (Keycloak JWT 검증 + role 추출 + role→DB role 매핑)
│   ├── sqlGuard.ts          (SELECT-only 검증)
│   ├── audit.ts             (query_audit_log 기록)
│   ├── tools.ts             (queryMart / listMartTables)
│   ├── server.ts            (McpServer 빌더 + AsyncLocalStorage 컨텍스트)
│   └── app.ts               (Hono app: 인증 미들웨어 + MCP 라우트 + 서버 기동)
├── seed/
│   └── seedMartData.ts
└── tests/
    ├── setup.ts              (vitest 전역 env 세팅)
    ├── db.test.ts
    ├── seed.test.ts
    ├── auth.test.ts
    ├── sqlGuard.test.ts
    ├── audit.test.ts
    ├── tools.test.ts
    └── e2e.test.ts
```

---

### Task 1: 프로젝트 스캐폴딩 (package.json, tsconfig, vitest, node-pg-migrate 설정)

**Files:**
- Create: `03-mcp-poc/package.json`
- Create: `03-mcp-poc/tsconfig.json`
- Create: `03-mcp-poc/vitest.config.ts`
- Create: `03-mcp-poc/tests/setup.ts`

**Interfaces:**
- Produces: `npm run <script>` 진입점들 (`build`, `test`, `migrate`, `seed`, `dev`). vitest가 `tests/setup.ts`를 전역 setup으로 로드해서 모든 테스트에 필요한 환경변수를 세팅한다.

- [ ] **Step 1: `package.json` 작성**

```json
{
  "name": "mcp-keycloak-poc",
  "version": "0.1.0",
  "private": true,
  "type": "module",
  "scripts": {
    "build": "tsc",
    "test": "vitest run",
    "migrate": "node-pg-migrate up -m migrations --envPath .env",
    "seed": "tsx seed/seedMartData.ts",
    "dev": "tsx watch src/app.ts",
    "start": "node dist/app.js"
  },
  "dependencies": {
    "@modelcontextprotocol/server": "latest",
    "@modelcontextprotocol/hono": "latest",
    "@hono/node-server": "latest",
    "hono": "latest",
    "zod": "latest",
    "jsonwebtoken": "latest",
    "jwks-rsa": "latest",
    "pg": "latest",
    "dotenv": "latest"
  },
  "devDependencies": {
    "typescript": "latest",
    "tsx": "latest",
    "vitest": "latest",
    "node-pg-migrate": "latest",
    "@types/node": "latest",
    "@types/jsonwebtoken": "latest",
    "@types/pg": "latest"
  }
}
```

- [ ] **Step 2: `tsconfig.json` 작성**

```json
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "outDir": "dist",
    "rootDir": ".",
    "strict": true,
    "esModuleInterop": true,
    "skipLibCheck": true,
    "resolveJsonModule": true,
    "declaration": false
  },
  "include": ["src/**/*.ts", "seed/**/*.ts", "tests/**/*.ts"]
}
```

- [ ] **Step 3: `vitest.config.ts` 작성**

```typescript
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    setupFiles: ["./tests/setup.ts"],
    globals: true,
    testTimeout: 15000,
    fileParallelism: false,
  },
});
```

`fileParallelism: false`로 두는 이유: 여러 테스트 파일이 같은 Postgres 테이블(`mart.fact_purchase` 등)을 TRUNCATE하면서 공유하므로, 병렬 실행하면 서로 데이터를 지워버릴 수 있다 — 2차 POC의 pytest도 이런 공유 상태 문제가 없도록 각 테스트가 fixture로 매번 TRUNCATE하는 전제였는데, 여기서는 파일 간 순차 실행으로 그 전제를 보장한다.

- [ ] **Step 4: `tests/setup.ts` 작성**

```typescript
import { config } from "dotenv";
import path from "node:path";

config({ path: path.resolve(process.cwd(), ".env") });

process.env.POSTGRES_DSN ??= "postgresql://poc:poc@localhost:55434/mart_poc";
process.env.KEYCLOAK_ISSUER ??= "http://localhost:8082/realms/mart-poc";
process.env.KEYCLOAK_JWKS_URL ??=
  "http://localhost:8082/realms/mart-poc/protocol/openid-connect/certs";
process.env.KEYCLOAK_TOKEN_URL ??=
  "http://localhost:8082/realms/mart-poc/protocol/openid-connect/token";
process.env.KEYCLOAK_CLIENT_ID ??= "mcp-server";
```

- [ ] **Step 5: 의존성 설치 확인**

Run: `cd 03-mcp-poc && npm install`
Expected: 에러 없이 `node_modules/`와 `package-lock.json` 생성. `@modelcontextprotocol/server`/`@modelcontextprotocol/hono` 패키지가 실제로 npm에 존재하지 않거나 이름이 다르다면(SDK가 빠르게 바뀌므로), `npm search @modelcontextprotocol` 또는 https://github.com/modelcontextprotocol/typescript-sdk 의 최신 `README.md`/`examples/`를 확인해서 정확한 패키지명으로 바꿔 진행하고, 그 편차를 리포트에 기록한다.

Run: `npx tsc --noEmit`
Expected: 에러 없음 (아직 소스 파일이 없으니 아무것도 컴파일할 게 없어 통과).

- [ ] **Step 6: Commit**

```bash
git add 03-mcp-poc/package.json 03-mcp-poc/package-lock.json 03-mcp-poc/tsconfig.json \
        03-mcp-poc/vitest.config.ts 03-mcp-poc/tests/setup.ts
git commit -m "feat: scaffold TypeScript/Node project for 03-mcp-poc"
```

---

### Task 2: Mart 스키마 (node-pg-migrate — fact_purchase, dim_product, query_audit_log, role 분리)

**Files:**
- Create: `03-mcp-poc/migrations/1735900000000_initial-schema.cjs`
- Create: `03-mcp-poc/migrations/1735900001000_role-separation.cjs`

**Interfaces:**
- Produces: `mart.fact_purchase`, `mart.dim_product`, `mart.query_audit_log` 테이블. `mart_reader_engineer`(mart 전체 SELECT), `mart_reader_viewer`(`dim_product`만 SELECT) role. (Python판 Task 2와 동일한 스키마 — 컬럼명/타입 그대로 재현)

- [ ] **Step 1: `migrations/1735900000000_initial-schema.cjs` 작성**

```javascript
exports.up = (pgm) => {
  pgm.createSchema("mart", { ifNotExists: true });

  pgm.createTable(
    { schema: "mart", name: "fact_purchase" },
    {
      id: { type: "text", primaryKey: true },
      user_id: { type: "text", notNull: true },
      product_id: { type: "text", notNull: true },
      status: { type: "text", notNull: true },
      amount: { type: "numeric", notNull: true },
      currency: { type: "text" },
      purchased_at: { type: "timestamptz", notNull: true },
    }
  );
  pgm.createIndex({ schema: "mart", name: "fact_purchase" }, "user_id", {
    name: "ix_fact_purchase_user_id",
  });

  pgm.createTable(
    { schema: "mart", name: "dim_product" },
    {
      id: { type: "text", primaryKey: true },
      product_code: { type: "text", notNull: true },
      name: { type: "text" },
      service_type: { type: "text" },
      price: { type: "numeric" },
      discounted_price: { type: "numeric" },
      pricing_type: { type: "text" },
      currency: { type: "text" },
    }
  );
  pgm.createIndex({ schema: "mart", name: "dim_product" }, "product_code", {
    name: "ix_dim_product_product_code",
  });

  pgm.createTable(
    { schema: "mart", name: "query_audit_log" },
    {
      id: "id",
      user_email: { type: "text", notNull: true },
      role_used: { type: "text", notNull: true },
      sql_text: { type: "text", notNull: true },
      row_count: { type: "integer" },
      status: { type: "text", notNull: true },
      executed_at: {
        type: "timestamptz",
        notNull: true,
        default: pgm.func("now()"),
      },
    }
  );
  pgm.createIndex(
    { schema: "mart", name: "query_audit_log" },
    "user_email",
    { name: "ix_query_audit_log_user_email" }
  );
};

exports.down = (pgm) => {
  pgm.dropTable({ schema: "mart", name: "query_audit_log" });
  pgm.dropTable({ schema: "mart", name: "dim_product" });
  pgm.dropTable({ schema: "mart", name: "fact_purchase" });
  pgm.dropSchema("mart", { cascade: true });
};
```

`id: "id"`는 node-pg-migrate의 shorthand로, `serial primary key` 컬럼(`mart.query_audit_log_id_seq` 시퀀스 포함)을 만든다 — Python판 Alembic의 `sa.Integer, primary_key=True, autoincrement=True`와 동일한 결과.

- [ ] **Step 2: `migrations/1735900001000_role-separation.cjs` 작성**

```javascript
exports.up = (pgm) => {
  const engineerPassword =
    process.env.MART_READER_ENGINEER_PASSWORD || "mart_reader_engineer_pw";
  const viewerPassword =
    process.env.MART_READER_VIEWER_PASSWORD || "mart_reader_viewer_pw";

  pgm.sql(
    `CREATE ROLE mart_reader_engineer LOGIN PASSWORD '${engineerPassword}'`
  );
  pgm.sql(`CREATE ROLE mart_reader_viewer LOGIN PASSWORD '${viewerPassword}'`);

  pgm.sql("GRANT USAGE ON SCHEMA mart TO mart_reader_engineer");
  pgm.sql(
    "GRANT SELECT ON mart.fact_purchase, mart.dim_product TO mart_reader_engineer"
  );

  pgm.sql("GRANT USAGE ON SCHEMA mart TO mart_reader_viewer");
  pgm.sql("GRANT SELECT ON mart.dim_product TO mart_reader_viewer");
};

exports.down = (pgm) => {
  pgm.sql("DROP OWNED BY mart_reader_engineer");
  pgm.sql("DROP OWNED BY mart_reader_viewer");
  pgm.sql("DROP ROLE IF EXISTS mart_reader_engineer");
  pgm.sql("DROP ROLE IF EXISTS mart_reader_viewer");
};
```

- [ ] **Step 3: 마이그레이션 적용 후 확인**

Run: `cd 03-mcp-poc && npm run migrate`
Expected: 에러 없이 두 마이그레이션 모두 적용됨. (`.env`에 `MART_READER_ENGINEER_PASSWORD`/`MART_READER_VIEWER_PASSWORD`가 이미 있다 — 없다면 Python판 Task 1에서 만든 `.env`를 확인)

Run: `docker compose exec postgres psql -U poc -d mart_poc -c "\dt mart.*"` 그리고 `"\du"`
Expected: 3개 테이블, `mart_reader_engineer`/`mart_reader_viewer` role 존재.

Run:
```bash
PGPASSWORD=mart_reader_viewer_pw docker compose exec -e PGPASSWORD postgres psql -U mart_reader_viewer -d mart_poc -c "SELECT * FROM mart.fact_purchase;"
```
Expected: `permission denied for table fact_purchase`.

- [ ] **Step 4: Commit**

```bash
git add 03-mcp-poc/migrations
git commit -m "feat: add mart schema migrations (fact_purchase/dim_product/query_audit_log + role separation)"
```

---

### Task 3: `src/db.ts` + Seed 스크립트

**Files:**
- Create: `03-mcp-poc/src/db.ts`
- Create: `03-mcp-poc/seed/seedMartData.ts`
- Create: `03-mcp-poc/tests/db.test.ts`
- Create: `03-mcp-poc/tests/seed.test.ts`

**Interfaces:**
- Produces: `getPgPool(role: "poc" | "mart_reader_engineer" | "mart_reader_viewer") -> pg.Pool` (role별 커넥션 풀, 이후 태스크들이 재사용). `seed(): Promise<void>` — `mart.fact_purchase`/`mart.dim_product`를 샘플 데이터로 채운다.

- [ ] **Step 1: `src/db.ts` 작성**

```typescript
import { Pool } from "pg";

type Role = "poc" | "mart_reader_engineer" | "mart_reader_viewer";

const ROLE_CREDENTIALS: Record<Role, { user: string; password: string }> = {
  poc: { user: "poc", password: "poc" },
  mart_reader_engineer: {
    user: "mart_reader_engineer",
    password:
      process.env.MART_READER_ENGINEER_PASSWORD || "mart_reader_engineer_pw",
  },
  mart_reader_viewer: {
    user: "mart_reader_viewer",
    password:
      process.env.MART_READER_VIEWER_PASSWORD || "mart_reader_viewer_pw",
  },
};

const pools = new Map<Role, Pool>();

export function getPgPool(role: Role = "poc"): Pool {
  const existing = pools.get(role);
  if (existing) return existing;

  const baseDsn = process.env.POSTGRES_DSN!;
  const { user, password } = ROLE_CREDENTIALS[role];
  // baseDsn 형식: postgresql://poc:poc@localhost:55434/mart_poc
  // user:password 부분만 role에 맞게 교체하고 host/port/db는 그대로 유지한다.
  const afterAt = baseDsn.split("@", 2)[1];
  const dsn = `postgresql://${user}:${password}@${afterAt}`;

  const pool = new Pool({ connectionString: dsn });
  pools.set(role, pool);
  return pool;
}

export async function closeAllPools(): Promise<void> {
  await Promise.all([...pools.values()].map((pool) => pool.end()));
  pools.clear();
}
```

- [ ] **Step 2: `tests/db.test.ts` 작성**

```typescript
import { describe, expect, it, afterAll } from "vitest";
import { closeAllPools, getPgPool } from "../src/db.js";

describe("getPgPool", () => {
  it("connects successfully as the poc role", async () => {
    const pool = getPgPool("poc");
    const result = await pool.query("SELECT 1 AS one");
    expect(result.rows[0].one).toBe(1);
  });

  afterAll(async () => {
    await closeAllPools();
  });
});
```

- [ ] **Step 3: `seed/seedMartData.ts` 작성**

```typescript
import { config } from "dotenv";
import path from "node:path";
import { getPgPool } from "../src/db.js";

config({ path: path.resolve(process.cwd(), ".env") });

const T0 = "2026-07-01T00:00:00Z";
const T1 = "2026-07-02T00:00:00Z";

export const FACT_PURCHASE = [
  { id: "pl1", user_id: "u1_google", product_id: "lec_seed_1", status: "COMPLETE", amount: 19950, currency: "krw", purchased_at: T0 },
  { id: "pl2", user_id: "u1_google", product_id: "lec_seed_2", status: "COMPLETE", amount: 100, currency: "KRW", purchased_at: T1 },
  { id: "pl3", user_id: "u2_google", product_id: "lec_seed_1", status: "CANCEL", amount: 10, currency: "usd", purchased_at: T1 },
];

export const DIM_PRODUCT = [
  { id: "prod_v2_1", product_code: "lec_seed_1", name: "Credit", service_type: "ide", price: 2, discounted_price: 2, pricing_type: "credit", currency: "usd" },
  { id: "prod_legacy_1", product_code: "lec_seed_2", name: "BASIC", service_type: "ide", price: 10000, discounted_price: 10000, pricing_type: "basic", currency: "krw" },
];

export async function seed(): Promise<void> {
  const pool = getPgPool("poc");
  await pool.query("TRUNCATE mart.fact_purchase, mart.dim_product");

  for (const row of FACT_PURCHASE) {
    await pool.query(
      "INSERT INTO mart.fact_purchase (id, user_id, product_id, status, amount, currency, purchased_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
      [row.id, row.user_id, row.product_id, row.status, row.amount, row.currency, row.purchased_at]
    );
  }
  for (const row of DIM_PRODUCT) {
    await pool.query(
      "INSERT INTO mart.dim_product (id, product_code, name, service_type, price, discounted_price, pricing_type, currency) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
      [row.id, row.product_code, row.name, row.service_type, row.price, row.discounted_price, row.pricing_type, row.currency]
    );
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  seed()
    .then(() => {
      console.log("seed complete");
      process.exit(0);
    })
    .catch((err) => {
      console.error(err);
      process.exit(1);
    });
}
```

- [ ] **Step 4: `tests/seed.test.ts` 작성**

```typescript
import { afterAll, beforeEach, describe, expect, it } from "vitest";
import { getPgPool } from "../src/db.js";
import { seed } from "../seed/seedMartData.js";

describe("seed", () => {
  beforeEach(async () => {
    const pool = getPgPool("poc");
    await pool.query(
      "TRUNCATE mart.fact_purchase, mart.dim_product, mart.query_audit_log"
    );
    await pool.query("ALTER SEQUENCE mart.query_audit_log_id_seq RESTART WITH 1");
  });

  it("creates the expected number of rows", async () => {
    await seed();

    const pool = getPgPool("poc");
    const factCount = await pool.query("SELECT count(*) FROM mart.fact_purchase");
    const dimCount = await pool.query("SELECT count(*) FROM mart.dim_product");

    expect(Number(factCount.rows[0].count)).toBe(3);
    expect(Number(dimCount.rows[0].count)).toBe(2);
  });
});
```

- [ ] **Step 5: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && npm test -- tests/db.test.ts tests/seed.test.ts`
Expected: 2개 테스트 모두 PASS.

- [ ] **Step 6: Commit**

```bash
git add 03-mcp-poc/src/db.ts 03-mcp-poc/seed/seedMartData.ts \
        03-mcp-poc/tests/db.test.ts 03-mcp-poc/tests/seed.test.ts
git commit -m "feat: add role-aware pg pool helper and mart seed data"
```

---

### Task 4: Keycloak JWT 인증 (`src/auth.ts`)

**Files:**
- Create: `03-mcp-poc/src/auth.ts`
- Create: `03-mcp-poc/tests/auth.test.ts`

**Interfaces:**
- Produces:
  - `class AuthError extends Error { statusCode: number }`
  - `verifyToken(token: string): Promise<JwtPayload>` — 실패 시 `AuthError(401)`.
  - `extractRole(claims: JwtPayload): string` — `claims.realm_access.roles`에서 `mart-engineer`/`mart-viewer` 중 하나. 없으면 `AuthError(403)`.
  - `roleToDbRole(realmRole: string): "mart_reader_engineer" | "mart_reader_viewer"`.
  - `fetchToken(username: string, password: string): Promise<string>` — 테스트 전용, Keycloak Direct Grant.

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```typescript
// 03-mcp-poc/tests/auth.test.ts
import { describe, expect, it } from "vitest";
import {
  AuthError,
  extractRole,
  fetchToken,
  roleToDbRole,
  verifyToken,
} from "../src/auth.js";

describe("auth", () => {
  it("fetches and verifies an engineer token", async () => {
    const token = await fetchToken("engineer1", "engineer1pw");

    const claims = await verifyToken(token);

    expect(claims.email).toBe("engineer1@example.com");
  });

  it("rejects a garbage token with 401", async () => {
    await expect(verifyToken("not-a-real-jwt")).rejects.toMatchObject({
      statusCode: 401,
    });
  });

  it("extracts mart-engineer role", async () => {
    const token = await fetchToken("engineer1", "engineer1pw");
    const claims = await verifyToken(token);

    expect(extractRole(claims)).toBe("mart-engineer");
  });

  it("extracts mart-viewer role", async () => {
    const token = await fetchToken("viewer1", "viewer1pw");
    const claims = await verifyToken(token);

    expect(extractRole(claims)).toBe("mart-viewer");
  });

  it("rejects claims without a known role with 403", () => {
    expect(() =>
      extractRole({
        realm_access: { roles: ["offline_access", "default-roles-mart-poc"] },
      } as any)
    ).toThrowError(
      expect.objectContaining({ statusCode: 403 } satisfies Partial<AuthError>)
    );
  });

  it("maps realm roles to db roles", () => {
    expect(roleToDbRole("mart-engineer")).toBe("mart_reader_engineer");
    expect(roleToDbRole("mart-viewer")).toBe("mart_reader_viewer");
  });
});
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 03-mcp-poc && npm test -- tests/auth.test.ts`
Expected: FAIL — `Cannot find module '../src/auth.js'`

- [ ] **Step 3: `src/auth.ts` 구현**

```typescript
import jwt, { type JwtPayload } from "jsonwebtoken";
import jwksClient from "jwks-rsa";

export class AuthError extends Error {
  statusCode: number;
  constructor(message: string, statusCode: number) {
    super(message);
    this.name = "AuthError";
    this.statusCode = statusCode;
  }
}

const ROLE_TO_DB_ROLE: Record<string, "mart_reader_engineer" | "mart_reader_viewer"> = {
  "mart-engineer": "mart_reader_engineer",
  "mart-viewer": "mart_reader_viewer",
};

function getJwksClient() {
  return jwksClient({ jwksUri: process.env.KEYCLOAK_JWKS_URL! });
}

export function verifyToken(token: string): Promise<JwtPayload> {
  const client = getJwksClient();

  const getKey: jwt.GetPublicKeyOrSecret = (header, callback) => {
    client.getSigningKey(header.kid, (err, key) => {
      if (err || !key) return callback(err ?? new Error("no signing key"));
      callback(null, key.getPublicKey());
    });
  };

  return new Promise((resolve, reject) => {
    jwt.verify(
      token,
      getKey,
      { issuer: process.env.KEYCLOAK_ISSUER, algorithms: ["RS256"] },
      (err, decoded) => {
        if (err || !decoded || typeof decoded === "string") {
          reject(new AuthError(`invalid token: ${err?.message ?? "malformed payload"}`, 401));
          return;
        }
        resolve(decoded);
      }
    );
  });
}

export function extractRole(claims: JwtPayload): string {
  const roles: string[] = (claims as any).realm_access?.roles ?? [];
  for (const role of roles) {
    if (role in ROLE_TO_DB_ROLE) return role;
  }
  throw new AuthError("no known mart role in token", 403);
}

export function roleToDbRole(realmRole: string): "mart_reader_engineer" | "mart_reader_viewer" {
  const dbRole = ROLE_TO_DB_ROLE[realmRole];
  if (!dbRole) throw new AuthError(`unknown realm role: ${realmRole}`, 403);
  return dbRole;
}

export async function fetchToken(username: string, password: string): Promise<string> {
  const response = await fetch(process.env.KEYCLOAK_TOKEN_URL!, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      client_id: process.env.KEYCLOAK_CLIENT_ID!,
      grant_type: "password",
      username,
      password,
    }),
  });
  if (!response.ok) {
    throw new Error(`token fetch failed: ${response.status} ${await response.text()}`);
  }
  const data = (await response.json()) as { access_token: string };
  return data.access_token;
}
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && npm test -- tests/auth.test.ts`
Expected: 6개 테스트 모두 PASS. (Keycloak/Postgres 컨테이너가 떠있어야 함 — `docker compose up -d`)

만약 실제 Keycloak 토큰 발급이 "Account is not fully set up" 등으로 실패하면, 이는 Python판 Task 4에서 이미 한 번 겪은 문제(Keycloak 25의 User Profile이 `firstName`/`lastName`을 요구)이며 `03-mcp-poc/keycloak/realm-export.json`에 이미 그 fix가 반영되어 있어야 한다(커밋 `2ac4eac`). 만약 아직 반영이 안 되어 있다면 `docker compose logs keycloak`으로 확인 후 `git log --oneline -- 03-mcp-poc/keycloak/realm-export.json`으로 그 커밋이 실제로 존재하는지 먼저 확인한다.

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/src/auth.ts 03-mcp-poc/tests/auth.test.ts
git commit -m "feat: add Keycloak JWT verification and role extraction"
```

---

### Task 5: SQL 가드 (`src/sqlGuard.ts`)

**Files:**
- Create: `03-mcp-poc/src/sqlGuard.ts`
- Create: `03-mcp-poc/tests/sqlGuard.test.ts`

**Interfaces:**
- Produces: `class SqlGuardError extends Error {}`, `ensureSelectOnly(sql: string): void`.

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```typescript
// 03-mcp-poc/tests/sqlGuard.test.ts
import { describe, expect, it } from "vitest";
import { SqlGuardError, ensureSelectOnly } from "../src/sqlGuard.js";

describe("ensureSelectOnly", () => {
  it("allows a plain SELECT", () => {
    expect(() => ensureSelectOnly("SELECT * FROM mart.dim_product")).not.toThrow();
  });

  it("allows lowercase select with leading whitespace", () => {
    expect(() => ensureSelectOnly("  select id from mart.fact_purchase")).not.toThrow();
  });

  it("rejects INSERT", () => {
    expect(() => ensureSelectOnly("INSERT INTO mart.dim_product (id) VALUES ('x')")).toThrow(
      SqlGuardError
    );
  });

  it("rejects DELETE", () => {
    expect(() => ensureSelectOnly("DELETE FROM mart.fact_purchase")).toThrow(SqlGuardError);
  });

  it("rejects DROP", () => {
    expect(() => ensureSelectOnly("DROP TABLE mart.fact_purchase")).toThrow(SqlGuardError);
  });

  it("rejects a stacked statement disguised behind a SELECT", () => {
    expect(() => ensureSelectOnly("SELECT 1; DROP TABLE mart.fact_purchase;")).toThrow(
      SqlGuardError
    );
  });
});
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 03-mcp-poc && npm test -- tests/sqlGuard.test.ts`
Expected: FAIL — `Cannot find module '../src/sqlGuard.js'`

- [ ] **Step 3: `src/sqlGuard.ts` 구현**

```typescript
export class SqlGuardError extends Error {}

export function ensureSelectOnly(sql: string): void {
  const stripped = sql.trim();
  if (!stripped.toLowerCase().startsWith("select")) {
    throw new SqlGuardError("only SELECT statements are allowed");
  }

  const body = stripped.endsWith(";") ? stripped.slice(0, -1) : stripped;
  if (body.includes(";")) {
    throw new SqlGuardError("multiple statements are not allowed");
  }
}
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && npm test -- tests/sqlGuard.test.ts`
Expected: 6개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/src/sqlGuard.ts 03-mcp-poc/tests/sqlGuard.test.ts
git commit -m "feat: add SELECT-only SQL guard"
```

---

### Task 6: 감사 로그 (`src/audit.ts`)

**Files:**
- Create: `03-mcp-poc/src/audit.ts`
- Create: `03-mcp-poc/tests/audit.test.ts`

**Interfaces:**
- Consumes: `src/db.ts`의 `getPgPool`
- Produces: `logQuery(userEmail: string, roleUsed: string, sqlText: string, rowCount: number | null, status: "success" | "denied" | "error"): Promise<void>` — 항상 `"poc"` role로 `mart.query_audit_log`에 기록.

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```typescript
// 03-mcp-poc/tests/audit.test.ts
import { beforeEach, describe, expect, it } from "vitest";
import { getPgPool } from "../src/db.js";
import { logQuery } from "../src/audit.js";

describe("logQuery", () => {
  beforeEach(async () => {
    const pool = getPgPool("poc");
    await pool.query("TRUNCATE mart.query_audit_log");
  });

  it("records a success entry", async () => {
    await logQuery("engineer1@example.com", "mart_reader_engineer", "SELECT 1", 1, "success");

    const pool = getPgPool("poc");
    const result = await pool.query("SELECT * FROM mart.query_audit_log");
    const row = result.rows[0];

    expect(row.user_email).toBe("engineer1@example.com");
    expect(row.role_used).toBe("mart_reader_engineer");
    expect(row.sql_text).toBe("SELECT 1");
    expect(row.row_count).toBe(1);
    expect(row.status).toBe("success");
  });

  it("records a denied entry with null row_count", async () => {
    await logQuery(
      "viewer1@example.com",
      "mart_reader_viewer",
      "SELECT * FROM mart.fact_purchase",
      null,
      "denied"
    );

    const pool = getPgPool("poc");
    const result = await pool.query("SELECT * FROM mart.query_audit_log");
    const row = result.rows[0];

    expect(row.status).toBe("denied");
    expect(row.row_count).toBeNull();
  });
});
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 03-mcp-poc && npm test -- tests/audit.test.ts`
Expected: FAIL — `Cannot find module '../src/audit.js'`

- [ ] **Step 3: `src/audit.ts` 구현**

```typescript
import { getPgPool } from "./db.js";

export type QueryStatus = "success" | "denied" | "error";

export async function logQuery(
  userEmail: string,
  roleUsed: string,
  sqlText: string,
  rowCount: number | null,
  status: QueryStatus
): Promise<void> {
  const pool = getPgPool("poc");
  await pool.query(
    "INSERT INTO mart.query_audit_log (user_email, role_used, sql_text, row_count, status) VALUES ($1, $2, $3, $4, $5)",
    [userEmail, roleUsed, sqlText, rowCount, status]
  );
}
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && npm test -- tests/audit.test.ts`
Expected: 2개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/src/audit.ts 03-mcp-poc/tests/audit.test.ts
git commit -m "feat: add query audit logging"
```

---

### Task 7: 도구 구현 (`src/tools.ts`) — queryMart, listMartTables

**Files:**
- Create: `03-mcp-poc/src/tools.ts`
- Create: `03-mcp-poc/tests/tools.test.ts`

**Interfaces:**
- Consumes: `src/db.ts`의 `getPgPool`, `src/sqlGuard.ts`의 `ensureSelectOnly`/`SqlGuardError`, `src/audit.ts`의 `logQuery`
- Produces:
  - `queryMart(sql: string, userEmail: string, dbRole: "mart_reader_engineer" | "mart_reader_viewer"): Promise<Record<string, unknown>[]>` — 가드 통과 후 `dbRole`로 접속해 실행, 감사 로그 기록 후 결과 리턴. 가드 실패/DB 에러 시 먼저 감사 로그를 남긴 뒤 예외를 던진다.
  - `listMartTables(dbRole: "mart_reader_engineer" | "mart_reader_viewer"): Promise<Record<string, unknown>[]>` — `information_schema`로 접근 가능한 `mart` 스키마 테이블/컬럼 조회 (감사 로그 기록 없음).

- [ ] **Step 1: 실패하는 테스트 먼저 작성**

```typescript
// 03-mcp-poc/tests/tools.test.ts
import { beforeEach, describe, expect, it } from "vitest";
import { getPgPool } from "../src/db.js";
import { SqlGuardError } from "../src/sqlGuard.js";
import { listMartTables, queryMart } from "../src/tools.js";
import { seed } from "../seed/seedMartData.js";

describe("tools", () => {
  beforeEach(async () => {
    const pool = getPgPool("poc");
    await pool.query("TRUNCATE mart.fact_purchase, mart.dim_product, mart.query_audit_log");
    await pool.query("ALTER SEQUENCE mart.query_audit_log_id_seq RESTART WITH 1");
    await seed();
  });

  it("lets engineer read fact_purchase", async () => {
    const rows = await queryMart(
      "SELECT id, user_id, amount FROM mart.fact_purchase ORDER BY id",
      "engineer1@example.com",
      "mart_reader_engineer"
    );

    expect(rows).toHaveLength(3);
    expect(rows[0].id).toBe("pl1");

    const pool = getPgPool("poc");
    const audit = await pool.query("SELECT * FROM mart.query_audit_log");
    expect(audit.rows[0].status).toBe("success");
    expect(audit.rows[0].row_count).toBe(3);
  });

  it("denies viewer reading fact_purchase", async () => {
    await expect(
      queryMart("SELECT * FROM mart.fact_purchase", "viewer1@example.com", "mart_reader_viewer")
    ).rejects.toThrow();

    const pool = getPgPool("poc");
    const audit = await pool.query("SELECT * FROM mart.query_audit_log");
    expect(audit.rows[0].status).toBe("error");
    expect(audit.rows[0].row_count).toBeNull();
  });

  it("lets viewer read dim_product", async () => {
    const rows = await queryMart(
      "SELECT product_code, name FROM mart.dim_product ORDER BY product_code",
      "viewer1@example.com",
      "mart_reader_viewer"
    );

    expect(rows).toHaveLength(2);
  });

  it("rejects non-SELECT before hitting the database", async () => {
    await expect(
      queryMart("DELETE FROM mart.fact_purchase", "engineer1@example.com", "mart_reader_engineer")
    ).rejects.toThrow(SqlGuardError);

    const pool = getPgPool("poc");
    const audit = await pool.query("SELECT * FROM mart.query_audit_log");
    expect(audit.rows[0].status).toBe("denied");
  });

  it("lists mart tables with columns", async () => {
    const tables = await listMartTables("mart_reader_engineer");

    const tableNames = new Set(tables.map((t) => t.table_name));
    expect(tableNames.has("fact_purchase")).toBe(true);
    expect(tableNames.has("dim_product")).toBe(true);
  });
});
```

- [ ] **Step 2: 테스트가 실패하는지 확인**

Run: `cd 03-mcp-poc && npm test -- tests/tools.test.ts`
Expected: FAIL — `Cannot find module '../src/tools.js'`

- [ ] **Step 3: `src/tools.ts` 구현**

```typescript
import { getPgPool } from "./db.js";
import { logQuery } from "./audit.js";
import { ensureSelectOnly, SqlGuardError } from "./sqlGuard.js";

const STATEMENT_TIMEOUT_MS = 10_000;
const ROW_LIMIT = 1000;

type DbRole = "mart_reader_engineer" | "mart_reader_viewer";

export async function queryMart(
  sql: string,
  userEmail: string,
  dbRole: DbRole
): Promise<Record<string, unknown>[]> {
  try {
    ensureSelectOnly(sql);
  } catch (err) {
    await logQuery(userEmail, dbRole, sql, null, "denied");
    throw err;
  }

  const pool = getPgPool(dbRole);
  const client = await pool.connect();
  try {
    await client.query(`SET statement_timeout = ${STATEMENT_TIMEOUT_MS}`);
    const result = await client.query(sql);
    const rows = result.rows.slice(0, ROW_LIMIT);
    await logQuery(userEmail, dbRole, sql, rows.length, "success");
    return rows;
  } catch (err) {
    await logQuery(userEmail, dbRole, sql, null, "error");
    throw err;
  } finally {
    client.release();
  }
}

export async function listMartTables(dbRole: DbRole): Promise<Record<string, unknown>[]> {
  const pool = getPgPool(dbRole);
  const result = await pool.query(
    "SELECT table_name, column_name, data_type FROM information_schema.columns " +
      "WHERE table_schema = 'mart' ORDER BY table_name, ordinal_position"
  );
  return result.rows;
}
```

- [ ] **Step 4: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && npm test -- tests/tools.test.ts`
Expected: 5개 테스트 모두 PASS.

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/src/tools.ts 03-mcp-poc/tests/tools.test.ts
git commit -m "feat: add queryMart and listMartTables tools with audit logging"
```

---

### Task 8: MCP Server 정의 (`src/server.ts`)

**Files:**
- Create: `03-mcp-poc/src/server.ts`

**Interfaces:**
- Consumes: `src/tools.ts`의 `queryMart`/`listMartTables`
- Produces:
  - `interface AuthedUser { email: string; realmRole: string; dbRole: "mart_reader_engineer" | "mart_reader_viewer" }`
  - `userContext: AsyncLocalStorage<AuthedUser>` — Task 9의 인증 미들웨어가 요청마다 `userContext.run(user, () => next())`로 채운다.
  - `buildServer(): McpServer` — 매 요청마다(또는 세션마다) 새 `McpServer` 인스턴스를 만드는 팩토리. `@modelcontextprotocol/server`의 `createMcpHandler`에 그대로 전달된다.

- [ ] **Step 1: `src/server.ts` 구현 (실제 통신은 Task 9에서 검증하므로, 이 태스크는 타입체크 통과로 확인)**

```typescript
import { AsyncLocalStorage } from "node:async_hooks";
import { McpServer } from "@modelcontextprotocol/server";
import * as z from "zod";
import { listMartTables, queryMart } from "./tools.js";

export interface AuthedUser {
  email: string;
  realmRole: string;
  dbRole: "mart_reader_engineer" | "mart_reader_viewer";
}

// Task 9의 인증 미들웨어가 요청마다 이 컨텍스트를 채운다 (Python판의 contextvars.ContextVar와 동일한 역할).
export const userContext = new AsyncLocalStorage<AuthedUser>();

function requireUser(): AuthedUser {
  const user = userContext.getStore();
  if (!user) {
    throw new Error("no authenticated user in context — auth middleware did not run");
  }
  return user;
}

export function buildServer(): McpServer {
  const server = new McpServer(
    { name: "mart-query-server", version: "0.1.0" },
    { capabilities: {} }
  );

  server.registerTool(
    "query_mart",
    {
      description:
        "mart 스키마(fact_purchase, dim_product)에 대해 읽기 전용 SQL SELECT 쿼리를 실행한다. " +
        "role에 따라 접근 가능한 테이블이 제한된다.",
      inputSchema: z.object({ sql: z.string().describe("실행할 SELECT SQL") }),
    },
    async ({ sql }) => {
      const user = requireUser();
      const rows = await queryMart(sql, user.email, user.dbRole);
      return { content: [{ type: "text", text: JSON.stringify(rows) }] };
    }
  );

  server.registerTool(
    "list_mart_tables",
    {
      description: "mart 스키마에서 현재 role로 접근 가능한 테이블/컬럼 목록을 조회한다.",
      inputSchema: z.object({}),
    },
    async () => {
      const user = requireUser();
      const tables = await listMartTables(user.dbRole);
      return { content: [{ type: "text", text: JSON.stringify(tables) }] };
    }
  );

  return server;
}
```

- [ ] **Step 2: 타입체크 + import 확인**

Run: `cd 03-mcp-poc && npx tsc --noEmit`
Expected: 에러 없음. `@modelcontextprotocol/server`의 `McpServer`/`registerTool` 시그니처가 이 코드와 다르면(예: `inputSchema` 대신 다른 키를 요구하거나, `registerTool`이 아닌 다른 메서드명이라면), `node_modules/@modelcontextprotocol/server`의 타입 선언(`.d.ts`)이나 https://github.com/modelcontextprotocol/typescript-sdk 의 `examples/`를 참고해서 실제 시그니처에 맞게 고치고 그 편차를 리포트에 기록한다.

Run: `cd 03-mcp-poc && node --input-type=module -e "import('./src/server.ts').then(() => console.log('ok'))" 2>&1 || npx tsx -e "import('./src/server.js').then(() => console.log('ok'))"`

(위 커맨드는 환경에 따라 동작이 다를 수 있다 — 더 간단하게는 아래로 확인)

Run: `cd 03-mcp-poc && npx tsx -e "import('./src/server.ts').then(m => { m.buildServer(); console.log('ok'); })"`
Expected: `ok` 출력.

- [ ] **Step 3: Commit**

```bash
git add 03-mcp-poc/src/server.ts
git commit -m "feat: define MCP server with query_mart/list_mart_tables tool handlers"
```

---

### Task 9: Hono App + 인증 미들웨어 + 서버 기동 (`src/app.ts`)

**Files:**
- Create: `03-mcp-poc/src/app.ts`
- Create: `03-mcp-poc/tests/e2e.test.ts`

**Interfaces:**
- Consumes: `src/server.ts`의 `buildServer`/`userContext`, `src/auth.ts`의 `verifyToken`/`extractRole`/`roleToDbRole`/`AuthError`
- Produces: `03-mcp-poc/src/app.ts`를 직접 실행하면(`npm run dev`) `PORT`(기본 8090)에서 HTTP 서버가 뜬다. `/mcp` 경로가 MCP 프로토콜 엔드포인트.

- [ ] **Step 1: `src/app.ts` 구현**

```typescript
import { config } from "dotenv";
import path from "node:path";
import { serve } from "@hono/node-server";
import { createMcpHonoApp } from "@modelcontextprotocol/hono";
import { createMcpHandler } from "@modelcontextprotocol/server";
import { AuthError, extractRole, roleToDbRole, verifyToken } from "./auth.js";
import { buildServer, userContext } from "./server.js";

config({ path: path.resolve(process.cwd(), ".env") });

const handler = createMcpHandler(buildServer);
const app = createMcpHonoApp();

app.use("/mcp", async (c, next) => {
  const authHeader = c.req.header("authorization") ?? "";
  if (!authHeader.startsWith("Bearer ")) {
    return c.json({ error: "missing bearer token" }, 401);
  }
  const token = authHeader.slice("Bearer ".length);

  try {
    const claims = await verifyToken(token);
    const realmRole = extractRole(claims);
    const dbRole = roleToDbRole(realmRole);
    const email = claims.email as string;
    return userContext.run({ email, realmRole, dbRole }, () => next());
  } catch (err) {
    if (err instanceof AuthError) {
      return c.json({ error: err.message }, err.statusCode as 401 | 403);
    }
    throw err;
  }
});

app.all("/mcp", (c) => handler.fetch(c.req.raw));

const port = Number(process.env.PORT ?? 8090);

if (import.meta.url === `file://${process.argv[1]}`) {
  serve({ fetch: app.fetch, port, hostname: "0.0.0.0" }, () => {
    console.error(`[server] listening on http://0.0.0.0:${port}/mcp`);
  });
}

export { app };
```

`import.meta.url === file://${process.argv[1]}` 가드는 이 파일이 직접 실행될 때만 서버를 띄우고, 테스트에서 `import { app }`으로 가져올 때는 서버를 자동으로 띄우지 않게 하기 위함이다 (Hono의 `app.fetch`를 직접 테스트에서 호출할 수 있음).

만약 `createMcpHandler`/`createMcpHonoApp`가 실제 패키지에서 다른 이름/시그니처로 존재한다면(SDK가 빠르게 바뀌므로 가능성 있음), `node_modules/@modelcontextprotocol/server`와 `node_modules/@modelcontextprotocol/hono`의 실제 export를 확인해서 맞게 고치고 리포트에 기록한다.

- [ ] **Step 2: end-to-end 테스트 작성**

```typescript
// 03-mcp-poc/tests/e2e.test.ts
import { beforeEach, describe, expect, it } from "vitest";
import { app } from "../src/app.js";
import { extractRole, fetchToken, roleToDbRole, verifyToken } from "../src/auth.js";
import { getPgPool } from "../src/db.js";
import { seed } from "../seed/seedMartData.js";

describe("e2e", () => {
  beforeEach(async () => {
    const pool = getPgPool("poc");
    await pool.query("TRUNCATE mart.fact_purchase, mart.dim_product, mart.query_audit_log");
    await seed();
  });

  it("rejects /mcp requests without a bearer token", async () => {
    const response = await app.request("/mcp", { method: "POST" });
    expect(response.status).toBe(401);
  });

  it("resolves a viewer token to the correct realm/db role pairing", async () => {
    const token = await fetchToken("viewer1", "viewer1pw");

    const claims = await verifyToken(token);
    const realmRole = extractRole(claims);
    const dbRole = roleToDbRole(realmRole);

    expect(realmRole).toBe("mart-viewer");
    expect(dbRole).toBe("mart_reader_viewer");
  });
});
```

(MCP 프로토콜 자체의 `tools/call` 메시지를 이 스모크 테스트에서 완전히 흉내내는 건 번거로우므로, "토큰이 없으면 401", "토큰의 role이 올바르게 매핑되는지"까지만 이 레벨에서 확인하고, 실제 도구 호출 경로는 `tests/tools.test.ts`에서 이미 커버한다 — Python판과 동일한 접근.)

- [ ] **Step 3: 테스트 실행해서 통과 확인**

Run: `cd 03-mcp-poc && npm test -- tests/e2e.test.ts`
Expected: 2개 테스트 모두 PASS.

- [ ] **Step 4: 서버를 실제로 띄워서 curl로 인증 왕복 확인**

Run:
```bash
cd 03-mcp-poc
npm run dev &
sleep 3
TOKEN=$(curl -s -d "client_id=mcp-server&grant_type=password&username=engineer1&password=engineer1pw" \
  http://localhost:8082/realms/mart-poc/protocol/openid-connect/token | node -e "let d='';process.stdin.on('data',c=>d+=c);process.stdin.on('end',()=>console.log(JSON.parse(d).access_token))")
curl -s -o /dev/null -w "%{http_code}\n" -X POST http://localhost:8090/mcp   # 토큰 없이 -> 401 기대
curl -s -o /dev/null -w "%{http_code}\n" -X POST -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" -H "Accept: application/json, text/event-stream" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' http://localhost:8090/mcp
kill %1
```
Expected: 첫 curl은 `401`. 두 번째는 인증은 통과하되(401이 아님), MCP 프로토콜 메시지 형식/버전에 따라 200 또는 400이 나올 수 있다 — 여기서 확인할 것은 "401이 아니다"(=인증 미들웨어를 통과했다)는 점이다.

- [ ] **Step 5: Commit**

```bash
git add 03-mcp-poc/src/app.ts 03-mcp-poc/tests/e2e.test.ts
git commit -m "feat: add Hono app with Keycloak auth middleware and MCP route"
```

---

### Task 10: package.json 스크립트 정리 + README

**Files:**
- Modify: `03-mcp-poc/package.json` (필요 시 `.gitignore`에 `node_modules/`, `dist/` 추가 확인)
- Create: `03-mcp-poc/README.md`

**Interfaces:**
- Consumes: 모든 이전 태스크의 함수/엔드포인트.

- [ ] **Step 1: `.gitignore`에 Node 관련 항목이 빠짐없이 있는지 확인하고 보완**

`03-mcp-poc/.gitignore`를 열어서 `node_modules/`, `dist/`가 없으면 추가한다:

```
.env
node_modules/
dist/
__pycache__/
*.pyc
.pytest_cache/
.venv/
```

(뒤의 Python 관련 줄들은 이제 안 쓰지만, 과거 이력과의 일관성을 위해 굳이 지우지 않아도 된다 — 있어도 해가 없음)

- [ ] **Step 2: `README.md` 작성**

```markdown
# 3차 POC: MCP 서버 쿼리 + Keycloak 인증/인가 (TypeScript/Node)

Keycloak으로 인증한 사용자가 MCP를 통해 `mart` 스키마(fact_purchase/dim_product)를 자유
SQL(SELECT-only)로 조회하되, role에 따라 Postgres 자체 권한으로 접근 범위가 제한되고
모든 시도가 감사 로그에 남는 구조를 검증하는 POC.

설계 스펙: `../docs/superpowers/specs/2026-08-04-mcp-keycloak-poc-design.md`
구현 계획: `../docs/superpowers/plans/2026-08-04-mcp-keycloak-poc-ts.md`
(이전 Python 버전 계획은 `../docs/superpowers/plans/2026-08-04-mcp-keycloak-poc.md`에 남아있으며,
인프라(docker-compose/Keycloak realm)만 그대로 재사용되고 애플리케이션 코드는 TypeScript로 전면 재작성됨)

## 실행

\`\`\`bash
cp .env.example .env   # 이미 되어있다면 생략
docker compose up -d    # postgres + keycloak
npm install
npm run migrate         # mart 스키마 + role 생성
npm run seed             # 샘플 데이터
npm test

# MCP 서버 기동
npm run dev
\`\`\`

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
```

- [ ] **Step 3: 전체 테스트 스위트 + 타입체크 확인**

Run: `cd 03-mcp-poc && npx tsc --noEmit && npm test`
Expected: 타입 에러 없음. 모든 테스트(db 1 + seed 1 + auth 6 + sqlGuard 6 + audit 2 + tools 5 + e2e 2 = 23개) PASS.

- [ ] **Step 4: Commit**

```bash
git add 03-mcp-poc/.gitignore 03-mcp-poc/README.md
git commit -m "docs: add README and finalize gitignore for 03-mcp-poc (TypeScript)"
```

---

## Self-Review

**Spec coverage:**
- MCP 서버(자유 SQL + list_mart_tables) → Task 8, 9
- Keycloak 인증(JWT+JWKS), role 추출, role→DB role 매핑 → Task 4
- SELECT-only 가드 → Task 5
- Postgres role 기반 인가(이중 방어) → Task 2(role 생성, Python판 재사용), Task 7(role별 커넥션)
- 감사 로그(성공/거부/에러, 인증실패는 미기록) → Task 6, 7
- 원격 HTTP 배포, Keycloak 토큰 요청마다 검증 → Task 9
- statement_timeout/row limit → Task 7
- 2차 POC와 완전 독립 → 전 태스크가 `03-mcp-poc/` 안에서만 동작
- smoke-level 테스트 → 각 태스크 2~6개 테스트, 커버리지 강제 없음
- 기존 완료된 인프라(Task 1 docker-compose/Keycloak) 재사용, 미수정 → Global Constraints에 명시

**Placeholder scan:** 전 태스크에 실제 동작 코드 포함. "TODO"/"similar to" 없음. (단, 빠르게 변화하는 SDK 특성상 "실제 API가 다르면 고쳐서 진행"이라는 안내를 Global Constraints와 Task 1/8/9에 명시적으로 남겨둠 — 이는 placeholder가 아니라, 실제로 검증 안 된 외부 패키지를 다룰 때 현실적으로 필요한 지침이다.)

**Type consistency:** `getPgPool(role)`이 Task 3에서 정의되고 Task 6, 7에서 동일 시그니처로 사용됨. `AuthError`가 Task 4에서 정의되고 Task 9의 미들웨어에서 `err.statusCode`로 일관되게 사용됨. `queryMart`/`listMartTables`의 파라미터명·타입(`DbRole` = `"mart_reader_engineer" | "mart_reader_viewer"`)이 Task 7 정의와 Task 8의 호출부에서 일치. `AuthedUser` 인터페이스가 Task 8에서 정의되고 Task 9에서 동일한 필드(`email`/`realmRole`/`dbRole`)로 채워짐.
