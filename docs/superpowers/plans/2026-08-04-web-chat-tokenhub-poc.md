# 4차 POC: 웹 채팅 UI + TokenHub + MCP(03-mcp-poc) 연동 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 비개발자가 단일 페이지 웹 채팅에서 자연어로 질문하면, 백엔드가 TokenHub(사내 LLM
게이트웨이)를 호출하고 그 tool-call을 03-mcp-poc의 MCP 서버로 실제 MCP 프로토콜 호출로 통역해
mart 데이터를 조회하는 시스템을 구축한다.

**Architecture:** Hono 기반 Node/TypeScript 백엔드가 (1) Keycloak Authorization Code+PKCE로
로그인한 사용자의 세션을 인메모리로 보관하고, (2) `/api/chat` 요청마다 03-mcp-poc의 MCP 서버에서
가져온 도구 스키마를 얹어 TokenHub를 호출하고, (3) `tool_calls`가 오면 로그인한 사용자 본인의
Keycloak 액세스 토큰으로 03-mcp-poc MCP 서버에 실제 `tools/call`을 실행해 결과를 TokenHub에
재전달한다. 프론트는 프레임워크 없는 단일 정적 HTML+JS.

**Tech Stack:** Hono, `@hono/node-server`, `@modelcontextprotocol/client`(v2.0.0, MCP TypeScript
SDK의 클라이언트 패키지), `openid-client`(v6, functional API), TypeScript, Vitest.

## Global Constraints

- 새 디렉터리 `04-web-chat-poc/`. 03-mcp-poc의 소스 코드/DB를 복사하지 않는다 — **런타임
  의존**만 한다 (docker-compose 스택 + MCP 서버가 이미 떠 있어야 동작).
- 03-mcp-poc의 파일(특히 `keycloak/realm-export.json`, `docker-compose.yml`)은 직접 수정하지
  않는다. Keycloak에 `web-chat` 클라이언트를 추가할 때는 Admin REST API로 **실행 중인** 인스턴스에
  등록한다.
- 새 Keycloak client: `clientId=web-chat`, public client, PKCE(S256) 필수,
  `standardFlowEnabled=true`, `directAccessGrantsEnabled=false`, redirect URI
  `http://localhost:3000/callback`.
- realm/role/유저는 재사용: realm `mart-poc`, role `mart-engineer`/`mart-viewer`, 유저
  `engineer1`/`engineer1pw`, `viewer1`/`viewer1pw` (03-mcp-poc `keycloak/realm-export.json` 참고).
- MCP 서버 엔드포인트: `http://127.0.0.1:8090/mcp` (03-mcp-poc 기본 포트). 도구: `query_mart(sql)`,
  `list_mart_tables()`.
- 대화 기록은 서버에 저장하지 않는다. 로그인 세션(access/refresh 토큰)은 인메모리 세션 store에
  보관, `httpOnly` 쿠키로 세션ID만 전달.
- 백엔드 포트: `3000`.
- 에러 처리: 세션 없음/만료(리프레시도 실패) → `/api/chat` 401. TokenHub 호출 실패 → 502. MCP
  `tools/call` 결과가 에러여도 정상 tool 결과로 취급해 TokenHub에 그대로 전달(백엔드가 삼키거나
  재작성하지 않음).
- 1~3차 POC와 동일하게 smoke-level 테스트만 (TDD 강제 아님, 하지만 각 태스크는 자기 검증 테스트를
  갖는다).
- 패키지 매니저는 npm, 모듈 시스템은 `"type": "module"` (ESM), 03-mcp-poc와 동일한
  `tsconfig.json`/`tsconfig.build.json` 분리 패턴(빌드 결과 경로 버그를 이미 03-mcp-poc 최종
  리뷰에서 겪었으므로 동일하게 예방).

---

## 파일 구조

```
04-web-chat-poc/
  package.json
  tsconfig.json
  tsconfig.build.json
  vitest.config.ts
  .env.example
  keycloak/
    web-chat-client.json       # Keycloak client representation (Admin API 등록용 payload)
  scripts/
    registerKeycloakClient.ts  # 실행 중인 Keycloak에 web-chat client를 멱등하게 등록
  src/
    config.ts                  # 환경변수 로더
    session.ts                 # 인메모리 세션 store + 쿠키 이름 상수
    oidc.ts                    # openid-client 래퍼: 로그인 URL 생성, 코드 교환, 리프레시
    mcpBridge.ts                # MCP tools/list → OpenAI 함수 스키마 변환 + 캐싱 + tools/call 래퍼
    tokenhub.ts                  # TokenHub chat/completions 클라이언트
    chatHandler.ts                # /api/chat 오케스트레이션 (TokenHub ↔ MCP 루프)
    app.ts                        # Hono 앱: /login, /callback, /logout, /api/chat, 정적 파일
  public/
    index.html                    # 단일 페이지 UI
    app.js                          # 로그인 버튼/채팅창 vanilla JS
  tests/
    setup.ts
    session.test.ts
    mcpBridge.test.ts
    tokenhub.test.ts
    login.e2e.test.ts             # 실제 Keycloak으로 로그인 플로우 완주
    chat.e2e.test.ts              # mock TokenHub + 실제 03-mcp-poc MCP 서버로 브릿지/권한 검증
  README.md
```

**Interfaces 요약 (모든 태스크가 공유하는 타입):**

```typescript
// src/session.ts
export interface StoredSession {
  email: string;
  realmRole: "mart-engineer" | "mart-viewer";
  accessToken: string;
  refreshToken: string;
  accessTokenExpiresAt: number; // epoch ms
}

// src/mcpBridge.ts
export interface OpenAiToolSchema {
  type: "function";
  function: { name: string; description: string; parameters: Record<string, unknown> };
}

// src/tokenhub.ts
export interface ChatMessage {
  role: "system" | "user" | "assistant" | "tool";
  content: string;
  tool_call_id?: string;
  tool_calls?: Array<{
    id: string;
    type: "function";
    function: { name: string; arguments: string };
  }>;
}
```

---

### Task 1: Keycloak `web-chat` 클라이언트 등록 스크립트

**Files:**
- Create: `04-web-chat-poc/package.json`
- Create: `04-web-chat-poc/tsconfig.json`
- Create: `04-web-chat-poc/.env.example`
- Create: `04-web-chat-poc/keycloak/web-chat-client.json`
- Create: `04-web-chat-poc/scripts/registerKeycloakClient.ts`
- Test: `04-web-chat-poc/tests/registerKeycloakClient.test.ts`

**Interfaces:**
- Produces: `registerWebChatClient(baseUrl: string, realm: string, adminUser: string, adminPassword: string): Promise<void>` — exported from `scripts/registerKeycloakClient.ts`, 이후 태스크는 이 스크립트를 직접 참조하지 않지만 `npm run setup:keycloak`로 실행 전제.

- [ ] **Step 1: 프로젝트 스캐폴딩**

`04-web-chat-poc/package.json`:

```json
{
  "name": "web-chat-tokenhub-poc",
  "version": "0.1.0",
  "private": true,
  "type": "module",
  "scripts": {
    "build": "tsc -p tsconfig.build.json",
    "test": "vitest run",
    "dev": "tsx watch src/app.ts",
    "start": "node dist/src/app.js",
    "setup:keycloak": "tsx scripts/registerKeycloakClient.ts"
  },
  "dependencies": {
    "@hono/node-server": "latest",
    "@modelcontextprotocol/client": "latest",
    "hono": "latest",
    "openid-client": "^6.8.4",
    "dotenv": "latest"
  },
  "devDependencies": {
    "typescript": "latest",
    "tsx": "latest",
    "vitest": "latest",
    "@types/node": "latest"
  }
}
```

`04-web-chat-poc/tsconfig.json`:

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
  "include": ["src/**/*.ts", "scripts/**/*.ts", "tests/**/*.ts"]
}
```

`04-web-chat-poc/tsconfig.build.json`:

```json
{
  "extends": "./tsconfig.json",
  "include": ["src/**/*.ts"]
}
```

(03-mcp-poc 최종 리뷰에서 `tsconfig.json`의 `include`에 `tests/**`가 섞여 `npm start`가 엉뚱한
경로를 가리키는 버그가 났었다 — 처음부터 빌드 전용 `tsconfig.build.json`을 분리해 그 문제를
예방한다.)

`04-web-chat-poc/.env.example`:

```
PORT=3000
KEYCLOAK_BASE_URL=http://localhost:8082
KEYCLOAK_REALM=mart-poc
KEYCLOAK_ADMIN_USER=admin
KEYCLOAK_ADMIN_PASSWORD=admin
WEB_CHAT_CLIENT_ID=web-chat
REDIRECT_URI=http://localhost:3000/callback
MCP_SERVER_URL=http://127.0.0.1:8090/mcp
TOKENHUB_BASE_URL=https://tokenhub.dev-k8s.arkain.io
TOKENHUB_CLIENT_ID=change-me
TOKENHUB_MODEL=claude-sonnet-5
SESSION_COOKIE_NAME=session_id
```

Run: `cd 04-web-chat-poc && npm install`
Expected: `node_modules/` 생성, 에러 없음

- [ ] **Step 2: web-chat client representation 작성**

`04-web-chat-poc/keycloak/web-chat-client.json`:

```json
{
  "clientId": "web-chat",
  "enabled": true,
  "publicClient": true,
  "protocol": "openid-connect",
  "standardFlowEnabled": true,
  "directAccessGrantsEnabled": false,
  "implicitFlowEnabled": false,
  "serviceAccountsEnabled": false,
  "redirectUris": ["http://localhost:3000/callback"],
  "webOrigins": ["http://localhost:3000"],
  "attributes": {
    "pkce.code.challenge.method": "S256"
  }
}
```

- [ ] **Step 3: 등록 스크립트의 실패 테스트 작성**

`04-web-chat-poc/tests/registerKeycloakClient.test.ts`:

```typescript
import { describe, expect, it, vi, beforeEach } from "vitest";
import { registerWebChatClient } from "../scripts/registerKeycloakClient.js";

describe("registerWebChatClient", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("creates the client when it does not exist yet", async () => {
    const calls: Array<{ url: string; method: string }> = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        calls.push({ url, method: init?.method ?? "GET" });
        if (url.endsWith("/protocol/openid-connect/token")) {
          return new Response(JSON.stringify({ access_token: "admin-token" }), {
            status: 200,
          });
        }
        if (url.includes("/clients?clientId=web-chat")) {
          return new Response(JSON.stringify([]), { status: 200 });
        }
        if (url.endsWith("/clients")) {
          return new Response(null, { status: 201 });
        }
        throw new Error(`unexpected fetch: ${url}`);
      })
    );

    await registerWebChatClient(
      "http://localhost:8082",
      "mart-poc",
      "admin",
      "admin"
    );

    const createCall = calls.find((c) => c.url.endsWith("/clients") && c.method === "POST");
    expect(createCall).toBeDefined();
  });

  it("updates the client when it already exists (idempotent)", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        if (url.endsWith("/protocol/openid-connect/token")) {
          return new Response(JSON.stringify({ access_token: "admin-token" }), {
            status: 200,
          });
        }
        if (url.includes("/clients?clientId=web-chat")) {
          return new Response(JSON.stringify([{ id: "existing-uuid", clientId: "web-chat" }]), {
            status: 200,
          });
        }
        if (url.endsWith("/clients/existing-uuid") && init?.method === "PUT") {
          return new Response(null, { status: 204 });
        }
        throw new Error(`unexpected fetch: ${url}`);
      })
    );

    await expect(
      registerWebChatClient("http://localhost:8082", "mart-poc", "admin", "admin")
    ).resolves.not.toThrow();
  });
});
```

Run: `npm test -- tests/registerKeycloakClient.test.ts`
Expected: FAIL — `Cannot find module '../scripts/registerKeycloakClient.js'`

- [ ] **Step 4: 등록 스크립트 구현**

`04-web-chat-poc/scripts/registerKeycloakClient.ts`:

```typescript
import { config } from "dotenv";
import path from "node:path";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

async function getAdminToken(
  baseUrl: string,
  adminUser: string,
  adminPassword: string
): Promise<string> {
  const response = await fetch(
    `${baseUrl}/realms/master/protocol/openid-connect/token`,
    {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: new URLSearchParams({
        client_id: "admin-cli",
        grant_type: "password",
        username: adminUser,
        password: adminPassword,
      }),
    }
  );
  if (!response.ok) {
    throw new Error(`admin token fetch failed: ${response.status}`);
  }
  const data = (await response.json()) as { access_token: string };
  return data.access_token;
}

export async function registerWebChatClient(
  baseUrl: string,
  realm: string,
  adminUser: string,
  adminPassword: string
): Promise<void> {
  const adminToken = await getAdminToken(baseUrl, adminUser, adminPassword);
  const clientRepresentation = JSON.parse(
    readFileSync(path.join(__dirname, "..", "keycloak", "web-chat-client.json"), "utf-8")
  );

  const lookupResponse = await fetch(
    `${baseUrl}/admin/realms/${realm}/clients?clientId=web-chat`,
    { headers: { Authorization: `Bearer ${adminToken}` } }
  );
  if (!lookupResponse.ok) {
    throw new Error(`client lookup failed: ${lookupResponse.status}`);
  }
  const existing = (await lookupResponse.json()) as Array<{ id: string }>;

  if (existing.length === 0) {
    const createResponse = await fetch(`${baseUrl}/admin/realms/${realm}/clients`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${adminToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(clientRepresentation),
    });
    if (!createResponse.ok) {
      throw new Error(`client create failed: ${createResponse.status}`);
    }
    return;
  }

  const updateResponse = await fetch(
    `${baseUrl}/admin/realms/${realm}/clients/${existing[0].id}`,
    {
      method: "PUT",
      headers: {
        Authorization: `Bearer ${adminToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(clientRepresentation),
    }
  );
  if (!updateResponse.ok) {
    throw new Error(`client update failed: ${updateResponse.status}`);
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  config({ path: path.resolve(process.cwd(), ".env") });
  registerWebChatClient(
    process.env.KEYCLOAK_BASE_URL!,
    process.env.KEYCLOAK_REALM!,
    process.env.KEYCLOAK_ADMIN_USER!,
    process.env.KEYCLOAK_ADMIN_PASSWORD!
  )
    .then(() => console.error("[setup] web-chat client registered"))
    .catch((err) => {
      console.error("[setup] failed:", err);
      process.exit(1);
    });
}
```

Run: `npm test -- tests/registerKeycloakClient.test.ts`
Expected: PASS (2 tests)

- [ ] **Step 5: 실제 실행 중인 Keycloak에 등록 (03-mcp-poc 스택이 떠 있어야 함)**

Run:
```bash
cd ../03-mcp-poc && docker compose up -d && cd ../04-web-chat-poc
cp .env.example .env
npm run setup:keycloak
```
Expected: `[setup] web-chat client registered` 출력. Keycloak 관리 콘솔(http://localhost:8082,
realm `mart-poc` → Clients)에서 `web-chat` 클라이언트가 보이는지 육안 확인.

- [ ] **Step 6: Commit**

```bash
git add 04-web-chat-poc/package.json 04-web-chat-poc/tsconfig.json 04-web-chat-poc/tsconfig.build.json \
  04-web-chat-poc/.env.example 04-web-chat-poc/keycloak 04-web-chat-poc/scripts \
  04-web-chat-poc/tests/registerKeycloakClient.test.ts
git commit -m "feat: add 04-web-chat-poc scaffold and Keycloak web-chat client registration"
```

---

### Task 2: 인메모리 세션 store

**Files:**
- Create: `04-web-chat-poc/src/session.ts`
- Create: `04-web-chat-poc/tests/session.test.ts`
- Create: `04-web-chat-poc/tests/setup.ts`
- Create: `04-web-chat-poc/vitest.config.ts`

**Interfaces:**
- Produces:
  - `interface StoredSession { email: string; realmRole: "mart-engineer" | "mart-viewer"; accessToken: string; refreshToken: string; accessTokenExpiresAt: number }`
  - `createSession(data: StoredSession): string` — 세션ID(uuid) 반환
  - `getSession(sessionId: string): StoredSession | undefined`
  - `updateSession(sessionId: string, patch: Partial<StoredSession>): void`
  - `deleteSession(sessionId: string): void`
  - `SESSION_COOKIE_NAME: string` (env `SESSION_COOKIE_NAME` 값, 기본 `"session_id"`)

- [ ] **Step 1: vitest 설정 및 setup 파일**

`04-web-chat-poc/vitest.config.ts`:

```typescript
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    setupFiles: ["./tests/setup.ts"],
    globals: true,
    testTimeout: 15000,
  },
});
```

`04-web-chat-poc/tests/setup.ts`:

```typescript
import { config } from "dotenv";
import path from "node:path";

config({ path: path.resolve(process.cwd(), ".env") });
```

- [ ] **Step 2: 실패하는 테스트 작성**

`04-web-chat-poc/tests/session.test.ts`:

```typescript
import { describe, expect, it } from "vitest";
import { createSession, getSession, updateSession, deleteSession } from "../src/session.js";

const sampleSession = {
  email: "engineer1@example.com",
  realmRole: "mart-engineer" as const,
  accessToken: "access-abc",
  refreshToken: "refresh-abc",
  accessTokenExpiresAt: Date.now() + 60_000,
};

describe("session store", () => {
  it("stores and retrieves a session by id", () => {
    const id = createSession(sampleSession);
    expect(getSession(id)).toEqual(sampleSession);
  });

  it("returns undefined for an unknown id", () => {
    expect(getSession("does-not-exist")).toBeUndefined();
  });

  it("updates fields in place", () => {
    const id = createSession(sampleSession);
    updateSession(id, { accessToken: "new-token" });
    expect(getSession(id)?.accessToken).toBe("new-token");
    expect(getSession(id)?.refreshToken).toBe("refresh-abc");
  });

  it("removes a session on delete", () => {
    const id = createSession(sampleSession);
    deleteSession(id);
    expect(getSession(id)).toBeUndefined();
  });

  it("generates a distinct id for each session", () => {
    const id1 = createSession(sampleSession);
    const id2 = createSession(sampleSession);
    expect(id1).not.toBe(id2);
  });
});
```

Run: `npm test -- tests/session.test.ts`
Expected: FAIL — `Cannot find module '../src/session.js'`

- [ ] **Step 3: 구현**

`04-web-chat-poc/src/session.ts`:

```typescript
import { randomUUID } from "node:crypto";

export interface StoredSession {
  email: string;
  realmRole: "mart-engineer" | "mart-viewer";
  accessToken: string;
  refreshToken: string;
  accessTokenExpiresAt: number;
}

export const SESSION_COOKIE_NAME = process.env.SESSION_COOKIE_NAME ?? "session_id";

const sessions = new Map<string, StoredSession>();

export function createSession(data: StoredSession): string {
  const id = randomUUID();
  sessions.set(id, data);
  return id;
}

export function getSession(sessionId: string): StoredSession | undefined {
  return sessions.get(sessionId);
}

export function updateSession(sessionId: string, patch: Partial<StoredSession>): void {
  const existing = sessions.get(sessionId);
  if (!existing) return;
  sessions.set(sessionId, { ...existing, ...patch });
}

export function deleteSession(sessionId: string): void {
  sessions.delete(sessionId);
}
```

Run: `npm test -- tests/session.test.ts`
Expected: PASS (5 tests)

- [ ] **Step 4: Commit**

```bash
git add 04-web-chat-poc/src/session.ts 04-web-chat-poc/tests/session.test.ts \
  04-web-chat-poc/tests/setup.ts 04-web-chat-poc/vitest.config.ts
git commit -m "feat: add in-memory session store"
```

---

### Task 3: OIDC 로그인 (Authorization Code + PKCE)

**Files:**
- Create: `04-web-chat-poc/src/oidc.ts`
- Create: `04-web-chat-poc/src/config.ts`
- Create: `04-web-chat-poc/src/app.ts`
- Create: `04-web-chat-poc/tests/login.e2e.test.ts`

**Interfaces:**
- Consumes: `createSession`, `SESSION_COOKIE_NAME` from Task 2's `src/session.ts`.
- Produces:
  - `interface AppConfig { port: number; keycloakBaseUrl: string; keycloakRealm: string; webChatClientId: string; redirectUri: string; mcpServerUrl: string; tokenhubBaseUrl: string; tokenhubClientId: string; tokenhubModel: string }`
  - `loadConfig(): AppConfig` from `src/config.ts`
  - `getOidcConfig(cfg: AppConfig): Promise<import("openid-client").Configuration>` from `src/oidc.ts` (caches the discovered config module-level)
  - `buildLoginRedirect(cfg): Promise<{ url: string; codeVerifier: string; state: string }>`
  - `exchangeCode(cfg, callbackUrl: URL, codeVerifier: string, state: string): Promise<{ accessToken: string; refreshToken: string; expiresAt: number; email: string; realmRole: "mart-engineer" | "mart-viewer" }>`
  - `app: Hono` exported from `src/app.ts`, with routes `GET /login`, `GET /callback` wired in this task (later tasks add more routes to the same file).

- [ ] **Step 1: config 로더 작성 (테스트 없음 — 순수 환경변수 매핑)**

`04-web-chat-poc/src/config.ts`:

```typescript
export interface AppConfig {
  port: number;
  keycloakBaseUrl: string;
  keycloakRealm: string;
  webChatClientId: string;
  redirectUri: string;
  mcpServerUrl: string;
  tokenhubBaseUrl: string;
  tokenhubClientId: string;
  tokenhubModel: string;
}

export function loadConfig(): AppConfig {
  return {
    port: Number(process.env.PORT ?? 3000),
    keycloakBaseUrl: process.env.KEYCLOAK_BASE_URL ?? "http://localhost:8082",
    keycloakRealm: process.env.KEYCLOAK_REALM ?? "mart-poc",
    webChatClientId: process.env.WEB_CHAT_CLIENT_ID ?? "web-chat",
    redirectUri: process.env.REDIRECT_URI ?? "http://localhost:3000/callback",
    mcpServerUrl: process.env.MCP_SERVER_URL ?? "http://127.0.0.1:8090/mcp",
    tokenhubBaseUrl: process.env.TOKENHUB_BASE_URL ?? "",
    tokenhubClientId: process.env.TOKENHUB_CLIENT_ID ?? "",
    tokenhubModel: process.env.TOKENHUB_MODEL ?? "claude-sonnet-5",
  };
}
```

- [ ] **Step 2: oidc.ts 구현 (openid-client v6 functional API)**

`04-web-chat-poc/src/oidc.ts`:

```typescript
import * as client from "openid-client";
import type { AppConfig } from "./config.js";

const ROLE_VALUES = ["mart-engineer", "mart-viewer"] as const;
type Role = (typeof ROLE_VALUES)[number];

let cachedConfig: client.Configuration | undefined;

export async function getOidcConfig(cfg: AppConfig): Promise<client.Configuration> {
  if (cachedConfig) return cachedConfig;
  const issuerUrl = new URL(`/realms/${cfg.keycloakRealm}`, cfg.keycloakBaseUrl);
  cachedConfig = await client.discovery(issuerUrl, cfg.webChatClientId);
  return cachedConfig;
}

export async function buildLoginRedirect(
  cfg: AppConfig
): Promise<{ url: string; codeVerifier: string; state: string }> {
  const oidcConfig = await getOidcConfig(cfg);
  const codeVerifier = client.randomPKCECodeVerifier();
  const codeChallenge = await client.calculatePKCECodeChallenge(codeVerifier);
  const state = client.randomState();

  const authUrl = client.buildAuthorizationUrl(oidcConfig, {
    redirect_uri: cfg.redirectUri,
    scope: "openid email profile",
    code_challenge: codeChallenge,
    code_challenge_method: "S256",
    state,
  });

  return { url: authUrl.href, codeVerifier, state };
}

function extractRealmRole(claims: Record<string, unknown>): Role {
  const roles =
    ((claims.realm_access as { roles?: string[] } | undefined)?.roles) ?? [];
  const match = roles.find((r): r is Role => (ROLE_VALUES as readonly string[]).includes(r));
  if (!match) {
    throw new Error("token has no known mart-poc realm role");
  }
  return match;
}

export async function exchangeCode(
  cfg: AppConfig,
  callbackUrl: URL,
  codeVerifier: string,
  state: string
): Promise<{
  accessToken: string;
  refreshToken: string;
  expiresAt: number;
  email: string;
  realmRole: Role;
}> {
  const oidcConfig = await getOidcConfig(cfg);
  const tokens = await client.authorizationCodeGrant(oidcConfig, callbackUrl, {
    pkceCodeVerifier: codeVerifier,
    expectedState: state,
  });

  const claims = tokens.claims();
  if (!claims || typeof claims.email !== "string") {
    throw new Error("id token missing required email claim");
  }
  if (!tokens.refresh_token) {
    throw new Error("token response missing refresh_token");
  }

  return {
    accessToken: tokens.access_token,
    refreshToken: tokens.refresh_token,
    expiresAt: Date.now() + (tokens.expires_in ?? 300) * 1000,
    email: claims.email,
    realmRole: extractRealmRole(claims as Record<string, unknown>),
  };
}

export async function refreshTokens(
  cfg: AppConfig,
  refreshToken: string
): Promise<{ accessToken: string; refreshToken: string; expiresAt: number }> {
  const oidcConfig = await getOidcConfig(cfg);
  const tokens = await client.refreshTokenGrant(oidcConfig, refreshToken);
  if (!tokens.refresh_token) {
    throw new Error("refresh response missing refresh_token");
  }
  return {
    accessToken: tokens.access_token,
    refreshToken: tokens.refresh_token,
    expiresAt: Date.now() + (tokens.expires_in ?? 300) * 1000,
  };
}
```

`web-chat` client는 public client(비밀 없음)이므로 `client.discovery(issuerUrl, clientId)`
두 번째 인자에 client secret을 넘기지 않는 오버로드를 쓴다 — openid-client v6 문서상 public
client는 `clientId` 문자열만 넘기면 된다.

- [ ] **Step 3: app.ts에 /login, /callback 라우트 작성**

로그인 시작~콜백 사이 PKCE `codeVerifier`/`state`를 보관할 곳이 필요하다. 아직 로그인 전이라
세션이 없으므로, 짧게 사는 별도 `httpOnly` 쿠키(`oauth_pending`)에 JSON으로 담아뒀다가 콜백에서
읽고 즉시 지운다.

`04-web-chat-poc/src/app.ts`:

```typescript
import { config } from "dotenv";
import path from "node:path";
import { Hono } from "hono";
import { serve } from "@hono/node-server";
import { getCookie, setCookie, deleteCookie } from "hono/cookie";
import { loadConfig } from "./config.js";
import { buildLoginRedirect, exchangeCode } from "./oidc.js";
import { createSession, SESSION_COOKIE_NAME } from "./session.js";

config({ path: path.resolve(process.cwd(), ".env") });

const cfg = loadConfig();
const app = new Hono();

const PENDING_COOKIE_NAME = "oauth_pending";

app.get("/login", async (c) => {
  const { url, codeVerifier, state } = await buildLoginRedirect(cfg);
  setCookie(c, PENDING_COOKIE_NAME, JSON.stringify({ codeVerifier, state }), {
    httpOnly: true,
    maxAge: 300,
    path: "/",
  });
  return c.redirect(url);
});

app.get("/callback", async (c) => {
  const pending = getCookie(c, PENDING_COOKIE_NAME);
  if (!pending) {
    return c.json({ error: "no pending login" }, 400);
  }
  deleteCookie(c, PENDING_COOKIE_NAME, { path: "/" });
  const { codeVerifier, state } = JSON.parse(pending) as {
    codeVerifier: string;
    state: string;
  };

  const callbackUrl = new URL(c.req.url);
  try {
    const result = await exchangeCode(cfg, callbackUrl, codeVerifier, state);
    const sessionId = createSession({
      email: result.email,
      realmRole: result.realmRole,
      accessToken: result.accessToken,
      refreshToken: result.refreshToken,
      accessTokenExpiresAt: result.expiresAt,
    });
    setCookie(c, SESSION_COOKIE_NAME, sessionId, {
      httpOnly: true,
      path: "/",
    });
    return c.redirect("/");
  } catch (err) {
    return c.json({ error: err instanceof Error ? err.message : "login failed" }, 400);
  }
});

const port = cfg.port;

if (import.meta.url === `file://${process.argv[1]}`) {
  serve({ fetch: app.fetch, port }, () => {
    console.error(`[server] listening on http://localhost:${port}`);
  });
}

export { app };
```

- [ ] **Step 4: 로그인 e2e 테스트 작성 (실제 Keycloak, 헤드리스 폼 제출)**

이 테스트는 03-mcp-poc의 docker-compose 스택과 `npm run setup:keycloak`이 이미 실행된 상태를
전제로 한다. Keycloak의 로그인 폼(Standard Flow)은 HTML 페이지이므로, 실제 브라우저 없이
`fetch`로 폼 action URL을 파싱해 자격증명을 제출하는 방식으로 완주한다(03-mcp-poc는 Direct
Grant라 이 과정이 필요 없었지만, PKCE+Authorization Code는 사람이 로그인 폼을 거치는 흐름이라
필요하다).

`04-web-chat-poc/tests/login.e2e.test.ts`:

```typescript
import { describe, expect, it } from "vitest";
import { app } from "../src/app.js";

function extractSetCookie(response: Response, name: string): string | undefined {
  const raw = response.headers.get("set-cookie");
  if (!raw) return undefined;
  const match = raw.match(new RegExp(`${name}=([^;]+)`));
  return match?.[1];
}

async function submitKeycloakLoginForm(
  loginPageUrl: string,
  cookieHeader: string,
  username: string,
  password: string
): Promise<Response> {
  const loginPage = await fetch(loginPageUrl, { headers: { cookie: cookieHeader } });
  const html = await loginPage.text();
  const actionMatch = html.match(/<form[^>]+action="([^"]+)"/);
  if (!actionMatch) throw new Error("could not find Keycloak login form action");
  const action = actionMatch[1].replace(/&amp;/g, "&");
  const keycloakCookie = loginPage.headers.get("set-cookie") ?? "";

  return fetch(action, {
    method: "POST",
    redirect: "manual",
    headers: {
      "Content-Type": "application/x-www-form-urlencoded",
      cookie: keycloakCookie,
    },
    body: new URLSearchParams({ username, password }),
  });
}

describe("login flow (requires live 03-mcp-poc Keycloak + web-chat client registered)", () => {
  it("completes Authorization Code + PKCE and sets a session cookie", async () => {
    const loginResponse = await app.request("/login", { redirect: "manual" });
    expect(loginResponse.status).toBe(302);
    const authorizeUrl = loginResponse.headers.get("location")!;
    expect(authorizeUrl).toContain("code_challenge=");
    const pendingCookie = extractSetCookie(loginResponse, "oauth_pending");
    expect(pendingCookie).toBeDefined();

    const formSubmit = await submitKeycloakLoginForm(
      authorizeUrl,
      `oauth_pending=${pendingCookie}`,
      "engineer1",
      "engineer1pw"
    );
    expect(formSubmit.status).toBe(302);
    const redirectToCallback = new URL(formSubmit.headers.get("location")!);
    expect(redirectToCallback.pathname).toBe("/callback");

    const callbackResponse = await app.request(
      `/callback${redirectToCallback.search}`,
      { headers: { cookie: `oauth_pending=${pendingCookie}` }, redirect: "manual" }
    );
    expect(callbackResponse.status).toBe(302);
    const sessionCookie = extractSetCookie(callbackResponse, "session_id");
    expect(sessionCookie).toBeDefined();
  });
});
```

Run: `npm test -- tests/login.e2e.test.ts`
Expected: 03-mcp-poc 스택과 `npm run setup:keycloak`이 선행됐다면 PASS. (Task 1의 setup을 아직
안 돌렸다면 이 시점에 먼저 실행)

- [ ] **Step 5: Commit**

```bash
git add 04-web-chat-poc/src/config.ts 04-web-chat-poc/src/oidc.ts 04-web-chat-poc/src/app.ts \
  04-web-chat-poc/tests/login.e2e.test.ts
git commit -m "feat: add Keycloak Authorization Code + PKCE login flow"
```

---

### Task 4: TokenHub 클라이언트

**Files:**
- Create: `04-web-chat-poc/src/tokenhub.ts`
- Create: `04-web-chat-poc/tests/tokenhub.test.ts`

**Interfaces:**
- Consumes: `AppConfig` from Task 3's `src/config.ts`.
- Produces:
  - `interface ChatMessage { role: "system" | "user" | "assistant" | "tool"; content: string; tool_call_id?: string; tool_calls?: Array<{ id: string; type: "function"; function: { name: string; arguments: string } }> }`
  - `chatCompletion(cfg: AppConfig, messages: ChatMessage[], tools: import("./mcpBridge.js").OpenAiToolSchema[]): Promise<ChatMessage>` — TokenHub 응답의 `choices[0].message`를 반환

- [ ] **Step 1: 실패하는 테스트 작성**

`04-web-chat-poc/tests/tokenhub.test.ts`:

```typescript
import { describe, expect, it, vi } from "vitest";
import { chatCompletion, type ChatMessage } from "../src/tokenhub.js";
import type { AppConfig } from "../src/config.js";

const cfg: AppConfig = {
  port: 3000,
  keycloakBaseUrl: "http://localhost:8082",
  keycloakRealm: "mart-poc",
  webChatClientId: "web-chat",
  redirectUri: "http://localhost:3000/callback",
  mcpServerUrl: "http://127.0.0.1:8090/mcp",
  tokenhubBaseUrl: "https://tokenhub.example.internal",
  tokenhubClientId: "test-client-id",
  tokenhubModel: "claude-sonnet-5",
};

describe("chatCompletion", () => {
  it("posts messages+tools to TokenHub with x-client-id auth and returns the message", async () => {
    let capturedUrl = "";
    let capturedInit: RequestInit | undefined;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        capturedUrl = url;
        capturedInit = init;
        return new Response(
          JSON.stringify({
            choices: [{ message: { role: "assistant", content: "hello" } }],
          }),
          { status: 200 }
        );
      })
    );

    const messages: ChatMessage[] = [{ role: "user", content: "hi" }];
    const result = await chatCompletion(cfg, messages, []);

    expect(capturedUrl).toBe("https://tokenhub.example.internal/v1/common/chat/completions");
    expect(capturedInit?.headers).toMatchObject({ "x-client-id": "test-client-id" });
    const body = JSON.parse(capturedInit!.body as string);
    expect(body.model).toBe("claude-sonnet-5");
    expect(body.messages).toEqual(messages);
    expect(result).toEqual({ role: "assistant", content: "hello" });
  });

  it("throws with status text when TokenHub responds with an error", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("bad gateway", { status: 502 }))
    );
    await expect(chatCompletion(cfg, [{ role: "user", content: "hi" }], [])).rejects.toThrow(
      /502/
    );
  });
});
```

Run: `npm test -- tests/tokenhub.test.ts`
Expected: FAIL — `Cannot find module '../src/tokenhub.js'`

- [ ] **Step 2: 구현**

`04-web-chat-poc/src/tokenhub.ts`:

```typescript
import type { AppConfig } from "./config.js";
import type { OpenAiToolSchema } from "./mcpBridge.js";

export interface ChatMessage {
  role: "system" | "user" | "assistant" | "tool";
  content: string;
  tool_call_id?: string;
  tool_calls?: Array<{
    id: string;
    type: "function";
    function: { name: string; arguments: string };
  }>;
}

export async function chatCompletion(
  cfg: AppConfig,
  messages: ChatMessage[],
  tools: OpenAiToolSchema[]
): Promise<ChatMessage> {
  const response = await fetch(`${cfg.tokenhubBaseUrl}/v1/common/chat/completions`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "x-client-id": cfg.tokenhubClientId,
    },
    body: JSON.stringify({
      model: cfg.tokenhubModel,
      messages,
      tools: tools.length > 0 ? tools : undefined,
      tool_choice: tools.length > 0 ? "auto" : undefined,
    }),
  });

  if (!response.ok) {
    throw new Error(`TokenHub request failed: ${response.status} ${await response.text()}`);
  }

  const data = (await response.json()) as {
    choices: Array<{ message: ChatMessage }>;
  };
  return data.choices[0].message;
}
```

Run: `npm test -- tests/tokenhub.test.ts`
Expected: PASS (2 tests)

- [ ] **Step 3: Commit**

```bash
git add 04-web-chat-poc/src/tokenhub.ts 04-web-chat-poc/tests/tokenhub.test.ts
git commit -m "feat: add TokenHub chat/completions client"
```

---

### Task 5: MCP 브릿지 (도구 스키마 변환 + tools/call 래퍼)

**Files:**
- Create: `04-web-chat-poc/src/mcpBridge.ts`
- Create: `04-web-chat-poc/tests/mcpBridge.test.ts`

**Interfaces:**
- Consumes: `AppConfig` from Task 3.
- Produces:
  - `interface OpenAiToolSchema { type: "function"; function: { name: string; description: string; parameters: Record<string, unknown> } }`
  - `toolsToOpenAiSchema(tools: Array<{ name: string; description?: string; inputSchema: Record<string, unknown> }>): OpenAiToolSchema[]` — 순수 함수, 실서버 없이 유닛 테스트
  - `getToolsSchema(cfg: AppConfig, accessToken: string): Promise<OpenAiToolSchema[]>` — 최초 성공 호출 결과를 모듈 캐시에 저장(스키마는 role/유저 무관), 이후 호출은 캐시 반환
  - `callMcpTool(cfg: AppConfig, name: string, args: Record<string, unknown>, accessToken: string): Promise<{ isError: boolean; text: string }>`

MCP `tools/list`도 03-mcp-poc의 인증 미들웨어를 통과해야 하므로(모든 `/mcp` 요청에 Bearer
토큰 필요), "서버 기동 시" 캐싱 대신 "최초로 인증된 사용자가 호출했을 때" 캐싱한다 — 스키마
자체는 role에 따라 달라지지 않으므로 어떤 사용자의 토큰으로 처음 가져왔든 이후 모든 사용자에게
재사용해도 안전하다.

**주의 (3차 POC에서 배운 교훈):** `@modelcontextprotocol/client`는 빠르게 바뀌는 패키지다.
아래 코드의 `Client`/`StreamableHTTPClientTransport` 생성자 시그니처와 `client.callTool()`/
`client.listTools()`/`client.close()`의 정확한 필드명은 구현 직전에
`node_modules/@modelcontextprotocol/client/dist/index.d.mts` (또는
`npm view @modelcontextprotocol/client version`으로 확인한 버전의 실제 타입 선언)를 직접 열어
재확인한다 — 특히 `client.close()`가 실제 메서드명이 맞는지, `callTool` 결과의
`content`/`isError` 필드명이 여기 가정과 같은지.

- [ ] **Step 1: 실패하는 테스트 작성 (순수 변환 함수만 — 라이브 서버 불필요)**

`04-web-chat-poc/tests/mcpBridge.test.ts`:

```typescript
import { describe, expect, it } from "vitest";
import { toolsToOpenAiSchema } from "../src/mcpBridge.js";

describe("toolsToOpenAiSchema", () => {
  it("converts an MCP tool list into OpenAI function-calling schema", () => {
    const mcpTools = [
      {
        name: "query_mart",
        description: "run a read-only SELECT against mart",
        inputSchema: {
          type: "object",
          properties: { sql: { type: "string" } },
          required: ["sql"],
        },
      },
      {
        name: "list_mart_tables",
        description: "list accessible tables",
        inputSchema: { type: "object", properties: {} },
      },
    ];

    const result = toolsToOpenAiSchema(mcpTools);

    expect(result).toEqual([
      {
        type: "function",
        function: {
          name: "query_mart",
          description: "run a read-only SELECT against mart",
          parameters: {
            type: "object",
            properties: { sql: { type: "string" } },
            required: ["sql"],
          },
        },
      },
      {
        type: "function",
        function: {
          name: "list_mart_tables",
          description: "list accessible tables",
          parameters: { type: "object", properties: {} },
        },
      },
    ]);
  });

  it("defaults description to an empty string when missing", () => {
    const result = toolsToOpenAiSchema([
      { name: "no_desc", inputSchema: { type: "object", properties: {} } },
    ]);
    expect(result[0].function.description).toBe("");
  });
});
```

Run: `npm test -- tests/mcpBridge.test.ts`
Expected: FAIL — `Cannot find module '../src/mcpBridge.js'`

- [ ] **Step 2: 구현**

`04-web-chat-poc/src/mcpBridge.ts`:

```typescript
import { Client } from "@modelcontextprotocol/client";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/client";
import type { AppConfig } from "./config.js";

export interface OpenAiToolSchema {
  type: "function";
  function: { name: string; description: string; parameters: Record<string, unknown> };
}

interface McpToolDefinition {
  name: string;
  description?: string;
  inputSchema: Record<string, unknown>;
}

export function toolsToOpenAiSchema(tools: McpToolDefinition[]): OpenAiToolSchema[] {
  return tools.map((tool) => ({
    type: "function" as const,
    function: {
      name: tool.name,
      description: tool.description ?? "",
      parameters: tool.inputSchema,
    },
  }));
}

async function withMcpClient<T>(
  cfg: AppConfig,
  accessToken: string,
  fn: (client: Client) => Promise<T>
): Promise<T> {
  const transport = new StreamableHTTPClientTransport(new URL(cfg.mcpServerUrl), {
    requestInit: { headers: { Authorization: `Bearer ${accessToken}` } },
  });
  const client = new Client({ name: "web-chat-poc", version: "0.1.0" });
  await client.connect(transport);
  try {
    return await fn(client);
  } finally {
    await client.close();
  }
}

let cachedSchema: OpenAiToolSchema[] | undefined;

export async function getToolsSchema(
  cfg: AppConfig,
  accessToken: string
): Promise<OpenAiToolSchema[]> {
  if (cachedSchema) return cachedSchema;
  const schema = await withMcpClient(cfg, accessToken, async (client) => {
    const { tools } = await client.listTools();
    return toolsToOpenAiSchema(tools as McpToolDefinition[]);
  });
  cachedSchema = schema;
  return schema;
}

export async function callMcpTool(
  cfg: AppConfig,
  name: string,
  args: Record<string, unknown>,
  accessToken: string
): Promise<{ isError: boolean; text: string }> {
  return withMcpClient(cfg, accessToken, async (client) => {
    const result = await client.callTool({ name, arguments: args });
    const textContent = result.content
      .filter((block): block is { type: "text"; text: string } => block.type === "text")
      .map((block) => block.text)
      .join("\n");
    return { isError: Boolean(result.isError), text: textContent };
  });
}
```

Run: `npm test -- tests/mcpBridge.test.ts`
Expected: PASS (2 tests)

- [ ] **Step 3: Commit**

```bash
git add 04-web-chat-poc/src/mcpBridge.ts 04-web-chat-poc/tests/mcpBridge.test.ts
git commit -m "feat: add MCP tool schema conversion and tools/call bridge"
```

---

### Task 6: `/api/chat` 오케스트레이션

**Files:**
- Create: `04-web-chat-poc/src/chatHandler.ts`
- Modify: `04-web-chat-poc/src/app.ts` (Task 3에서 만든 파일에 라우트 추가)
- Create: `04-web-chat-poc/tests/chatHandler.test.ts`

**Interfaces:**
- Consumes: `getSession`, `updateSession` (Task 2), `refreshTokens` (Task 3), `chatCompletion`, `ChatMessage` (Task 4), `getToolsSchema`, `callMcpTool` (Task 5).
- Produces: `handleChat(cfg: AppConfig, session: StoredSession, sessionId: string, userMessage: string): Promise<string>` — 최종 답변 텍스트 반환. `POST /api/chat` 라우트가 이를 호출.

- [ ] **Step 1: 실패하는 테스트 작성 (TokenHub/MCP 브릿지 둘 다 mock)**

`04-web-chat-poc/tests/chatHandler.test.ts`:

```typescript
import { describe, expect, it, vi, beforeEach } from "vitest";
import { handleChat } from "../src/chatHandler.js";
import type { AppConfig } from "../src/config.js";
import type { StoredSession } from "../src/session.js";

vi.mock("../src/tokenhub.js", () => ({
  chatCompletion: vi.fn(),
}));
vi.mock("../src/mcpBridge.js", () => ({
  getToolsSchema: vi.fn(async () => [
    {
      type: "function",
      function: { name: "query_mart", description: "", parameters: {} },
    },
  ]),
  callMcpTool: vi.fn(),
}));

const { chatCompletion } = await import("../src/tokenhub.js");
const { callMcpTool } = await import("../src/mcpBridge.js");

const cfg = {} as AppConfig;
const session: StoredSession = {
  email: "engineer1@example.com",
  realmRole: "mart-engineer",
  accessToken: "token-abc",
  refreshToken: "refresh-abc",
  accessTokenExpiresAt: Date.now() + 60_000,
};

describe("handleChat", () => {
  beforeEach(() => {
    vi.mocked(chatCompletion).mockReset();
    vi.mocked(callMcpTool).mockReset();
  });

  it("returns the assistant's direct answer when no tool call is needed", async () => {
    vi.mocked(chatCompletion).mockResolvedValueOnce({
      role: "assistant",
      content: "이번 달 매출은 5건입니다.",
    });

    const answer = await handleChat(cfg, session, "session-1", "이번 달 매출 몇 건이야?");

    expect(answer).toBe("이번 달 매출은 5건입니다.");
    expect(callMcpTool).not.toHaveBeenCalled();
  });

  it("calls the MCP tool with the user's access token when TokenHub requests it, then re-asks TokenHub", async () => {
    vi.mocked(chatCompletion)
      .mockResolvedValueOnce({
        role: "assistant",
        content: "",
        tool_calls: [
          {
            id: "call_1",
            type: "function",
            function: { name: "query_mart", arguments: '{"sql":"SELECT count(*) FROM mart.fact_purchase"}' },
          },
        ],
      })
      .mockResolvedValueOnce({ role: "assistant", content: "총 5건입니다." });
    vi.mocked(callMcpTool).mockResolvedValueOnce({ isError: false, text: '[{"count":5}]' });

    const answer = await handleChat(cfg, session, "session-1", "이번 달 매출 몇 건이야?");

    expect(callMcpTool).toHaveBeenCalledWith(
      cfg,
      "query_mart",
      { sql: "SELECT count(*) FROM mart.fact_purchase" },
      "token-abc"
    );
    expect(answer).toBe("총 5건입니다.");
  });

  it("forwards an MCP tool error to TokenHub as a normal tool result instead of throwing", async () => {
    vi.mocked(chatCompletion)
      .mockResolvedValueOnce({
        role: "assistant",
        content: "",
        tool_calls: [
          {
            id: "call_1",
            type: "function",
            function: { name: "query_mart", arguments: '{"sql":"SELECT * FROM mart.fact_purchase"}' },
          },
        ],
      })
      .mockResolvedValueOnce({ role: "assistant", content: "권한이 없어서 조회할 수 없어요." });
    vi.mocked(callMcpTool).mockResolvedValueOnce({
      isError: true,
      text: "permission denied for table fact_purchase",
    });

    const answer = await handleChat(cfg, session, "session-1", "매출 다 보여줘");

    expect(answer).toBe("권한이 없어서 조회할 수 없어요.");
    const secondCallMessages = vi.mocked(chatCompletion).mock.calls[1][1];
    const toolMessage = secondCallMessages.find((m) => m.role === "tool");
    expect(toolMessage?.content).toContain("permission denied");
  });
});
```

Run: `npm test -- tests/chatHandler.test.ts`
Expected: FAIL — `Cannot find module '../src/chatHandler.js'`

- [ ] **Step 2: 구현**

`04-web-chat-poc/src/chatHandler.ts`:

```typescript
import type { AppConfig } from "./config.js";
import type { StoredSession } from "./session.js";
import { chatCompletion, type ChatMessage } from "./tokenhub.js";
import { getToolsSchema, callMcpTool } from "./mcpBridge.js";

const SYSTEM_PROMPT =
  "당신은 mart 데이터 조회를 돕는 어시스턴트입니다. 필요하면 query_mart/list_mart_tables 도구를 " +
  "사용해 사용자의 질문에 답하세요. 도구 호출 결과에 권한 오류가 있으면 그 사실을 사용자에게 " +
  "있는 그대로 설명하세요.";

const MAX_TOOL_ROUNDS = 3;

export async function handleChat(
  cfg: AppConfig,
  session: StoredSession,
  _sessionId: string,
  userMessage: string
): Promise<string> {
  const tools = await getToolsSchema(cfg, session.accessToken);
  const messages: ChatMessage[] = [
    { role: "system", content: SYSTEM_PROMPT },
    { role: "user", content: userMessage },
  ];

  for (let round = 0; round < MAX_TOOL_ROUNDS; round++) {
    const assistantMessage = await chatCompletion(cfg, messages, tools);
    messages.push(assistantMessage);

    if (!assistantMessage.tool_calls || assistantMessage.tool_calls.length === 0) {
      return assistantMessage.content;
    }

    for (const toolCall of assistantMessage.tool_calls) {
      const args = JSON.parse(toolCall.function.arguments) as Record<string, unknown>;
      const result = await callMcpTool(
        cfg,
        toolCall.function.name,
        args,
        session.accessToken
      );
      messages.push({
        role: "tool",
        tool_call_id: toolCall.id,
        content: result.text,
      });
    }
  }

  throw new Error("exceeded max tool-call rounds without a final answer");
}
```

- [ ] **Step 3: `/api/chat` 라우트를 app.ts에 추가**

`04-web-chat-poc/src/app.ts`의 import 블록 상단에 추가:

```typescript
import { getSession, updateSession } from "./session.js";
import { refreshTokens } from "./oidc.js";
import { handleChat } from "./chatHandler.js";
```

`export { app };` 바로 앞에 라우트 추가:

```typescript
app.post("/api/chat", async (c) => {
  const sessionId = getCookie(c, SESSION_COOKIE_NAME);
  if (!sessionId) {
    return c.json({ error: "not authenticated" }, 401);
  }
  let session = getSession(sessionId);
  if (!session) {
    return c.json({ error: "session expired" }, 401);
  }

  if (Date.now() >= session.accessTokenExpiresAt) {
    try {
      const refreshed = await refreshTokens(cfg, session.refreshToken);
      updateSession(sessionId, {
        accessToken: refreshed.accessToken,
        refreshToken: refreshed.refreshToken,
        accessTokenExpiresAt: refreshed.expiresAt,
      });
      session = getSession(sessionId)!;
    } catch {
      return c.json({ error: "session expired" }, 401);
    }
  }

  const body = await c.req.json<{ message: string }>();
  try {
    const answer = await handleChat(cfg, session, sessionId, body.message);
    return c.json({ answer });
  } catch (err) {
    return c.json(
      { error: err instanceof Error ? err.message : "chat failed" },
      502
    );
  }
});
```

- [ ] **Step 4: 테스트 실행**

Run: `npm test -- tests/chatHandler.test.ts`
Expected: PASS (3 tests)

- [ ] **Step 5: Commit**

```bash
git add 04-web-chat-poc/src/chatHandler.ts 04-web-chat-poc/src/app.ts 04-web-chat-poc/tests/chatHandler.test.ts
git commit -m "feat: add /api/chat orchestration bridging TokenHub tool_calls to MCP"
```

---

### Task 7: 단일 페이지 프론트엔드

**Files:**
- Create: `04-web-chat-poc/public/index.html`
- Create: `04-web-chat-poc/public/app.js`
- Modify: `04-web-chat-poc/src/app.ts` (정적 파일 서빙 + `/logout` 라우트 추가)

**Interfaces:**
- Consumes: `/api/chat` (Task 6), `deleteSession` (Task 2), `SESSION_COOKIE_NAME` (Task 2).
- Produces: 없음(최종 사용자 대면 레이어).

- [ ] **Step 1: 정적 파일 작성**

`04-web-chat-poc/public/index.html`:

```html
<!doctype html>
<html lang="ko">
<head>
  <meta charset="utf-8" />
  <title>Mart 채팅</title>
  <style>
    body { font-family: system-ui, sans-serif; max-width: 640px; margin: 40px auto; }
    #chat-log { border: 1px solid #ccc; padding: 12px; min-height: 300px; margin-bottom: 12px; }
    .msg-user { color: #1a5fb4; margin: 8px 0; }
    .msg-assistant { color: #26a269; margin: 8px 0; }
    #chat-form { display: flex; gap: 8px; }
    #chat-input { flex: 1; padding: 8px; }
  </style>
</head>
<body>
  <div id="login-view">
    <p>로그인이 필요합니다.</p>
    <a href="/login">로그인</a>
  </div>
  <div id="chat-view" style="display:none">
    <p><a href="/logout">로그아웃</a></p>
    <div id="chat-log"></div>
    <form id="chat-form">
      <input id="chat-input" type="text" placeholder="예: 이번 달 매출 몇 건이야?" autocomplete="off" />
      <button type="submit">전송</button>
    </form>
  </div>
  <script src="/app.js"></script>
</body>
</html>
```

`04-web-chat-poc/public/app.js`:

```javascript
async function checkSession() {
  const response = await fetch("/api/chat", { method: "OPTIONS" });
  return response.status !== 401;
}

function appendMessage(role, text) {
  const log = document.getElementById("chat-log");
  const line = document.createElement("div");
  line.className = role === "user" ? "msg-user" : "msg-assistant";
  line.textContent = (role === "user" ? "나: " : "챗봇: ") + text;
  log.appendChild(line);
  log.scrollTop = log.scrollHeight;
}

async function init() {
  const hasSession = await checkSession();
  document.getElementById("login-view").style.display = hasSession ? "none" : "block";
  document.getElementById("chat-view").style.display = hasSession ? "block" : "none";
  if (!hasSession) return;

  document.getElementById("chat-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const input = document.getElementById("chat-input");
    const message = input.value.trim();
    if (!message) return;
    appendMessage("user", message);
    input.value = "";

    const response = await fetch("/api/chat", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ message }),
    });
    if (response.status === 401) {
      window.location.href = "/login";
      return;
    }
    const data = await response.json();
    appendMessage("assistant", data.answer ?? data.error ?? "오류가 발생했습니다.");
  });
}

init();
```

`app.js`는 세션 확인을 위해 `/api/chat`에 `OPTIONS`를 보낸다 — 이 라우트가 세션 없음일 때
401을 내려주도록 다음 스텝에서 `OPTIONS` 핸들러를 추가한다(별도 `/api/me` 라우트를 새로 만드는
대신 기존 인증 검사를 재사용해 코드 중복을 없앤다).

- [ ] **Step 2: app.ts에 정적 파일 서빙, `/logout`, `/api/chat` OPTIONS 세션체크 추가**

`04-web-chat-poc/src/app.ts` import 블록에 추가:

```typescript
import { serveStatic } from "@hono/node-server/serve-static";
import { deleteSession } from "./session.js";
```

`app.post("/api/chat", ...)` 정의 바로 앞에 추가:

```typescript
app.options("/api/chat", (c) => {
  const sessionId = getCookie(c, SESSION_COOKIE_NAME);
  const session = sessionId ? getSession(sessionId) : undefined;
  return session ? c.body(null, 200) : c.body(null, 401);
});

app.get("/logout", (c) => {
  const sessionId = getCookie(c, SESSION_COOKIE_NAME);
  if (sessionId) {
    deleteSession(sessionId);
    deleteCookie(c, SESSION_COOKIE_NAME, { path: "/" });
  }
  return c.redirect("/");
});

app.use("/*", serveStatic({ root: "./public" }));
```

(`serveStatic` 마운트는 라우트 정의 중 가장 마지막에 둔다 — 그래야 `/login`, `/callback`,
`/api/chat`, `/logout`이 정적 파일 매칭보다 먼저 평가된다.)

`package.json`의 `dependencies`에 `@hono/node-server`는 이미 있으므로 추가 설치 불필요
(`serve-static`은 같은 패키지의 서브모듈).

- [ ] **Step 3: 수동 확인**

Run:
```bash
npm run dev
```
브라우저로 `http://localhost:3000` 접속 → "로그인" 링크 클릭 → Keycloak 로그인 폼에서
`engineer1`/`engineer1pw` 입력 → 채팅창으로 리다이렉트되는지 확인. TokenHub 실제 자격증명이
`.env`에 없다면 이 단계에서 `/api/chat`은 502를 반환하는 게 정상(Task 8에서 mock으로 검증).

Expected: 로그인 라운드트립 성공, 채팅창 노출

- [ ] **Step 4: Commit**

```bash
git add 04-web-chat-poc/public 04-web-chat-poc/src/app.ts
git commit -m "feat: add single-page chat frontend and logout route"
```

---

### Task 8: 통합/e2e 테스트 — mart-viewer 권한 거부까지 실제 검증

**Files:**
- Create: `04-web-chat-poc/tests/chat.e2e.test.ts`

**Interfaces:**
- Consumes: `app` (Task 6/7), `chatCompletion`을 mock으로 대체(TokenHub 실계정 불필요), 03-mcp-poc의 실제 MCP 서버(Task 5의 `callMcpTool` 경유).

이 태스크는 새 기능을 추가하지 않고, "TokenHub만 mock, MCP는 실제 03-mcp-poc 서버"라는 조합으로
브릿지 전체가 진짜로 동작하는지 — 특히 `mart-viewer` role로 로그인한 사용자가
`fact_purchase`를 조회하려 하면 실제로 거부되고 03-mcp-poc의 감사 로그에 남는지 — 검증한다.

- [ ] **Step 1: 테스트 작성**

`04-web-chat-poc/tests/chat.e2e.test.ts`:

```typescript
import { describe, expect, it, vi } from "vitest";

vi.mock("../src/tokenhub.js", () => ({
  chatCompletion: vi.fn(),
}));
const { chatCompletion } = await import("../src/tokenhub.js");

const { app } = await import("../src/app.js");
const { createSession, SESSION_COOKIE_NAME } = await import("../src/session.js");
const { fetchToken } = await import("../../03-mcp-poc/src/auth.js");

describe("chat e2e (requires live 03-mcp-poc stack: postgres + keycloak + MCP server)", () => {
  it("mart-engineer can query fact_purchase through the real MCP server", async () => {
    const accessToken = await fetchToken("engineer1", "engineer1pw");
    const sessionId = createSession({
      email: "engineer1@example.com",
      realmRole: "mart-engineer",
      accessToken,
      refreshToken: "unused-in-this-test",
      accessTokenExpiresAt: Date.now() + 60_000,
    });

    vi.mocked(chatCompletion)
      .mockResolvedValueOnce({
        role: "assistant",
        content: "",
        tool_calls: [
          {
            id: "call_1",
            type: "function",
            function: {
              name: "query_mart",
              arguments: '{"sql":"SELECT count(*) AS n FROM mart.fact_purchase"}',
            },
          },
        ],
      })
      .mockResolvedValueOnce({ role: "assistant", content: "조회 완료" });

    const response = await app.request("/api/chat", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        cookie: `${SESSION_COOKIE_NAME}=${sessionId}`,
      },
      body: JSON.stringify({ message: "매출 건수 알려줘" }),
    });

    expect(response.status).toBe(200);
    const body = await response.json();
    expect(body.answer).toBe("조회 완료");

    const secondCallMessages = vi.mocked(chatCompletion).mock.calls[1][1];
    const toolResult = secondCallMessages.find((m: { role: string }) => m.role === "tool");
    expect(toolResult?.content).toContain('"n"');
  });

  it("mart-viewer is denied when querying fact_purchase, and the denial reaches TokenHub as a tool result", async () => {
    const accessToken = await fetchToken("viewer1", "viewer1pw");
    const sessionId = createSession({
      email: "viewer1@example.com",
      realmRole: "mart-viewer",
      accessToken,
      refreshToken: "unused-in-this-test",
      accessTokenExpiresAt: Date.now() + 60_000,
    });

    vi.mocked(chatCompletion)
      .mockResolvedValueOnce({
        role: "assistant",
        content: "",
        tool_calls: [
          {
            id: "call_1",
            type: "function",
            function: {
              name: "query_mart",
              arguments: '{"sql":"SELECT * FROM mart.fact_purchase"}',
            },
          },
        ],
      })
      .mockResolvedValueOnce({
        role: "assistant",
        content: "죄송해요, 그 데이터는 권한이 없어서 조회할 수 없어요.",
      });

    const response = await app.request("/api/chat", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        cookie: `${SESSION_COOKIE_NAME}=${sessionId}`,
      },
      body: JSON.stringify({ message: "매출 다 보여줘" }),
    });

    expect(response.status).toBe(200);
    const body = await response.json();
    expect(body.answer).toContain("권한이 없어서");

    const secondCallMessages = vi.mocked(chatCompletion).mock.calls[1][1];
    const toolResult = secondCallMessages.find((m: { role: string }) => m.role === "tool");
    expect(toolResult?.content.toLowerCase()).toMatch(/permission|denied|denied for/);
  });

  it("returns 401 when there is no session cookie", async () => {
    const response = await app.request("/api/chat", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ message: "hi" }),
    });
    expect(response.status).toBe(401);
  });
});
```

이 테스트는 03-mcp-poc의 `src/auth.ts`가 내보내는 `fetchToken`(테스트 전용 Direct Grant
헬퍼)을 상대경로로 직접 import한다 — 04번 POC가 03번 POC의 소스를 빌드에 포함시키는 게 아니라
테스트에서만 자격증명 발급 편의로 재사용하는 것이며, 03-mcp-poc가 `node_modules` 밖의 형제
디렉터리에 그대로 있어야 하므로 04번 POC의 `tsconfig.json`의 `include`에는 영향 없음(런타임
`tsx`가 상대 경로를 그대로 따라간다).

Run: `npm test -- tests/chat.e2e.test.ts`
Expected: 03-mcp-poc 스택(Postgres+Keycloak+MCP 서버)이 떠 있고 시드가 되어 있다면 PASS (3
tests). 관련 사전 준비:
```bash
cd ../03-mcp-poc && docker compose up -d && npm run migrate && npm run seed && npm run dev &
cd ../04-web-chat-poc
```

- [ ] **Step 2: Commit**

```bash
git add 04-web-chat-poc/tests/chat.e2e.test.ts
git commit -m "test: add e2e coverage for TokenHub-to-MCP bridge and mart-viewer denial"
```

---

### Task 9: README 작성

**Files:**
- Create: `04-web-chat-poc/README.md`

**Interfaces:** 없음(문서).

- [ ] **Step 1: README 작성**

`04-web-chat-poc/README.md`:

```markdown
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
```

- [ ] **Step 2: Commit**

```bash
git add 04-web-chat-poc/README.md
git commit -m "docs: add README for 04-web-chat-poc"
```
