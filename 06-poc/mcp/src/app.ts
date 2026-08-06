import { config } from "dotenv";
import { readFileSync } from "node:fs";
import path from "node:path";
import { createServer as createHttpsServer } from "node:https";
import { serve } from "@hono/node-server";
import { createMcpHonoApp } from "@modelcontextprotocol/hono";
import { createMcpHandler } from "@modelcontextprotocol/server";
import {
  AuthError,
  extractRole,
  requireEmail,
  roleToDbRole,
  verifyToken,
} from "./auth.js";
import { buildServer, userContext } from "./server.js";

config({ path: path.resolve(process.cwd(), ".env") });

// 03-mcp-poc는 사내망 로컬 전용이라 127.0.0.1 bind + localhost-class 자동 방화벽(DNS
// rebinding 가드)을 그대로 썼다. 06-poc는 k8s ClusterIP Service 뒤에서 web-chat Pod의
// 요청을 받아야 하므로 0.0.0.0으로 bind해야 한다 — host가 localhost-class가 아니게 되면
// hono 쪽 가드는 자동으로 비활성화되고, 대신 NetworkPolicy(Task 20) + JWT aud 검증이
// 실질적인 접근 통제를 담당한다(k8s 클러스터 내부 신뢰 경계로 대체).
const host = process.env.HOST ?? "127.0.0.1";
const handler = createMcpHandler(buildServer);
const app = createMcpHonoApp({ host });

// k8s readinessProbe용 — /mcp는 인증이 걸려 있어 프로브로 못 쓴다(항상 401).
app.get("/healthz", (c) => c.json({ status: "ok" }));

app.use("/mcp", async (c, next) => {
  const authHeader = c.req.header("authorization") ?? "";
  if (!authHeader.startsWith("Bearer ")) {
    return c.json({ error: "missing bearer token" }, 401);
  }
  const token = authHeader.slice("Bearer ".length);

  try {
    const claims = await verifyToken(token);
    const email = requireEmail(claims);
    const realmRole = extractRole(claims);
    const dbRole = roleToDbRole(realmRole);
    return userContext.run({ email, realmRole, dbRole }, () => next());
  } catch (err) {
    if (err instanceof AuthError) {
      return c.json({ error: err.message }, err.statusCode as 401 | 403);
    }
    throw err;
  }
});

app.all("/mcp", (c) => handler.fetch(c.req.raw));

const port = Number(process.env.PORT ?? 8091);

// TLS는 Task 20에서 Secret으로 인증서가 마운트된 뒤에만 켠다(스펙 5-3) — 로컬 개발/테스트는
// 여전히 평문 HTTP로 동작해야 하므로 두 경로 다 남겨둔다.
const tlsCertPath = process.env.TLS_CERT_PATH;
const tlsKeyPath = process.env.TLS_KEY_PATH;
const tlsOptions =
  tlsCertPath && tlsKeyPath
    ? { cert: readFileSync(tlsCertPath), key: readFileSync(tlsKeyPath) }
    : null;

if (import.meta.url === `file://${process.argv[1]}`) {
  const scheme = tlsOptions ? "https" : "http";
  serve(
    tlsOptions
      ? { fetch: app.fetch, port, hostname: host, createServer: createHttpsServer, serverOptions: tlsOptions }
      : { fetch: app.fetch, port, hostname: host },
    () => {
      console.error(`[server] listening on ${scheme}://${host}:${port}/mcp`);
    }
  );
}

export { app };
