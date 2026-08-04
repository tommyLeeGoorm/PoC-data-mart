import { config } from "dotenv";
import path from "node:path";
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

const port = Number(process.env.PORT ?? 8090);

if (import.meta.url === `file://${process.argv[1]}`) {
  // createMcpHonoApp()는 옵션 없이 호출되므로 host 기본값 '127.0.0.1'로 Host/Origin
  // 검증 가드가 자동 설치된다 (localhost가 아닌 Host 헤더는 인증 이전에 403). 이 POC는
  // 사내망 전용, localhost 클라이언트에서만 접근하면 되므로 allowedHosts를 넓히는 대신
  // bind 주소도 127.0.0.1로 맞춰서 "리스닝 범위"와 "허용 Host" 정책을 일치시킨다.
  serve({ fetch: app.fetch, port, hostname: "127.0.0.1" }, () => {
    console.error(`[server] listening on http://127.0.0.1:${port}/mcp`);
  });
}

export { app };
