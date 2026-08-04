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
