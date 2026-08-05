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
