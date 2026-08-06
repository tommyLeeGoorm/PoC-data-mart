import { config } from "dotenv";
import path from "node:path";
import { Hono } from "hono";
import { serve } from "@hono/node-server";
import { serveStatic } from "@hono/node-server/serve-static";
import { getCookie, setCookie, deleteCookie } from "hono/cookie";
import { loadConfig } from "./config.js";
import { buildLoginRedirect, exchangeCode, refreshTokens } from "./oidc.js";
import { createSession, getSession, updateSession, deleteSession } from "./session.js";
import { handleChat } from "./chatHandler.js";

config({ path: path.resolve(process.cwd(), ".env") });

const cfg = loadConfig();
const app = new Hono();

const PENDING_COOKIE_NAME = "oauth_pending";
const SESSION_COOKIE_NAME = cfg.sessionCookieName;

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
      const refreshedSession = getSession(sessionId);
      if (!refreshedSession) {
        return c.json({ error: "session expired" }, 401);
      }
      session = refreshedSession;
    } catch {
      return c.json({ error: "session expired" }, 401);
    }
  }

  let body: { message: string };
  try {
    body = await c.req.json<{ message: string }>();
  } catch (err) {
    console.error("Failed to parse request body:", err);
    return c.json({ error: "malformed request" }, 400);
  }

  if (typeof body.message !== "string" || body.message.trim().length === 0) {
    return c.json({ error: "message is required" }, 400);
  }

  try {
    const answer = await handleChat(cfg, session, sessionId, body.message);
    return c.json({ answer });
  } catch (err) {
    console.error("Chat error:", err);
    return c.json(
      { error: "일시적인 오류가 발생했습니다. 잠시 후 다시 시도해주세요." },
      502
    );
  }
});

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

const port = cfg.port;

if (import.meta.url === `file://${process.argv[1]}`) {
  serve({ fetch: app.fetch, port }, () => {
    console.error(`[server] listening on http://localhost:${port}`);
  });
}

export { app };
