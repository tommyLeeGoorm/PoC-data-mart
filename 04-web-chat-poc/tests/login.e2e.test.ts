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

    // Must use the exact registered redirect_uri origin (http://localhost:3000)
    // for the callback request: openid-client's authorizationCodeGrant() derives
    // the redirect_uri sent to the token endpoint from the current request URL,
    // and Hono's app.request() defaults relative paths to http://localhost
    // (no port), which would mismatch the redirect_uri registered on the
    // web-chat Keycloak client and cause the token exchange to fail.
    const callbackResponse = await app.request(
      `http://localhost:3000/callback${redirectToCallback.search}`,
      { headers: { cookie: `oauth_pending=${pendingCookie}` }, redirect: "manual" }
    );
    expect(callbackResponse.status).toBe(302);
    const sessionCookie = extractSetCookie(callbackResponse, "session_id");
    expect(sessionCookie).toBeDefined();
  });
});
