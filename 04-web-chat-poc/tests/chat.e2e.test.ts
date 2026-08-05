import { config } from "dotenv";
import path from "node:path";
import { beforeEach, describe, expect, it, vi } from "vitest";

// fetchToken (imported below from the sibling 03-mcp-poc) reads KEYCLOAK_TOKEN_URL /
// KEYCLOAK_CLIENT_ID from process.env at call time. 04-web-chat-poc's own .env (already
// loaded by tests/setup.ts) doesn't define those — they're 03-mcp-poc's Direct Grant
// client config, not this app's OIDC client. Load 03-mcp-poc's .env here too so this
// e2e test can request real Keycloak tokens without duplicating those values in
// 04-web-chat-poc's config. dotenv does not overwrite already-set vars, so this only
// supplements the existing env.
config({ path: path.resolve(process.cwd(), "../03-mcp-poc/.env") });

vi.mock("../src/tokenhub.js", () => ({
  chatCompletion: vi.fn(),
}));
const { chatCompletion } = await import("../src/tokenhub.js");

const { app } = await import("../src/app.js");
const { createSession } = await import("../src/session.js");
const { fetchToken } = await import("../../03-mcp-poc/src/auth.js");

const SESSION_COOKIE_NAME = "session_id";

describe("chat e2e (requires live 03-mcp-poc stack: postgres + keycloak + MCP server)", () => {
  // chatCompletion is a module-level mock shared across every test in this file (it's
  // created once by vi.mock, not per-test). Without resetting it, vi.fn()'s mock.calls
  // history accumulates across tests, so a later test's `mock.calls[1]` indexing would
  // silently read an earlier test's call data instead of its own — exactly the kind of
  // bug that would mask whether the real permission denial actually happened.
  beforeEach(() => {
    vi.mocked(chatCompletion).mockReset();
  });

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
