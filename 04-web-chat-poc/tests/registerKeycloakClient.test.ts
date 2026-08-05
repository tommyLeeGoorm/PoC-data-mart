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
