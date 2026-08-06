import { describe, expect, it } from "vitest";
import { app } from "../src/app.js";
import { extractRole, fetchToken, roleToDbRole, verifyToken } from "../src/auth.js";

describe("e2e", () => {
  it("rejects /mcp requests without a bearer token", async () => {
    // Hono's `app.request()` test helper builds a Request without a Host
    // header (unlike a real HTTP client, which always sends one). Without it,
    // `createMcpHonoApp()`'s built-in DNS-rebinding-protection middleware
    // 403s before our auth middleware even runs. Set Host explicitly so this
    // test actually exercises our 401 path instead of that unrelated guard.
    const response = await app.request("/mcp", {
      method: "POST",
      headers: { host: "localhost" },
    });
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

  // 스펙 5-1/8: web-chat용(aud != mcp-server) 토큰으로 MCP를 직접 호출하면 403이어야 한다.
  it("rejects /mcp requests carrying a token whose aud is not mcp-server", async () => {
    const token = await fetchToken("engineer1", "engineer1pw", "aud-test-client");

    const response = await app.request("/mcp", {
      method: "POST",
      headers: { host: "localhost", authorization: `Bearer ${token}` },
    });
    expect(response.status).toBe(403);
  });
});
