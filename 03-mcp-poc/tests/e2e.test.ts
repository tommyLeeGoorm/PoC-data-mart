import { beforeEach, describe, expect, it } from "vitest";
import { app } from "../src/app.js";
import { extractRole, fetchToken, roleToDbRole, verifyToken } from "../src/auth.js";
import { getPgPool } from "../src/db.js";
import { seed } from "../seed/seedMartData.js";

describe("e2e", () => {
  beforeEach(async () => {
    const pool = getPgPool("poc");
    await pool.query("TRUNCATE mart.fact_purchase, mart.dim_product, mart.query_audit_log");
    await seed();
  });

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
});
