import { describe, expect, it, afterAll } from "vitest";
import { closeAllPools, getPgPool } from "../src/db.js";

describe("getPgPool", () => {
  it("connects successfully as the poc role", async () => {
    const pool = getPgPool("poc");
    const result = await pool.query("SELECT 1 AS one");
    expect(result.rows[0].one).toBe(1);
  });

  afterAll(async () => {
    await closeAllPools();
  });
});
