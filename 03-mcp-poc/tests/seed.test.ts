import { afterAll, beforeEach, describe, expect, it } from "vitest";
import { getPgPool } from "../src/db.js";
import { seed } from "../seed/seedMartData.js";

describe("seed", () => {
  beforeEach(async () => {
    const pool = getPgPool("poc");
    await pool.query(
      "TRUNCATE mart.fact_purchase, mart.dim_product, mart.query_audit_log"
    );
    await pool.query("ALTER SEQUENCE mart.query_audit_log_id_seq RESTART WITH 1");
  });

  it("creates the expected number of rows", async () => {
    await seed();

    const pool = getPgPool("poc");
    const factCount = await pool.query("SELECT count(*) FROM mart.fact_purchase");
    const dimCount = await pool.query("SELECT count(*) FROM mart.dim_product");

    expect(Number(factCount.rows[0].count)).toBe(3);
    expect(Number(dimCount.rows[0].count)).toBe(2);
  });
});
