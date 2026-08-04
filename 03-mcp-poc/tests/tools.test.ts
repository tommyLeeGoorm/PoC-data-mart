import { beforeEach, describe, expect, it } from "vitest";
import { getPgPool } from "../src/db.js";
import { SqlGuardError } from "../src/sqlGuard.js";
import { listMartTables, queryMart } from "../src/tools.js";
import { seed } from "../seed/seedMartData.js";

describe("tools", () => {
  beforeEach(async () => {
    const pool = getPgPool("poc");
    await pool.query("TRUNCATE mart.fact_purchase, mart.dim_product, mart.query_audit_log");
    await pool.query("ALTER SEQUENCE mart.query_audit_log_id_seq RESTART WITH 1");
    await seed();
  });

  it("lets engineer read fact_purchase", async () => {
    const rows = await queryMart(
      "SELECT id, user_id, amount FROM mart.fact_purchase ORDER BY id",
      "engineer1@example.com",
      "mart_reader_engineer"
    );

    expect(rows).toHaveLength(3);
    expect(rows[0].id).toBe("pl1");

    const pool = getPgPool("poc");
    const audit = await pool.query("SELECT * FROM mart.query_audit_log");
    expect(audit.rows[0].status).toBe("success");
    expect(audit.rows[0].row_count).toBe(3);
  });

  it("denies viewer reading fact_purchase", async () => {
    await expect(
      queryMart("SELECT * FROM mart.fact_purchase", "viewer1@example.com", "mart_reader_viewer")
    ).rejects.toThrow();

    const pool = getPgPool("poc");
    const audit = await pool.query("SELECT * FROM mart.query_audit_log");
    expect(audit.rows[0].status).toBe("error");
    expect(audit.rows[0].row_count).toBeNull();
  });

  it("lets viewer read dim_product", async () => {
    const rows = await queryMart(
      "SELECT product_code, name FROM mart.dim_product ORDER BY product_code",
      "viewer1@example.com",
      "mart_reader_viewer"
    );

    expect(rows).toHaveLength(2);
  });

  it("rejects non-SELECT before hitting the database", async () => {
    await expect(
      queryMart("DELETE FROM mart.fact_purchase", "engineer1@example.com", "mart_reader_engineer")
    ).rejects.toThrow(SqlGuardError);

    const pool = getPgPool("poc");
    const audit = await pool.query("SELECT * FROM mart.query_audit_log");
    expect(audit.rows[0].status).toBe("denied");
  });

  it("lists mart tables with columns", async () => {
    const tables = await listMartTables("mart_reader_engineer");

    const tableNames = new Set(tables.map((t) => t.table_name));
    expect(tableNames.has("fact_purchase")).toBe(true);
    expect(tableNames.has("dim_product")).toBe(true);
  });
});
