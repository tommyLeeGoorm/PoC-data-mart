import { afterAll, beforeEach, describe, expect, it } from "vitest";
import { closeAllPools, getPgPool } from "../src/db.js";
import { SqlGuardError } from "../src/sqlGuard.js";
import { listMartTables, queryMart } from "../src/tools.js";

describe("tools", () => {
  beforeEach(async () => {
    const pool = getPgPool("poc");
    await pool.query("TRUNCATE mart.query_audit_log");
    await pool.query("ALTER SEQUENCE mart.query_audit_log_id_seq RESTART WITH 1");
  });

  afterAll(async () => {
    await closeAllPools();
  });

  it("lets engineer read marts_core.fact_purchase", async () => {
    const rows = await queryMart(
      "SELECT purchase_id, status FROM marts_core.fact_purchase ORDER BY purchase_id",
      "engineer1@example.com",
      "mart_reader_engineer"
    );

    expect(rows.length).toBeGreaterThan(0);

    const pool = getPgPool("poc");
    const audit = await pool.query("SELECT * FROM mart.query_audit_log");
    expect(audit.rows[0].status).toBe("success");
    expect(audit.rows[0].row_count).toBe(rows.length);
  });

  // 스펙 3-3-3: viewer는 marts_finance만 — marts_core는 GRANT가 없으므로 DB 레벨에서 거부된다.
  it("denies viewer reading marts_core (스펙 3-3-3: viewer는 marts_finance만)", async () => {
    await expect(
      queryMart(
        "SELECT * FROM marts_core.fact_purchase",
        "viewer1@example.com",
        "mart_reader_viewer"
      )
    ).rejects.toThrow();

    const pool = getPgPool("poc");
    const audit = await pool.query("SELECT * FROM mart.query_audit_log");
    expect(audit.rows[0].status).toBe("error");
    expect(audit.rows[0].row_count).toBeNull();
  });

  it("lets viewer read marts_finance.daily_revenue", async () => {
    const rows = await queryMart(
      "SELECT revenue_date, total_revenue FROM marts_finance.daily_revenue ORDER BY revenue_date",
      "viewer1@example.com",
      "mart_reader_viewer"
    );

    expect(rows.length).toBeGreaterThan(0);
  });

  it("rejects non-SELECT before hitting the database", async () => {
    await expect(
      queryMart(
        "DELETE FROM marts_core.fact_purchase",
        "engineer1@example.com",
        "mart_reader_engineer"
      )
    ).rejects.toThrow(SqlGuardError);

    const pool = getPgPool("poc");
    const audit = await pool.query("SELECT * FROM mart.query_audit_log");
    expect(audit.rows[0].status).toBe("denied");
  });

  it("lists marts_* tables with schema-qualified columns for engineer", async () => {
    const tables = await listMartTables("mart_reader_engineer");

    const schemas = new Set(tables.map((t) => t.table_schema));
    expect(schemas.has("marts_core")).toBe(true);
    expect(schemas.has("marts_finance")).toBe(true);
    expect(schemas.has("marts_education")).toBe(true);
  });

  it("lists only marts_finance tables for viewer (DB GRANT filters the rest)", async () => {
    const tables = await listMartTables("mart_reader_viewer");

    const schemas = new Set(tables.map((t) => t.table_schema));
    expect(schemas).toEqual(new Set(["marts_finance"]));
  });
});
