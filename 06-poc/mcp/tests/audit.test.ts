import { beforeEach, describe, expect, it } from "vitest";
import { getPgPool } from "../src/db.js";
import { logQuery } from "../src/audit.js";

describe("logQuery", () => {
  beforeEach(async () => {
    const pool = getPgPool("poc");
    await pool.query("TRUNCATE mart.query_audit_log");
  });

  it("records a success entry", async () => {
    await logQuery("engineer1@example.com", "mart_reader_engineer", "SELECT 1", 1, "success");

    const pool = getPgPool("poc");
    const result = await pool.query("SELECT * FROM mart.query_audit_log");
    const row = result.rows[0];

    expect(row.user_email).toBe("engineer1@example.com");
    expect(row.role_used).toBe("mart_reader_engineer");
    expect(row.sql_text).toBe("SELECT 1");
    expect(row.row_count).toBe(1);
    expect(row.status).toBe("success");
  });

  it("records a denied entry with null row_count", async () => {
    await logQuery(
      "viewer1@example.com",
      "mart_reader_viewer",
      "SELECT * FROM mart.fact_purchase",
      null,
      "denied"
    );

    const pool = getPgPool("poc");
    const result = await pool.query("SELECT * FROM mart.query_audit_log");
    const row = result.rows[0];

    expect(row.status).toBe("denied");
    expect(row.row_count).toBeNull();
  });
});
