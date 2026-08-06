import { describe, expect, it } from "vitest";
import { SqlGuardError, ensureSelectOnly } from "../src/sqlGuard.js";

describe("ensureSelectOnly", () => {
  it("allows a plain SELECT", () => {
    expect(() => ensureSelectOnly("SELECT * FROM marts_finance.daily_revenue")).not.toThrow();
  });

  it("allows lowercase select with leading whitespace", () => {
    expect(() => ensureSelectOnly("  select id from marts_core.fact_purchase")).not.toThrow();
  });

  it("rejects INSERT", () => {
    expect(() =>
      ensureSelectOnly("INSERT INTO marts_core.fact_purchase (purchase_id) VALUES ('x')")
    ).toThrow(SqlGuardError);
  });

  it("rejects DELETE", () => {
    expect(() => ensureSelectOnly("DELETE FROM marts_core.fact_purchase")).toThrow(SqlGuardError);
  });

  it("rejects DROP", () => {
    expect(() => ensureSelectOnly("DROP TABLE marts_core.fact_purchase")).toThrow(SqlGuardError);
  });

  it("rejects a stacked statement disguised behind a SELECT", () => {
    expect(() =>
      ensureSelectOnly("SELECT 1; DROP TABLE marts_core.fact_purchase;")
    ).toThrow(SqlGuardError);
  });
});
