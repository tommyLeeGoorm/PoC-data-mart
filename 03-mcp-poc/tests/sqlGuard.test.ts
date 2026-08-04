import { describe, expect, it } from "vitest";
import { SqlGuardError, ensureSelectOnly } from "../src/sqlGuard.js";

describe("ensureSelectOnly", () => {
  it("allows a plain SELECT", () => {
    expect(() => ensureSelectOnly("SELECT * FROM mart.dim_product")).not.toThrow();
  });

  it("allows lowercase select with leading whitespace", () => {
    expect(() => ensureSelectOnly("  select id from mart.fact_purchase")).not.toThrow();
  });

  it("rejects INSERT", () => {
    expect(() => ensureSelectOnly("INSERT INTO mart.dim_product (id) VALUES ('x')")).toThrow(
      SqlGuardError
    );
  });

  it("rejects DELETE", () => {
    expect(() => ensureSelectOnly("DELETE FROM mart.fact_purchase")).toThrow(SqlGuardError);
  });

  it("rejects DROP", () => {
    expect(() => ensureSelectOnly("DROP TABLE mart.fact_purchase")).toThrow(SqlGuardError);
  });

  it("rejects a stacked statement disguised behind a SELECT", () => {
    expect(() => ensureSelectOnly("SELECT 1; DROP TABLE mart.fact_purchase;")).toThrow(
      SqlGuardError
    );
  });
});
