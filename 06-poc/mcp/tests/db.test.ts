import { describe, expect, it, afterAll, afterEach } from "vitest";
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

describe("getPgPool credential loading (regression for lazy env read)", () => {
  const NON_DEFAULT_PASSWORD = "regression-test-non-default-pw-42";
  const ORIGINAL_ENV_VALUE = process.env.MART_READER_VIEWER_PASSWORD ?? "viewer_pw";

  afterEach(async () => {
    // 실제 DB 롤 비밀번호와 env 변수를 모두 원상 복구해서 다른 테스트 파일에 영향을 주지 않게 한다.
    const adminPool = getPgPool("poc");
    await adminPool.query(`ALTER ROLE mart_reader_viewer PASSWORD '${ORIGINAL_ENV_VALUE}'`);
    process.env.MART_READER_VIEWER_PASSWORD = ORIGINAL_ENV_VALUE;
  });

  afterAll(async () => {
    await closeAllPools();
  });

  it("reads MART_READER_VIEWER_PASSWORD at pool-creation time, not at module import time", async () => {
    const adminPool = getPgPool("poc");
    await adminPool.query(`ALTER ROLE mart_reader_viewer PASSWORD '${NON_DEFAULT_PASSWORD}'`);

    process.env.MART_READER_VIEWER_PASSWORD = NON_DEFAULT_PASSWORD;

    const viewerPool = getPgPool("mart_reader_viewer");
    const result = await viewerPool.query("SELECT 1 AS one");
    expect(result.rows[0].one).toBe(1);
  });
});
