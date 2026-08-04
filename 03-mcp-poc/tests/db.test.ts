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
  const ORIGINAL_ENV_VALUE =
    process.env.MART_READER_VIEWER_PASSWORD ?? "mart_reader_viewer_pw";

  afterEach(async () => {
    // 실제 DB 롤 비밀번호와 env 변수를 모두 원상 복구해서 다른 테스트 파일에 영향을 주지 않게 한다.
    const adminPool = getPgPool("poc");
    await adminPool.query(
      `ALTER ROLE mart_reader_viewer PASSWORD '${ORIGINAL_ENV_VALUE}'`
    );
    process.env.MART_READER_VIEWER_PASSWORD = ORIGINAL_ENV_VALUE;
  });

  afterAll(async () => {
    await closeAllPools();
  });

  it("reads MART_READER_VIEWER_PASSWORD at pool-creation time, not at module import time", async () => {
    // db.ts 모듈은 이미 (setup.ts의 dotenv.config() 이후) 다른 테스트에서 import된 상태다.
    // 만약 자격증명을 module-eval 시점에 top-level 상수로 굳혀버렸다면, 여기서 env 값을
    // 바꿔도 getPgPool()은 여전히 예전 값을 쓰게 되고 이 테스트는 실패해야 한다.
    const adminPool = getPgPool("poc");
    await adminPool.query(
      `ALTER ROLE mart_reader_viewer PASSWORD '${NON_DEFAULT_PASSWORD}'`
    );

    process.env.MART_READER_VIEWER_PASSWORD = NON_DEFAULT_PASSWORD;

    // db.ts는 role별로 pool을 캐시하므로, 이 프로세스에서 이미 mart_reader_viewer용 pool이
    // 생성된 적이 없다는 전제가 필요하다 — 이전 describe의 afterAll이 pools를 비워줬으므로 안전하다.
    const viewerPool = getPgPool("mart_reader_viewer");
    const result = await viewerPool.query("SELECT 1 AS one");
    expect(result.rows[0].one).toBe(1);
  });
});
