import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    setupFiles: ["./tests/setup.ts"],
    globals: true,
    testTimeout: 15000,
    // e2e 테스트들이 kubectl port-forward 터널 하나를 공유한다 — 파일을 병렬로 돌리면
    // 동시 접속이 겹치면서 타임아웃이 난다(실측). 03-mcp-poc가 이미 이 이유로 걸어둔
    // 설정을 그대로 가져온다.
    fileParallelism: false,
  },
});
