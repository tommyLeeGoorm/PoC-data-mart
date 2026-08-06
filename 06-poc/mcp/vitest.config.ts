import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    setupFiles: ["./tests/setup.ts"],
    globals: true,
    testTimeout: 15000,
    fileParallelism: false,
  },
});
