import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    // The tests count lock waiters of the whole database.
    fileParallelism: false,
    include: ["tests/postgres/**/*.test.ts"],
    testTimeout: 30_000,
  },
});
