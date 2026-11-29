import { defineConfig } from "vitest/config";

/**
 * The chaos suite. Opt-in, like the benchmark, and for the same reason: it
 * takes minutes and breaks things on purpose.
 *
 * No `globalSetup` here — these tests start and stop their own Postgres,
 * because one of them restarts it and killing the shared container would take
 * the rest of the run with it.
 */
export default defineConfig({
  test: {
    include: ["test/chaos.test.ts"],
    env: { CAIRN_CHAOS: "1" },
    testTimeout: 600_000,
    hookTimeout: 300_000,
    pool: "forks",
    // One container, one port, one test at a time.
    fileParallelism: false,
  },
});
