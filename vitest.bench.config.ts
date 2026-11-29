import { defineConfig } from "vitest/config";

/**
 * The load tests, which are opt-in because they take minutes.
 *
 * A second config rather than `CAIRN_LOAD=1 vitest` in package.json: npm runs
 * scripts through cmd.exe on Windows, where that is not a variable assignment,
 * and spawning a shell to work around it fails differently again. Setting the
 * variable here needs no shell at all.
 */
export default defineConfig({
  test: {
    include: ["test/load.test.ts"],
    globalSetup: ["./test/global-setup.ts"],
    env: { CAIRN_LOAD: "1" },
    testTimeout: 600_000,
    hookTimeout: 300_000,
    pool: "forks",
  },
});
