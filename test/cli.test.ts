import { randomUUID } from "node:crypto";

import { describe, expect, it } from "vitest";

import {
  formatAge,
  formatDuration,
  formatHealth,
  formatRunDetail,
  formatRunList,
  shortId,
} from "../src/cli/format.js";
import type { Journal, JournalEntry } from "../src/journal.js";
import { SCHEMA_NAME } from "../src/sql.js";
import {
  claimTasks,
  getRun,
  listRuns,
  parkRun,
  resolveRunId,
  startRun,
  unparkRun,
  type QueueHealth,
  type RunRecord,
  type RunSummary,
} from "../src/store.js";
import { hasDatabase, withMigratedDatabase } from "./helpers/database.js";

const NOW = new Date("2026-11-29T12:00:00Z");
const ago = (ms: number) => new Date(NOW.getTime() - ms);

function summary(overrides: Partial<RunSummary> = {}): RunSummary {
  return {
    id: "0196f1a0-1111-7000-8000-000000000001",
    workflowName: "onboard",
    workflowId: "cust-1",
    status: "completed",
    stallReason: null,
    journalLen: 2,
    createdAt: ago(60_000),
    closedAt: ago(30_000),
    ...overrides,
  };
}

function record(overrides: Partial<RunRecord> = {}): RunRecord {
  return {
    ...summary(),
    input: null,
    output: null,
    error: null,
    cancelRequestedAt: null,
    cancelReason: null,
    ...overrides,
  };
}

function entry(overrides: Partial<JournalEntry> & { key: string }): JournalEntry {
  return {
    status: "completed",
    attempt: 1,
    output: null,
    error: null,
    startedAt: ago(60_000),
    completedAt: ago(59_880),
    ...overrides,
  };
}

const journalOf = (...entries: JournalEntry[]): Journal =>
  new Map(entries.map((item) => [item.key, item]));

describe("formatDuration", () => {
  it.each([
    [0, "0ms"],
    [120, "120ms"],
    [999, "999ms"],
    [1_000, "1.0s"],
    [1_240, "1.2s"],
    [59_000, "59.0s"],
    [60_000, "1m"],
    [3_600_000, "1h"],
    [86_400_000, "1d"],
    [864_000_000, "10d"],
  ])("renders %ims as %s", (ms, expected) => {
    expect(formatDuration(ms)).toBe(expected);
  });
});

describe("formatAge", () => {
  it("reads as an age", () => {
    expect(formatAge(ago(120_000), NOW)).toBe("2m ago");
  });

  // Clock skew between the database and the process is normal, and a run that
  // appears to start in the future should not render as "-3s ago".
  it("does not render a negative age", () => {
    expect(formatAge(new Date(NOW.getTime() + 3_000), NOW)).toBe("just now");
  });
});

describe("shortId", () => {
  it("keeps enough to recognise a run", () => {
    expect(shortId("0196f1a0-1111-7000-8000-000000000001")).toBe("0196f1a0");
  });
});

describe("formatRunList", () => {
  it("says so when there is nothing", () => {
    expect(formatRunList([], NOW)).toBe("No runs.");
  });

  it("lines up its columns whatever the field widths", () => {
    const lines = formatRunList(
      [
        summary({ workflowName: "onboard", workflowId: "cust-1" }),
        summary({ workflowName: "a-much-longer-workflow", workflowId: "x" }),
      ],
      NOW,
    ).split("\n");

    expect(lines[0]).toContain("WORKFLOW");
    // Every row's STATUS column starts at the same offset as the header's.
    const statusAt = lines[0]!.indexOf("STATUS");
    for (const line of lines.slice(1)) {
      expect(line.slice(statusAt).startsWith("completed")).toBe(true);
    }
  });

  it("flags a stalled run with its reason", () => {
    const output = formatRunList(
      [summary({ status: "running", stallReason: "unroutable" })],
      NOW,
    );
    expect(output).toContain("[unroutable]");
  });
});

describe("formatRunDetail", () => {
  it("puts the run's identity and state at the top", () => {
    const output = formatRunDetail(record(), journalOf(), NOW);

    expect(output).toContain("workflow onboard  key cust-1");
    expect(output).toContain("status   completed");
    expect(output).toContain("No steps recorded yet.");
  });

  it("orders steps by when they started, not by key", () => {
    const output = formatRunDetail(
      record(),
      journalOf(
        entry({ key: "zebra#0", startedAt: ago(10_000) }),
        entry({ key: "apple#0", startedAt: ago(50_000) }),
      ),
      NOW,
    );

    expect(output.indexOf("apple#0")).toBeLessThan(output.indexOf("zebra#0"));
  });

  it("shows each step's outcome, elapsed time and retries", () => {
    const output = formatRunDetail(
      record(),
      journalOf(
        entry({ key: "charge-card#0", output: "ch_1a2b", attempt: 3 }),
        entry({
          key: "welcome-email#0",
          status: "failed",
          error: { type: "Error", message: "smtp timeout" },
          completedAt: ago(58_000),
        }),
      ),
      NOW,
    );

    expect(output).toContain('"ch_1a2b"');
    expect(output).toContain("attempt 3");
    expect(output).toContain("smtp timeout");
    expect(output).toContain("120ms");
  });

  it("truncates a long result rather than flooding the terminal", () => {
    const output = formatRunDetail(
      record(),
      journalOf(entry({ key: "download#0", output: "y".repeat(500) })),
      NOW,
    );

    expect(output).toContain("...");
    expect(output.split("\n").every((line) => line.length < 120)).toBe(true);
  });

  it("reports a cancellation that has been requested but not finished", () => {
    const output = formatRunDetail(
      record({
        status: "running",
        closedAt: null,
        cancelRequestedAt: ago(5_000),
        cancelReason: "user pressed stop",
      }),
      journalOf(),
      NOW,
    );

    expect(output).toContain("cancel   requested 5.0s ago — user pressed stop");
  });
});

describe("formatHealth", () => {
  const health: QueueHealth = {
    oldestUnprogressedSeconds: null,
    claimable: 3,
    leased: 1,
    expired: 0,
    scheduled: 2,
    parked: 1,
  };

  it("reports no waiting work as none rather than zero seconds", () => {
    const output = formatHealth(health, new Map());

    expect(output).toContain("oldest unprogressed  none");
    expect(output).toContain("claimable  3");
    expect(output).not.toContain("stalled runs");
  });

  it("renders a waiting age as a duration", () => {
    const output = formatHealth(
      { ...health, oldestUnprogressedSeconds: 125 },
      new Map(),
    );
    expect(output).toContain("oldest unprogressed  2m");
  });

  it("lists stalled runs by reason when there are any", () => {
    const output = formatHealth(
      health,
      new Map([
        ["unroutable", 2],
        ["poison", 1],
      ]),
    );

    expect(output).toContain("stalled runs:");
    expect(output).toContain("poison  1");
    expect(output).toContain("unroutable  2");
  });
});

describe.skipIf(!hasDatabase)("listRuns", () => {
  it("returns the newest first", async () => {
    await withMigratedDatabase(async ({ client }) => {
      for (const workflowId of ["a", "b", "c"]) {
        await startRun(client, { workflowName: "w", workflowId });
      }

      const runs = await listRuns(client);
      expect(runs).toHaveLength(3);
      expect(runs[0]!.createdAt.getTime()).toBeGreaterThanOrEqual(
        runs[2]!.createdAt.getTime(),
      );
    });
  });

  it("filters by status and by workflow", async () => {
    await withMigratedDatabase(async ({ client }) => {
      await startRun(client, { workflowName: "alpha", workflowId: "a" });
      await startRun(client, { workflowName: "beta", workflowId: "b" });
      await claimTasks(client, { workerId: randomUUID(), limit: 1 });

      expect(await listRuns(client, { workflowName: "alpha" })).toHaveLength(1);
      expect(await listRuns(client, { status: "pending" })).toHaveLength(2);
      expect(await listRuns(client, { status: "completed" })).toHaveLength(0);
    });
  });

  it("honours the limit and rejects a nonsensical one", async () => {
    await withMigratedDatabase(async ({ client }) => {
      for (const workflowId of ["a", "b", "c"]) {
        await startRun(client, { workflowName: "w", workflowId });
      }

      expect(await listRuns(client, { limit: 2 })).toHaveLength(2);
      await expect(listRuns(client, { limit: 0 })).rejects.toThrow(/limit/);
    });
  });
});

describe.skipIf(!hasDatabase)("resolveRunId", () => {
  // Listings print a short id, so anything taking a run id has to accept what
  // the listing printed — otherwise the two commands cannot be used together.
  it("accepts the short id a listing prints", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });

      expect(await resolveRunId(client, runId.slice(0, 8))).toEqual({
        kind: "found",
        runId,
      });
      expect(await resolveRunId(client, runId)).toEqual({ kind: "found", runId });
    });
  });

  it("is case-insensitive", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });

      expect(await resolveRunId(client, runId.slice(0, 8).toUpperCase())).toEqual({
        kind: "found",
        runId,
      });
    });
  });

  it("reports when nothing matches", async () => {
    await withMigratedDatabase(async ({ client }) => {
      expect(await resolveRunId(client, "deadbeef")).toEqual({ kind: "not-found" });
    });
  });

  it("reports an ambiguous prefix rather than guessing", async () => {
    await withMigratedDatabase(async ({ client }) => {
      // Two runs whose ids share a first character is overwhelmingly likely
      // across enough runs; force it by inserting ids we choose.
      for (const id of [
        "aaaaaaaa-1111-7000-8000-000000000001",
        "aaaaaaaa-1111-7000-8000-000000000002",
      ]) {
        await client.query(
          `INSERT INTO ${SCHEMA_NAME}.run (id, workflow_name, workflow_id)
           VALUES ($1::uuid, 'w', $1)`,
          [id],
        );
      }

      expect(await resolveRunId(client, "aaaaaaaa")).toEqual({
        kind: "ambiguous",
        matches: 2,
      });
    });
  });

  it("refuses a prefix too short to mean anything", async () => {
    await withMigratedDatabase(async ({ client }) => {
      await expect(resolveRunId(client, "a")).rejects.toThrow(/between 4 and 36/);
      await expect(resolveRunId(client, "nope!")).rejects.toThrow(/hexadecimal/);
    });
  });
});

describe.skipIf(!hasDatabase)("unparkRun", () => {
  // Without this, parking would be a worse outcome than failing: the run would
  // be stuck with no way back.
  it("makes a parked run claimable again and clears its reason", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });
      const [task] = await claimTasks(client, { workerId: randomUUID() });
      await parkRun(client, task!, "unroutable");

      expect(await claimTasks(client, { workerId: randomUUID() })).toEqual([]);

      expect(await unparkRun(client, runId)).toBe(true);
      expect((await getRun(client, runId))?.stallReason).toBeNull();
      expect(await claimTasks(client, { workerId: randomUUID() })).toHaveLength(1);
    });
  });

  it("reports false for a run that is not parked", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });

      expect(await unparkRun(client, runId)).toBe(false);
      expect(await unparkRun(client, randomUUID())).toBe(false);
    });
  });

  it("leaves available_at as a real timestamp, not infinity", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });
      const [task] = await claimTasks(client, { workerId: randomUUID() });
      await parkRun(client, task!, "poison");
      await unparkRun(client, runId);

      const { rows } = await client.query<{ available_at: Date | string }>(
        `SELECT available_at FROM ${SCHEMA_NAME}.task`,
      );
      expect(String(rows[0]!.available_at)).not.toMatch(/infinity/i);
    });
  });
});
