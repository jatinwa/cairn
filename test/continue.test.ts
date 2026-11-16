import { randomUUID } from "node:crypto";

import { Pool, type Client } from "pg";
import { describe, expect, it } from "vitest";

import { JournalLimitError } from "../src/errors.js";
import { executeTask } from "../src/execute.js";
import { readJournal } from "../src/journal.js";
import { SCHEMA_NAME } from "../src/sql.js";
import {
  cancelRun,
  claimTasks,
  continueRunAsNew,
  getRun,
  startRun,
  type ClaimedTask,
} from "../src/store.js";
import {
  continueAsNew,
  defineWorkflow,
  sleep,
  step,
  type RegisteredWorkflow,
} from "../src/workflow.js";
import { createWorker } from "../src/worker.js";
import { hasDatabase, withMigratedDatabase } from "./helpers/database.js";

const delay = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

function registry(...definitions: RegisteredWorkflow[]): Map<string, RegisteredWorkflow> {
  return new Map(definitions.map((definition) => [definition.name, definition]));
}

async function claim(client: Client): Promise<ClaimedTask> {
  const [task] = await claimTasks(client, { workerId: randomUUID() });
  return task!;
}

async function openRuns(client: Client, workflowId: string): Promise<number> {
  const { rows } = await client.query<{ count: string }>(
    `SELECT count(*)::text AS count FROM ${SCHEMA_NAME}.run
      WHERE workflow_id = $1 AND closed_at IS NULL`,
    [workflowId],
  );
  return Number(rows[0]!.count);
}

describe.skipIf(!hasDatabase)("continueAsNew", () => {
  it("retires the run and starts a successor with an empty journal", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const renewing = defineWorkflow<{ month: number }, string>(
        "renewing",
        async (_ctx, input) => {
          await step("charge", () => `ch_${input.month}`);
          return continueAsNew({ month: input.month + 1 });
        },
      );

      const { runId } = await startRun(client, {
        workflowName: "renewing",
        workflowId: "sub-1",
        input: { month: 1 },
      });
      const outcome = await executeTask(
        { client, workflows: registry(renewing) },
        await claim(client),
      );

      expect(outcome.kind).toBe("continued");
      const successorRunId =
        outcome.kind === "continued" ? outcome.successorRunId : undefined;
      expect(successorRunId).toBeDefined();

      const predecessor = await getRun(client, runId);
      expect(predecessor?.status).toBe("continued");
      expect(predecessor?.closedAt).toBeInstanceOf(Date);

      const successor = await getRun(client, successorRunId!);
      expect(successor?.status).toBe("pending");
      expect(successor?.workflowId).toBe("sub-1");
      expect(successor?.input).toEqual({ month: 2 });
      expect(successor?.journalLen).toBe(0);
      expect((await readJournal(client, successorRunId!)).size).toBe(0);
    });
  });

  // The handover has to be atomic or the `run_open_per_workflow_id` index
  // would either reject the successor or leave a gap another startRun could win.
  it("never leaves two open runs for one workflow id", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const looping = defineWorkflow<void, string>("looping", async () =>
        continueAsNew(),
      );

      await startRun(client, { workflowName: "looping", workflowId: "sub-1" });
      await executeTask({ client, workflows: registry(looping) }, await claim(client));

      expect(await openRuns(client, "sub-1")).toBe(1);

      const { rows } = await client.query<{ count: string }>(
        `SELECT count(*)::text AS count FROM ${SCHEMA_NAME}.task`,
      );
      expect(rows[0]!.count).toBe("1");
    });
  });

  it("links the successor back to its predecessor", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const looping = defineWorkflow<void, string>("looping", async () =>
        continueAsNew(),
      );

      const { runId } = await startRun(client, {
        workflowName: "looping",
        workflowId: "sub-1",
      });
      await executeTask({ client, workflows: registry(looping) }, await claim(client));

      const { rows } = await client.query<{ predecessor_id: string | null }>(
        `SELECT predecessor_id FROM ${SCHEMA_NAME}.run WHERE closed_at IS NULL`,
      );
      expect(rows[0]!.predecessor_id).toBe(runId);
    });
  });

  it("keeps the successor on the same queue and priority", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const looping = defineWorkflow<void, string>("looping", async () =>
        continueAsNew(),
      );

      await startRun(client, {
        workflowName: "looping",
        workflowId: "sub-1",
        queue: "slow",
        priority: 7,
      });
      const task = await claimTasks(client, { workerId: randomUUID(), queue: "slow" });
      await executeTask({ client, workflows: registry(looping) }, task[0]!);

      const { rows } = await client.query<{ queue: string; priority: number }>(
        `SELECT queue, priority FROM ${SCHEMA_NAME}.task`,
      );
      expect(rows[0]).toEqual({ queue: "slow", priority: 7 });
    });
  });

  it("carries a chain all the way to completion under a worker", async () => {
    await withMigratedDatabase(async ({ client, url }) => {
      const charges: number[] = [];
      const renewing = defineWorkflow<{ month: number }, string>(
        "renewing",
        async (_ctx, input) => {
          await step(`charge-${input.month}`, () => {
            charges.push(input.month);
            return input.month;
          });
          if (input.month >= 3) {
            return "finished";
          }
          return continueAsNew({ month: input.month + 1 });
        },
      );

      const pool = new Pool({ connectionString: url, max: 6 });
      const worker = createWorker({
        client: pool,
        workflows: [renewing],
        pollInterval: "25ms",
      });
      worker.start();

      try {
        await startRun(client, {
          workflowName: "renewing",
          workflowId: "sub-1",
          input: { month: 1 },
        });

        // The final run in the chain is the one that closes as completed.
        for (let i = 0; i < 200; i++) {
          const { rows } = await client.query<{ count: string }>(
            `SELECT count(*)::text AS count FROM ${SCHEMA_NAME}.run
              WHERE status = 'completed'`,
          );
          if (rows[0]!.count === "1") {
            break;
          }
          await delay(50);
        }

        expect(charges).toEqual([1, 2, 3]);
        expect(await openRuns(client, "sub-1")).toBe(0);

        const { rows } = await client.query<{ status: string; count: string }>(
          `SELECT status::text AS status, count(*)::text AS count
             FROM ${SCHEMA_NAME}.run GROUP BY status ORDER BY status`,
        );
        expect(rows).toEqual([
          { status: "completed", count: "1" },
          { status: "continued", count: "2" },
        ]);
      } finally {
        await worker.stop({ timeout: "5s" });
        await pool.end();
      }
    });
  });

  it("stops instead of continuing when the run has been cancelled", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const looping = defineWorkflow<void, string>("looping", async () =>
        continueAsNew(),
      );

      const { runId } = await startRun(client, {
        workflowName: "looping",
        workflowId: "sub-1",
      });
      const task = await claim(client);
      await cancelRun(client, runId);

      const outcome = await executeTask(
        { client, workflows: registry(looping) },
        task,
      );

      expect(outcome).toEqual({ kind: "cancelled" });
      expect(await openRuns(client, "sub-1")).toBe(0);
    });
  });
});

describe.skipIf(!hasDatabase)("continueRunAsNew", () => {
  it("refuses a worker that has been fenced out", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, {
        workflowName: "w",
        workflowId: "sub-1",
      });
      const stale = await claim(client);
      await client.query(
        `UPDATE ${SCHEMA_NAME}.task SET lease_until = now() - interval '1 second'`,
      );
      await claim(client);

      expect(await continueRunAsNew(client, stale, { runId })).toBeUndefined();
      expect((await getRun(client, runId))?.closedAt).toBeNull();
    });
  });

  it("refuses a run that is already closed", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, {
        workflowName: "w",
        workflowId: "sub-1",
      });
      const task = await claim(client);
      await continueRunAsNew(client, task, { runId });

      expect(await continueRunAsNew(client, task, { runId })).toBeUndefined();
    });
  });
});

describe.skipIf(!hasDatabase)("the journal limit", () => {
  it("fails the run with a message pointing at continueAsNew", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const greedy = defineWorkflow<void, string>("greedy", async () => {
        await step("a", () => 1);
        await step("b", () => 2);
        await step("c", () => 3);
        return "done";
      });

      const { runId } = await startRun(client, {
        workflowName: "greedy",
        workflowId: "sub-1",
      });
      const outcome = await executeTask(
        { client, workflows: registry(greedy), journalLimit: 2 },
        await claim(client),
      );

      expect(outcome.kind).toBe("failed");
      const run = await getRun(client, runId);
      expect(run?.status).toBe("failed");
      expect(run?.error).toMatchObject({ type: "JournalLimitError" });
      expect((run?.error as { message: string }).message).toContain("continueAsNew");
    });
  });

  it("counts a durable sleep against the limit", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const waiting = defineWorkflow<void, string>("waiting", async () => {
        await step("a", () => 1);
        await sleep("nap", "1ms");
        await step("b", () => 2);
        return "done";
      });

      const outcome = await executeTask(
        { client, workflows: registry(waiting), journalLimit: 1 },
        await (async () => {
          await startRun(client, { workflowName: "waiting", workflowId: "sub-1" });
          return claim(client);
        })(),
      );

      // One step fits; the sleep is the second entry and is refused.
      expect(outcome.kind).toBe("failed");
    });
  });

  // The check sits after the journal lookups, so a run already at its limit can
  // still be replayed far enough to reach its own continueAsNew call.
  it("does not stop a run at the limit from replaying and continuing", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const renewing = defineWorkflow<void, string>("renewing", async () => {
        await step("a", () => 1);
        await sleep("nap", "1ms");
        return continueAsNew();
      });

      const deps = { client, workflows: registry(renewing), journalLimit: 2 };
      await startRun(client, { workflowName: "renewing", workflowId: "sub-1" });

      const first = await executeTask(deps, await claim(client));
      expect(first.kind).toBe("sleeping");

      // The journal now holds exactly `journalLimit` entries.
      await delay(20);
      const second = await executeTask(deps, await claim(client));

      expect(second.kind).toBe("continued");
      expect(await openRuns(client, "sub-1")).toBe(1);
    });
  });
});

describe("continueAsNew outside a workflow", () => {
  it("refuses to run", async () => {
    await expect(continueAsNew()).rejects.toThrow(/outside a workflow/);
  });
});

describe("JournalLimitError", () => {
  it("names the limit it hit", () => {
    const error = new JournalLimitError(2_000);
    expect(error.limit).toBe(2_000);
    expect(error.name).toBe("JournalLimitError");
  });
});
