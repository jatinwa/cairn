import { randomUUID } from "node:crypto";

import type { Client } from "pg";
import { describe, expect, it } from "vitest";

import { executeTask } from "../src/execute.js";
import { beginStep, completeStep } from "../src/journal.js";
import {
  encodeError,
  encodePayload,
  MAX_PAYLOAD_BYTES,
  PayloadTooLargeError,
} from "../src/payload.js";
import { SCHEMA_NAME } from "../src/sql.js";
import {
  claimTasks,
  closeRun,
  getRun,
  startRun,
  sweepClosedRuns,
} from "../src/store.js";
import {
  continueAsNew,
  defineWorkflow,
  step,
  type RegisteredWorkflow,
} from "../src/workflow.js";
import { hasDatabase, withMigratedDatabase } from "./helpers/database.js";

/** A JSON string whose UTF-8 length comfortably exceeds the cap. */
const huge = "x".repeat(MAX_PAYLOAD_BYTES + 1_000);

function registry(...definitions: RegisteredWorkflow[]): Map<string, RegisteredWorkflow> {
  return new Map(definitions.map((definition) => [definition.name, definition]));
}

async function countRows(client: Client, table: string): Promise<number> {
  const { rows } = await client.query<{ count: string }>(
    `SELECT count(*)::text AS count FROM ${SCHEMA_NAME}.${table}`,
  );
  return Number(rows[0]!.count);
}

async function age(client: Client, runId: string, interval: string): Promise<void> {
  await client.query(
    `UPDATE ${SCHEMA_NAME}.run SET closed_at = now() - interval '${interval}'
      WHERE id = $1::uuid`,
    [runId],
  );
}

async function closedRun(client: Client, workflowId: string): Promise<string> {
  const { runId } = await startRun(client, { workflowName: "w", workflowId });
  const [task] = await claimTasks(client, { workerId: randomUUID() });
  await closeRun(client, task!, { runId, status: "completed", output: workflowId });
  return runId;
}

describe("encodePayload", () => {
  it("passes a normal payload through as JSON", () => {
    expect(encodePayload({ a: 1 }, "x")).toBe('{"a":1}');
    expect(encodePayload("hello", "x")).toBe('"hello"');
  });

  it("turns undefined into SQL NULL", () => {
    expect(encodePayload(undefined, "x")).toBeNull();
    expect(encodePayload(() => 1, "x")).toBeNull();
  });

  it("keeps null, which is a value and not an absence", () => {
    expect(encodePayload(null, "x")).toBe("null");
  });

  it("refuses a payload over the limit, naming the size", () => {
    expect(() => encodePayload(huge, "A run's input")).toThrow(PayloadTooLargeError);
    expect(() => encodePayload(huge, "A run's input")).toThrow(/A run's input is \d+ bytes/);
  });

  it("measures bytes, not characters", () => {
    // Four bytes of UTF-8 each, so a quarter of the limit in characters is the
    // whole limit in bytes.
    const emoji = "😀".repeat(MAX_PAYLOAD_BYTES / 4);
    expect(() => encodePayload(emoji, "x")).toThrow(PayloadTooLargeError);
  });
});

describe("encodeError", () => {
  it("keeps the type, message and stack of an ordinary error", () => {
    const encoded = JSON.parse(encodeError(new TypeError("bad card"))) as {
      type: string;
      message: string;
      stack?: string;
    };

    expect(encoded.type).toBe("TypeError");
    expect(encoded.message).toBe("bad card");
    expect(encoded.stack).toContain("bad card");
  });

  // An oversized result is the caller's problem. An oversized *error* must
  // never stop a run from closing, or the run is left open with no record of
  // why it failed.
  it("truncates rather than refusing", () => {
    const encoded = JSON.parse(encodeError(new Error(huge))) as {
      type: string;
      truncated?: boolean;
    };

    expect(encoded.type).toBe("Error");
    expect(encoded.truncated).toBe(true);
    expect(Buffer.byteLength(encodeError(new Error(huge)), "utf8")).toBeLessThan(
      MAX_PAYLOAD_BYTES,
    );
  });
});

describe.skipIf(!hasDatabase)("payload limits at the database edge", () => {
  it("refuses an oversized run input", async () => {
    await withMigratedDatabase(async ({ client }) => {
      await expect(
        startRun(client, { workflowName: "w", workflowId: "a", input: huge }),
      ).rejects.toThrow(PayloadTooLargeError);

      expect(await countRows(client, "run")).toBe(0);
    });
  });

  it("refuses an oversized step result", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });
      await beginStep(client, { runId, key: "a#0" });

      await expect(
        completeStep(client, { runId, key: "a#0", output: huge }),
      ).rejects.toThrow(PayloadTooLargeError);
    });
  });

  it("still closes a run whose error is oversized", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });
      const [task] = await claimTasks(client, { workerId: randomUUID() });

      expect(
        await closeRun(client, task!, {
          runId,
          status: "failed",
          error: new Error(huge),
        }),
      ).toBe(true);

      const run = await getRun(client, runId);
      expect(run?.status).toBe("failed");
      expect(run?.error).toMatchObject({ type: "Error", truncated: true });
    });
  });

  it("fails the run rather than the worker when a step result is too big", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const greedy = defineWorkflow<void, string>(
        "greedy",
        async () => step("big", () => huge),
        { retry: { maxAttempts: 1 } },
      );

      await startRun(client, { workflowName: "greedy", workflowId: "a" });
      const [task] = await claimTasks(client, { workerId: randomUUID() });

      // The engine's own write failed, so the attempt is abandoned rather than
      // the run being marked failed on the workflow's behalf.
      const outcome = await executeTask(
        { client, workflows: registry(greedy) },
        task!,
      );
      expect(outcome.kind).toBe("abandoned");
    });
  });
});

describe.skipIf(!hasDatabase)("sweepClosedRuns", () => {
  it("deletes runs that closed outside the window", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const old = await closedRun(client, "old");
      const recent = await closedRun(client, "recent");
      await age(client, old, "10 days");

      const result = await sweepClosedRuns(client, { olderThan: "7 days" });

      expect(result).toEqual({
        runsDeleted: 1,
        batches: 1,
        done: true,
        blobsDeleted: 0,
      });
      expect(await getRun(client, old)).toBeUndefined();
      expect(await getRun(client, recent)).toBeDefined();
    });
  });

  it("leaves open runs alone however old they are", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });
      await client.query(
        `UPDATE ${SCHEMA_NAME}.run SET created_at = now() - interval '100 days'`,
      );

      expect((await sweepClosedRuns(client, { olderThan: "1 day" })).runsDeleted).toBe(0);
      expect(await getRun(client, runId)).toBeDefined();
    });
  });

  it("takes the run's journal with it", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });
      await beginStep(client, { runId, key: "a#0" });
      await completeStep(client, { runId, key: "a#0", output: "x" });
      const [task] = await claimTasks(client, { workerId: randomUUID() });
      await closeRun(client, task!, { runId, status: "completed" });
      await age(client, runId, "10 days");

      expect(await countRows(client, "step")).toBe(1);
      await sweepClosedRuns(client, { olderThan: "7 days" });

      expect(await countRows(client, "step")).toBe(0);
      expect(await countRows(client, "task")).toBe(0);
    });
  });

  // Before migration 003 this failed on a foreign key violation, which would
  // have made every continue-as-new chain undeletable.
  it("deletes a retired predecessor while its successor is still open", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const looping = defineWorkflow<void, string>("looping", async () =>
        continueAsNew(),
      );

      const { runId: predecessor } = await startRun(client, {
        workflowName: "looping",
        workflowId: "sub-1",
      });
      const [task] = await claimTasks(client, { workerId: randomUUID() });
      await executeTask({ client, workflows: registry(looping) }, task!);
      await age(client, predecessor, "10 days");

      const result = await sweepClosedRuns(client, { olderThan: "7 days" });

      expect(result.runsDeleted).toBe(1);
      expect(await getRun(client, predecessor)).toBeUndefined();

      // The successor survives, with its link nulled rather than dangling.
      const { rows } = await client.query<{ predecessor_id: string | null }>(
        `SELECT predecessor_id FROM ${SCHEMA_NAME}.run`,
      );
      expect(rows).toHaveLength(1);
      expect(rows[0]!.predecessor_id).toBeNull();
    });
  });

  it("works in batches and says when there is more to do", async () => {
    await withMigratedDatabase(async ({ client }) => {
      for (let i = 0; i < 5; i++) {
        const runId = await closedRun(client, `old-${i}`);
        await age(client, runId, "10 days");
      }

      const partial = await sweepClosedRuns(client, {
        olderThan: "7 days",
        batchSize: 2,
        maxBatches: 2,
      });
      expect(partial).toEqual({
        runsDeleted: 4,
        batches: 2,
        done: false,
        blobsDeleted: 0,
      });

      const rest = await sweepClosedRuns(client, {
        olderThan: "7 days",
        batchSize: 2,
      });
      expect(rest.runsDeleted).toBe(1);
      expect(rest.done).toBe(true);
      expect(await countRows(client, "run")).toBe(0);
    });
  });

  it("rejects a nonsensical batch size", async () => {
    await withMigratedDatabase(async ({ client }) => {
      await expect(sweepClosedRuns(client, { batchSize: 0 })).rejects.toThrow(
        /batchSize/,
      );
      await expect(sweepClosedRuns(client, { maxBatches: 0 })).rejects.toThrow(
        /maxBatches/,
      );
    });
  });
});
