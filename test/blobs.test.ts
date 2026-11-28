import { randomUUID } from "node:crypto";

import { Pool, type Client } from "pg";
import { describe, expect, it } from "vitest";

import {
  runInputRef,
  runOutputRef,
  stepOutputRef,
  type BlobStore,
} from "../src/blobs.js";
import { executeTask } from "../src/execute.js";
import { beginStep, completeStep, readJournal } from "../src/journal.js";
import {
  loadPayload,
  storePayload,
  MAX_PAYLOAD_BYTES,
  OFFLOAD_THRESHOLD_BYTES,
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
import { createWorker, waitForRun } from "../src/worker.js";
import { hasDatabase, withMigratedDatabase } from "./helpers/database.js";

/** Over the offload threshold, comfortably under the hard cap. */
const big = "y".repeat(40_000);
/** Over the hard cap. */
const huge = "x".repeat(MAX_PAYLOAD_BYTES + 1_000);

interface FakeStore {
  objects: Map<string, string>;
  puts: string[];
  deleted: string[];
  store: BlobStore;
}

function memoryStore(): FakeStore {
  const objects = new Map<string, string>();
  const puts: string[] = [];
  const deleted: string[] = [];

  const store: BlobStore = {
    put: (ref, body) => {
      puts.push(ref);
      objects.set(ref, body);
      return Promise.resolve();
    },
    get: (ref) => {
      const body = objects.get(ref);
      return body === undefined
        ? Promise.reject(new Error(`no such blob: ${ref}`))
        : Promise.resolve(body);
    },
    delete: (refs) => {
      for (const ref of refs) {
        deleted.push(ref);
        objects.delete(ref);
      }
      return Promise.resolve();
    },
  };

  return { objects, puts, deleted, store };
}

function registry(...definitions: RegisteredWorkflow[]): Map<string, RegisteredWorkflow> {
  return new Map(definitions.map((definition) => [definition.name, definition]));
}

async function claim(client: Client) {
  const [task] = await claimTasks(client, { workerId: randomUUID() });
  return task!;
}

describe("blob refs", () => {
  it("are derived from the run, so a retry overwrites instead of orphaning", () => {
    expect(runInputRef("r1")).toBe("runs/r1/input");
    expect(runOutputRef("r1")).toBe("runs/r1/output");
    expect(stepOutputRef("r1", "charge-card#0")).toBe(
      "runs/r1/steps/charge-card%230",
    );
  });

  it("escapes a step name that would otherwise invent directories", () => {
    expect(stepOutputRef("r1", "a/b#0")).toBe("runs/r1/steps/a%2Fb%230");
  });

  it("share a per-run prefix, so a run's blobs can be swept by prefix", () => {
    for (const ref of [
      runInputRef("r1"),
      runOutputRef("r1"),
      stepOutputRef("r1", "a#0"),
    ]) {
      expect(ref.startsWith("runs/r1/")).toBe(true);
    }
  });
});

describe("storePayload", () => {
  it("keeps a small payload inline", async () => {
    const { store, puts } = memoryStore();

    expect(await storePayload({ a: 1 }, "x", { ref: "r", blobs: store })).toEqual({
      json: '{"a":1}',
      ref: null,
    });
    expect(puts).toEqual([]);
  });

  it("offloads a payload over the threshold", async () => {
    const { store, objects } = memoryStore();

    const stored = await storePayload(big, "x", { ref: "runs/r1/input", blobs: store });

    expect(stored.json).toBeNull();
    expect(stored.ref).toBe("runs/r1/input");
    expect(objects.get("runs/r1/input")).toBe(JSON.stringify(big));
  });

  // Adding a store only ever widens what works; it never changes small payloads.
  it("keeps a large payload inline when there is no store, up to the cap", async () => {
    const stored = await storePayload(big, "x", { ref: "r" });

    expect(stored.ref).toBeNull();
    expect(stored.json).toBe(JSON.stringify(big));
    expect(Buffer.byteLength(stored.json!, "utf8")).toBeGreaterThan(
      OFFLOAD_THRESHOLD_BYTES,
    );
  });

  it("still refuses an oversized payload when there is no store", async () => {
    await expect(storePayload(huge, "A run's input", { ref: "r" })).rejects.toThrow(
      PayloadTooLargeError,
    );
  });

  it("accepts an oversized payload once there is somewhere to put it", async () => {
    const { store } = memoryStore();

    const stored = await storePayload(huge, "x", { ref: "runs/r1/input", blobs: store });
    expect(stored.ref).toBe("runs/r1/input");
  });
});

describe("loadPayload", () => {
  it("passes an inline payload straight through", async () => {
    expect(await loadPayload({ a: 1 }, null)).toEqual({ a: 1 });
  });

  it("fetches an offloaded payload", async () => {
    const { store } = memoryStore();
    await store.put("runs/r1/input", JSON.stringify({ a: 1 }));

    expect(await loadPayload(null, "runs/r1/input", store)).toEqual({ a: 1 });
  });

  // Returning undefined here would turn a configuration mistake into a step
  // that replays with the wrong answer, which is the one thing this library
  // exists to prevent.
  it("throws rather than quietly returning nothing with no store", async () => {
    await expect(loadPayload(null, "runs/r1/input")).rejects.toThrow(
      /no blob store was given/,
    );
  });
});

describe.skipIf(!hasDatabase)("offloading run payloads", () => {
  it("round-trips a large input through the store", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { store, puts } = memoryStore();

      const { runId } = await startRun(client, {
        workflowName: "w",
        workflowId: "a",
        input: big,
        blobs: store,
      });

      expect(puts).toEqual([runInputRef(runId)]);

      const { rows } = await client.query<{ input: unknown; input_ref: string | null }>(
        `SELECT input, input_ref FROM ${SCHEMA_NAME}.run`,
      );
      expect(rows[0]!.input).toBeNull();
      expect(rows[0]!.input_ref).toBe(runInputRef(runId));

      expect((await getRun(client, runId, { blobs: store }))?.input).toBe(big);
    });
  });

  it("throws when reading an offloaded run without the store", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { store } = memoryStore();
      const { runId } = await startRun(client, {
        workflowName: "w",
        workflowId: "a",
        input: big,
        blobs: store,
      });

      await expect(getRun(client, runId)).rejects.toThrow(/no blob store/);
    });
  });

  it("round-trips a large output", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { store } = memoryStore();
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });
      const task = await claim(client);

      await closeRun(client, task, {
        runId,
        status: "completed",
        output: big,
        blobs: store,
      });

      expect((await getRun(client, runId, { blobs: store }))?.output).toBe(big);
    });
  });

  it("cleans up after losing the deduplication race", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { store, deleted } = memoryStore();

      await startRun(client, { workflowName: "w", workflowId: "a" });
      const second = await startRun(client, {
        workflowName: "w",
        workflowId: "a",
        input: big,
        blobs: store,
      });

      expect(second.created).toBe(false);
      // The blob uploaded for the run we did not create is not left behind.
      expect(deleted).toHaveLength(1);
      await expect(store.get(deleted[0]!)).rejects.toThrow();
    });
  });
});

describe.skipIf(!hasDatabase)("offloading step results", () => {
  it("round-trips a large result through the journal", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { store } = memoryStore();
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });
      await beginStep(client, { runId, key: "fetch#0" });

      await completeStep(client, { runId, key: "fetch#0", output: big, blobs: store });

      const { rows } = await client.query<{ output_ref: string | null }>(
        `SELECT output_ref FROM ${SCHEMA_NAME}.step`,
      );
      expect(rows[0]!.output_ref).toBe(stepOutputRef(runId, "fetch#0"));

      const journal = await readJournal(client, runId, { blobs: store });
      expect(journal.get("fetch#0")?.output).toBe(big);
    });
  });

  // The headline: a workflow whose step returns more than fits in a row now
  // works, and a resume reads the value back rather than re-running the step.
  it("lets a workflow return more than a row can hold, and replays it", async () => {
    await withMigratedDatabase(async ({ client, url }) => {
      const { store } = memoryStore();
      let fetches = 0;

      const report = defineWorkflow<void, number>("report", async () => {
        const body = await step("download", () => {
          fetches += 1;
          return huge;
        });
        return body.length;
      });

      const pool = new Pool({ connectionString: url, max: 6 });
      const worker = createWorker({
        client: pool,
        workflows: [report],
        blobs: store,
        pollInterval: "25ms",
      });
      worker.start();

      try {
        const { runId } = await startRun(client, {
          workflowName: "report",
          workflowId: "a",
        });

        const run = await waitForRun(client, runId, { timeout: "20s" });
        expect(run?.status).toBe("completed");
        expect(run?.output).toBe(huge.length);
        expect(fetches).toBe(1);

        const journal = await readJournal(client, runId, { blobs: store });
        expect(journal.get("download#0")?.output).toBe(huge);
      } finally {
        await worker.stop({ timeout: "5s" });
        await pool.end();
      }
    });
  });

  it("reuses one ref across retries of the same step", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { store, puts, objects } = memoryStore();
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });

      for (let attempt = 0; attempt < 3; attempt++) {
        await beginStep(client, { runId, key: "fetch#0" });
        await completeStep(client, {
          runId,
          key: "fetch#0",
          output: big,
          blobs: store,
        });
      }

      // Three writes, one object: a retry overwrites rather than orphaning.
      expect(puts).toHaveLength(3);
      expect(new Set(puts).size).toBe(1);
      expect(objects.size).toBe(1);
    });
  });
});

describe.skipIf(!hasDatabase)("offloading and continue-as-new", () => {
  it("offloads a large successor input", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { store } = memoryStore();
      const looping = defineWorkflow<void, string>("looping", async () =>
        continueAsNew(big),
      );

      await startRun(client, { workflowName: "looping", workflowId: "a" });
      const outcome = await executeTask(
        { client, workflows: registry(looping), blobs: store },
        await claim(client),
      );

      expect(outcome.kind).toBe("continued");
      const successorRunId =
        outcome.kind === "continued" ? outcome.successorRunId : "";
      expect((await getRun(client, successorRunId, { blobs: store }))?.input).toBe(big);
    });
  });
});

describe.skipIf(!hasDatabase)("the sweep and offloaded payloads", () => {
  it("deletes the blobs of the runs it removes", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { store, deleted, objects } = memoryStore();

      const { runId } = await startRun(client, {
        workflowName: "w",
        workflowId: "a",
        input: big,
        blobs: store,
      });
      await beginStep(client, { runId, key: "fetch#0" });
      await completeStep(client, { runId, key: "fetch#0", output: big, blobs: store });
      const task = await claim(client);
      await closeRun(client, task, {
        runId,
        status: "completed",
        output: big,
        blobs: store,
      });
      await client.query(
        `UPDATE ${SCHEMA_NAME}.run SET closed_at = now() - interval '10 days'`,
      );

      expect(objects.size).toBe(3);

      const result = await sweepClosedRuns(client, {
        olderThan: "7 days",
        blobs: store,
      });

      expect(result.runsDeleted).toBe(1);
      expect(result.blobsDeleted).toBe(3);
      expect(objects.size).toBe(0);
      expect(deleted.sort()).toEqual(
        [
          runInputRef(runId),
          runOutputRef(runId),
          stepOutputRef(runId, "fetch#0"),
        ].sort(),
      );
    });
  });

  it("reports nothing deleted when there is no store", async () => {
    await withMigratedDatabase(async ({ client }) => {
      const { runId } = await startRun(client, { workflowName: "w", workflowId: "a" });
      const task = await claim(client);
      await closeRun(client, task, { runId, status: "completed" });
      await client.query(
        `UPDATE ${SCHEMA_NAME}.run SET closed_at = now() - interval '10 days'`,
      );

      const result = await sweepClosedRuns(client, { olderThan: "7 days" });

      expect(result.runsDeleted).toBe(1);
      expect(result.blobsDeleted).toBe(0);
    });
  });
});
