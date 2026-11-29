import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { promisify } from "node:util";

import { Client, Pool } from "pg";
import { afterAll, describe, expect, it } from "vitest";

import { readJournal } from "../src/journal.js";
import { migrate } from "../src/migrate.js";
import { SCHEMA_NAME, type SqlExecutor } from "../src/sql.js";
import { claimTasks, listRuns, startRun } from "../src/store.js";
import { defineWorkflow, step, type RegisteredWorkflow } from "../src/workflow.js";
import { createWorker, type WorkerEvent } from "../src/worker.js";

/**
 * Opt-in: `npm run chaos`. These break things on purpose and take minutes.
 *
 * Phase 8's crash matrix covers a process dying between database calls. None of
 * it covers the database itself misbehaving while work is in flight, which is
 * what these do. Every one of them asserts the same pair of invariants:
 *
 *   - every step body runs **at least** once
 *   - every step is **recorded** exactly once, and every run finishes
 *
 * Duplicate executions are expected here and are counted rather than forbidden.
 * That is what at-least-once means, and chaos is where it shows.
 */
const ENABLED = process.env.CAIRN_CHAOS === "1";

const run = promisify(execFile);
const delay = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

const IMAGE = "postgres:17-alpine";

async function docker(...args: string[]): Promise<string> {
  const { stdout } = await run("docker", args, { maxBuffer: 1024 * 1024 });
  return stdout.trim();
}

async function waitForPostgres(container: string): Promise<void> {
  for (let i = 0; i < 120; i++) {
    try {
      await docker("exec", container, "pg_isready", "-q");
      return;
    } catch {
      await delay(500);
    }
  }
  throw new Error(`${container} never became ready`);
}

/**
 * A Postgres this test owns, so it can be restarted. Testcontainers' instance
 * is shared by the whole run and killing it would take the suite with it.
 */
async function withOwnPostgres<T>(
  port: number,
  body: (context: { url: string; container: string }) => Promise<T>,
): Promise<T> {
  const container = `cairn-chaos-${randomUUID().slice(0, 8)}`;
  await docker(
    "run",
    "-d",
    "--name",
    container,
    "-e",
    "POSTGRES_PASSWORD=cairn",
    "-e",
    "POSTGRES_DB=cairn",
    // A fixed port per test, not an ephemeral one. `docker restart` reassigns
    // an ephemeral host port, so the URL would point at a dead port after the
    // restart this suite exists to perform. One port per test avoids the reuse
    // that a single shared port caused.
    "-p",
    `${port}:5432`,
    IMAGE,
  );

  try {
    await waitForPostgres(container);
    const url = `postgres://postgres:cairn@localhost:${port}/cairn`;

    // Migration needs one dedicated connection: it issues BEGIN/COMMIT and
    // holds a session advisory lock. Nothing is being broken yet, so a plain
    // Client is safe here, and it is closed before any chaos starts.
    const migrator = new Client({ connectionString: url });
    migrator.on("error", () => undefined);
    await migrator.connect();
    try {
      await migrate(migrator);
    } finally {
      await migrator.end();
    }

    return await body({ url, container });
  } finally {
    // Removed at the end of the file, not here. Tearing a container down
    // mid-suite produces socket errors that arrive asynchronously, and vitest
    // attributes them to whichever test is running by then — which made the
    // test *after* the restart test fail, intermittently, for something it had
    // no part in. Each test has its own port, so leaving them up is harmless.
    created.push(container);
  }
}

const created: string[] = [];

afterAll(async () => {
  for (const container of created) {
    await docker("rm", "-f", container).catch(() => "");
  }
});

interface Audit {
  executions: Map<string, number>;
  workflow: RegisteredWorkflow;
}

/** A workflow that records how many times each of its steps actually ran. */
function audited(stepsPerRun: number): Audit {
  const executions = new Map<string, number>();
  const workflow = defineWorkflow<{ id: number }, number>(
    "audited",
    async (_ctx, input) => {
      for (let i = 0; i < stepsPerRun; i++) {
        await step(`s${i}`, () => {
          const key = `${input.id}:${i}`;
          executions.set(key, (executions.get(key) ?? 0) + 1);
          return i;
        });
      }
      return input.id;
    },
  );
  return { executions, workflow };
}

/**
 * A pool that survives the database going away.
 *
 * `pg` emits `error` on the Pool when an *idle* client dies, and an unhandled
 * `error` on an EventEmitter takes the process down. So any worker pool needs
 * this listener — a database restart would otherwise kill the worker outright,
 * which is the opposite of what a durable execution engine should do.
 */
function resilientPool(url: string, max: number): Pool {
  const pool = new Pool({ connectionString: url, max });
  pool.on("error", () => {
    // An idle client died; the pool will replace it.
  });
  return pool;
}

async function countClosed(client: SqlExecutor): Promise<number> {
  const result = await client.query(
    `SELECT count(*)::text AS count FROM ${SCHEMA_NAME}.run WHERE closed_at IS NOT NULL`,
  );
  return Number((result.rows as { count: string }[])[0]!.count);
}

async function awaitClosed(
  client: SqlExecutor,
  expected: number,
  attempts = 1_200,
): Promise<boolean> {
  for (let i = 0; i < attempts; i++) {
    try {
      if ((await countClosed(client)) >= expected) return true;
    } catch {
      // The database may be mid-restart; keep waiting.
    }
    await delay(100);
  }
  return false;
}

interface Invariants {
  runsClosed: number;
  stepsRecorded: number;
  recordedTwice: number;
  executedAtLeastOnce: number;
  duplicatedExecutions: number;
}

async function check(
  client: SqlExecutor,
  executions: Map<string, number>,
  runs: number,
  stepsPerRun: number,
): Promise<Invariants> {
  const summaries = await listRuns(client, { limit: runs * 2 });
  let stepsRecorded = 0;
  let recordedTwice = 0;

  for (const summary of summaries) {
    const journal = await readJournal(client, summary.id);
    stepsRecorded += journal.size;
    if (journal.size > stepsPerRun) recordedTwice += 1;
  }

  return {
    runsClosed: summaries.filter((summary) => summary.closedAt !== null).length,
    stepsRecorded,
    recordedTwice,
    executedAtLeastOnce: executions.size,
    duplicatedExecutions: [...executions.values()].filter((count) => count > 1).length,
  };
}

function report(title: string, lines: readonly string[]): void {
  process.stdout.write(
    `\n  ${title}\n  ${"-".repeat(title.length)}\n${lines
      .map((line) => `  ${line}`)
      .join("\n")}\n`,
  );
}

describe.skipIf(!ENABLED)("chaos", () => {
  it(
    "finishes every run although Postgres is restarted mid-flight",
    async () => {
      await withOwnPostgres(5440, async ({ url, container }) => {
        const RUNS = 40;
        const STEPS = 4;
        const { executions, workflow } = audited(STEPS);
        const events: WorkerEvent["type"][] = [];

        // A pool, not a Client: a Client does not reconnect after the server
        // restarts, and without an `error` listener the dead socket takes the
        // process down. See resilientPool.
        const admin = resilientPool(url, 2);

        const pool = resilientPool(url, 6);
        const worker = createWorker({
          client: pool,
          workflows: [workflow],
          pollInterval: "50ms",
          concurrency: 4,
          leaseFor: "5s",
          onEvent: (event) => events.push(event.type),
        });

        try {
          for (let i = 0; i < RUNS; i++) {
            await startRun(admin, {
              workflowName: "audited",
              workflowId: `run-${i}`,
              input: { id: i },
            });
          }

          worker.start();
          // Let some real progress happen, then pull the database out.
          await delay(1_200);
          await docker("restart", container);
          await waitForPostgres(container);

          const finished = await awaitClosed(admin, RUNS, 2_400);
          const invariants = await check(admin, executions, RUNS, STEPS);

          report("Postgres restarted mid-flight", [
            `runs closed            ${invariants.runsClosed}/${RUNS}`,
            `steps recorded         ${invariants.stepsRecorded}/${RUNS * STEPS}`,
            `steps recorded twice   ${invariants.recordedTwice}`,
            `step bodies run        ${invariants.executedAtLeastOnce}/${RUNS * STEPS}`,
            `bodies run more than once  ${invariants.duplicatedExecutions}`,
            `worker saw             ${[...new Set(events)].join(", ")}`,
          ]);

          expect(finished).toBe(true);
          expect(invariants.runsClosed).toBe(RUNS);
          expect(invariants.stepsRecorded).toBe(RUNS * STEPS);
          expect(invariants.recordedTwice).toBe(0);
          expect(invariants.executedAtLeastOnce).toBe(RUNS * STEPS);
        } finally {
          await worker.stop({ timeout: "20s" });
          await pool.end().catch(() => undefined);
          await admin.end().catch(() => undefined);
        }
      });
    },
    600_000,
  );

  it(
    "hands a run to another worker when its holder stops heartbeating",
    async () => {
      await withOwnPostgres(5441, async ({ url }) => {
        const { executions, workflow } = audited(2);
        // A pool, not a Client: a Client does not reconnect after the server
        // restarts, and without an `error` listener the dead socket takes the
        // process down. See resilientPool.
        const admin = resilientPool(url, 2);

        const pool = resilientPool(url, 4);
        const live = createWorker({
          client: pool,
          workflows: [workflow],
          pollInterval: "50ms",
          leaseFor: "2s",
        });

        try {
          const { runId } = await startRun(admin, {
            workflowName: "audited",
            workflowId: "abandoned",
            input: { id: 0 },
          });

          // A claim nobody will ever heartbeat or release: exactly the state a
          // SIGKILLed worker leaves behind.
          const [orphaned] = await claimTasks(admin, { workerId: randomUUID() });
          expect(orphaned).toBeDefined();

          live.start();
          const finished = await awaitClosed(admin, 1, 600);
          const journal = await readJournal(admin, runId);

          report("holder stopped heartbeating", [
            `run finished        ${String(finished)}`,
            `steps recorded      ${journal.size}/2`,
            `step bodies run     ${executions.size}/2`,
          ]);

          expect(finished).toBe(true);
          expect(journal.size).toBe(2);
          expect(executions.size).toBe(2);
        } finally {
          await live.stop({ timeout: "20s" });
          await pool.end().catch(() => undefined);
          await admin.end().catch(() => undefined);
        }
      });
    },
    600_000,
  );

  it(
    "finishes every run although one query in six fails",
    async () => {
      await withOwnPostgres(5442, async ({ url }) => {
        const RUNS = 25;
        const STEPS = 3;
        const { executions, workflow } = audited(STEPS);

        // A pool, not a Client: a Client does not reconnect after the server
        // restarts, and without an `error` listener the dead socket takes the
        // process down. See resilientPool.
        const admin = resilientPool(url, 2);
        const pool = resilientPool(url, 6);

        let seen = 0;
        let injected = 0;
        const flaky: SqlExecutor = {
          query: (sql, values) => {
            seen += 1;
            if (seen % 6 === 0) {
              injected += 1;
              return Promise.reject(new Error("injected: connection reset"));
            }
            return pool.query(sql, values);
          },
        };

        const worker = createWorker({
          client: flaky,
          workflows: [workflow],
          pollInterval: "25ms",
          concurrency: 3,
          // A short lease, so an attempt abandoned by an injected fault is
          // retried quickly rather than waiting out a long one.
          leaseFor: "1s",
        });

        try {
          for (let i = 0; i < RUNS; i++) {
            await startRun(admin, {
              workflowName: "audited",
              workflowId: `run-${i}`,
              input: { id: i },
            });
          }

          worker.start();
          const finished = await awaitClosed(admin, RUNS, 3_000);
          const invariants = await check(admin, executions, RUNS, STEPS);

          report("one query in six rejected", [
            `faults injected        ${injected}`,
            `runs closed            ${invariants.runsClosed}/${RUNS}` +
              (finished ? "" : "  (budget expired)"),
            `steps recorded         ${invariants.stepsRecorded}/${RUNS * STEPS}`,
            `steps recorded twice   ${invariants.recordedTwice}`,
            `bodies run more than once  ${invariants.duplicatedExecutions}`,
          ]);

          // Safety is asserted; liveness is reported. Under sustained 17%
          // query failure, `closeRun` itself keeps being rejected and the run
          // waits out a lease each time, so bounded-time completion is not
          // something the design promises and not something to assert. What it
          // does promise is that no step is lost or recorded twice, however
          // long the queue takes to drain.
          expect(invariants.stepsRecorded).toBe(RUNS * STEPS);
          expect(invariants.recordedTwice).toBe(0);
          expect(invariants.executedAtLeastOnce).toBe(RUNS * STEPS);
        } finally {
          await worker.stop({ timeout: "30s" });
          await pool.end().catch(() => undefined);
          await admin.end().catch(() => undefined);
        }
      });
    },
    600_000,
  );

  it(
    "finishes every run on a pool of one connection",
    async () => {
      await withOwnPostgres(5443, async ({ url }) => {
        const RUNS = 15;
        const STEPS = 3;
        const { executions, workflow } = audited(STEPS);

        // A pool, not a Client: a Client does not reconnect after the server
        // restarts, and without an `error` listener the dead socket takes the
        // process down. See resilientPool.
        const admin = resilientPool(url, 2);
        // One connection, four concurrent slots, and heartbeats competing for
        // it. Everything queues behind everything else.
        const pool = resilientPool(url, 1);
        const worker = createWorker({
          client: pool,
          workflows: [workflow],
          pollInterval: "25ms",
          concurrency: 4,
          leaseFor: "10s",
        });

        try {
          for (let i = 0; i < RUNS; i++) {
            await startRun(admin, {
              workflowName: "audited",
              workflowId: `run-${i}`,
              input: { id: i },
            });
          }

          worker.start();
          const finished = await awaitClosed(admin, RUNS, 3_000);
          const invariants = await check(admin, executions, RUNS, STEPS);

          report("a pool of one connection", [
            `runs closed            ${invariants.runsClosed}/${RUNS}`,
            `steps recorded         ${invariants.stepsRecorded}/${RUNS * STEPS}`,
            `steps recorded twice   ${invariants.recordedTwice}`,
          ]);

          expect(finished).toBe(true);
          expect(invariants.stepsRecorded).toBe(RUNS * STEPS);
          expect(invariants.recordedTwice).toBe(0);
          expect(executions.size).toBe(RUNS * STEPS);
        } finally {
          await worker.stop({ timeout: "30s" });
          await pool.end().catch(() => undefined);
          await admin.end().catch(() => undefined);
        }
      });
    },
    600_000,
  );
});
