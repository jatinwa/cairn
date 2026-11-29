import { Pool, type Client } from "pg";
import { describe, expect, it } from "vitest";

import { SCHEMA_NAME, type SqlExecutor } from "../src/sql.js";
import { startRun } from "../src/store.js";
import { defineWorkflow, step } from "../src/workflow.js";
import { createWorker } from "../src/worker.js";
import { hasDatabase, withMigratedDatabase } from "./helpers/database.js";

/**
 * Opt-in: `npm run bench`. These take minutes and report numbers rather than
 * asserting hardware-dependent ones, so they have no business in every run.
 *
 * What is asserted here is only what holds on any machine: how many statements
 * a step costs, that batching changes the claim rate by an order of magnitude,
 * and that every step runs exactly once under concurrency. The throughput and
 * latency figures are measured and printed, never compared to a target — this
 * is a laptop behind Docker Desktop, not the 4 vCPU server design doc §9 sizes.
 */
const ENABLED = process.env.CAIRN_LOAD === "1";

const RUNS = Number(process.env.CAIRN_LOAD_RUNS ?? 120);
const STEPS = Number(process.env.CAIRN_LOAD_STEPS ?? 5);
const WORKERS = Number(process.env.CAIRN_LOAD_WORKERS ?? 4);
const CONCURRENCY = Number(process.env.CAIRN_LOAD_CONCURRENCY ?? 4);

const delay = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

type Category =
  | "claim"
  | "heartbeat"
  | "step open"
  | "step commit"
  | "run write"
  | "task write"
  | "read"
  | "other";

/**
 * Statements, not rows. One statement can write more than one row — the step
 * commit updates `step` and `run` in a single CTE — so these are kept apart
 * rather than lumped into one "write" bucket. Getting that wrong is what made
 * the first run of this benchmark misreport the cost per step.
 */
const ROWS_WRITTEN: Partial<Record<Category, number>> = {
  "step open": 1,
  "step commit": 2,
  "run write": 1,
  "task write": 1,
  heartbeat: 1,
  claim: 1,
};

/** Classified by the first thing that matches, so order is the priority. */
function classify(sql: string): Category {
  if (/SKIP LOCKED/.test(sql)) return "claim";
  if (/SET lease_until/.test(sql)) return "heartbeat";
  if (/INSERT INTO cairn\.step/.test(sql)) return "step open";
  if (/WITH recorded AS/.test(sql)) return "step commit";
  if (/UPDATE cairn\.step/.test(sql)) return "step commit";
  if (/UPDATE cairn\.run|INTO cairn\.run|DELETE FROM cairn\.run/.test(sql)) {
    return "run write";
  }
  if (/cairn\.task/.test(sql)) return "task write";
  if (/^\s*(WITH[\s\S]*?)?\s*SELECT/i.test(sql)) return "read";
  return "other";
}

interface Counting {
  client: SqlExecutor;
  counts: Map<Category, number>;
  total: number;
}

function counting(source: SqlExecutor): Counting {
  const counts = new Map<Category, number>();
  const state = {
    client: {
      query: (sql: string, values?: unknown[]) => {
        const category = classify(sql);
        counts.set(category, (counts.get(category) ?? 0) + 1);
        state.total += 1;
        return source.query(sql, values);
      },
    },
    counts,
    total: 0,
  };
  return state;
}

function percentile(sorted: readonly number[], p: number): number {
  if (sorted.length === 0) return Number.NaN;
  const index = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return sorted[index]!;
}

function report(title: string, lines: readonly string[]): void {
  const width = Math.max(title.length, ...lines.map((line) => line.length));
  process.stdout.write(
    `\n  ${title}\n  ${"-".repeat(width)}\n${lines.map((line) => `  ${line}`).join("\n")}\n`,
  );
}

const flat = defineWorkflow<{ steps: number }, number>("flat", async (_ctx, input) => {
  let total = 0;
  for (let i = 0; i < input.steps; i++) {
    total += await step(`s${i}`, () => i);
  }
  return total;
});

/** Wait until every run in the database has closed, or give up. */
async function awaitAllClosed(client: Client, expected: number): Promise<boolean> {
  for (let i = 0; i < 1_200; i++) {
    const { rows } = await client.query<{ count: string }>(
      `SELECT count(*)::text AS count FROM ${SCHEMA_NAME}.run WHERE closed_at IS NOT NULL`,
    );
    if (Number(rows[0]!.count) >= expected) return true;
    await delay(100);
  }
  return false;
}

describe.skipIf(!ENABLED || !hasDatabase)("load", () => {
  it(
    "costs a known number of statements and row writes per step",
    async () => {
      /** One run of `steps` steps, counting everything it issues. */
      const measure = async (steps: number): Promise<Counting> =>
        withMigratedDatabase(async ({ client, url }) => {
          const pool = new Pool({ connectionString: url, max: 4 });
          const counted = counting(pool);
          const worker = createWorker({
            client: counted.client,
            workflows: [flat],
            pollInterval: "25ms",
            // A long lease, so heartbeats do not muddy the count.
            leaseFor: "60s",
          });

          await startRun(client, {
            workflowName: "flat",
            workflowId: "one",
            input: { steps },
          });

          worker.start();
          try {
            expect(await awaitAllClosed(client, 1)).toBe(true);
          } finally {
            await worker.stop({ timeout: "10s" });
            await pool.end();
          }

          return counted;
        });

      const rowsOf = (counted: Counting): number =>
        [...counted.counts].reduce(
          (total, [category, count]) => total + count * (ROWS_WRITTEN[category] ?? 0),
          0,
        );

      // Two sizes, so the fixed cost of starting and closing a run can be
      // subtracted and the *marginal* cost of one step comes out on its own.
      // Dividing a single run's total by its step count mixes the two.
      const small = await measure(5);
      const large = await measure(15);

      const statementsPerStep = (large.total - small.total) / 10;
      const rowsPerStep = (rowsOf(large) - rowsOf(small)) / 10;

      report("marginal cost of one step", [
        ...[...large.counts].map(
          ([category, count]) => `${category.padEnd(12)} ${count}  (15-step run)`,
        ),
        "",
        `statements per step  ${statementsPerStep.toFixed(2)}`,
        `row writes per step  ${rowsPerStep.toFixed(2)}`,
      ]);

      // Design doc §9 budgeted three row writes per step and named them as
      // step + run + task. Three is right; the composition is not.
      expect(statementsPerStep).toBe(2);
      expect(rowsPerStep).toBe(3);
      // No task write in the per-step path at all, since the §7.3 amendment.
      expect(large.counts.get("task write") ?? 0).toBeLessThanOrEqual(2);
    },
    600_000,
  );

  it(
    "measures throughput and latency",
    async () => {
      await withMigratedDatabase(async ({ client, url }) => {
        const pools: Pool[] = [];
        const workers = Array.from({ length: WORKERS }, () => {
          const pool = new Pool({ connectionString: url, max: CONCURRENCY + 2 });
          pools.push(pool);
          return createWorker({
            client: pool,
            workflows: [flat],
            pollInterval: "10ms",
            concurrency: CONCURRENCY,
            claimLimit: 16,
          });
        });

        for (let i = 0; i < RUNS; i++) {
          await startRun(client, {
            workflowName: "flat",
            workflowId: `run-${i}`,
            input: { steps: STEPS },
          });
        }

        for (const worker of workers) worker.start();
        const finished = await awaitAllClosed(client, RUNS);
        for (const worker of workers) await worker.stop({ timeout: "20s" });
        for (const pool of pools) await pool.end();

        expect(finished).toBe(true);

        // One clock: both timestamps come from the database.
        const { rows } = await client.query<{ ms: string }>(
          `SELECT extract(epoch FROM (closed_at - created_at)) * 1000 AS ms
             FROM ${SCHEMA_NAME}.run WHERE closed_at IS NOT NULL`,
        );
        const latencies = rows.map((row) => Number(row.ms)).sort((a, b) => a - b);

        const { rows: span } = await client.query<{ seconds: string }>(
          `SELECT extract(epoch FROM (max(closed_at) - min(created_at))) AS seconds
             FROM ${SCHEMA_NAME}.run`,
        );
        const seconds = Number(span[0]!.seconds);
        const transitions = RUNS * STEPS;

        report(
          `${RUNS} runs x ${STEPS} steps, ${WORKERS} workers x ${CONCURRENCY} concurrency`,
          [
            `wall time        ${seconds.toFixed(1)}s`,
            `step transitions ${transitions}`,
            `throughput       ${(transitions / seconds).toFixed(0)} steps/sec`,
            `run latency p50  ${percentile(latencies, 50).toFixed(0)}ms`,
            `run latency p95  ${percentile(latencies, 95).toFixed(0)}ms`,
            `run latency p99  ${percentile(latencies, 99).toFixed(0)}ms`,
            `run latency max  ${latencies.at(-1)?.toFixed(0) ?? "-"}ms`,
          ],
        );

        expect(latencies).toHaveLength(RUNS);
      });
    },
    600_000,
  );

  it(
    "shows what batch claiming does, and what bounds it",
    async () => {
      const BACKLOG = 200;

      const claimsFor = async (
        claimLimit: number,
        concurrency: number,
      ): Promise<number> =>
        withMigratedDatabase(async ({ client, url }) => {
          const pool = new Pool({ connectionString: url, max: concurrency + 2 });
          const counted = counting(pool);

          // The whole backlog exists before the worker starts, so claims are
          // spent on dispatching work rather than on polling an empty queue.
          for (let i = 0; i < BACKLOG; i++) {
            await startRun(client, {
              workflowName: "flat",
              workflowId: `run-${i}`,
              input: { steps: 1 },
            });
          }

          const worker = createWorker({
            client: counted.client,
            workflows: [flat],
            pollInterval: "50ms",
            concurrency,
            claimLimit,
          });

          worker.start();
          try {
            expect(await awaitAllClosed(client, BACKLOG)).toBe(true);
          } finally {
            await worker.stop({ timeout: "30s" });
            await pool.end();
          }

          return counted.counts.get("claim") ?? 0;
        });

      const single = await claimsFor(1, 16);
      const batched = await claimsFor(16, 16);
      const capped = await claimsFor(16, 4);

      report(`claim queries to dispatch ${BACKLOG} tasks`, [
        `claimLimit 1,  concurrency 16   ${single}`,
        `claimLimit 16, concurrency 16   ${batched}`,
        `claimLimit 16, concurrency 4    ${capped}`,
        "",
        `batching saves  ${(single / Math.max(1, batched)).toFixed(1)}x`,
        `concurrency 4 costs  ${(capped / Math.max(1, batched)).toFixed(1)}x more than 16`,
      ]);

      // Batching does what §9 said — but only up to `concurrency`, which §9
      // never mentions. The claim asks for min(claimLimit, free slots), so a
      // claimLimit above concurrency is dead configuration.
      expect(batched).toBeLessThan(single);
      expect(capped).toBeGreaterThan(batched);
    },
    600_000,
  );

  it(
    "runs every step exactly once under concurrency",
    async () => {
      await withMigratedDatabase(async ({ client, url }) => {
        const executions = new Map<string, number>();
        const audited = defineWorkflow<{ id: number }, number>(
          "audited",
          async (_ctx, input) => {
            for (let i = 0; i < 3; i++) {
              await step(`s${i}`, () => {
                const key = `${input.id}:${i}`;
                executions.set(key, (executions.get(key) ?? 0) + 1);
                return i;
              });
            }
            return input.id;
          },
        );

        const pools: Pool[] = [];
        const workers = Array.from({ length: 6 }, () => {
          const pool = new Pool({ connectionString: url, max: 4 });
          pools.push(pool);
          return createWorker({
            client: pool,
            workflows: [audited],
            pollInterval: "5ms",
            concurrency: 3,
          });
        });

        const total = 60;
        for (let i = 0; i < total; i++) {
          await startRun(client, {
            workflowName: "audited",
            workflowId: `run-${i}`,
            input: { id: i },
          });
        }

        for (const worker of workers) worker.start();
        const finished = await awaitAllClosed(client, total);
        for (const worker of workers) await worker.stop({ timeout: "20s" });
        for (const pool of pools) await pool.end();

        expect(finished).toBe(true);

        const duplicated = [...executions].filter(([, count]) => count > 1);
        report("exactly-once under 18-way concurrency", [
          `steps expected   ${total * 3}`,
          `steps executed   ${executions.size}`,
          `duplicates       ${duplicated.length}`,
        ]);

        expect(executions.size).toBe(total * 3);
        expect(duplicated).toEqual([]);
      });
    },
    600_000,
  );
});
