# cairn

Durable execution for applications that already have Postgres.

[![CI](https://github.com/jatinwa/cairn/actions/workflows/ci.yml/badge.svg)](https://github.com/jatinwa/cairn/actions/workflows/ci.yml)

> **Status: pre-alpha.** Workflows run, survive a crash at any point, and a worker polls for
> them. Nothing is published yet.
>
> **The name is not settled.** `cairn` is already taken on npm — an unrelated React Native
> styling package, last published in 2022 — so this ships under a different or scoped name,
> and that decision has not been made.

---

## What this is

Multi-step business processes need to run to completion even though the processes executing
them crash, get deployed over, and run out of memory. `cairn` is a library that makes an
ordinary async function crash-proof: if the process dies partway through, execution resumes
on another worker, and steps that already completed are not run again.

Postgres is the only dependency. It runs as a library inside your own application process —
there is no cluster, broker or control plane to operate.

It is not a job queue. If you want high-throughput fire-and-forget work, use one; `cairn`
optimises for the correctness of *sequences*.

This runs today.

```ts
import { defineWorkflow, step, sleep } from "cairn";

export const onboard = defineWorkflow("onboard", async (ctx, input) => {
  const charge = await step("charge-card", () =>
    stripe.charges.create({
      amount: input.amount,
      idempotencyKey: ctx.idempotencyKey("charge-card"),
    }),
  );

  const account = await step("provision", () => provisionAccount(input.userId));
  await step("welcome-email", () => sendEmail(input.email, "welcome"));

  await sleep("trial-window", "14 days");

  const usage = await step("check-usage", () => getUsage(account.id));
  if (usage.activeDays < 3) {
    await step("downgrade", () => downgrade(account.id));
  }

  return { accountId: account.id, charged: charge.id };
});
```

Ordinary control flow. No sandbox, no forbidden APIs, no bundler step. `sleep("14 days")`
survives process death, deploys, and the fortnight in between.

To run it, start a worker and submit a job:

```ts
import { createWorker, startRun } from "cairn";

const worker = createWorker({ client, workflows: [onboard], concurrency: 4 });
worker.start();

await startRun(client, {
  workflowName: "onboard",
  workflowId: `signup:${user.id}`, // one open run per key, so a double click is one job
  input: { amount: 1999, userId: user.id, email: user.email },
});
```

A step may take far longer than the lease: the worker heartbeats it while it runs, because a
lease is there to notice a worker that **died**, not one that is slow. On shutdown,
`worker.stop()` stops claiming and waits for work in flight.

To stop a run:

```ts
await cancelRun(pool, runId, "customer changed their mind");
```

A run nobody is working on stops immediately. One a worker is holding is *asked* to stop and
unwinds at its next step boundary — or sooner, if the running step passes `ctx.signal` to
whatever it is waiting on. A step already in flight is never killed: it finishes, and its
result is recorded, because stopping a workflow should not mean losing track of a charge that
already went through.

To see whether the queue is moving:

```ts
const health = await queueHealth(pool);
// { claimable, leased, expired, scheduled, parked, oldestUnprogressedSeconds }
```

`oldestUnprogressedSeconds` is the one worth alerting on — the age of the oldest task that is
due and that nobody is working on. If it climbs, work is waiting and not being picked up, and
that is invisible to every rate and latency you could measure: a system doing nothing at all
looks perfectly healthy by those.

A workflow that would otherwise run forever — a subscription that renews monthly, a poller
that never finishes — hands over to a fresh run instead of growing its journal without bound:

```ts
export const renew = defineWorkflow("renew", async (ctx, input) => {
  await step("charge", () => charge(input.customerId));
  await sleep("cycle", "30 days");
  return continueAsNew({ ...input, month: input.month + 1 });
});
```

The successor keeps the same `workflowId`, starts with an empty journal, and is linked back to
its predecessor. Every resume replays the workflow function, so an unbounded journal means an
ever-slower resume; past 10,000 entries a run fails and says to call this.

Payloads over 32 KB go to object storage instead of into the row, if you give the worker
somewhere to put them:

```ts
const blobs: BlobStore = {
  put: (ref, body) => s3.send(new PutObjectCommand({ Bucket, Key: ref, Body: body })),
  get: async (ref) =>
    (await s3.send(new GetObjectCommand({ Bucket, Key: ref }))).Body!.transformToString(),
  delete: (refs) =>
    s3.send(new DeleteObjectsCommand({ Bucket, Delete: { Objects: refs.map((Key) => ({ Key })) } })),
};

createWorker({ client: pool, workflows, blobs });
await startRun(pool, { workflowName: "report", workflowId: "a", input, blobs });
```

Three methods, and no dependency on our side. Without a store nothing changes — payloads stay
inline up to 1 MB and are refused above it — so adding one only ever widens what works. Pass
the same store to `sweepClosedRuns`, or offloaded payloads outlive the runs that referenced
them.

Closed runs are swept on a schedule you own:

```ts
const { runsDeleted, done } = await sweepClosedRuns(pool, { olderThan: "7 days" });
```

This is not optional at any real volume — the design doc sizes a busy deployment in tens of
gigabytes a day. It works in batches and tells you when there is more to do, because one
unbounded `DELETE` over millions of rows holds a transaction open long enough to stop
autovacuum reclaiming anything behind it.

Payloads are capped at 1 MB of JSON. An oversized input or step result is refused with a clear
error. An oversized *error* is truncated instead, because failing to record why a run failed
would be worse than losing a stack trace.

Tracing needs no dependency on our side:

```ts
import { trace } from "@opentelemetry/api";

createWorker({ client: pool, workflows, tracer: trace.getTracer("cairn") });
```

`Tracer` is a strict subset of OpenTelemetry's own interface, so an OTel tracer satisfies it
directly — there is no adapter to write. Spans are flat and carry `cairn.run_id` to group
them; nesting would need OTel's context API, and using that would mean depending on it.

Give the worker a connection **pool**, not a single client. Heartbeats overlap the queries of
the task they are keeping alive, so a worker always has more than one query in flight even at
`concurrency: 1`.

## What it guarantees, stated plainly

**Steps execute at-least-once. Their recorded results are exactly-once.**

If a worker performs a step's side effect and then dies before recording the outcome, that
side effect will happen again on the retry. No durable execution engine can prevent this — it
is a property of talking to systems that can fail between "did the work" and "wrote it down".
What `cairn` guarantees is that a *completed and recorded* step is never re-executed, and that
the run always resumes from the right place.

Your step functions therefore need to be idempotent. `ctx.idempotencyKey(name)` gives you a
key derived from `(runId, stepName, occurrence)` — stable across retries, unique across runs —
to hand to any downstream service that supports one.

A run that cannot make progress reaches a terminal or parked state with a stated reason. It
does not silently retry forever.

## What's implemented

## Two entry points

```ts
import { defineWorkflow, step, createWorker, startRun } from "cairn";
import { claimTasks, executeTask } from "cairn/engine";
```

`cairn` is the stable surface: defining workflows, running them, reading and operating runs.
Those names are what a version number is a promise about.

`cairn/engine` is what sits underneath `createWorker` — claiming, leasing, fencing, the
journal primitives — for building a worker of your own. **Weaker guarantees**: the engine's
shape has already changed several times, and will again. Anything in neither import is
internal.

| Module | Provides |
|---|---|
| `duration.ts` | `parseDuration("14 days")` → milliseconds, for timers and retry policies |
| `keys.ts` | `stepKey(name, occurrence)` journal keys, and the `idempotencyKey` derived from them |
| `retry.ts` | Retry policy resolution, and `retryDelay()` with full jitter on by default |
| `errors.ts` | `NonRetryableError`, plus the library's own error types |
| `migrate.ts` | Applies the SQL schema — idempotent, and safe from several processes at once |
| `store.ts` | Starting runs, claiming tasks, leases and fences, closing and parking runs |
| `journal.ts` | The record of completed steps — read in one query, written once each |
| `workflow.ts` | `defineWorkflow`, and the `step()`, `sleep()` and `continueAsNew()` primitives |
| `execute.ts` | `executeTask`, which runs one claimed task to its next suspension point |
| `worker.ts` | `createWorker` — polling, heartbeating, concurrency, graceful shutdown |
| `store.ts` → `cancelRun` | Cooperative cancellation, with `ctx.signal` reaching a running step |
| `store.ts` → `queueHealth` | Whether the queue is moving, and the stalled-run counts |
| `tracing.ts` | The `Tracer` hook — an OpenTelemetry-shaped seam with no dependency |
| `payload.ts` | Payload size limits, and error truncation that never blocks a close |
| `blobs.ts` | The `BlobStore` seam, and the per-run refs offloaded payloads live at |
| `cli/` | The `cairn` command — pure formatters, and a thin shell around them |
| `store.ts` → `sweepClosedRuns` | Batched retention deletes |

The schema lives in `migrations/`, inside a dedicated `cairn` Postgres schema so it cannot
collide with your own `run`, `step` or `task` tables. Migrating takes any client with a
`query` method, so there is no runtime dependency on a particular driver:

```ts
import { Client } from "pg";
import { migrate } from "cairn";

const client = new Client({ connectionString: process.env.DATABASE_URL });
await client.connect();
await migrate(client); // safe to call on every boot
```

Still to come: the load testing that checks the capacity arithmetic in the design doc, and a
chaos suite.

## The CLI

```bash
npx cairn migrate                   # apply migrations
npx cairn runs                      # recent runs
npx cairn show 65d40f5e             # a run's journal as a timeline
npx cairn health                    # is the queue moving?
npx cairn cancel 65d40f5e --reason "customer asked"
npx cairn unpark 65d40f5e           # make a parked run claimable again
npx cairn sweep --older-than '7 days'
```

Reads `DATABASE_URL`, and needs `pg` installed alongside it — imported only when the CLI
actually runs, so the library itself still has no runtime dependencies.

`show` is the one to reach for when something has gone wrong:

```
run      65d40f5e-a171-4234-900a-ac9ff077a1ff
workflow onboard  key cust-1
status   failed
started  1m ago
closed   1m ago

 +   charge-card#0    completed  7ms      {"id":"ch_1a2b3c","amount":1999}
 +   provision#0      completed  4ms      "acct_99" (attempt 3)
 +   settle#0         completed  4ms      {"until":"2026-11-28T18:34:48.565Z"}
 x   welcome-email#0  failed     4ms      smtp timeout after 30s (attempt 3)
```

The card was charged once, provisioning took three attempts, the sleep recorded when it
should wake, and the email failed for good. Run ids can be given as the short form the
listing prints.

## Development

Requirements: **Node >= 22.12**. Docker is optional — the database tests start a throwaway
Postgres via testcontainers when one is available and skip themselves when it is not. Set
`DATABASE_URL` to use a server you already have instead.

```bash
npm install
npm run typecheck
npm run lint
npm test
```

`npm run db:up` and `npm run db:down` start and stop a local Postgres on port 5433, if you
would rather not rely on testcontainers.

CI runs the whole suite on Node 22 and 24 against Postgres 15, 16 and 17, and fails if the
database tests skip — a green tick means they actually ran.

`npm run bench` is separate and not part of CI. It measures statements per step, throughput,
run latency, the effect of batch claiming, and that every step runs exactly once under
concurrency. Size it with `CAIRN_LOAD_RUNS`, `CAIRN_LOAD_STEPS`, `CAIRN_LOAD_WORKERS` and
`CAIRN_LOAD_CONCURRENCY`.

`npm run chaos` restarts Postgres mid-flight, abandons a lease, rejects one query in six, and
starves the pool to one connection, checking that no step is ever lost or recorded twice.
Every scenario passes, but **the harness is flaky**: one test per run fails with
`Connection terminated unexpectedly`, and which one varies. See phase 18 in `PHASES.md`.

Two things it established that are worth knowing if you run this:

- Give the worker a **pool**, not a `pg.Client`. A Client does not reconnect after the database
  restarts.
- Attach a `pool.on("error", …)` listener. `pg` emits that when an idle connection dies, and an
  unhandled `error` event takes the process down — so a database restart would otherwise kill
  your worker, which is the opposite of the point.

## Licence

MIT — see [LICENSE](LICENSE).
