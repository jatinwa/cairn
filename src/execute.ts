import type { BlobStore } from "./blobs.js";
import type { Duration } from "./duration.js";
import { inSpan, noopTracer, type Span, type Tracer } from "./tracing.js";
import { readJournal } from "./journal.js";
import { resolveRetryPolicy } from "./retry.js";
import type { SqlExecutor } from "./sql.js";
import {
  closeRun,
  continueRunAsNew,
  getRun,
  markRunRunning,
  markRunSleeping,
  parkRun,
  releaseTask,
  type ClaimedTask,
} from "./store.js";
import {
  executionStore,
  makeContext,
  DEFAULT_JOURNAL_LIMIT,
  type ExecutionState,
  type RegisteredWorkflow,
  type Suspension,
} from "./workflow.js";

export interface ExecuteDeps {
  readonly client: SqlExecutor;
  /** Workflow definitions by name, as a worker registers them. */
  readonly workflows: ReadonlyMap<string, RegisteredWorkflow>;
  readonly leaseFor?: Duration;
  /**
   * Anything shaped like an OpenTelemetry tracer, including one. Omit it and
   * nothing is traced.
   */
  readonly tracer?: Tracer;
  /** Journal entries a run may hold before `continueAsNew` is required. */
  readonly journalLimit?: number;
  /**
   * Where payloads too large for a row go. Must be the same store the run was
   * started with, or reading an offloaded payload back will throw.
   */
  readonly blobs?: BlobStore;
}

export type ExecutionOutcome =
  /** The workflow returned; the run is closed and its task removed. */
  | { readonly kind: "completed"; readonly output: unknown }
  /** The workflow threw; the run is closed as failed. */
  | { readonly kind: "failed"; readonly error: unknown }
  /** A durable sleep; the task is claimable again at `until`. */
  | { readonly kind: "sleeping"; readonly until: Date; readonly key: string }
  /** A step failed retryably; the task is claimable again after `delayMs`. */
  | {
      readonly kind: "retrying";
      readonly delayMs: number;
      readonly attempt: number;
      readonly key: string;
    }
  /** Another worker owns the run now. Nothing was touched. */
  | { readonly kind: "fenced" }
  /**
   * The engine's own bookkeeping failed, so nothing is known about the
   * workflow's progress. The run is left open and untouched; the lease will
   * expire and another worker will pick it up.
   */
  | { readonly kind: "abandoned"; readonly error: unknown }
  /** No worker here knows this workflow. The run is parked with a reason. */
  | { readonly kind: "unroutable"; readonly workflowName: string }
  /** The run was asked to stop, unwound, and is closed as cancelled. */
  | { readonly kind: "cancelled" }
  /** The run ended and handed over to a successor with an empty journal. */
  | { readonly kind: "continued"; readonly successorRunId: string };

export interface ExecuteOptions {
  /**
   * Aborts the run's steps. The worker wires this to what its heartbeat learns
   * about cancellation; the executor also aborts it on its own if the run was
   * already marked for cancellation before this attempt started.
   */
  readonly signal?: AbortSignal;
}

/**
 * Run one claimed task as far as it will go.
 *
 * The workflow function is executed from its first line every time. Steps
 * already in the journal return their recorded results without running, so the
 * function fast-forwards to the first thing it has not yet done, does that, and
 * carries on until it returns, throws, or suspends.
 *
 * The caller keeps the lease throughout and is responsible for heartbeating it;
 * this function does not. See design doc §7.3 for why the task is held rather
 * than handed back after every step.
 */
export async function executeTask(
  deps: ExecuteDeps,
  task: ClaimedTask,
  options: ExecuteOptions = {},
): Promise<ExecutionOutcome> {
  const tracer = deps.tracer ?? noopTracer;
  return inSpan(
    tracer,
    "cairn.execute",
    {
      "cairn.run_id": task.runId,
      "cairn.queue": task.queue,
      "cairn.task_attempt": task.attempt,
    },
    async (span) => {
      const outcome = await execute(deps, task, options, tracer, span);
      span.setAttribute("cairn.outcome", outcome.kind);
      return outcome;
    },
  );
}

async function execute(
  deps: ExecuteDeps,
  task: ClaimedTask,
  options: ExecuteOptions,
  tracer: Tracer,
  span: Span,
): Promise<ExecutionOutcome> {
  const { client, workflows } = deps;

  const run = await getRun(client, task.runId, { blobs: deps.blobs });
  if (run === undefined || run.closedAt !== null) {
    return { kind: "fenced" };
  }

  span.setAttribute("cairn.workflow", run.workflowName);
  span.setAttribute("cairn.workflow_id", run.workflowId);
  // Always reported, so the soft limit from §5.3 is something you can alert on
  // before a run hits the hard one and fails.
  span.setAttribute("cairn.journal_len", run.journalLen);

  const definition = workflows.get(run.workflowName);
  if (definition === undefined) {
    // Never retried into an infinite loop: parked, with a reason, for a human.
    await parkRun(client, task, "unroutable");
    return { kind: "unroutable", workflowName: run.workflowName };
  }

  await markRunRunning(client, task);

  // One controller for this attempt, fed by the caller's signal and by what the
  // run itself already says. Checking the run here means a cancellation that
  // arrived while the task sat in the queue is honoured immediately, rather
  // than waiting for the first heartbeat.
  const controller = new AbortController();
  const abort = () => {
    controller.abort();
  };
  if (options.signal?.aborted === true || run.cancelRequestedAt !== null) {
    abort();
  }
  options.signal?.addEventListener("abort", abort, { once: true });

  let suspension: Suspension | undefined;
  let signalSuspended!: () => void;
  const suspended = new Promise<{ kind: "suspended" }>((resolve) => {
    signalSuspended = () => {
      resolve({ kind: "suspended" });
    };
  });

  const state: ExecutionState = {
    runId: task.runId,
    client,
    journal: await readJournal(client, task.runId, { blobs: deps.blobs }),
    policy: resolveRetryPolicy(definition.retry),
    occurrences: new Map(),
    inFlight: new Map(),
    signal: controller.signal,
    tracer,
    blobs: deps.blobs,
    journalLimit: deps.journalLimit ?? DEFAULT_JOURNAL_LIMIT,
    added: 0,
    suspend: (next) => {
      if (suspension === undefined) {
        suspension = next;
        signalSuspended();
      }
    },
  };

  const context = makeContext(state, task.runId, run.workflowId, task.attempt);

  const settled = await Promise.race([
    executionStore
      .run(state, () =>
        // `as never` is the counterpart of RegisteredWorkflow's `never` input:
        // the registry cannot know each workflow's input type.
        definition.run(context, run.input as never),
      )
      .then(
        (output: unknown) => ({ kind: "returned" as const, output }),
        (error: unknown) => ({ kind: "threw" as const, error }),
      ),
    suspended,
  ]);

  // Checked before anything else, and read from the state rather than from the
  // thrown value: a workflow's own `try/catch` can swallow an EngineError, and
  // carrying on past a write that never landed would be far worse than
  // abandoning the attempt.
  if (state.engineFailure !== undefined) {
    return { kind: "abandoned", error: state.engineFailure };
  }

  if (settled.kind === "suspended") {
    return handleSuspension(deps, task, suspension!);
  }

  // A workflow that threw while the run was being cancelled did not fail on its
  // merits; it was interrupted. Recording that as a failure would misreport why
  // the run ended.
  if (settled.kind === "threw" && controller.signal.aborted) {
    return closeCancelled(deps, task);
  }

  if (settled.kind === "returned") {
    const closed = await closeRun(client, task, {
      runId: task.runId,
      status: "completed",
      output: settled.output,
      blobs: deps.blobs,
    });
    return closed ? { kind: "completed", output: settled.output } : { kind: "fenced" };
  }

  const closed = await closeRun(client, task, {
    runId: task.runId,
    status: "failed",
    error: settled.error,
  });
  return closed ? { kind: "failed", error: settled.error } : { kind: "fenced" };
}

async function closeCancelled(
  deps: ExecuteDeps,
  task: ClaimedTask,
): Promise<ExecutionOutcome> {
  const closed = await closeRun(deps.client, task, {
    runId: task.runId,
    status: "cancelled",
  });
  return closed ? { kind: "cancelled" } : { kind: "fenced" };
}

async function handleSuspension(
  deps: ExecuteDeps,
  task: ClaimedTask,
  suspension: Suspension,
): Promise<ExecutionOutcome> {
  if (suspension.kind === "fenced") {
    return { kind: "fenced" };
  }

  if (suspension.kind === "cancelled") {
    return closeCancelled(deps, task);
  }

  if (suspension.kind === "continue") {
    const successorRunId = await continueRunAsNew(deps.client, task, {
      runId: task.runId,
      input: suspension.input,
      blobs: deps.blobs,
    });
    return successorRunId === undefined
      ? { kind: "fenced" }
      : { kind: "continued", successorRunId };
  }

  if (suspension.kind === "sleep") {
    const released = await releaseTask(deps.client, task, {
      availableAt: suspension.until,
      attempt: 0,
    });
    if (!released) {
      return { kind: "fenced" };
    }
    // After the release, not before: the task's future `available_at` means
    // nobody can claim it in between, so there is no window where another
    // worker's status wins and then loses.
    await markRunSleeping(deps.client, task);
    return { kind: "sleeping", until: suspension.until, key: suspension.key };
  }

  const availableAt = new Date(Date.now() + suspension.delayMs);
  const released = await releaseTask(deps.client, task, {
    availableAt,
    attempt: suspension.attempt,
  });
  return released
    ? {
        kind: "retrying",
        delayMs: suspension.delayMs,
        attempt: suspension.attempt,
        key: suspension.key,
      }
    : { kind: "fenced" };
}
