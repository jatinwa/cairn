/**
 * `cairn` — the stable surface.
 *
 * Everything here is what a consumer needs to define workflows, run them, and
 * operate the database behind them. These names are the ones a version number
 * is a promise about.
 *
 * The pieces needed to build a worker of your own — claiming, leasing, fencing,
 * the journal primitives — are in `cairn/engine`, which is deliberately a
 * separate import with weaker guarantees. Anything in neither is internal and
 * may change without notice.
 */

// Defining a workflow.
export {
  continueAsNew,
  defineWorkflow,
  sleep,
  step,
  DEFAULT_JOURNAL_LIMIT,
  type StepOptions,
  type WorkflowContext,
  type WorkflowDefinition,
  type WorkflowFunction,
} from "./workflow.js";

// Running them.
export {
  createWorker,
  waitForRun,
  type StopOptions,
  type Worker,
  type WorkerEvent,
  type WorkerOptions,
} from "./worker.js";

// Starting, reading and stopping runs.
export {
  cancelRun,
  getRun,
  listRuns,
  resolveRunId,
  startRun,
  type CancelResult,
  type ListRunsOptions,
  type RunIdLookup,
  type RunRecord,
  type RunStatus,
  type RunSummary,
  type StartRunOptions,
  type StartRunResult,
} from "./store.js";

// Reading what a run has done.
export {
  readJournal,
  type Journal,
  type JournalEntry,
  type StepStatus,
} from "./journal.js";

// Operating the database.
export {
  queueHealth,
  stalledRunCounts,
  sweepClosedRuns,
  unparkRun,
  DEFAULT_CLAIM_LIMIT,
  DEFAULT_LEASE,
  DEFAULT_RETENTION,
  type QueueHealth,
  type SweepOptions,
  type SweepResult,
} from "./store.js";

export { migrate, type MigrateResult, type Migration } from "./migrate.js";

// Retry policy, as configuration rather than mechanism.
export {
  DEFAULT_RETRY_POLICY,
  type JitterMode,
  type ResolvedRetryPolicy,
  type RetryPolicy,
} from "./retry.js";

// Extension points. Both are satisfied by things you already have: `Tracer` by
// an OpenTelemetry tracer, `BlobStore` by four lines around an S3 client.
export { noopTracer, type Span, type SpanOptions, type Tracer } from "./tracing.js";
export type { BlobStore } from "./blobs.js";
export type { SqlExecutor } from "./sql.js";

// Durations, because every option that takes one accepts `"14 days"`.
export type { Duration } from "./duration.js";

// Size limits, so a caller can check before submitting.
export { MAX_PAYLOAD_BYTES, OFFLOAD_THRESHOLD_BYTES } from "./payload.js";

// Errors worth catching, and the one worth throwing.
export {
  CairnError,
  EngineError,
  InvalidArgumentError,
  InvalidDurationError,
  InvalidRetryPolicyError,
  InvalidStepNameError,
  JournalLimitError,
  MigrationChecksumError,
  MigrationError,
  NonRetryableError,
  type SerialisedError,
} from "./errors.js";

export { PayloadTooLargeError } from "./payload.js";
