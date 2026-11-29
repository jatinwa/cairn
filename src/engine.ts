/**
 * `cairn/engine` — the parts underneath `createWorker`.
 *
 * Import this to build a worker of your own: to claim tasks on your own
 * schedule, to drive the executor from somewhere other than a poll loop, or to
 * write to the journal directly.
 *
 * **Weaker guarantees than `cairn`.** These follow the engine's shape, and the
 * engine's shape has changed several times already — the step commit stopped
 * releasing the task, `heartbeatTask` grew a return value, run ids moved from
 * the database into Node. Expect more of that. Everything here is correct and
 * tested; none of it is settled.
 *
 * Nothing in either entry point is required to use the library normally.
 */

// Driving one claimed task.
export {
  executeTask,
  type ExecuteDeps,
  type ExecuteOptions,
  type ExecutionOutcome,
} from "./execute.js";

// Claiming, leasing and fencing.
export {
  claimTasks,
  deleteTask,
  heartbeatTask,
  releaseTask,
  type ClaimedTask,
  type ClaimOptions,
  type HeartbeatResult,
  type ReleaseOptions,
  type TaskLease,
} from "./store.js";

// Moving a run through its states. Every one of these is fence-gated except
// where the documentation says otherwise.
export {
  closeRun,
  continueRunAsNew,
  markRunRunning,
  markRunSleeping,
  parkRun,
  type ClosedRunStatus,
  type CloseRunOptions,
  type ContinueAsNewOptions,
} from "./store.js";

// Writing the journal.
export {
  beginStep,
  completeStep,
  failStep,
  type BeginStepOptions,
  type CompleteStepOptions,
  type FailStepOptions,
} from "./journal.js";

// Registering workflows with the executor.
export type { RegisteredWorkflow } from "./workflow.js";

// Writing your own SQL against the schema.
export { SCHEMA_NAME } from "./sql.js";
