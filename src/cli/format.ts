import type { Journal, JournalEntry } from "../journal.js";
import type { QueueHealth, RunRecord, RunSummary } from "../store.js";

/**
 * Pure renderers, with `now` injectable.
 *
 * The CLI's job is almost entirely formatting, and formatting is the part worth
 * testing — so none of this touches a database or a clock it does not get told
 * about.
 */

export function formatDuration(ms: number): string {
  if (ms < 1_000) {
    return `${Math.round(ms)}ms`;
  }
  if (ms < 60_000) {
    return `${(ms / 1_000).toFixed(1)}s`;
  }
  if (ms < 3_600_000) {
    return `${Math.round(ms / 60_000)}m`;
  }
  if (ms < 86_400_000) {
    return `${Math.round(ms / 3_600_000)}h`;
  }
  return `${Math.round(ms / 86_400_000)}d`;
}

export function formatAge(from: Date, now: Date): string {
  const ms = now.getTime() - from.getTime();
  return ms < 0 ? "just now" : `${formatDuration(ms)} ago`;
}

/** A short, still-recognisable form of a UUID. */
export function shortId(id: string): string {
  return id.slice(0, 8);
}

const GLYPHS: Record<string, string> = {
  completed: "+",
  failed: "x",
  running: ">",
};

function glyph(status: string): string {
  return GLYPHS[status] ?? "-";
}

function pad(value: string, width: number): string {
  return value.length >= width ? value : value + " ".repeat(width - value.length);
}

/** One line per run: status, workflow, key, age, journal length. */
export function formatRunList(runs: readonly RunSummary[], now: Date): string {
  if (runs.length === 0) {
    return "No runs.";
  }

  const widths = {
    id: 8,
    status: Math.max(6, ...runs.map((run) => run.status.length)),
    workflow: Math.max(8, ...runs.map((run) => run.workflowName.length)),
    key: Math.max(3, ...runs.map((run) => run.workflowId.length)),
  };

  const lines = [
    [
      pad("RUN", widths.id),
      pad("STATUS", widths.status),
      pad("WORKFLOW", widths.workflow),
      pad("KEY", widths.key),
      "STEPS",
      "AGE",
    ].join("  "),
  ];

  for (const run of runs) {
    lines.push(
      [
        pad(shortId(run.id), widths.id),
        pad(run.status, widths.status),
        pad(run.workflowName, widths.workflow),
        pad(run.workflowId, widths.key),
        pad(String(run.journalLen), 5),
        formatAge(run.createdAt, now),
      ].join("  ") + (run.stallReason === null ? "" : `  [${run.stallReason}]`),
    );
  }

  return lines.join("\n");
}

function describeOutcome(entry: JournalEntry): string {
  if (entry.status === "failed") {
    const error = entry.error;
    if (error !== null && typeof error === "object" && "message" in error) {
      return String(error.message);
    }
    return "failed";
  }
  if (entry.output === null || entry.output === undefined) {
    return "";
  }
  const json = JSON.stringify(entry.output) ?? "";
  return json.length > 60 ? `${json.slice(0, 57)}...` : json;
}

function stepElapsed(entry: JournalEntry): string {
  if (entry.completedAt === null) {
    return "";
  }
  return formatDuration(entry.completedAt.getTime() - entry.startedAt.getTime());
}

/**
 * A run and its journal as a timeline — the thing the design doc means when it
 * calls the journal the debugger for this model.
 */
export function formatRunDetail(run: RunRecord, journal: Journal, now: Date): string {
  const header = [
    `run      ${run.id}`,
    `workflow ${run.workflowName}  key ${run.workflowId}`,
    `status   ${run.status}${run.stallReason === null ? "" : `  [${run.stallReason}]`}`,
    `started  ${formatAge(run.createdAt, now)}`,
  ];

  if (run.closedAt !== null) {
    header.push(`closed   ${formatAge(run.closedAt, now)}`);
  }
  if (run.cancelRequestedAt !== null) {
    header.push(
      `cancel   requested ${formatAge(run.cancelRequestedAt, now)}` +
        (run.cancelReason === null ? "" : ` — ${run.cancelReason}`),
    );
  }

  const entries = [...journal.values()].sort(
    (a, b) => a.startedAt.getTime() - b.startedAt.getTime(),
  );

  if (entries.length === 0) {
    return [...header, "", "No steps recorded yet."].join("\n");
  }

  const keyWidth = Math.max(...entries.map((entry) => entry.key.length));
  const steps = entries.map((entry) => {
    const attempts = entry.attempt > 1 ? ` (attempt ${entry.attempt})` : "";
    return [
      ` ${glyph(entry.status)} `,
      pad(entry.key, keyWidth),
      pad(entry.status, 9),
      pad(stepElapsed(entry), 7),
      describeOutcome(entry) + attempts,
    ].join("  ");
  });

  return [...header, "", ...steps].join("\n");
}

export function formatHealth(
  health: QueueHealth,
  stalled: ReadonlyMap<string, number>,
): string {
  const lines = [
    `claimable  ${health.claimable}`,
    `leased     ${health.leased}`,
    `expired    ${health.expired}`,
    `scheduled  ${health.scheduled}`,
    `parked     ${health.parked}`,
    `oldest unprogressed  ${
      health.oldestUnprogressedSeconds === null
        ? "none"
        : formatDuration(health.oldestUnprogressedSeconds * 1_000)
    }`,
  ];

  if (stalled.size > 0) {
    lines.push("", "stalled runs:");
    for (const [reason, count] of [...stalled].sort()) {
      lines.push(`  ${reason}  ${count}`);
    }
  }

  return lines.join("\n");
}
