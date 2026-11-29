import { parseArgs } from "node:util";

// `import type` is erased at compile time, so this gives the dynamic import
// below its types without making `pg` a runtime dependency of the library.
import type * as Pg from "pg";

import { readJournal } from "../journal.js";
import { migrate } from "../migrate.js";
import type { SqlExecutor } from "../sql.js";
import {
  cancelRun,
  getRun,
  listRuns,
  queueHealth,
  resolveRunId,
  stalledRunCounts,
  sweepClosedRuns,
  unparkRun,
  type RunStatus,
} from "../store.js";
import { formatHealth, formatRunDetail, formatRunList } from "./format.js";

const USAGE = `cairn — inspect and operate a cairn database

Usage
  cairn migrate                    apply any migrations this build has
  cairn runs [--status S] [--workflow W] [--limit N]
  cairn show <run-id>              a run's journal as a timeline
  cairn cancel <run-id> [--reason R]
  cairn unpark <run-id>            make a parked run claimable again
  cairn health [--queue Q]         is the queue moving?
  cairn sweep [--older-than D] [--batch-size N]

Reads DATABASE_URL. Needs the \`pg\` package, which is not a dependency of the
library itself — install it alongside, or set DATABASE_URL and use your own
tooling.
`;

/**
 * A `pg` client, imported at the point of use.
 *
 * The library has no runtime dependencies (ADR-003) and this keeps it that way:
 * `pg` is needed only by the CLI, and only when the CLI actually runs.
 */
async function connect(): Promise<{ client: SqlExecutor; end: () => Promise<void> }> {
  const connectionString = process.env.DATABASE_URL;
  if (connectionString === undefined || connectionString === "") {
    throw new Error("DATABASE_URL is not set.");
  }

  let pg: typeof Pg;
  try {
    pg = await import("pg");
  } catch {
    throw new Error(
      "The cairn CLI needs the `pg` package. Install it with `npm install pg`.",
    );
  }

  const client = new pg.Client({ connectionString });
  await client.connect();
  return { client, end: () => client.end() };
}

/**
 * Turn whatever the user typed into a run id, accepting the short form that
 * `cairn runs` prints.
 */
async function resolveId(
  client: SqlExecutor,
  positionals: readonly string[],
  command: string,
): Promise<string | undefined> {
  const given = positionals[1];
  if (given === undefined) {
    throw new Error(`\`cairn ${command}\` needs a run id.`);
  }

  const lookup = await resolveRunId(client, given);
  if (lookup.kind === "found") {
    return lookup.runId;
  }
  process.stderr.write(
    lookup.kind === "ambiguous"
      ? `\`${given}\` matches more than one run. Use more characters.\n`
      : `No run matching \`${given}\`.\n`,
  );
  return undefined;
}

export async function main(argv: readonly string[]): Promise<number> {
  const { values, positionals } = parseArgs({
    args: [...argv],
    allowPositionals: true,
    options: {
      status: { type: "string" },
      workflow: { type: "string" },
      limit: { type: "string" },
      queue: { type: "string" },
      reason: { type: "string" },
      "older-than": { type: "string" },
      "batch-size": { type: "string" },
      help: { type: "boolean", short: "h" },
    },
  });

  const command = positionals[0];
  if (values.help === true || command === undefined) {
    process.stdout.write(USAGE);
    return command === undefined && values.help !== true ? 1 : 0;
  }

  const { client, end } = await connect();
  const now = new Date();

  try {
    switch (command) {
      case "migrate": {
        const result = await migrate(client);
        process.stdout.write(
          result.applied.length === 0
            ? `Already up to date (${result.skipped.length} applied).\n`
            : `Applied ${result.applied.join(", ")}.\n`,
        );
        return 0;
      }

      case "runs": {
        const runs = await listRuns(client, {
          ...(values.status === undefined
            ? {}
            : { status: values.status as RunStatus }),
          ...(values.workflow === undefined ? {} : { workflowName: values.workflow }),
          ...(values.limit === undefined ? {} : { limit: Number(values.limit) }),
        });
        process.stdout.write(`${formatRunList(runs, now)}\n`);
        return 0;
      }

      case "show": {
        const runId = await resolveId(client, positionals, "show");
        if (runId === undefined) {
          return 1;
        }
        const run = await getRun(client, runId);
        if (run === undefined) {
          process.stderr.write(`No run ${runId}.\n`);
          return 1;
        }
        const journal = await readJournal(client, runId);
        process.stdout.write(`${formatRunDetail(run, journal, now)}\n`);
        return 0;
      }

      case "cancel": {
        const runId = await resolveId(client, positionals, "cancel");
        if (runId === undefined) {
          return 1;
        }
        const outcome = await cancelRun(client, runId, values.reason);
        process.stdout.write(`${outcome}\n`);
        return outcome === "not-found" ? 1 : 0;
      }

      case "unpark": {
        const runId = await resolveId(client, positionals, "unpark");
        if (runId === undefined) {
          return 1;
        }
        const unparked = await unparkRun(client, runId);
        process.stdout.write(
          unparked ? "Unparked; it will be claimed again.\n" : "Not parked.\n",
        );
        return unparked ? 0 : 1;
      }

      case "health": {
        const [health, stalled] = await Promise.all([
          queueHealth(client, values.queue === undefined ? {} : { queue: values.queue }),
          stalledRunCounts(client),
        ]);
        process.stdout.write(`${formatHealth(health, stalled)}\n`);
        return 0;
      }

      case "sweep": {
        const result = await sweepClosedRuns(client, {
          ...(values["older-than"] === undefined
            ? {}
            : { olderThan: values["older-than"] }),
          ...(values["batch-size"] === undefined
            ? {}
            : { batchSize: Number(values["batch-size"]) }),
        });
        process.stdout.write(
          `Deleted ${result.runsDeleted} run(s) in ${result.batches} batch(es)` +
            `${result.done ? "." : "; more remain, run it again."}\n`,
        );
        return 0;
      }

      default:
        process.stderr.write(`Unknown command \`${command}\`.\n\n${USAGE}`);
        return 1;
    }
  } finally {
    await end();
  }
}
