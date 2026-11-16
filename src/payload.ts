import { CairnError, serialiseError } from "./errors.js";

/**
 * The largest payload that may be stored inline, in bytes of UTF-8 JSON.
 *
 * Design doc §9 puts a run at ~26 GB a day of metadata alone at target load, so
 * payloads are the difference between a database that can be swept and one that
 * cannot. Temporal's equivalent cap is 2 MB, for the same reason.
 */
export const MAX_PAYLOAD_BYTES = 1_048_576;

/**
 * The size above which a payload should be offloaded to object storage rather
 * than stored inline. Nothing offloads yet — the `*_ref` columns exist and are
 * unused — so for now this is the threshold at which a payload is worth
 * noticing rather than one that changes behaviour.
 */
export const OFFLOAD_THRESHOLD_BYTES = 32_768;

export class PayloadTooLargeError extends CairnError {
  readonly bytes: number;
  readonly limit: number;

  constructor(what: string, bytes: number, limit: number) {
    super(
      `${what} is ${bytes} bytes of JSON, over the ${limit} byte limit. ` +
        `Store the large part somewhere else and pass a reference to it.`,
    );
    this.name = "PayloadTooLargeError";
    this.bytes = bytes;
    this.limit = limit;
  }
}

/**
 * Serialise a payload for a `jsonb` column, refusing one that is too large.
 *
 * `undefined` becomes SQL NULL. Anything over {@link MAX_PAYLOAD_BYTES} throws,
 * because the alternative — letting it through — is a row that makes every
 * resume of that run slower and every sweep of the table heavier, discovered
 * months later.
 *
 * @throws {PayloadTooLargeError}
 */
export function encodePayload(value: unknown, what: string): string | null {
  if (value === undefined) {
    return null;
  }

  const json = JSON.stringify(value);
  if (json === undefined) {
    // JSON.stringify returns undefined for a function or a symbol.
    return null;
  }

  const bytes = Buffer.byteLength(json, "utf8");
  if (bytes > MAX_PAYLOAD_BYTES) {
    throw new PayloadTooLargeError(what, bytes, MAX_PAYLOAD_BYTES);
  }
  return json;
}

/**
 * Serialise an error for a `jsonb` column, truncating rather than refusing.
 *
 * Deliberately different from {@link encodePayload}. An oversized *result* is
 * the caller's problem to fix, but an oversized *error* must never stop a run
 * from closing — that would leave the run open with no record of why it failed,
 * which is far worse than losing a stack trace.
 */
export function encodeError(error: unknown): string {
  const serialised = serialiseError(error);
  const json = JSON.stringify(serialised);

  if (Buffer.byteLength(json, "utf8") <= MAX_PAYLOAD_BYTES) {
    return json;
  }

  return JSON.stringify({
    type: serialised.type,
    message: serialised.message.slice(0, 4_000),
    truncated: true,
  });
}
