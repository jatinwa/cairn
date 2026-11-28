import type { BlobStore } from "./blobs.js";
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
 * The size above which a payload goes to a {@link BlobStore} instead of into
 * its row, when one is configured. Without a store, payloads stay inline right
 * up to {@link MAX_PAYLOAD_BYTES} and are refused above it.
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

/** What a payload becomes once stored: inline JSON, or a blob reference. */
export interface StoredPayload {
  readonly json: string | null;
  readonly ref: string | null;
}

export interface StorePayloadOptions {
  /** Where this payload would live if offloaded. */
  readonly ref: string;
  readonly blobs?: BlobStore | undefined;
}

/**
 * Serialise a payload, offloading it to the blob store if it is large and one
 * is configured.
 *
 * With no store the behaviour is exactly {@link encodePayload}: inline up to
 * the hard cap, refused above it. So adding a store only ever widens what works.
 *
 * @throws {PayloadTooLargeError} only when there is no store to offload to.
 */
export async function storePayload(
  value: unknown,
  what: string,
  options: StorePayloadOptions,
): Promise<StoredPayload> {
  if (value === undefined) {
    return { json: null, ref: null };
  }

  const json = JSON.stringify(value);
  if (json === undefined) {
    return { json: null, ref: null };
  }

  const bytes = Buffer.byteLength(json, "utf8");

  if (bytes <= OFFLOAD_THRESHOLD_BYTES || options.blobs === undefined) {
    if (bytes > MAX_PAYLOAD_BYTES) {
      throw new PayloadTooLargeError(what, bytes, MAX_PAYLOAD_BYTES);
    }
    return { json, ref: null };
  }

  await options.blobs.put(options.ref, json);
  return { json: null, ref: options.ref };
}

/**
 * Read a payload back, fetching it from the blob store if that is where it is.
 *
 * Throws rather than returning `undefined` when a payload was offloaded and no
 * store is available. Quietly handing back nothing would turn a configuration
 * mistake into a workflow that replays with a step result of `undefined` — a
 * silent wrong answer in the one place this library exists to be right.
 */
export async function loadPayload(
  inline: unknown,
  ref: string | null,
  blobs?: BlobStore,
): Promise<unknown> {
  if (ref === null) {
    return inline;
  }
  if (blobs === undefined) {
    throw new CairnError(
      `This payload was offloaded to ${ref}, but no blob store was given to read ` +
        `it back with. Pass the same \`blobs\` you started the run with.`,
    );
  }
  return JSON.parse(await blobs.get(ref));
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
