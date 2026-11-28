/**
 * Somewhere to put payloads too large to keep in a row.
 *
 * Same pattern as the tracer in ADR-008: an interface you satisfy with your own
 * client, rather than a dependency we pick for you. Three methods, all of them
 * things every object store already does.
 *
 * ```ts
 * const blobs: BlobStore = {
 *   put: (ref, body) => s3.send(new PutObjectCommand({ Bucket, Key: ref, Body: body })),
 *   get: async (ref) => {
 *     const out = await s3.send(new GetObjectCommand({ Bucket, Key: ref }));
 *     return out.Body!.transformToString();
 *   },
 *   delete: (refs) => s3.send(new DeleteObjectsCommand({ Bucket, Delete: { Objects: refs.map((Key) => ({ Key })) } })),
 * };
 * ```
 */
export interface BlobStore {
  /** Write, overwriting whatever was at `ref`. */
  put(ref: string, body: string): Promise<void>;
  /** Read back exactly what `put` wrote. */
  get(ref: string): Promise<string>;
  /**
   * Optional. The retention sweep calls this with the refs belonging to runs it
   * has deleted. Without it, offloaded payloads outlive their runs.
   */
  delete?(refs: readonly string[]): Promise<void>;
}

/**
 * Refs are derived from the run and step they belong to, never random.
 *
 * Two reasons. A retried step writes the same ref, so a retry overwrites rather
 * than leaving an orphan behind it. And every blob for a run shares the
 * `runs/<id>/` prefix, so a store with prefix deletion can clean up a run
 * without being told each ref.
 */
export function runInputRef(runId: string): string {
  return `runs/${runId}/input`;
}

export function runOutputRef(runId: string): string {
  return `runs/${runId}/output`;
}

export function stepOutputRef(runId: string, stepKey: string): string {
  // Step names allow anything but `#`, so a name could contain a slash and
  // invent directory structure in the store.
  return `runs/${runId}/steps/${encodeURIComponent(stepKey)}`;
}
