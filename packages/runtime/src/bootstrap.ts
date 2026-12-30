/**
 * `/sync/bootstrap` of a workspace without partitions: the rows of the instant
 * models only (a client holds those whole; the others load by slice), read
 * through the index one model at a time (RFC 0004 section 10.6). Reading every
 * segment and keeping the instant models' rows cost a 50,000-issue workspace
 * about 1.2 s for 3 KB of rows.
 */

import type { RowKey, RowState, SchemaDescriptor, SyncHead } from "@syncbase/client";
import { type EdgeSegmentReader, type TailSource } from "./compactor.ts";
import { IndexBuildingError, IndexReadRetryError } from "./edge-query.ts";

export interface InstantBootstrapOptions {
  reader: EdgeSegmentReader;
  workspaceId: string;
  schema: SchemaDescriptor;
  /** Not given for a scope, whose access is checked as a whole. */
  syncGroups?: string[];
  /** The models to read, when not the instant ones: all rows of `whole`, and of `parts` only the head. */
  models?: { whole: string[]; parts: string[] };
  tail?: TailSource;
  /** The sequencer's `getHeadSeq`, for the ID of the data the rows are of. A client without it loads twice at first. */
  head?: () => Promise<SyncHead>;
  /**
   * The whole-store read (`readBootstrap` and a filter), used while the index is
   * rebuilt for another schema version or changes too fast to settle (a
   * model's query cannot run then).
   */
  fallback: () => Promise<{ rows: Array<{ key: RowKey; row: RowState }>; headSeq: number }>;
}

/** The instant models of a schema, by name: what a bootstrap carries. Never a `server-only` one, whatever a hand-written schema says. */
export function instantModelNames(schema: SchemaDescriptor): string[] {
  return Object.entries(schema.models)
    .filter(([, m]) => m.loadStrategy === "instant" && m.syncMode !== "server-only")
    .map(([name]) => name)
    .sort();
}

/**
 * Rows of every instant model the caller's sync groups see, with the head they
 * are at: the smallest head any model's read saw, so a write that landed
 * between two reads is sent again by the catch-up (applying it twice changes
 * nothing).
 */
export async function readInstantBootstrap(
  opts: InstantBootstrapOptions,
): Promise<{ rows: Array<{ key: RowKey; row: RowState }>; headSeq: number; dataIds?: SyncHead["dataIds"] }> {
  // The ID before the rows. An owner can lose its data in between: rows of newer data than the ID
  // says are found by the client's hello, but old rows under the new ID would stay for good.
  const ids = await dataIdsOf(opts.head);
  return { ...await readRows(opts), ...ids };
}

/** An owner that cannot be reached is no reason to fail a read of the object store. */
export async function dataIdsOf(head?: () => Promise<SyncHead>): Promise<Pick<SyncHead, "dataIds">> {
  const { dataIds } = await head?.().catch(() => undefined) ?? {};
  return dataIds ? { dataIds } : {};
}

async function readRows(opts: InstantBootstrapOptions): Promise<{ rows: Array<{ key: RowKey; row: RowState }>; headSeq: number }> {
  const { whole, parts } = opts.models ?? { whole: instantModelNames(opts.schema), parts: [] };
  const models = [...whole, ...parts];
  if (models.length === 0) return opts.fallback();
  try {
    const results = await Promise.all(
      models.map((model, i) =>
        opts.reader.readDeclarativeQuery({
          workspaceId: opts.workspaceId,
          schema: opts.schema,
          spec: { model, ...(i >= whole.length && { limit: 1 }) },
          syncGroups: opts.syncGroups,
          ...(opts.tail ? { tail: opts.tail } : {}),
        }),
      ),
    );
    const rows: Array<{ key: RowKey; row: RowState }> = [];
    let headSeq = Number.POSITIVE_INFINITY;
    results.forEach((r, i) => {
      headSeq = Math.min(headSeq, r.headSeq);
      if (i < whole.length) for (const h of r.hits) if (h.row) rows.push({ key: { model: models[i]!, id: h.id }, row: h.row });
    });
    return { rows, headSeq: Number.isFinite(headSeq) ? headSeq : 0 };
  } catch (err) {
    if (!(err instanceof IndexBuildingError) && !(err instanceof IndexReadRetryError)) throw err;
    return opts.fallback();
  }
}
