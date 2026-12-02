/**
 * The seam between the benchmark and the query path under test. The query
 * classes and the counting store know nothing about an implementation; an
 * implementation only turns `(spec, syncGroups)` into a result over a store.
 */

import type { QuerySpec, SchemaDescriptor } from "../../../packages/client/src/index.ts";
import type { CountingObjectStore } from "./counting-store.ts";

export interface SearchContext {
  workspaceId: string;
  schema: SchemaDescriptor;
}

export interface SearchOutcome {
  hits: number;
  total?: number;
  /** Ids of the returned rows, in order (for cross-implementation comparison). */
  ids: string[];
  /** Response body bytes, where the implementation has a wire response. */
  responseBytes?: number;
}

export interface SearchReader {
  query(spec: QuerySpec, syncGroups: string[]): Promise<SearchOutcome>;
}

export interface SearchImplementation {
  readonly name: string;
  /**
   * A reader with empty caches over `store`. The runner calls this once per
   * cold run, and reuses one reader for the warm runs.
   */
  open(store: CountingObjectStore, ctx: SearchContext): Promise<SearchReader>;
}
