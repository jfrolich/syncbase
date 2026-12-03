/**
 * RFC 0003 section 9: the edge reader. `POST /sync/query`, `/sync/aggregate`,
 * `/sync/explain` and `/sync/partial` run one Rust `PartitionedExecution`
 * over range reads of the workspace's (or its partitions') row segments and
 * index files, with each partition's unflushed rows as its tail. This
 * module only moves bytes: it loads manifests, asks the owner for the tail,
 * fetches the ranges the execution names (one parallel round per step)
 * through the edge block cache, and keeps decoded footers for the next
 * request.
 *
 * Consistency. Document ids change only at consolidation, which also
 * advances `flushedSeq`, so a tail (whose `flushedDocId`s belong to one
 * `flushedSeq`) and a manifest agree exactly when their `flushedSeq`s are
 * equal; otherwise the older of the two is read again. A compaction keeps
 * the objects it replaced behind a checkpoint in the manifest for
 * `checkpointLifetimeMs` (`checkpoints.ts`), so every round of an execution
 * finds the objects of the manifest it started on. Only a read that outlives
 * that window (or a store compacted with lifetime 0) can miss an object: the
 * execution is then restarted on a reloaded manifest, at most
 * `MAX_MISSING_RESTARTS` times.
 */

import {
  type QuerySpec,
  type SchemaDescriptor,
  toWireQuerySpec,
} from "@syncbase/client";
import type { R2BucketLike } from "./bindings.ts";
import { type LevelsManifestCache, MemoryLevelsManifestCache, readResolvedManifest } from "./manifest-v2.ts";
import { MemorySegmentBlockCache, type SegmentBlockCache } from "./object-store.ts";
import { isDedupOnlySegment } from "./row-source.ts";
import {
  IndexLevelsCache,
  IndexObjectMissingError,
  IndexQueryExecution,
  type RangeReadStats,
  type RangeReadStore,
  type SyncbaseIndexWasm,
  type TailSnapshot,
  type WasmFooterCacheLike,
  executorManifestJson,
  fetchRanges,
  indexFilesOf,
  resolveIndexLevels,
  splitPartitionKey,
  storeKeyOf,
} from "./search-index.ts";
import { DeclarativeQueryError, syncFilterJson, toDeclarativeQueryError } from "./wasm-codec.ts";

/** A query that needs index files built for the running schema (a reindex is in progress): retry later. */
export class IndexBuildingError extends Error {
  constructor(detail: string) {
    super(`index-building: ${detail}`);
    this.name = "IndexBuildingError";
  }
}

/**
 * The index changed under a query faster than it could settle: the manifest
 * and the owner's tail never agreed on one `flushedSeq` within
 * {@link MAX_SETTLE_ATTEMPTS} reloads, or objects of
 * {@link MAX_MISSING_RESTARTS} manifests in a row were deleted (their
 * compaction checkpoints expired, or none were kept) before they were read.
 * Retry later (HTTP 503).
 */
export class IndexReadRetryError extends Error {
  constructor(detail: string) {
    super(`index-changing: ${detail}`);
    this.name = "IndexReadRetryError";
  }
}

/** Reloads of manifests or tail until both name one `flushedSeq`. */
export const MAX_SETTLE_ATTEMPTS = 8;
/** Executions restarted on a fresh manifest because an object was gone. */
export const MAX_MISSING_RESTARTS = 3;

/**
 * Caches of immutable objects an edge isolate keeps across requests: decoded
 * footers per storage root, parsed index levels objects, levels manifests
 * and fetched byte ranges.
 */
export class EdgeIndexCaches {
  readonly levels: LevelsManifestCache;
  readonly indexLevels = new IndexLevelsCache(64);
  readonly blocks: SegmentBlockCache;
  private readonly _footers = new Map<string, WasmFooterCacheLike>();

  constructor(options: { levels?: LevelsManifestCache; blocks?: SegmentBlockCache; blockBytes?: number } = {}) {
    this.levels = options.levels ?? new MemoryLevelsManifestCache();
    this.blocks = options.blocks ?? new MemorySegmentBlockCache(options.blockBytes ?? 32 * 1024 * 1024);
  }

  footers(wasm: SyncbaseIndexWasm, prefix: string): WasmFooterCacheLike {
    let c = this._footers.get(prefix);
    if (!c) {
      c = new wasm.WasmFooterCache();
      this._footers.set(prefix, c);
    }
    return c;
  }
}

/** One storage root of the query: the workspace, or one of its partitions. */
export interface EdgePartition {
  /** Partition id (`""` for a workspace without partitions). */
  id: string;
  /** Storage prefix of its objects. */
  prefix: string;
}

export interface EdgeQueryParams {
  wasm: SyncbaseIndexWasm;
  /** `manifest.json` and levels objects. */
  r2: Pick<R2BucketLike, "get">;
  /** Range reads of segments and index files (default: `r2`). */
  store?: RangeReadStore;
  schema: SchemaDescriptor;
  /** Schema version the index must be built for. */
  schemaVersion: number;
  kind: "query" | "aggregate" | "count";
  spec: QuerySpec;
  /** Caller's sync groups; `undefined` is trusted (no authorization). */
  syncGroups: readonly string[] | undefined;
  partitions: readonly EdgePartition[];
  /**
   * The owner's unflushed rows of `spec.model` per partition id (`{}` for
   * none). `fresh` is set when the last snapshot was older than a manifest.
   */
  readTail: (partitionIds: string[], fresh?: boolean) => Promise<Record<string, TailSnapshot>>;
  caches: EdgeIndexCaches;
  /** `dry`: plan only (no reads beyond manifests); `analyze`: run and report. */
  explain?: "dry" | "analyze";
  /** Bytes and requests read, for tests and benchmarks. */
  stats?: RangeReadStats;
}

export interface EdgeQueryOutcome {
  /** Wire result JSON (absent for a dry explain). */
  json?: string;
  explain: Record<string, unknown> & { text: string };
  /** Newest seq the answer reflects. */
  headSeq: number;
  /** Flushed head (manifest `headSeq`) per partition id. */
  partitionSeqs: Record<string, number>;
  rounds: number;
  /** Executions restarted because an object was gone. */
  restarts: number;
}

interface LoadedPartition {
  part: EdgePartition;
  manifestJson: string;
  flushedSeq: number;
  headSeq: number;
  liveKeys: string[];
}

const MAX_ROUNDS = 64;

/** Run one query, count or aggregate (or explain) over range reads. */
export async function runEdgeQuery(p: EdgeQueryParams): Promise<EdgeQueryOutcome> {
  if (p.partitions.length === 0) throw new Error("runEdgeQuery: no partitions");
  let specJson: string;
  try {
    specJson = JSON.stringify(toWireQuerySpec(p.spec));
  } catch (err) {
    throw new DeclarativeQueryError(err instanceof Error ? err.message : String(err), true);
  }
  const schemaJson = JSON.stringify(p.schema);
  const fingerprint = p.wasm.indexSchemaFingerprint(schemaJson, p.schemaVersion);
  const store = p.store ?? (p.r2 as RangeReadStore);
  let restarts = 0;
  for (;;) {
    const { loaded, tails } = await loadConsistent(p, fingerprint);
    try {
      return { ...(await execute(p, store, schemaJson, specJson, loaded, tails)), restarts };
    } catch (err) {
      if (!(err instanceof IndexObjectMissingError)) throw err;
      // The object's checkpoint expired (or the compaction kept none) after this manifest was read.
      if (restarts >= MAX_MISSING_RESTARTS) {
        throw new IndexReadRetryError(`${err.objectKey} was gone after ${restarts + 1} manifests; retry`);
      }
      restarts++;
    }
  }
}

/** Manifests and tails with equal `flushedSeq` per partition. */
async function loadConsistent(
  p: EdgeQueryParams,
  fingerprint: string,
): Promise<{ loaded: LoadedPartition[]; tails: Record<string, TailSnapshot> }> {
  const ids = p.partitions.map((x) => x.id);
  let tails = await p.readTail(ids);
  let loaded = await Promise.all(p.partitions.map((part) => loadPartition(p, part, fingerprint)));
  for (let attempt = 0; ; attempt++) {
    const stale = loaded.filter((l) => {
      const t = tails[l.part.id];
      return t !== undefined && t.flushedSeq !== l.flushedSeq;
    });
    if (stale.length === 0) return { loaded, tails };
    if (attempt >= MAX_SETTLE_ATTEMPTS) {
      const detail = stale.map((l) => `${l.part.id || "(workspace)"}: manifest ${l.flushedSeq}, tail ${tails[l.part.id]!.flushedSeq}`);
      throw new IndexReadRetryError(`manifest and tail did not settle on one flushedSeq (${detail.join("; ")}); retry`);
    }
    // Read the older side again: the manifest when the tail is ahead, the
    // tail when a consolidation landed after it was read.
    if (stale.some((l) => tails[l.part.id]!.flushedSeq < l.flushedSeq)) tails = await p.readTail(ids, true);
    loaded = await Promise.all(
      loaded.map((l) => (tails[l.part.id] && tails[l.part.id]!.flushedSeq > l.flushedSeq ? loadPartition(p, l.part, fingerprint) : l)),
    );
  }
}

async function loadPartition(p: EdgeQueryParams, part: EdgePartition, fingerprint: string): Promise<LoadedPartition> {
  const resolved = await readResolvedManifest(p.r2 as R2BucketLike, part.prefix, { cache: p.caches.levels });
  if (!resolved) {
    return {
      part,
      manifestJson: executorManifestJson(p.wasm, {
        segments: [],
        index: { runs: [], levels: null, nextDocId: {}, stats: {}, schema: "" },
        levels: null,
        flushedSeq: 0,
        schemaVersion: p.schemaVersion,
      }),
      flushedSeq: 0,
      headSeq: 0,
      liveKeys: [],
    };
  }
  const { manifest, segments, view } = resolved;
  const index = manifest.index;
  const rowSegments = segments.all;
  // Built for another schema (a reindex or row migration is pending): the
  // index cannot answer for the running schema yet. A workspace that never
  // consolidated user rows has no index at all.
  if (index.schema !== fingerprint) {
    const never = index.schema === "" && index.runs.length === 0 && rowSegments.every(isDedupOnlySegment);
    if (!never) {
      throw new IndexBuildingError(
        `partition ${part.id || "(workspace)"} is indexed for another schema version; retry once the reindex finished`,
      );
    }
  }
  const levels = await resolveIndexLevels(p.r2 as R2BucketLike, index, p.caches.indexLevels);
  const liveKeys = [
    ...rowSegments.map((s) => s.id),
    ...indexFilesOf(index, levels).map((f) => `index/${f.id}.sbidx`),
  ];
  return {
    part,
    manifestJson: executorManifestJson(p.wasm, {
      segments: rowSegments,
      index,
      levels,
      flushedSeq: manifest.flushedSeq,
      schemaVersion: manifest.schemaVersion,
    }),
    flushedSeq: manifest.flushedSeq,
    headSeq: view.headSeq,
    liveKeys,
  };
}

async function execute(
  p: EdgeQueryParams,
  store: RangeReadStore,
  schemaJson: string,
  specJson: string,
  loaded: LoadedPartition[],
  tails: Record<string, TailSnapshot>,
): Promise<Omit<EdgeQueryOutcome, "restarts">> {
  let exec: IndexQueryExecution;
  try {
    exec = new IndexQueryExecution(p.wasm, {
      kind: p.kind,
      schemaJson,
      specJson,
      syncFilterJson: syncFilterJson(p.syncGroups),
    });
  } catch (err) {
    throw asQueryError(err);
  }
  let headSeq = 0;
  const partitionSeqs: Record<string, number> = {};
  for (const l of loaded) partitionSeqs[l.part.id] = l.headSeq;
  try {
    const caches = loaded.map((l) => p.caches.footers(p.wasm, l.part.prefix));
    try {
      loaded.forEach((l, i) => {
        const tail = tails[l.part.id];
        exec.addPartition(l.part.id, l.manifestJson, tail?.rows ?? [], caches[i]!);
        headSeq = Math.max(headSeq, l.headSeq, tail?.headSeq ?? 0);
        for (const r of tail?.rows ?? []) headSeq = Math.max(headSeq, r.row.updatedSeq);
      });
    } catch (err) {
      throw asQueryError(err);
    }
    if (p.explain === "dry") return { explain: exec.explain(), headSeq, partitionSeqs, rounds: 0 };
    const prefixes = loaded.map((l) => l.part.prefix);
    const storeKey = (key: string) => {
      const { partition, key: k } = splitPartitionKey(key);
      const prefix = prefixes[partition];
      if (prefix === undefined) throw new Error(`range key ${key} names an unknown partition`);
      return storeKeyOf(prefix, k);
    };
    let rounds = 0;
    let blobs: Uint8Array[] = [];
    for (;;) {
      let step: ReturnType<IndexQueryExecution["step"]>;
      try {
        step = exec.step(blobs);
      } catch (err) {
        throw asQueryError(err);
      }
      if ("done" in step) {
        loaded.forEach((l, i) => {
          exec.keepFooters(i, caches[i]!);
          // Footers of objects no manifest names any more go.
          if (caches[i]!.size() > 2 * l.liveKeys.length + 16) caches[i]!.retain(JSON.stringify(l.liveKeys));
        });
        return { json: step.done, explain: exec.explain(), headSeq, partitionSeqs, rounds };
      }
      rounds++;
      if (rounds > MAX_ROUNDS) throw new Error(`edge query did not finish in ${MAX_ROUNDS} rounds`);
      blobs = await fetchRanges(store, "", step.need, {
        cache: p.caches.blocks,
        role: "reader",
        stats: p.stats,
        storeKey,
      });
    }
  } finally {
    exec.free();
  }
}

function asQueryError(err: unknown): unknown {
  if (err instanceof DeclarativeQueryError || err instanceof IndexObjectMissingError) return err;
  return toDeclarativeQueryError(err);
}
