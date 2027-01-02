/**
 * RFC 0003 section 9: the edge reader. `POST /sync/query`, `/sync/aggregate`,
 * `/sync/explain` and `/sync/partial` run one `PartitionedExecution` of the engine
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
import {
  type LevelsManifestCache,
  MemoryLevelsManifestCache,
  type ResolvedManifest,
  ResolvedManifestMemo,
  readResolvedManifest,
} from "./manifest-v2.ts";
import { MemorySegmentBlockCache, type SegmentBlockCache } from "./object-store.ts";
import {
  IndexLevelsCache,
  IndexObjectMissingError,
  IndexQueryExecution,
  type IndexTailRow,
  type RangeReadStats,
  type RangeReadStore,
  type SyncbaseIndexWasm,
  type TailDelta,
  type TailSnapshot,
  type WasmExecutorManifestLike,
  type WasmFooterCacheLike,
  type WasmTailLike,
  decodedCachesFor,
  emptyManifestIndex,
  executorManifestJson,
  fetchRanges,
  indexFilesOf,
  indexedFor,
  neverIndexed,
  resolveIndexLevels,
  splitPartitionKey,
  storeKeyOf,
  updateWasmTail,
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

/** Indexed tails kept (`EdgeIndexCaches.tail`): one per storage root, model and schema with unflushed rows. */
const MAX_KEPT_TAILS = 256;

/** An immutable object a storage root's manifest names: a row segment or an index file. */
export interface EdgeRootObject {
  /** Its key in the bucket. */
  key: string;
  kind: "index" | "segment";
  byteSize: number;
  /** Where its footer lies: every read of the object starts there. */
  footer: { offset: number; length: number };
}

/**
 * Caches of immutable objects an edge isolate keeps across requests: decoded
 * footers per storage root, parsed index levels objects, levels manifests
 * and fetched byte ranges; what the manifest last read under each root
 * resolved to, so that queries between two flushes derive nothing from it
 * again; and the unflushed rows of each root indexed, so that a query
 * indexes only the rows written since the one before.
 */
export class EdgeIndexCaches {
  readonly levels: LevelsManifestCache;
  readonly indexLevels = new IndexLevelsCache(64);
  readonly blocks: SegmentBlockCache;
  readonly manifests = new ResolvedManifestMemo();
  private readonly _footers = new Map<string, WasmFooterCacheLike>();
  /** Per resolved manifest (`manifests` returns one object per manifest version): what executions need of it. */
  private readonly _loaded = new WeakMap<ResolvedManifest, { key: string; loaded: LoadedPartition }>();
  private readonly _schemas = new WeakMap<SchemaDescriptor, { json: string; fingerprints: Map<number, Record<string, string>> }>();
  /** Least recently used first; `rows` is the array `tail` was last updated with. */
  private readonly _tails = new Map<string, { tail: WasmTailLike; rows: readonly IndexTailRow[] }>();
  private readonly _roots = new Map<string, { loaded: LoadedPartition; at: number }>();
  private readonly _rootMaxAgeMs: number;
  private readonly _segmentFooterBytes: number;
  private readonly _onRoot: ((prefix: string, objects: readonly EdgeRootObject[]) => void) | undefined;

  /**
   * The defaults fit a Worker isolate (128 MB) reading one large workspace:
   * - `blockBytes` (24 MB): fetched byte ranges.
   * - `segmentFooterBytes` (32 MB per storage root): decoded segment footers. A footer lists
   *   every data block of its segment, so segments with small blocks have large ones (2.4 MB
   *   decoded for 8.5 MB segments of 1 KB blocks).
   * - `rootMaxAgeMs` (default 0: read it for every query): how long a storage root's
   *   `manifest.json` is reused. A query uses a kept root only when the owner's tail names the
   *   same `flushedSeq`, so it never misses a write; what it can miss for that long is a
   *   compaction, whose replaced objects stay behind a checkpoint (`checkpointLifetimeMs`,
   *   15 minutes by default: keep this well below it, or a query finds an object gone and
   *   starts over on a fresh root). A read of the root is a round trip to the bucket (150 ms
   *   from a Worker to R2), which a query otherwise pays every time.
   * - `onRoot`: called with the live objects of a storage root each time its manifest was
   *   read, for a reader that keeps them near (`SqlPageCache.setObjects`, `fill`).
   */
  constructor(
    options: {
      levels?: LevelsManifestCache;
      blocks?: SegmentBlockCache;
      blockBytes?: number;
      segmentFooterBytes?: number;
      rootMaxAgeMs?: number;
      onRoot?: (prefix: string, objects: readonly EdgeRootObject[]) => void;
    } = {},
  ) {
    this.levels = options.levels ?? new MemoryLevelsManifestCache();
    this.blocks = options.blocks ?? new MemorySegmentBlockCache(options.blockBytes ?? 24 * 1024 * 1024);
    this._segmentFooterBytes = options.segmentFooterBytes ?? 32 * 1024 * 1024;
    this._rootMaxAgeMs = options.rootMaxAgeMs ?? 0;
    this._onRoot = options.onRoot;
  }

  /** The root of `prefix` a query loaded at most `rootMaxAgeMs` ago. */
  root(prefix: string): LoadedPartition | undefined {
    const hit = this._roots.get(prefix);
    if (!hit || Date.now() - hit.at >= this._rootMaxAgeMs) return undefined;
    return hit.loaded;
  }

  keepRoot(prefix: string, loaded: LoadedPartition): void {
    this._onRoot?.(prefix, loaded.objects);
    if (this._rootMaxAgeMs <= 0) return;
    this._roots.delete(prefix);
    this._roots.set(prefix, { loaded, at: Date.now() });
    if (this._roots.size > 64) this._roots.delete(this._roots.keys().next().value!);
  }


  footers(wasm: SyncbaseIndexWasm, prefix: string): WasmFooterCacheLike {
    let c = this._footers.get(prefix);
    if (!c) {
      c = new wasm.WasmFooterCache(this._segmentFooterBytes);
      this._footers.set(prefix, c);
    }
    return c;
  }

  /** `schema` as JSON and the index fingerprint of each model for `schemaVersion`, computed once per schema object. */
  schema(wasm: SyncbaseIndexWasm, schema: SchemaDescriptor, schemaVersion: number): { json: string; fingerprints: Record<string, string> } {
    let entry = this._schemas.get(schema);
    if (!entry) {
      entry = { json: JSON.stringify(schema), fingerprints: new Map() };
      this._schemas.set(schema, entry);
    }
    let fingerprints = entry.fingerprints.get(schemaVersion);
    if (!fingerprints) {
      fingerprints = JSON.parse(wasm.indexSchemaFingerprints(entry.json, schemaVersion)) as Record<string, string>;
      entry.fingerprints.set(schemaVersion, fingerprints);
    }
    return { json: entry.json, fingerprints };
  }

  /**
   * The unflushed `rows` of `model` under `prefix`, indexed for the model of `schema`. The array a tail source returns again while nothing changed
   * (`WorkspaceSequencer.readTail`) costs nothing; a `delta` from the array the tail was last
   * updated with writes only the rows it names; another array indexes its rows that differ
   * from the last one's. `undefined` without rows, or for a bundle that keeps no tails.
   */
  tail(
    wasm: SyncbaseIndexWasm,
    prefix: string,
    model: string,
    schema: { json: string; fingerprint: string },
    rows: readonly IndexTailRow[],
    delta?: TailDelta,
  ): WasmTailLike | undefined {
    if (!wasm.WasmTail) return undefined;
    const key = `${prefix}\n${model}\n${schema.fingerprint}`;
    let entry = this._tails.get(key);
    this._tails.delete(key);
    if (rows.length === 0) {
      // Flushed: nothing to keep until the next write.
      entry?.tail.free?.();
      return undefined;
    }
    if (!entry) entry = { tail: new wasm.WasmTail(schema.json, model), rows: [] };
    if (entry.rows !== rows) {
      updateWasmTail(entry.tail, rows, delta?.base === entry.rows ? delta : undefined);
      entry.rows = rows;
    }
    this._tails.set(key, entry);
    if (this._tails.size > MAX_KEPT_TAILS) {
      const [oldest, dropped] = this._tails.entries().next().value!;
      this._tails.delete(oldest);
      dropped.tail.free?.();
    }
    return entry.tail;
  }

  /** What `load` derived from `resolved` for `key` (its storage prefix), derived once per manifest version. */
  async loaded(resolved: ResolvedManifest, key: string, load: () => Promise<LoadedPartition>): Promise<LoadedPartition> {
    const hit = this._loaded.get(resolved);
    if (hit?.key === key) return hit.loaded;
    const loaded = await load();
    this._loaded.set(resolved, { key, loaded });
    return loaded;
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
  /**
   * The root of a query's only partition as its owner holds it in memory
   * (`WorkspaceSequencer.currentResolvedManifest`), read instead of `manifest.json`. A root
   * that disagrees with the tail, or a restart after a missing object, reads the bucket.
   */
  manifest?: () => ResolvedManifest | null;
  caches: EdgeIndexCaches;
  /** Finish a query or aggregate with the JSON text of its HTTP response (`EdgeQueryOutcome.client`). */
  clientJson?: boolean;
  /** Finish a query or aggregate with the `SBW1` bytes of its HTTP response (`EdgeQueryOutcome.wire`). */
  clientWire?: boolean;
  /** `dry`: plan only (no reads beyond manifests); `analyze`: run and report. A run without it reports nothing. */
  explain?: "dry" | "analyze";
  /** Bytes and requests read, for tests and benchmarks. */
  stats?: RangeReadStats;
}

export interface EdgeQueryOutcome {
  /** Wire result JSON (absent for a dry explain), or the response's JSON text when `client`. */
  json?: string;
  /** `json` is `JSON.stringify({ ...fromWire*Result(result), headSeq }, bytesAsU8)` (`clientJson`). */
  client?: boolean;
  /** `encodeWire({ ...fromWire*Result(result), headSeq })` (`clientWire`), in place of `json`. */
  wire?: Uint8Array<ArrayBuffer>;
  /** The plan, with what the run read when it ran; present when `explain` was asked for. */
  explain?: Record<string, unknown> & { text: string };
  /** Newest seq the answer reflects. */
  headSeq: number;
  /** Newest seq the answer reflects in each partition, its unflushed tail included. */
  partitionSeqs: Record<string, number>;
  rounds: number;
  /** Executions restarted because an object was gone. */
  restarts: number;
}

interface LoadedPartition {
  part: EdgePartition;
  /** Whether its index answers queries of `model` for this fingerprint. */
  answers: (model: string, fingerprint: string | undefined) => boolean;
  manifestJson: string;
  /** `manifestJson` parsed in the engine, when the bundle keeps it (freed with this object). */
  parsed?: WasmExecutorManifestLike;
  flushedSeq: number;
  headSeq: number;
  liveKeys: string[];
  objects: EdgeRootObject[];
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
  const { json: schemaJson, fingerprints } = p.caches.schema(p.wasm, p.schema, p.schemaVersion);
  // Without one the model is unknown, which the engine refuses.
  const fingerprint = fingerprints[p.spec.model] ?? "";
  const store = p.store ?? (p.r2 as RangeReadStore);
  let restarts = 0;
  for (;;) {
    // After a restart, not a kept root: it named the object that is gone.
    const { loaded, tails } = await loadConsistent(p, fingerprint, restarts > 0);
    try {
      return { ...(await execute(p, store, { json: schemaJson, fingerprint }, specJson, loaded, tails)), restarts };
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

/**
 * Manifests and tails with equal `flushedSeq` per partition. A root kept from an earlier query
 * (`EdgeIndexCaches.root`) is used when the tail names its `flushedSeq`; `fresh` reads every root.
 */
async function loadConsistent(
  p: EdgeQueryParams,
  fingerprint: string,
  fresh: boolean,
): Promise<{ loaded: LoadedPartition[]; tails: Record<string, TailSnapshot> }> {
  const ids = p.partitions.map((x) => x.id);
  const kept = new Set<LoadedPartition>();
  const held = !fresh && p.partitions.length === 1 ? p.manifest : undefined;
  const read = async (part: EdgePartition, owner?: () => ResolvedManifest | null): Promise<LoadedPartition> => {
    const loaded = await loadPartition(p, part, owner?.() ?? undefined);
    // A reindex or row migration is pending: the index cannot answer for the running schema yet.
    if (fingerprint && !loaded.answers(p.spec.model, fingerprint)) {
      throw new IndexBuildingError(
        `${p.spec.model} in partition ${part.id || "(workspace)"} is indexed for another schema version; retry once the reindex finished`,
      );
    }
    p.caches.keepRoot(part.prefix, loaded);
    return loaded;
  };
  const load = (part: EdgePartition): LoadedPartition | Promise<LoadedPartition> => {
    const hit = fresh ? undefined : p.caches.root(part.prefix);
    if (!hit?.answers(p.spec.model, fingerprint)) return read(part, held);
    kept.add(hit);
    return hit;
  };
  let tails = await p.readTail(ids);
  let loaded = await Promise.all(p.partitions.map(load));
  // Only a tail vouches for a kept root: without one the answer is as of the manifest in the bucket.
  loaded = await Promise.all(loaded.map((l) => (kept.has(l) && tails[l.part.id] === undefined ? read(l.part) : l)));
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
    loaded = await Promise.all(loaded.map((l) => (tails[l.part.id] && tails[l.part.id]!.flushedSeq > l.flushedSeq ? read(l.part) : l)));
  }
}

/** `held`: the root its owner holds in memory, else `manifest.json` is read. */
async function loadPartition(
  p: EdgeQueryParams,
  part: EdgePartition,
  held?: ResolvedManifest,
): Promise<LoadedPartition> {
  const resolved =
    held ??
    (await readResolvedManifest(p.r2 as R2BucketLike, part.prefix, {
      cache: p.caches.levels,
      memo: p.caches.manifests,
    }));
  if (!resolved) {
    return {
      part,
      answers: () => true,
      manifestJson: executorManifestJson(p.wasm, {
        segments: [],
        index: emptyManifestIndex(),
        levels: null,
        flushedSeq: 0,
        schemaVersion: p.schemaVersion,
      }),
      flushedSeq: 0,
      headSeq: 0,
      liveKeys: [],
      objects: [],
    };
  }
  // Derived once per manifest version; `part` is this request's.
  const loaded = await p.caches.loaded(resolved, part.prefix, () =>
    derivePartition(p, part, resolved),
  );
  return { ...loaded, part };
}

async function derivePartition(
  p: EdgeQueryParams,
  part: EdgePartition,
  resolved: ResolvedManifest,
): Promise<LoadedPartition> {
  const { manifest, segments, view } = resolved;
  const index = manifest.index;
  const rowSegments = segments.all;
  const never = neverIndexed(index, rowSegments);
  const levels = await resolveIndexLevels(p.r2 as R2BucketLike, index, p.caches.indexLevels);
  const indexFiles = indexFilesOf(index, levels);
  const liveKeys = [...rowSegments.map((s) => s.id), ...indexFiles.map((f) => `index/${f.id}.sbidx`)];
  const footer = (f: { offset: number; len: number }) => ({ offset: f.offset, length: f.len });
  const objects: EdgeRootObject[] = [
    ...indexFiles.map((f) => ({ key: storeKeyOf(part.prefix, `index/${f.id}.sbidx`), kind: "index" as const, byteSize: f.byteSize, footer: footer(f.footer) })),
    ...rowSegments.map((s) => ({ key: storeKeyOf(part.prefix, s.id), kind: "segment" as const, byteSize: s.byteSize, footer: footer(s.footer) })),
  ];
  const manifestJson = executorManifestJson(p.wasm, {
    segments: rowSegments,
    index,
    levels,
    flushedSeq: manifest.flushedSeq,
    schemaVersion: manifest.schemaVersion,
  });
  return {
    part,
    answers: (model, fingerprint) => !never && indexedFor(index, model, fingerprint),
    manifestJson,
    ...(p.wasm.WasmExecutorManifest ? { parsed: new p.wasm.WasmExecutorManifest(manifestJson) } : {}),
    flushedSeq: manifest.flushedSeq,
    headSeq: view.headSeq,
    liveKeys,
    objects,
  };
}

async function execute(
  p: EdgeQueryParams,
  store: RangeReadStore,
  schema: { json: string; fingerprint: string },
  specJson: string,
  loaded: LoadedPartition[],
  tails: Record<string, TailSnapshot>,
): Promise<Omit<EdgeQueryOutcome, "restarts">> {
  let exec: IndexQueryExecution;
  try {
    exec = new IndexQueryExecution(p.wasm, {
      kind: p.kind,
      schemaJson: schema.json,
      specJson,
      syncFilterJson: syncFilterJson(p.syncGroups),
    });
  } catch (err) {
    throw asQueryError(err);
  }
  let headSeq = 0;
  const partitionSeqs: Record<string, number> = {};
  try {
    const caches = loaded.map((l) => p.caches.footers(p.wasm, l.part.prefix));
    const decoded = decodedCachesFor(p.wasm);
    try {
      loaded.forEach((l, i) => {
        const tail = tails[l.part.id];
        const rows = tail?.rows ?? [];
        // Updated and handed over in one turn: no other query sees the tail in between.
        const kept =
          decoded && l.parsed ? p.caches.tail(p.wasm, l.part.prefix, p.spec.model, schema, rows, tail?.delta) : undefined;
        exec.addPartition(
          l.part.id,
          l.manifestJson,
          rows,
          caches[i]!,
          decoded && l.parsed
            ? { manifest: l.parsed, caches: decoded, namespace: l.part.prefix, ...(kept ? { tail: kept } : {}) }
            : undefined,
        );
        let covered = Math.max(l.headSeq, tail?.headSeq ?? 0);
        for (const r of rows) covered = Math.max(covered, r.row.updatedSeq);
        // The prefix read, not the newest row: a client compares it with its own cursor.
        partitionSeqs[l.part.id] = Math.max(l.headSeq, tail?.headSeq ?? 0);
        headSeq = Math.max(headSeq, covered);
      });
    } catch (err) {
      throw asQueryError(err);
    }
    if (p.explain === "dry") return { explain: exec.explain(), headSeq, partitionSeqs, rounds: 0 };
    // The engine writes the response body itself, when the bundle can.
    let client: "json" | "wire" | undefined;
    if (p.kind !== "count") {
      if (p.clientWire && exec.clientWire(headSeq)) client = "wire";
      else if (p.clientJson && exec.clientJson(headSeq)) client = "json";
    }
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
        const done = step.done;
        return {
          ...(typeof done === "string" ? { json: done } : { wire: done }),
          ...(client === "json" ? { client: true } : {}),
          ...(p.explain ? { explain: exec.explain() } : {}),
          headSeq,
          partitionSeqs,
          rounds,
        };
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
