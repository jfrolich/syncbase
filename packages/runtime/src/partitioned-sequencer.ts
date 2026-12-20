import {
  type AggregateResult,
  type CommittedEvent,
  type ExplainReport,
  type MigrationRegistry,
  type MutationOp,
  type PartitionCursorMap,
  type PendingMutation,
  type QueryCursor,
  type QueryResult,
  type QuerySpec,
  type RejectedEvent,
  type RowKey,
  type RowState,
  type ScalarValue,
  type SchemaDescriptor,
  type ServerBatch,
  type WireAggregateResult,
  type WireQueryResult,
  fromWireAggregateResult,
  fromWireExplainReport,
  fromWireQueryResult,
  generateId,
  isRowDeleted,
  toMigrationRegistry,
} from "@syncbase/client";
import { mergeRowStates } from "./row-merge.ts";
import {
  type R2BucketLike,
  type SegmentCodec,
  type SegmentMeta,
  type WorkspaceManifest,
} from "./bindings.ts";
import {
  type DeclarativeReadOptions,
  type EdgeSegmentReaderOptions,
  type PackDeltaOptions,
  type PartialReadOptions,
  partialQuerySpec,
  partialResult,
  readDeltaFromPacksAt,
} from "./compactor.ts";
import { EdgeIndexCaches, runEdgeQuery } from "./edge-query.ts";
import {
  type LevelsManifestCache,
  MemoryLevelsManifestCache,
  readResolvedManifest,
} from "./manifest-v2.ts";
import {
  type KeyPrefixMode,
  type ObjectStoreLike,
  type SegmentBlockCache,
  workspaceStoragePrefix,
  wrapR2Bucket,
} from "./object-store.ts";
import { isDedupOnlySegment, isSystemModel } from "./row-source.ts";
import type { SyncbaseIndexWasm, TailSnapshot } from "./search-index.ts";
import type { CommitBatchEntry, WorkspaceSequencer } from "./sequencer.ts";
import { DeclarativeQueryError, resolveDefaultSegmentCodec } from "./wasm-codec.ts";

/** Inputs for `PartitionedEdgeSegmentReader.readPartial`. */
export interface PartitionedPartialParams extends Omit<PartialReadOptions, "workspaceId"> {
  workspaceId: string;
  partitionIds: string[];
}

/** Inputs for `PartitionedEdgeSegmentReader.readDeclarative*`. */
export interface PartitionedDeclarativeReadOptions extends DeclarativeReadOptions {
  /** Partitions whose R2 prefixes hold rows the caller may see. */
  partitionIds: string[];
}

/** Merge rows sharing a `(model, id)` with the commutative `mergeRowStates`. */
function mergeRowsByKey(
  lists: ReadonlyArray<ReadonlyArray<{ key: RowKey; row: RowState }>>,
): Array<{ key: RowKey; row: RowState }> {
  const merged = new Map<string, { key: RowKey; row: RowState }>();
  for (const list of lists) {
    for (const item of list) {
      const k = `${item.key.model}\x1f${item.key.id}`;
      const prev = merged.get(k);
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row });
    }
  }
  return Array.from(merged.values());
}

/**
 * Strategy mapping mutations and users to owning workspace partition IDs.
 * Each partition gets its own independent Sequencer DO, SQLite WAL, R2 prefix,
 * and compaction loop so workspace write throughput scales linearly with shards.
 */
export interface PartitionResolver {
  /** Determine the owning partition ID for a mutation. */
  resolveOp(op: MutationOp, userSyncGroups: readonly string[]): string;
  /** Return all partition IDs that may contain rows visible to a user. */
  partitionsForUser(userSyncGroups: readonly string[]): string[];
}

/**
 * Partition by owning sync group (e.g. `team:eng`, `project:alpha`), with optional
 * per-model overrides (e.g. routing high-churn `AgentEvent` logs to a dedicated shard).
 */
export function syncGroupPartitionResolver(options?: {
  defaultPartition?: string;
  modelOverrides?: Record<string, string>;
}): PartitionResolver {
  const defaultPartition = options?.defaultPartition ?? "default";
  const modelOverrides = options?.modelOverrides ?? {};
  const overrideValues = Array.from(new Set(Object.values(modelOverrides)));

  return {
    resolveOp(op, userSyncGroups) {
      const modelOverride = modelOverrides[op.model];
      if (modelOverride) return modelOverride;
      const opGroups =
        "syncGroups" in op && Array.isArray(op.syncGroups) ? op.syncGroups : [];
      if (opGroups.length > 0) return opGroups[0]!;
      if (userSyncGroups.length > 0) return userSyncGroups[0]!;
      return defaultPartition;
    },
    partitionsForUser(userSyncGroups) {
      const set = new Set<string>(overrideValues);
      if (userSyncGroups.length === 0) {
        set.add(defaultPartition);
      } else {
        for (const g of userSyncGroups) set.add(g);
      }
      return Array.from(set);
    },
  };
}

/**
 * Partition deterministically into `shardCount` shards by FNV-1a hashing `(model, id)`.
 */
export function hashPartitionResolver(
  shardCount: number,
  options?: { prefix?: string },
): PartitionResolver {
  const count = Math.max(1, shardCount);
  const prefix = options?.prefix ?? "p";
  const allShards = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);

  return {
    resolveOp(op) {
      const key = `${op.model}\x1f${op.id}`;
      let hash = 2166136261;
      for (let i = 0; i < key.length; i++) {
        hash ^= key.charCodeAt(i);
        hash = Math.imul(hash, 16777619) >>> 0;
      }
      return `${prefix}-${hash % count}`;
    },
    partitionsForUser() {
      return [...allShards];
    },
  };
}

/**
 * Partition by model name (e.g. isolating high-churn event/message models onto
 * dedicated Sequencer DOs while keeping core metadata models together).
 */
export function modelPartitionResolver(
  mapping: Record<string, string>,
  defaultPartition = "core",
): PartitionResolver {
  const all = Array.from(new Set([defaultPartition, ...Object.values(mapping)]));
  return {
    resolveOp(op) {
      return mapping[op.model] ?? defaultPartition;
    },
    partitionsForUser() {
      return [...all];
    },
  };
}

/**
 * Structural interface for a single partition Sequencer (either an in-process
 * `WorkspaceSequencer` or an RPC client stub talking to a remote Partition Sequencer DO).
 */
export interface PartitionSequencerTarget {
  getHeadSeq?(): Promise<{ headSeq: number }>;
  readonly partitionId?: string;
  commitBatch(params: CommitBatchEntry): Promise<ServerBatch>;
  commitMultiUserBatch?(entries: CommitBatchEntry[]): Promise<ServerBatch>;
  readDelta(
    afterSeq: number,
    syncGroups: string[],
    options?: import("@syncbase/client").DeltaOptions & { evictionPartition?: string },
  ): Promise<ServerBatch>;
  readHotRows(
    syncGroups: string[],
    model?: string,
  ): Array<{ key: RowKey; row: RowState }> | Promise<Array<{ key: RowKey; row: RowState }>>;
  getAuthoritativeRow?(model: string, id: string): RowState | null | Promise<RowState | null>;
  /** Unflushed rows of `model` with their flushed document ids (`WorkspaceSequencer.readTail`). */
  readTail?(model: string): Record<string, TailSnapshot> | Promise<Record<string, TailSnapshot>>;
  /** Required for moves: the destination put must carry a newer ownership generation. */
  ensureSeqFloor?(minSeq: number): void | Promise<void>;
  /** Optional current manifest snapshot (used to read source headSeq before move). */
  readonly manifest?: WorkspaceManifest;
  flushL0ToR2?(): Promise<SegmentMeta | null>;
  waitForBackgroundWork?(): Promise<void>;
}

export interface PartitionedWorkspaceSequencerOptions {
  workspaceId: string;
  resolver: PartitionResolver;
  /**
   * Return (or lazily create) the Sequencer instance or DO stub for `partitionId`.
   * Each partition should use its own DO (`${workspaceId}:p:${partitionId}`) and
   * `WorkspaceSequencer({ workspaceId, partitionId, ... })`.
   */
  getPartition: (partitionId: string) => PartitionSequencerTarget;
}

export interface MoveRowPartitionResult {
  putBatch: ServerBatch;
  deleteBatch: ServerBatch;
  partitionSeqs: PartitionCursorMap;
}

/**
 * Horizontally sharded workspace Sequencer router.
 *
 * Implements the exact same `commitBatch` / `commitMultiUserBatch` / `readDelta` /
 * `readHotRows` contract as `WorkspaceSequencer`, so it drops straight into
 * `WorkspaceFanout` and `createSyncbaseWorker` while distributing writes across
 * *N* independent Partition Sequencer DOs in parallel.
 */
export class PartitionedWorkspaceSequencer {
  readonly workspaceId: string;
  readonly resolver: PartitionResolver;

  private readonly _getPartition: (partitionId: string) => PartitionSequencerTarget;
  private readonly _knownPartitions = new Set<string>();

  constructor(options: PartitionedWorkspaceSequencerOptions) {
    this.workspaceId = options.workspaceId;
    this.resolver = options.resolver;
    this._getPartition = options.getPartition;
  }

  activePartitions(): string[] {
    return Array.from(this._knownPartitions);
  }

  getPartition(partitionId: string): PartitionSequencerTarget {
    this._knownPartitions.add(partitionId);
    return this._getPartition(partitionId);
  }

  async commitBatch(params: CommitBatchEntry): Promise<ServerBatch> {
    return this.commitMultiUserBatch([params]);
  }

  /**
   * Partition a coalesced multi-user batch by `resolver.resolveOp()`, dispatch to
   * every touched Partition Sequencer DO in parallel, and merge the results with
   * a unified `partitionSeqs` vector clock.
   */
  async commitMultiUserBatch(entries: CommitBatchEntry[]): Promise<ServerBatch> {
    // Map partitionId -> Map<userKey, CommitBatchEntry>
    const byPartition = new Map<string, Map<string, CommitBatchEntry>>();

    for (const entry of entries) {
      const userKey = entry.requestId ?? JSON.stringify([entry.userId, entry.clientSchemaVersion, entry.syncGroups]);
      for (const mut of entry.mutations) {
        const pid = this.resolver.resolveOp(mut.op, entry.syncGroups);
        let pUsers = byPartition.get(pid);
        if (!pUsers) {
          pUsers = new Map();
          byPartition.set(pid, pUsers);
        }
        let uEntry = pUsers.get(userKey);
        if (!uEntry) {
          uEntry = {
            requestId: entry.requestId,
            userId: entry.userId,
            syncGroups: entry.syncGroups,
            mutations: [],
            ...(entry.clientSchemaVersion !== undefined
              ? { clientSchemaVersion: entry.clientSchemaVersion }
              : {}),
          };
          pUsers.set(userKey, uEntry);
        }
        uEntry.mutations.push(mut);
      }
    }

    if (byPartition.size === 0) {
      return { events: [], rejected: [], headSeq: 0, partitionSeqs: {} };
    }

    const results = await Promise.all(
      Array.from(byPartition.entries()).map(async ([pid, userMap]) => {
        const target = this.getPartition(pid);
        const pEntries = Array.from(userMap.values());
        let batch: ServerBatch;
        if (target.commitMultiUserBatch) {
          batch = await target.commitMultiUserBatch(pEntries);
        } else {
          const events: CommittedEvent[] = [];
          const rejected: RejectedEvent[] = [];
          const ackedClientEventIds: string[] = [];
          const requestResults = [];
          let headSeq = 0;
          for (const pe of pEntries) {
            const sub = await target.commitBatch(pe);
            events.push(...sub.events);
            rejected.push(...sub.rejected);
            ackedClientEventIds.push(...sub.ackedClientEventIds ?? []);
            if (pe.requestId) requestResults.push({ requestId: pe.requestId, seqs: sub.events.map(e => e.seq),
              rejected: sub.rejected, ackedClientEventIds: sub.ackedClientEventIds ?? [] });
            if (sub.headSeq > headSeq) headSeq = sub.headSeq;
          }
          batch = { events, rejected, headSeq, ackedClientEventIds, ...(requestResults.length && { requestResults }) };
        }
        return { pid, batch };
      }),
    );

    const events: CommittedEvent[] = [];
    const rejected: RejectedEvent[] = [];
    const partitionSeqs: PartitionCursorMap = {};
    let maxHeadSeq = 0;

    for (const { pid, batch } of results) {
      for (const ev of batch.events) {
        events.push(ev.partitionId ? ev : { ...ev, partitionId: pid });
      }
      rejected.push(...batch.rejected);
      const pHead = batch.partitionSeqs?.[pid] ?? batch.headSeq;
      partitionSeqs[pid] = pHead;
      if (pHead > maxHeadSeq) maxHeadSeq = pHead;
    }

    const acked = results.flatMap(({ batch }) => batch.ackedClientEventIds ?? []);
    const replies = results.flatMap(({ batch, pid }) =>
      (batch as ServerBatch & { requestResults?: import("./commit-pipeline.ts").RequestResult[] })
        .requestResults?.map(r => ({ ...r, partitionId: pid })) ?? []);
    return {
      events,
      rejected,
      ...(acked.length && { ackedClientEventIds: acked }),
      ...(replies.length && { requestResults: replies }),
      headSeq: maxHeadSeq,
      partitionSeqs,
    };
  }

  async getHeadSeq(groups: string[]) {
    const partitionSeqs = Object.fromEntries(await Promise.all(this.resolver.partitionsForUser(groups).map(async pid => {
      const target = this.getPartition(pid);
      if (!target.getHeadSeq) throw new Error("owner unavailable");
      return [pid, (await target.getHeadSeq()).headSeq] as const;
    })));
    return { headSeq: Math.max(0, ...Object.values(partitionSeqs)), partitionSeqs };
  }

  // Give each reader only the remaining budget. Slicing a folded page could
  // lose an eviction cancelled by a later re-entry beyond the cut.
  async readDelta(
    afterSeq: number,
    syncGroups: string[],
    options: import("@syncbase/client").DeltaOptions = {},
  ): Promise<ServerBatch> {
    const partitions = [...new Set(this.resolver.partitionsForUser(syncGroups))];
    const partitionSeqs = Object.fromEntries(partitions.map(pid => [pid, options.partitionSeqs ? options.partitionSeqs[pid] ?? 0 : afterSeq]));
    const events: CommittedEvent[] = [];
    const evictedKeys: NonNullable<ServerBatch["evictedKeys"]> = [];
    const behind: string[] = [];
    let hasMore = false;
    for (const pid of partitions) {
      const cursor = partitionSeqs[pid]!;
      const end = options.through?.partitionSeqs?.[pid];
      if (options.through?.partitionSeqs && end === undefined) continue;
      if (end !== undefined && end <= cursor) continue;
      if (options.limit && events.length >= options.limit) { hasMore = true; break; }
      const batch = await this.getPartition(pid).readDelta(cursor, syncGroups, {
        evictionPartition: pid,
        limit: options.limit ? options.limit - events.length : undefined,
        subscriptions: options.subscriptions, through: end === undefined ? undefined : { headSeq: end },
      });
      if (batch.rebootstrapRequired || batch.evictedKeys?.some(k => k.seq === undefined)) { behind.push(pid); continue; }
      partitionSeqs[pid] = batch.partitionSeqs?.[pid] ?? batch.headSeq;
      for (const ev of batch.events) events.push(ev.partitionId ? ev : { ...ev, partitionId: pid });
      for (const key of batch.evictedKeys ?? []) evictedKeys.push({ ...key, partitionId: pid });
      if (batch.hasMore) { hasMore = true; break; }
    }
    return { events, rejected: [], partitionSeqs, headSeq: Math.max(0, ...Object.values(partitionSeqs)), hasMore,
      rebootstrapRequired: !!behind.length, ...(behind.length ? { rebootstrapPartitions: behind } : {}),
      ...(evictedKeys.length ? { evictedKeys } : {}) };
  }

  /**
   * The tail (`WorkspaceSequencer.readTail`) of each of `partitionIds`, keyed
   * by partition id, for the edge reader.
   */
  async readTail(model: string, partitionIds: readonly string[]): Promise<Record<string, TailSnapshot>> {
    const out: Record<string, TailSnapshot> = {};
    await Promise.all(
      Array.from(new Set(partitionIds), async (pid) => {
        const target = this.getPartition(pid);
        if (!target.readTail) throw new Error(`partition ${pid} cannot report its tail (readTail)`);
        const tails = await target.readTail(model);
        const snapshot = tails[pid] ?? Object.values(tails)[0];
        if (snapshot) out[pid] = snapshot;
      }),
    );
    return out;
  }

  /** Aggregate hot unflushed rows across all partitions visible to the user. */
  async readHotRows(
    syncGroups: string[],
    model?: string,
  ): Promise<Array<{ key: RowKey; row: RowState }>> {
    const partitions = this.resolver.partitionsForUser(syncGroups);
    const lists = await Promise.all(
      partitions.map((pid) => Promise.resolve(this.getPartition(pid).readHotRows(syncGroups, model))),
    );
    // A moved row lives in two partitions (source tombstone + destination
    // copy); merge both states instead of keeping only the newer one, so
    // tombstones, sync-group moves, and per-field LWW all survive.
    return mergeRowsByKey(lists);
  }

  /**
   * 2-step cross-partition row handoff (e.g. moving an issue from `team:eng` to `team:design`):
   * 1. Copies scalar + CRDT state to `toPartition` with updated `syncGroups`.
   * 2. Tombstones the row on `fromPartition`.
   */
  async moveRowPartition(params: {
    userId: string;
    syncGroups: string[];
    model: string;
    id: string;
    fromPartition: string;
    toPartition: string;
    newSyncGroups?: string[];
  }): Promise<MoveRowPartitionResult> {
    if (params.fromPartition === params.toPartition) {
      throw new Error("fromPartition and toPartition must differ");
    }
    const source = this.getPartition(params.fromPartition);
    const dest = this.getPartition(params.toPartition);

    let row: RowState | null = null;
    if (source.getAuthoritativeRow) {
      row = await source.getAuthoritativeRow(params.model, params.id);
    } else {
      const hot = await source.readHotRows(params.syncGroups, params.model);
      row = hot.find((r) => r.key.id === params.id)?.row ?? null;
    }

    if (!row || isRowDeleted(row)) {
      throw new Error(
        `Cannot move ${params.model}(${params.id}): row not found in partition '${params.fromPartition}'`,
      );
    }

    const nextGroups = params.newSyncGroups ?? [params.toPartition];
    const scalarFields: Record<string, ScalarValue> = {};
    const crdtOps: MutationOp[] = [];

    for (const [fieldName, entry] of Object.entries(row.fields)) {
      if (entry.kind === "scalar") {
        scalarFields[fieldName] = entry.value;
      } else {
        if (entry.value.checkpoint.length > 0) {
          crdtOps.push({
            op: "crdtUpdate",
            model: params.model,
            id: params.id,
            field: fieldName,
            update: entry.value.checkpoint,
            syncGroups: nextGroups,
          });
        }
        for (const u of entry.value.updates) {
          crdtOps.push({
            op: "crdtUpdate",
            model: params.model,
            id: params.id,
            field: fieldName,
            update: u.bytes,
            syncGroups: nextGroups,
          });
        }
      }
    }

    const moveTag = generateId();
    const putMutations: PendingMutation[] = [
      {
        localSeq: 1,
        clientEventId: `move-put:${moveTag}:0`,
        op: {
          op: "put",
          model: params.model,
          id: params.id,
          fields: scalarFields,
          syncGroups: nextGroups,
        },
      },
      ...crdtOps.map((op, i) => ({
        localSeq: i + 2,
        clientEventId: `move-put:${moveTag}:${i + 1}`,
        op,
      })),
    ];

    // Lamport clock bump: ensure the destination partition's Put receives a strictly
    // higher seq than the source partition's upcoming Delete tombstone so clients and
    // multi-partition readers converge to the live row regardless of shard delivery order.
    const srcHeadSeq = source.manifest?.headSeq ?? row.updatedSeq;
    if (!dest.ensureSeqFloor) throw new Error("Partition move requires a destination sequence floor");
    await dest.ensureSeqFloor(srcHeadSeq + 1);

    const putBatch = await dest.commitBatch({
      userId: params.userId,
      syncGroups: params.syncGroups,
      mutations: putMutations,
    });
    if (putBatch.rejected.length > 0) {
      throw new Error(
        `Partition move failed writing destination '${params.toPartition}': ${putBatch.rejected[0]!.reason}`,
      );
    }

    const deleteBatch = await source.commitBatch({
      userId: params.userId,
      syncGroups: params.syncGroups,
      mutations: [
        {
          localSeq: 1,
          clientEventId: `move-del:${moveTag}`,
          op: {
            op: "delete",
            model: params.model,
            id: params.id,
            syncGroups: row.syncGroups,
          },
        },
      ],
    });

    const partitionSeqs: PartitionCursorMap = {
      [params.toPartition]: putBatch.partitionSeqs?.[params.toPartition] ?? putBatch.headSeq,
      [params.fromPartition]:
        deleteBatch.partitionSeqs?.[params.fromPartition] ?? deleteBatch.headSeq,
    };

    return { putBatch, deleteBatch, partitionSeqs };
  }

  /** Flush all active partitions' hot WALs to R2 in parallel. */
  async flushAllL0ToR2(): Promise<Record<string, SegmentMeta | null>> {
    const entries = await Promise.all(
      Array.from(this._knownPartitions).map(async (pid) => {
        const target = this.getPartition(pid);
        const meta = target.flushL0ToR2 ? await target.flushL0ToR2() : null;
        return [pid, meta] as const;
      }),
    );
    return Object.fromEntries(entries);
  }

  async waitForBackgroundWork(): Promise<void> {
    await Promise.all(
      Array.from(this._knownPartitions).map((pid) =>
        this.getPartition(pid).waitForBackgroundWork?.(),
      ),
    );
  }
}

/**
 * Stateless Edge Worker reader for partitioned workspaces.
 *
 * Reads manifests and immutable `SBSEG001` segments across all of a user's
 * partitions in parallel from R2 + Edge Cache, merging rows and returning a
 * combined `partitionSeqs` vector clock.
 */
export class PartitionedEdgeSegmentReader {
  private readonly _r2: R2BucketLike;
  private _codec?: SegmentCodec;
  private readonly _schemaVersion: number;
  private readonly _migrations: MigrationRegistry;

  private readonly _keyPrefixMode: KeyPrefixMode;
  private readonly _levelsCache: LevelsManifestCache;
  private readonly _packStore: ObjectStoreLike | null;
  private readonly _blockCache?: SegmentBlockCache;
  private readonly _indexCaches: EdgeIndexCaches;
  /** Reads that reloaded the manifests because a listed segment object was gone. */
  public manifestReloads = 0;

  constructor(r2: R2BucketLike, codec?: SegmentCodec, options?: EdgeSegmentReaderOptions) {
    this._r2 = r2;
    this._codec = codec;
    this._schemaVersion = Math.max(1, options?.schemaVersion ?? 1);
    this._migrations = toMigrationRegistry(options?.migrations);
    this._keyPrefixMode = options?.keyPrefixMode ?? "plain";
    this._levelsCache = options?.levelsCache ?? new MemoryLevelsManifestCache();
    this._packStore =
      options?.objectStore ??
      (typeof (r2 as { list?: unknown }).list === "function" ? wrapR2Bucket(r2) : null);
    this._blockCache = options?.blockCache;
    this._indexCaches = options?.indexCaches ?? new EdgeIndexCaches({ levels: this._levelsCache });
  }

  /**
   * Run a read that loads each partition's manifest and then its segments. A
   * compaction deletes the segments it replaced right after its manifest swap,
   * so a read holding the older manifest can hit a missing object: the read is
   * then repeated once against freshly loaded manifests (unless those still
   * list the missing segments, which are then simply gone and skipped as before).
   */
  private async withManifestRetry<T>(
    workspaceId: string,
    partitionIds: readonly string[],
    read: (r2: R2BucketLike) => Promise<T>,
  ): Promise<T> {
    const missing: string[] = [];
    const tracking: R2BucketLike = {
      get: async (key, options) => {
        const obj = await this._r2.get(key, options);
        if (!obj && key.endsWith(".sbseg")) missing.push(key);
        return obj;
      },
      put: (key, value, options) => this._r2.put(key, value, options),
      delete: (key) => this._r2.delete(key),
    };
    const first = await read(tracking);
    if (missing.length === 0) return first;
    const live = new Set<string>();
    await Promise.all(
      Array.from(new Set(partitionIds), async (pid) => {
        const manifest = await this.readManifest(workspaceId, pid);
        const prefix = this.partitionPrefix(workspaceId, pid);
        for (const seg of manifest?.segments ?? []) live.add(`${prefix}/segments/${seg.id}.sbseg`);
      }),
    );
    if (missing.every((key) => live.has(key))) return first;
    this.manifestReloads++;
    return read(this._r2);
  }

  /**
   * Delta catch-up of one partition from its delta packs, for a client whose
   * cursor fell behind that partition's hot WAL. Same cutoff and result as
   * `EdgeSegmentReader.readDeltaFromPacks`; events carry `partitionId`.
   */
  async readDeltaFromPacks(
    workspaceId: string,
    partitionId: string,
    afterSeq: number,
    syncGroups: string[],
    options: PackDeltaOptions = {},
  ): Promise<ServerBatch> {
    const batch = await readDeltaFromPacksAt(
      {
        r2: this._r2,
        packStore: this._packStore,
        partitionId,
        prefix: this.partitionPrefix(workspaceId, partitionId),
        levelsCache: this._levelsCache,
        blockCache: this._blockCache,
      },
      afterSeq,
      syncGroups,
      options,
    );
    return {
      ...batch,
      events: batch.events.map((ev) => (ev.partitionId ? ev : { ...ev, partitionId })),
      partitionId,
      partitionSeqs: { [partitionId]: batch.headSeq },
    };
  }

  private async getCodec(): Promise<SegmentCodec> {
    if (!this._codec) {
      this._codec = await resolveDefaultSegmentCodec();
    }
    return this._codec;
  }

  partitionPrefix(workspaceId: string, partitionId: string): string {
    return workspaceStoragePrefix(workspaceId, partitionId, this._keyPrefixMode);
  }

  async readManifest(
    workspaceId: string,
    partitionId: string,
  ): Promise<WorkspaceManifest | null> {
    // Either format: a v2 root comes back as a flat view with its levels resolved.
    const resolved = await readResolvedManifest(
      this._r2,
      this.partitionPrefix(workspaceId, partitionId),
      { cache: this._levelsCache },
    );
    return resolved?.view ?? null;
  }

  private async indexWasm(): Promise<SyncbaseIndexWasm> {
    const codec = await this.getCodec();
    const wasm = (codec as { searchIndex?: SyncbaseIndexWasm }).searchIndex;
    if (!wasm) throw new Error("PartitionedEdgeSegmentReader: queries need the WASM segment codec (search index)");
    return wasm;
  }

  /**
   * One execution over every partition (RFC 0003 section 9.5): each
   * partition's index, segments and tail, merged by the Rust executor.
   */
  private async run(
    opts: PartitionedDeclarativeReadOptions,
    kind: "query" | "aggregate" | "count",
    explain?: "dry" | "analyze",
  ) {
    const ids = Array.from(new Set(opts.partitionIds));
    const tail = opts.tail;
    const out = await runEdgeQuery({
      wasm: await this.indexWasm(),
      r2: this._r2,
      schema: opts.schema,
      schemaVersion: this._schemaVersion,
      kind,
      spec: opts.spec,
      syncGroups: opts.syncGroups,
      partitions: ids.map((id) => ({ id, prefix: this.partitionPrefix(opts.workspaceId, id) })),
      readTail: async (pids, fresh) => (tail ? await tail(opts.spec.model, pids, fresh) : {}),
      caches: this._indexCaches,
      ...(explain ? { explain } : {}),
      ...(opts.stats ? { stats: opts.stats } : {}),
    });
    this.manifestReloads += out.restarts;
    return out;
  }

  /** Declarative `QuerySpec` across partitions (merged by sort order; see `runEdgeQuery`). */
  async readDeclarativeQuery(
    opts: PartitionedDeclarativeReadOptions,
  ): Promise<QueryResult & { headSeq: number; partitionSeqs: PartitionCursorMap }> {
    const out = await this.run(opts, "query");
    return {
      ...fromWireQueryResult(JSON.parse(out.json!) as WireQueryResult),
      headSeq: out.headSeq,
      partitionSeqs: out.partitionSeqs,
    };
  }

  /** Grouped aggregate across partitions: every partition's matched rows folded together. */
  async readDeclarativeAggregate(
    opts: PartitionedDeclarativeReadOptions,
  ): Promise<AggregateResult & { headSeq: number; partitionSeqs: PartitionCursorMap }> {
    if (!opts.spec.aggregate) {
      throw new DeclarativeQueryError("invalid query: aggregate requires spec.aggregate", true);
    }
    const out = await this.run(opts, "aggregate");
    return {
      ...fromWireAggregateResult(JSON.parse(out.json!) as WireAggregateResult),
      headSeq: out.headSeq,
      partitionSeqs: out.partitionSeqs,
    };
  }

  /** `EXPLAIN` / `EXPLAIN ANALYZE` across partitions (I/O summed). */
  async readDeclarativeExplain(
    opts: PartitionedDeclarativeReadOptions & { analyze?: boolean },
  ): Promise<ExplainReport & { headSeq: number; partitionSeqs: PartitionCursorMap }> {
    const out = await this.run(opts, opts.spec.aggregate ? "aggregate" : "query", opts.analyze ? "analyze" : "dry");
    return {
      ...fromWireExplainReport(out.explain as unknown as ExplainReport),
      headSeq: out.headSeq,
      partitionSeqs: out.partitionSeqs,
    };
  }

  /** Rows of one index key across partitions (`/sync/partial`), through the index, paged by cursor. */
  async readPartial(params: PartitionedPartialParams): Promise<{
    rows: Array<{ key: RowKey; row: RowState }>;
    firstSeq: number;
    partitionSeqs: PartitionCursorMap;
    nextCursor?: QueryCursor;
  }> {
    const schema = params.schema;
    const spec: QuerySpec = {
      ...partialQuerySpec(schema, params.model, params.indexName, params.keyValue),
      ...(params.limit !== undefined ? { limit: params.limit } : {}),
      ...(params.cursor ? { after: params.cursor } : {}),
    };
    const result = await this.readDeclarativeQuery({
      workspaceId: params.workspaceId,
      partitionIds: params.partitionIds,
      schema,
      spec,
      syncGroups: params.syncGroups,
      ...(params.tail ? { tail: params.tail } : {}),
      ...(params.stats ? { stats: params.stats } : {}),
    });
    const { rows, firstSeq, nextCursor } = partialResult(params.model, result, this._schemaVersion);
    return { rows, firstSeq, partitionSeqs: result.partitionSeqs, ...(nextCursor ? { nextCursor } : {}) };
  }

  readBootstrap(
    workspaceId: string,
    partitionIds: string[],
    syncGroups: string[],
    hotRows: Array<{ key: RowKey; row: RowState }> = [],
  ): Promise<{
    rows: Array<{ key: RowKey; row: RowState }>;
    headSeq: number;
    partitionSeqs: PartitionCursorMap;
  }> {
    return this.withManifestRetry(workspaceId, partitionIds, (r2) =>
      this.readBootstrapWith(r2, workspaceId, partitionIds, syncGroups, hotRows),
    );
  }

  private async readBootstrapWith(
    r2: R2BucketLike,
    workspaceId: string,
    partitionIds: string[],
    syncGroups: string[],
    hotRows: Array<{ key: RowKey; row: RowState }>,
  ): Promise<{
    rows: Array<{ key: RowKey; row: RowState }>;
    headSeq: number;
    partitionSeqs: PartitionCursorMap;
  }> {
    const codec = await this.getCodec();
    const allowed = new Set(syncGroups);
    const merged = new Map<string, { key: RowKey; row: RowState }>();
    const partitionSeqs: PartitionCursorMap = {};
    let maxHeadSeq = 0;

    // Merge segments within each partition first (so a newer tombstone or sync-group
    // removal shadows older segments inside that partition, while a tombstone on one
    // partition never leaks across to shadow a live row on a different partition).
    const perPartition = await Promise.all(
      partitionIds.map(async (pid) => {
        const manifest = await this.readManifest(workspaceId, pid);
        const partMerged = new Map<string, { key: RowKey; row: RowState }>();
        if (manifest) {
          const ordered = [...manifest.segments].sort(
            (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
          );
          const prefix = this.partitionPrefix(workspaceId, pid);
          for (const seg of ordered) {
            if (isDedupOnlySegment(seg)) continue;
            if (
              partMerged.size === 0 &&
              seg.syncGroups.length > 0 &&
              !seg.syncGroups.some((g) => allowed.has(g))
            ) {
              continue;
            }
            const obj = await r2.get(`${prefix}/segments/${seg.id}.sbseg`);
            if (!obj) continue;
            const bytes = new Uint8Array(await obj.arrayBuffer());
            for (const item of codec.readRows(bytes)) {
              const k = `${item.key.model}\x1f${item.key.id}`;
              const prev = partMerged.get(k);
              const itemAllowed =
                item.row.syncGroups.length === 0 ||
                item.row.syncGroups.some((g) => allowed.has(g));
              if (!prev && !itemAllowed) continue;
              partMerged.set(
                k,
                prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row },
              );
            }
          }
        }
        return { pid, manifest, partMerged };
      }),
    );

    for (const { pid, manifest, partMerged } of perPartition) {
      const pHead = manifest?.headSeq ?? 0;
      partitionSeqs[pid] = pHead;
      if (pHead > maxHeadSeq) maxHeadSeq = pHead;
      for (const [k, item] of partMerged) {
        const prev = merged.get(k);
        merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row });
      }
    }

    for (const item of hotRows) {
      const k = `${item.key.model}\x1f${item.key.id}`;
      const prev = merged.get(k);
      const itemAllowed =
        item.row.syncGroups.length === 0 ||
        item.row.syncGroups.some((g) => allowed.has(g));
      if (!prev && !itemAllowed) continue;
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : { key: item.key, row: item.row });
    }

    const rows = Array.from(merged.values()).filter(
      (r) =>
        !isRowDeleted(r.row) &&
        !isSystemModel(r.key.model) &&
        (r.row.syncGroups.length === 0 || r.row.syncGroups.some((g) => allowed.has(g))),
    );
    return { rows, headSeq: maxHeadSeq, partitionSeqs };
  }
}

/** Convenience helper for compacting one partition's R2 segments using `compactWorkspaceR2`. */
export type PartitionCompactionTarget = Pick<
  WorkspaceSequencer,
  "manifest" | "commitCompaction" | "segmentR2Key"
>;
