import {
  type CommittedEvent,
  type MutationOp,
  type PartitionCursorMap,
  type PendingMutation,
  type RejectedEvent,
  type RowKey,
  type RowState,
  type ScalarValue,
  type ServerBatch,
  generateId,
  isRowDeleted,
  mergeRowStates,
} from "@syncbase/client";
import {
  type R2BucketLike,
  type SegmentCodec,
  type SegmentMeta,
  type WorkspaceManifest,
} from "./bindings.ts";
import type { CommitBatchEntry, WorkspaceSequencer } from "./sequencer.ts";
import { isRangeReadableCodec, resolveDefaultSegmentCodec } from "./wasm-codec.ts";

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
  readonly partitionId?: string;
  commitBatch(params: CommitBatchEntry): Promise<ServerBatch>;
  commitMultiUserBatch?(entries: CommitBatchEntry[]): Promise<ServerBatch>;
  readDelta(
    afterSeq: number,
    syncGroups: string[],
    options?: { limit?: number },
  ): Promise<ServerBatch>;
  readHotRows(
    syncGroups: string[],
    model?: string,
  ): Array<{ key: RowKey; row: RowState }> | Promise<Array<{ key: RowKey; row: RowState }>>;
  getAuthoritativeRow?(model: string, id: string): RowState | null | Promise<RowState | null>;
  /** Optional Lamport clock floor bump so cross-shard moves get destSeq > srcDeleteSeq. */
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
      const userKey = `${entry.userId}\x1f${entry.clientSchemaVersion ?? ""}\x1f${[...entry.syncGroups].sort().join(",")}`;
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
          let headSeq = 0;
          for (const pe of pEntries) {
            const sub = await target.commitBatch(pe);
            events.push(...sub.events);
            rejected.push(...sub.rejected);
            if (sub.headSeq > headSeq) headSeq = sub.headSeq;
          }
          batch = { events, rejected, headSeq };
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

    return {
      events,
      rejected,
      headSeq: maxHeadSeq,
      partitionSeqs,
    };
  }

  /**
   * Fan out delta catchup across all partitions visible to the user in parallel,
   * using each partition's individual cursor from `options.partitionSeqs`.
   */
  async readDelta(
    afterSeq: number,
    syncGroups: string[],
    options?: { limit?: number; partitionSeqs?: PartitionCursorMap },
  ): Promise<ServerBatch> {
    const partitionSet = new Set<string>(this.resolver.partitionsForUser(syncGroups));
    if (options?.partitionSeqs) {
      for (const pid of Object.keys(options.partitionSeqs)) {
        partitionSet.add(pid);
      }
    }
    const partitions = Array.from(partitionSet);

    const perPartition = await Promise.all(
      partitions.map(async (pid) => {
        const target = this.getPartition(pid);
        const cursor = options?.partitionSeqs?.[pid] ?? afterSeq;
        const batch = await target.readDelta(cursor, syncGroups, { limit: options?.limit });
        return { pid, batch };
      }),
    );

    const events: CommittedEvent[] = [];
    const partitionSeqs: PartitionCursorMap = {};
    const rebootstrapPartitions: string[] = [];
    let maxHeadSeq = 0;
    let hasMore = false;

    for (const { pid, batch } of perPartition) {
      const pHead = batch.partitionSeqs?.[pid] ?? batch.headSeq;
      partitionSeqs[pid] = pHead;
      if (pHead > maxHeadSeq) maxHeadSeq = pHead;
      if (batch.rebootstrapRequired) {
        rebootstrapPartitions.push(pid);
      }
      if (batch.hasMore) hasMore = true;
      for (const ev of batch.events) {
        events.push(ev.partitionId ? ev : { ...ev, partitionId: pid });
      }
    }

    const limit = options?.limit ?? 0;
    if (limit > 0 && events.length > limit) {
      hasMore = true;
      events.length = limit;
    }

    return {
      events,
      rejected: [],
      headSeq: maxHeadSeq,
      partitionSeqs,
      rebootstrapRequired: rebootstrapPartitions.length > 0,
      ...(rebootstrapPartitions.length > 0 ? { rebootstrapPartitions } : {}),
      hasMore,
    };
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
    const merged = new Map<string, { key: RowKey; row: RowState }>();
    for (const list of lists) {
      for (const item of list) {
        const k = `${item.key.model}\x1f${item.key.id}`;
        const prev = merged.get(k);
        if (!prev || item.row.updatedSeq >= prev.row.updatedSeq) {
          merged.set(k, item);
        }
      }
    }
    return Array.from(merged.values());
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
    if (dest.ensureSeqFloor) {
      await dest.ensureSeqFloor(srcHeadSeq + 1);
    }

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

  constructor(r2: R2BucketLike, codec?: SegmentCodec) {
    this._r2 = r2;
    this._codec = codec;
  }

  private async getCodec(): Promise<SegmentCodec> {
    if (!this._codec) {
      this._codec = await resolveDefaultSegmentCodec();
    }
    return this._codec;
  }

  partitionPrefix(workspaceId: string, partitionId: string): string {
    return `workspaces/${workspaceId}/partitions/${encodeURIComponent(partitionId)}`;
  }

  async readManifest(
    workspaceId: string,
    partitionId: string,
  ): Promise<WorkspaceManifest | null> {
    const obj = await this._r2.get(
      `${this.partitionPrefix(workspaceId, partitionId)}/manifest.json`,
    );
    if (!obj) return null;
    return JSON.parse(await obj.text()) as WorkspaceManifest;
  }

  async readBootstrap(
    workspaceId: string,
    partitionIds: string[],
    syncGroups: string[],
    hotRows: Array<{ key: RowKey; row: RowState }> = [],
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
            if (
              partMerged.size === 0 &&
              seg.syncGroups.length > 0 &&
              !seg.syncGroups.some((g) => allowed.has(g))
            ) {
              continue;
            }
            const obj = await this._r2.get(`${prefix}/segments/${seg.id}.sbseg`);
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
                prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item,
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
        merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item);
      }
    }

    for (const item of hotRows) {
      const k = `${item.key.model}\x1f${item.key.id}`;
      const prev = merged.get(k);
      const itemAllowed =
        item.row.syncGroups.length === 0 ||
        item.row.syncGroups.some((g) => allowed.has(g));
      if (!prev && !itemAllowed) continue;
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item);
    }

    const rows = Array.from(merged.values()).filter(
      (r) =>
        !isRowDeleted(r.row) &&
        (r.row.syncGroups.length === 0 || r.row.syncGroups.some((g) => allowed.has(g))),
    );
    return { rows, headSeq: maxHeadSeq, partitionSeqs };
  }

  async readPartial(params: {
    workspaceId: string;
    partitionIds: string[];
    model: string;
    indexName: string;
    keyValue: string;
    syncGroups: string[];
    hotRows?: Array<{ key: RowKey; row: RowState }>;
  }): Promise<{
    rows: Array<{ key: RowKey; row: RowState }>;
    firstSeq: number;
    partitionSeqs: PartitionCursorMap;
  }> {
    const codec = await this.getCodec();
    const allowed = new Set(params.syncGroups);
    const merged = new Map<string, { key: RowKey; row: RowState }>();
    const partitionSeqs: PartitionCursorMap = {};
    let maxHeadSeq = 0;

    const perPartition = await Promise.all(
      params.partitionIds.map(async (pid) => {
        const manifest = await this.readManifest(params.workspaceId, pid);
        const items: Array<{ key: RowKey; row: RowState }> = [];
        if (manifest) {
          const ordered = [...manifest.segments].sort(
            (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
          );
          const prefix = this.partitionPrefix(params.workspaceId, pid);
          for (const seg of ordered) {
            const r2Key = `${prefix}/segments/${seg.id}.sbseg`;
            let found: Array<{ key: RowKey; row: RowState }>;
            if (isRangeReadableCodec(codec)) {
              found = await codec.queryIndexRange(
                this._r2,
                r2Key,
                params.model,
                params.indexName,
                params.keyValue,
              );
            } else {
              const obj = await this._r2.get(r2Key);
              if (!obj) continue;
              const bytes = new Uint8Array(await obj.arrayBuffer());
              found = codec.queryIndex(
                bytes,
                params.model,
                params.indexName,
                params.keyValue,
              );
            }
            for (const item of found) {
              if (
                item.row.syncGroups.length > 0 &&
                !item.row.syncGroups.some((g) => allowed.has(g))
              ) {
                continue;
              }
              items.push(item);
            }
          }
        }
        return { pid, manifest, items };
      }),
    );

    for (const { pid, manifest, items } of perPartition) {
      const pHead = manifest?.headSeq ?? 0;
      partitionSeqs[pid] = pHead;
      if (pHead > maxHeadSeq) maxHeadSeq = pHead;
      for (const item of items) {
        const k = `${item.key.model}\x1f${item.key.id}`;
        const prev = merged.get(k);
        merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item);
      }
    }

    for (const item of params.hotRows ?? []) {
      if (item.key.model !== params.model) continue;
      const matches =
        params.indexName === "id"
          ? item.key.id === params.keyValue
          : item.row.fields[params.indexName]?.kind === "scalar" &&
            String(item.row.fields[params.indexName]!.value) === params.keyValue;
      if (!matches) continue;
      if (
        item.row.syncGroups.length > 0 &&
        !item.row.syncGroups.some((g) => allowed.has(g))
      ) {
        continue;
      }
      const k = `${item.key.model}\x1f${item.key.id}`;
      const prev = merged.get(k);
      merged.set(k, prev ? { key: item.key, row: mergeRowStates(prev.row, item.row) } : item);
    }

    const rows = Array.from(merged.values()).filter((r) => !isRowDeleted(r.row));
    return { rows, firstSeq: maxHeadSeq, partitionSeqs };
  }
}

/** Convenience helper for compacting one partition's R2 segments using `compactWorkspaceR2`. */
export type PartitionCompactionTarget = Pick<
  WorkspaceSequencer,
  "manifest" | "commitCompaction" | "segmentR2Key"
>;
