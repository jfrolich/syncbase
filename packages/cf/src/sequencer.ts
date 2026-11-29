import {
  type CommandDefinition,
  type CommittedEvent,
  type DeclarativeMigration,
  MemoryLocalEngine,
  type MigrationRegistry,
  type MutationOp,
  type PendingMutation,
  type RejectedEvent,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type SchemaMigration,
  type ServerBatch,
  subscriptionHash,
  toMigrationRegistry,
} from "@syncbase/client";
import {
  JsonFallbackSegmentCodec,
  type R2BucketLike,
  type SegmentCodec,
  type SegmentMeta,
  type SqlStorageLike,
  type WorkspaceManifest,
} from "./bindings.ts";

export interface WriteHookContext {
  workspaceId: string;
  userId: string;
  userSyncGroups: ReadonlySet<string>;
  op: MutationOp;
  currentRow: RowState | null;
}

export type BeforeWriteHook = (
  ctx: WriteHookContext,
) => Promise<{ ok: true; op?: MutationOp } | { ok: false; reason: string }> | { ok: true; op?: MutationOp } | { ok: false; reason: string };

export interface FanoutTarget {
  broadcastDelta(batch: ServerBatch, eventSubHashes: Record<number, number[]>): Promise<void>;
}

export type CrdtMergeFn = (updates: Uint8Array[]) => Uint8Array;

export interface SyncbaseMetricEvent {
  type: "commit" | "flush_l0" | "compact" | "reject";
  workspaceId: string;
  durationMs: number;
  count: number;
  bytes?: number;
  reason?: string;
}

export interface WorkspaceMigrationStatus {
  workspaceId: string;
  schemaVersion: number;
  minClientSchemaVersion: number;
  manifestSchemaVersion: number;
  manifestGeneration: number;
  totalSegments: number;
  outdatedSegments: number;
  outdatedSegmentIds: string[];
  needsBackfill: boolean;
}

export interface WorkspaceSequencerOptions {
  workspaceId: string;
  schema: SchemaDescriptor;
  sql?: SqlStorageLike;
  r2: R2BucketLike;
  segmentCodec?: SegmentCodec;
  commands?: CommandDefinition<any>[];
  beforeWrite?: BeforeWriteHook;
  fanoutTargets?: FanoutTarget[];
  /** Number of WAL events before flushing an immutable L0 segment to R2. */
  flushThresholdEvents?: number;
  /**
   * Server-side CRDT compactors keyed by `"Model.field"` or `"*"` wildcard.
   * When provided, L0 flushes collapse accumulated CRDT `updates[]` into a single
   * checkpoint so cold loads never replay thousands of tiny updates.
   */
  crdtCompactors?: Record<string, CrdtMergeFn>;
  /** Guardrail: maximum serialized byte size for a single mutation (default: 262_144 = 256 KB). */
  maxMutationBytes?: number;
  /** Guardrail: maximum mutations accepted per single commitBatch call (default: 500). */
  maxMutationsPerBatch?: number;
  /** Guardrail: optional per-user sustained writes/sec rate limit (0 = unlimited). */
  rateLimitPerSec?: number;
  /** Authoritative server schema version stamped on new segments & manifests (default: 1). */
  schemaVersion?: number;
  /** Minimum client schema version allowed to sync (default: 1). */
  minClientSchemaVersion?: number;
  /** Forward migrations from older schema versions to `schemaVersion`. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  /** Optional structured observability sink for commit latency, flushes, and rejections. */
  onMetric?: (event: SyncbaseMetricEvent) => void;
}

/**
 * Authoritative single-writer Sequencer Durable Object logic for one workspace.
 *
 * - Keeps DO SQLite tiny: only the manifest, dedup cache, and uncompacted hot WAL.
 * - Flushes immutable L0 segments + `manifest.json` to R2 so bootstraps and partial
 *   loads are served by stateless Workers + Cloudflare edge cache without touching this DO.
 * - Executes validation hooks and semantic commands deterministically and fans out
 *   committed delta batches to Fan-out DOs.
 */
export class WorkspaceSequencer {
  readonly workspaceId: string;
  readonly schema: SchemaDescriptor;
  readonly schemaVersion: number;
  readonly minClientSchemaVersion: number;
  readonly migrations: MigrationRegistry;

  private readonly _sql?: SqlStorageLike;
  private readonly _r2: R2BucketLike;
  private readonly _codec: SegmentCodec;
  private readonly _beforeWrite?: BeforeWriteHook;
  private readonly _fanoutTargets: FanoutTarget[];
  private readonly _flushThreshold: number;
  private readonly _crdtCompactors?: Record<string, CrdtMergeFn>;
  private readonly _maxMutationBytes: number;
  private readonly _maxMutationsPerBatch: number;
  private readonly _rateLimitPerSec: number;
  private readonly _onMetric?: (event: SyncbaseMetricEvent) => void;
  private readonly _rateBuckets = new Map<string, { tokens: number; lastMs: number }>();
  private readonly _engine: MemoryLocalEngine;

  private _manifest: WorkspaceManifest;
  private _wal: CommittedEvent[] = [];
  private _dirtyKeys = new Set<string>();
  private _dedup = new Map<string, number>();
  private _nextSegmentNum = 1;
  private _initialized = false;

  constructor(options: WorkspaceSequencerOptions) {
    this.workspaceId = options.workspaceId;
    this.schema = options.schema;
    this.schemaVersion = Math.max(1, options.schemaVersion ?? 1);
    this.minClientSchemaVersion = Math.max(
      1,
      Math.min(this.schemaVersion, options.minClientSchemaVersion ?? 1),
    );
    this.migrations = toMigrationRegistry(options.migrations);
    this._sql = options.sql;
    this._r2 = options.r2;
    this._codec = options.segmentCodec ?? JsonFallbackSegmentCodec;
    this._beforeWrite = options.beforeWrite;
    this._fanoutTargets = options.fanoutTargets ?? [];
    this._flushThreshold = options.flushThresholdEvents ?? 200;
    this._crdtCompactors = options.crdtCompactors;
    this._maxMutationBytes = options.maxMutationBytes ?? 262_144;
    this._maxMutationsPerBatch = options.maxMutationsPerBatch ?? 500;
    this._rateLimitPerSec = options.rateLimitPerSec ?? 0;
    this._onMetric = options.onMetric;
    this._engine = new MemoryLocalEngine(options.schema);

    for (const cmd of options.commands ?? []) {
      this._engine.registerCommand(cmd);
    }

    this._manifest = {
      generation: 0,
      headSeq: 0,
      flushedSeq: 0,
      tombstoneWatermark: 0,
      schemaVersion: this.schemaVersion,
      segments: [],
    };
  }

  /** Initialize DO SQLite tables (idempotent) and restore manifest + hot WAL. */
  async ensureInitialized(): Promise<void> {
    if (this._initialized) return;
    this._initialized = true;

    if (this._sql) {
      this._sql.exec(`
        CREATE TABLE IF NOT EXISTS sb_manifest (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          json TEXT NOT NULL
        );
      `);
      this._sql.exec(`
        CREATE TABLE IF NOT EXISTS sb_wal (
          seq INTEGER PRIMARY KEY,
          client_event_id TEXT,
          op_json TEXT NOT NULL
        );
      `);
      this._sql.exec(`
        CREATE TABLE IF NOT EXISTS sb_dedup (
          client_event_id TEXT PRIMARY KEY,
          seq INTEGER NOT NULL
        );
      `);

      const mRows = this._sql
        .exec<{ json: string }>("SELECT json FROM sb_manifest WHERE id = 1")
        .toArray();
      if (mRows[0]) {
        this._manifest = JSON.parse(mRows[0].json) as WorkspaceManifest;
        this._nextSegmentNum = this._manifest.generation + this._manifest.segments.length + 1;
      }

      // Hydrate flushed R2 segments into the in-memory sequencer view before replaying hot WAL,
      // so semantic commands (e.g. recordUsage / upvoteIssue) and beforeWrite hooks see full state after DO wake/restart.
      if (this._manifest.segments.length > 0) {
        const ordered = [...this._manifest.segments].sort(
          (a, b) => b.level - a.level || a.maxSeq - b.maxSeq,
        );
        for (const seg of ordered) {
          const obj = await this._r2.get(this.segmentR2Key(seg.id));
          if (!obj) continue;
          const bytes = new Uint8Array(await obj.arrayBuffer());
          let rows = this._codec.readRows(bytes);
          const segVer = seg.schemaVersion ?? 1;
          if (segVer < this.schemaVersion && this.migrations.canMigrate(segVer, this.schemaVersion)) {
            rows = this.migrations.migrateRows(rows, segVer, this.schemaVersion);
          }
          if (rows.length > 0) {
            await this._engine.hydrateRows(rows, seg.maxSeq);
          }
        }
      }

      const dRows = this._sql
        .exec<{ client_event_id: string; seq: number }>(
          "SELECT client_event_id, seq FROM sb_dedup",
        )
        .toArray();
      for (const d of dRows) {
        this._dedup.set(d.client_event_id, d.seq);
      }

      const wRows = this._sql
        .exec<{ seq: number; client_event_id: string | null; op_json: string }>(
          "SELECT seq, client_event_id, op_json FROM sb_wal ORDER BY seq ASC",
        )
        .toArray();
      for (const w of wRows) {
        const ev: CommittedEvent = {
          seq: w.seq,
          clientEventId: w.client_event_id,
          op: deserializeOp(w.op_json),
        };
        this._wal.push(ev);
        this._dirtyKeys.add(`${ev.op.model}\x1f${ev.op.id}`);
      }
      if (this._wal.length > 0) {
        await this._engine.applyServerBatch({
          events: this._wal,
          rejected: [],
          headSeq: this._manifest.headSeq,
        });
      }
    }
  }

  get manifest(): WorkspaceManifest {
    return {
      ...this._manifest,
      segments: [...this._manifest.segments],
    };
  }

  get walSize(): number {
    return this._wal.length;
  }

  /** Inspect whether any persisted R2 segments predate the current `schemaVersion`. */
  async getMigrationStatus(): Promise<WorkspaceMigrationStatus> {
    await this.ensureInitialized();
    const outdated = this._manifest.segments.filter(
      (s) => (s.schemaVersion ?? 1) < this.schemaVersion,
    );
    return {
      workspaceId: this.workspaceId,
      schemaVersion: this.schemaVersion,
      minClientSchemaVersion: this.minClientSchemaVersion,
      manifestSchemaVersion: this._manifest.schemaVersion ?? 1,
      manifestGeneration: this._manifest.generation,
      totalSegments: this._manifest.segments.length,
      outdatedSegments: outdated.length,
      outdatedSegmentIds: outdated.map((s) => s.id),
      needsBackfill: outdated.length > 0,
    };
  }

  /**
   * Commit a batch of client mutations (potentially coalesced by a Fan-out DO
   * from many clients). Each mutation is validated independently so one bad
   * write rejects only itself and never fails innocent neighbors.
   */
  async commitBatch(params: {
    userId: string;
    syncGroups: string[];
    mutations: PendingMutation[];
    clientSchemaVersion?: number;
  }): Promise<ServerBatch> {
    const startMs = Date.now();
    await this.ensureInitialized();

    const allowedGroups = new Set(params.syncGroups);
    const committed: CommittedEvent[] = [];
    const rejected: RejectedEvent[] = [];
    const subHashesBySeq: Record<number, number[]> = {};
    const clientVer = params.clientSchemaVersion;

    if (clientVer !== undefined && clientVer < this.minClientSchemaVersion) {
      for (const mut of params.mutations) {
        rejected.push({
          clientEventId: mut.clientEventId,
          reason: `upgrade_required: client schema v${clientVer} < min v${this.minClientSchemaVersion}`,
        });
      }
      return { events: [], rejected, headSeq: this._manifest.headSeq };
    }

    for (let idx = 0; idx < params.mutations.length; idx++) {
      const mut = params.mutations[idx]!;
      // Idempotency check for client retries.
      if (this._dedup.has(mut.clientEventId)) {
        continue;
      }

      if (idx >= this._maxMutationsPerBatch) {
        rejected.push({
          clientEventId: mut.clientEventId,
          reason: `batch limit exceeded (max ${this._maxMutationsPerBatch})`,
        });
        continue;
      }

      if (this._rateLimitPerSec > 0 && !this.consumeRateToken(params.userId)) {
        rejected.push({
          clientEventId: mut.clientEventId,
          reason: "rate limit exceeded",
        });
        this._onMetric?.({
          type: "reject",
          workspaceId: this.workspaceId,
          durationMs: 0,
          count: 1,
          reason: "rate_limit",
        });
        continue;
      }

      const estBytes = estimateOpBytes(mut.op);
      if (estBytes > this._maxMutationBytes) {
        rejected.push({
          clientEventId: mut.clientEventId,
          reason: `mutation payload too large (${estBytes} > ${this._maxMutationBytes} bytes)`,
        });
        this._onMetric?.({
          type: "reject",
          workspaceId: this.workspaceId,
          durationMs: 0,
          count: 1,
          bytes: estBytes,
          reason: "payload_too_large",
        });
        continue;
      }

      let opToApply = mut.op;
      if (clientVer !== undefined && clientVer < this.schemaVersion) {
        if (!this.migrations.canMigrate(clientVer, this.schemaVersion)) {
          rejected.push({
            clientEventId: mut.clientEventId,
            reason: `no migration path from client schema v${clientVer} to v${this.schemaVersion}`,
          });
          continue;
        }
        const upgraded = this.migrations.migrateMutationOp(
          opToApply,
          clientVer,
          this.schemaVersion,
        );
        if (!upgraded) {
          rejected.push({
            clientEventId: mut.clientEventId,
            reason: `mutation dropped by schema migration v${clientVer}->v${this.schemaVersion}`,
          });
          continue;
        }
        opToApply = upgraded;
      }
      const currentRow = this._engine.get(opToApply.model, opToApply.id);

      // Default authorization check: if the existing row has syncGroups, user must intersect them.
      if (
        currentRow &&
        currentRow.syncGroups.length > 0 &&
        !currentRow.syncGroups.some((g) => allowedGroups.has(g))
      ) {
        rejected.push({
          clientEventId: mut.clientEventId,
          reason: "forbidden: user lacks sync group access to target row",
        });
        continue;
      }

      if (this._beforeWrite) {
        const verdict = await this._beforeWrite({
          workspaceId: this.workspaceId,
          userId: params.userId,
          userSyncGroups: allowedGroups,
          op: opToApply,
          currentRow,
        });
        if (!verdict.ok) {
          rejected.push({
            clientEventId: mut.clientEventId,
            reason: verdict.reason,
          });
          continue;
        }
        if (verdict.op) {
          opToApply = verdict.op;
        }
      }

      const seq = this._manifest.headSeq + 1;
      const ev: CommittedEvent = {
        seq,
        clientEventId: mut.clientEventId,
        op: opToApply,
      };

      await this._engine.applyServerBatch({
        events: [ev],
        rejected: [],
        headSeq: seq,
      });

      this._manifest.headSeq = seq;
      this._wal.push(ev);
      this._dedup.set(mut.clientEventId, seq);
      this._dirtyKeys.add(`${opToApply.model}\x1f${opToApply.id}`);
      committed.push(ev);

      // Compute FNV-1a subscription hashes for Fan-out DO filtering.
      const updatedRow = this._engine.get(opToApply.model, opToApply.id);
      subHashesBySeq[seq] = computeRowSubHashes(
        this.schema,
        opToApply.model,
        opToApply.id,
        updatedRow ?? currentRow,
      );

      if (this._sql) {
        this._sql.exec(
          "INSERT INTO sb_wal (seq, client_event_id, op_json) VALUES (?, ?, ?)",
          seq,
          mut.clientEventId,
          serializeOp(opToApply),
        );
        this._sql.exec(
          "INSERT OR IGNORE INTO sb_dedup (client_event_id, seq) VALUES (?, ?)",
          mut.clientEventId,
          seq,
        );
      }
    }

    if (committed.length > 0) {
      this.persistManifestToSql();
    }

    // Flush hot WAL into an immutable R2 L0 segment when threshold reached.
    if (this._wal.length >= this._flushThreshold) {
      await this.flushL0ToR2();
    }

    const result: ServerBatch = {
      events: committed,
      rejected,
      headSeq: this._manifest.headSeq,
    };

    // Push committed deltas out to Fan-out DOs.
    if (committed.length > 0 && this._fanoutTargets.length > 0) {
      const broadcastBatch: ServerBatch = {
        events: committed,
        rejected: [],
        headSeq: this._manifest.headSeq,
      };
      await Promise.all(
        this._fanoutTargets.map((t) => t.broadcastDelta(broadcastBatch, subHashesBySeq)),
      );
    }

    if (committed.length > 0) {
      this._onMetric?.({
        type: "commit",
        workspaceId: this.workspaceId,
        durationMs: Date.now() - startMs,
        count: committed.length,
      });
    }

    return result;
  }

  private consumeRateToken(userId: string): boolean {
    const now = Date.now();
    const limit = this._rateLimitPerSec;
    let bucket = this._rateBuckets.get(userId);
    if (!bucket) {
      bucket = { tokens: limit, lastMs: now };
      this._rateBuckets.set(userId, bucket);
    } else {
      const elapsedSec = Math.max(0, (now - bucket.lastMs) / 1000);
      bucket.tokens = Math.min(limit, bucket.tokens + elapsedSec * limit);
      bucket.lastMs = now;
    }
    if (bucket.tokens < 1) return false;
    bucket.tokens -= 1;
    return true;
  }

  /**
   * Flush dirty hot rows into an immutable L0 segment in R2, write updated
   * `manifest.json` to R2 + DO SQLite, and trim the hot WAL so DO storage stays small.
   */
  async flushL0ToR2(): Promise<SegmentMeta | null> {
    const startMs = Date.now();
    await this.ensureInitialized();
    if (this._dirtyKeys.size === 0) return null;

    const rows: Array<{ key: RowKey; row: RowState }> = [];
    const syncGroupSet = new Set<string>();
    let minSeq = Number.MAX_SAFE_INTEGER;
    let maxSeq = 0;

    for (const compound of this._dirtyKeys) {
      const [model, id] = compound.split("\x1f") as [string, string];
      const rawRow = this._engine.get(model, id);
      if (!rawRow) continue;
      const row = this._crdtCompactors
        ? compactRowCrdtFields(model, rawRow, this._crdtCompactors)
        : rawRow;
      rows.push({ key: { model, id }, row });
      if (row.updatedSeq < minSeq) minSeq = row.updatedSeq;
      if (row.updatedSeq > maxSeq) maxSeq = row.updatedSeq;
      for (const g of row.syncGroups) syncGroupSet.add(g);
    }
    rows.sort((a, b) =>
      a.key.model.localeCompare(b.key.model) || a.key.id.localeCompare(b.key.id),
    );

    const segId = `seg-l0-${String(this._nextSegmentNum++).padStart(6, "0")}-s${this._manifest.headSeq}`;
    const bytes = this._codec.buildSegment(this.schema, rows, segId, 0, this.schemaVersion);
    const r2Key = this.segmentR2Key(segId);

    await this._r2.put(r2Key, bytes, {
      httpMetadata: {
        contentType: "application/octet-stream",
        cacheControl: "public, max-age=31536000, immutable",
      },
    });

    const meta: SegmentMeta = {
      id: segId,
      level: 0,
      minSeq: minSeq === Number.MAX_SAFE_INTEGER ? this._manifest.headSeq : minSeq,
      maxSeq: maxSeq || this._manifest.headSeq,
      byteSize: bytes.byteLength,
      rowCount: rows.length,
      syncGroups: Array.from(syncGroupSet),
      schemaVersion: this.schemaVersion,
    };

    this._manifest.generation += 1;
    this._manifest.flushedSeq = this._manifest.headSeq;
    this._manifest.schemaVersion = this.schemaVersion;
    this._manifest.segments.push(meta);
    this._dirtyKeys.clear();
    this._wal = this._wal.filter((e) => e.seq > this._manifest.flushedSeq);

    if (this._sql) {
      this._sql.exec("DELETE FROM sb_wal WHERE seq <= ?", this._manifest.flushedSeq);
    }
    this.persistManifestToSql();
    await this.publishManifestToR2();

    this._onMetric?.({
      type: "flush_l0",
      workspaceId: this.workspaceId,
      durationMs: Date.now() - startMs,
      count: rows.length,
      bytes: bytes.byteLength,
    });

    return meta;
  }

  /**
   * Atomically swap compacted segments in the manifest (called by the out-of-band Compactor).
   */
  async commitCompaction(params: {
    expectedGeneration: number;
    removeIds: string[];
    addSegments: SegmentMeta[];
    tombstoneWatermark?: number;
    schemaVersion?: number;
  }): Promise<WorkspaceManifest> {
    await this.ensureInitialized();
    if (this._manifest.generation !== params.expectedGeneration) {
      throw new Error(
        `Manifest conflict: expected gen ${params.expectedGeneration}, got ${this._manifest.generation}`,
      );
    }
    const removeSet = new Set(params.removeIds);
    this._manifest.segments = this._manifest.segments.filter((s) => !removeSet.has(s.id));
    this._manifest.segments.push(...params.addSegments);
    if (params.tombstoneWatermark !== undefined) {
      this._manifest.tombstoneWatermark = Math.max(
        this._manifest.tombstoneWatermark,
        params.tombstoneWatermark,
      );
    }
    if (params.schemaVersion !== undefined) {
      this._manifest.schemaVersion = Math.max(
        this._manifest.schemaVersion ?? 1,
        params.schemaVersion,
      );
    }
    this._manifest.generation += 1;

    this.persistManifestToSql();
    await this.publishManifestToR2();
    return this.manifest;
  }

  /**
   * Read recent hot-tail delta events filtered by `syncGroups` with optional pagination.
   * Signals `rebootstrapRequired: true` if `afterSeq` fell behind the trimmed WAL window.
   */
  async readDelta(
    afterSeq: number,
    syncGroups: string[],
    options?: { limit?: number },
  ): Promise<ServerBatch> {
    await this.ensureInitialized();
    if (afterSeq > 0 && afterSeq < this._manifest.flushedSeq && this._manifest.headSeq > afterSeq) {
      return {
        events: [],
        rejected: [],
        headSeq: this._manifest.headSeq,
        rebootstrapRequired: true,
        hasMore: false,
      };
    }

    const allowed = new Set(syncGroups);
    const matching = this._wal.filter((ev) => {
      if (ev.seq <= afterSeq) return false;
      const groups = "syncGroups" in ev.op && Array.isArray(ev.op.syncGroups) ? ev.op.syncGroups : [];
      if (groups.length === 0) return true;
      return groups.some((g) => allowed.has(g));
    });

    const limit = options?.limit ?? 0;
    const hasMore = limit > 0 && matching.length > limit;
    const events = hasMore ? matching.slice(0, limit) : matching;
    return {
      events,
      rejected: [],
      headSeq: this._manifest.headSeq,
      rebootstrapRequired: false,
      hasMore,
    };
  }

  /** Direct query helper for hot unflushed rows (used to merge with R2 segments). */
  readHotRows(syncGroups: string[], model?: string): Array<{ key: RowKey; row: RowState }> {
    const allowed = new Set(syncGroups);
    const models = model ? [model] : Object.keys(this.schema.models);
    const out: Array<{ key: RowKey; row: RowState }> = [];
    for (const m of models) {
      for (const item of this._engine.scanModel(m)) {
        if (
          item.row.syncGroups.length === 0 ||
          item.row.syncGroups.some((g) => allowed.has(g))
        ) {
          out.push(item);
        }
      }
    }
    return out;
  }

  segmentR2Key(segId: string): string {
    return `workspaces/${this.workspaceId}/segments/${segId}.sbseg`;
  }

  manifestR2Key(): string {
    return `workspaces/${this.workspaceId}/manifest.json`;
  }

  private persistManifestToSql(): void {
    if (!this._sql) return;
    this._sql.exec(
      "INSERT OR REPLACE INTO sb_manifest (id, json) VALUES (1, ?)",
      JSON.stringify(this._manifest),
    );
  }

  private async publishManifestToR2(): Promise<void> {
    await this._r2.put(this.manifestR2Key(), JSON.stringify(this._manifest), {
      httpMetadata: {
        contentType: "application/json",
        cacheControl: "no-cache",
      },
    });
  }
}

function computeRowSubHashes(
  schema: SchemaDescriptor,
  model: string,
  id: string,
  row: RowState | null,
): number[] {
  const hashes = [subscriptionHash(model, "id", id)];
  const m = schema.models[model];
  if (!m || !row) return hashes;
  for (const f of m.fields) {
    if (!f.indexed) continue;
    const entry = row.fields[f.name];
    if (entry && entry.kind === "scalar" && entry.value !== null && entry.value !== undefined) {
      hashes.push(subscriptionHash(model, f.name, String(entry.value)));
    }
  }
  return hashes;
}

function serializeOp(op: MutationOp): string {
  if (op.op === "crdtUpdate") {
    return JSON.stringify({ ...op, update: Array.from(op.update) });
  }
  if (op.op === "crdtCheckpoint") {
    return JSON.stringify({ ...op, checkpoint: Array.from(op.checkpoint) });
  }
  return JSON.stringify(op);
}

function deserializeOp(json: string): MutationOp {
  const raw = JSON.parse(json) as MutationOp & { update?: number[]; checkpoint?: number[] };
  if (raw.op === "crdtUpdate" && Array.isArray(raw.update)) {
    return { ...raw, update: new Uint8Array(raw.update) };
  }
  if (raw.op === "crdtCheckpoint" && Array.isArray(raw.checkpoint)) {
    return { ...raw, checkpoint: new Uint8Array(raw.checkpoint) };
  }
  return raw;
}

function estimateOpBytes(op: MutationOp): number {
  if (op.op === "crdtUpdate") return op.update.byteLength + 128;
  if (op.op === "crdtCheckpoint") return op.checkpoint.byteLength + 128;
  return JSON.stringify(op).length;
}

/**
 * Collapse accumulated CRDT `updates[]` on a row into a single merged `checkpoint`
 * using the configured per-field (or `*` wildcard) merge function.
 */
export function compactRowCrdtFields(
  model: string,
  row: RowState,
  compactors: Record<string, CrdtMergeFn>,
): RowState {
  let mutated = false;
  const nextFields: RowState["fields"] = { ...row.fields };
  for (const [fieldName, entry] of Object.entries(row.fields)) {
    if (entry.kind !== "crdt" || entry.value.updates.length === 0) continue;
    const merge = compactors[`${model}.${fieldName}`] ?? compactors["*"];
    if (!merge) continue;
    const parts: Uint8Array[] = [];
    if (entry.value.checkpoint.length > 0) parts.push(entry.value.checkpoint);
    for (const u of entry.value.updates) parts.push(u.bytes);
    const merged = merge(parts);
    nextFields[fieldName] = {
      seq: entry.seq,
      kind: "crdt",
      value: { checkpoint: merged, updates: [] },
    };
    mutated = true;
  }
  return mutated ? { ...row, fields: nextFields } : row;
}
