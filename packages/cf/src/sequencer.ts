import {
  type CommandDefinition,
  type CommittedEvent,
  type DeclarativeMigration,
  type LocalEngineAdapter,
  MemoryLocalEngine,
  type MigrationRegistry,
  type MutationOp,
  type PendingMutation,
  type RejectedEvent,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type ScalarValue,
  type SchemaMigration,
  type ServerBatch,
  WasmLocalEngine,
  isRowDeleted,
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
import {
  type SyncbaseServerWasmModule,
  createWasmSegmentCodec,
  loadDefaultWasmModule,
} from "./wasm-codec.ts";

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

export interface RowEviction {
  key: RowKey;
  removedFromGroups: string[];
  keptGroups: string[];
}

export interface FanoutTarget {
  broadcastDelta(
    batch: ServerBatch,
    eventSubHashes: Record<number, number[]>,
    evictionsBySeq?: Record<number, RowEviction[]>,
  ): Promise<void>;
}

export type CrdtMergeFn = (updates: Uint8Array[]) => Uint8Array;

export type FlushMode = "inline" | "background" | "alarm";
export type FanoutMode = "inline" | "background";

export interface CommitBatchEntry {
  userId: string;
  syncGroups: string[];
  mutations: PendingMutation[];
  /** Optional client schema version for expand/contract migration & min-version enforcement. */
  clientSchemaVersion?: number;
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

export interface SyncbaseMetricEvent {
  type: "commit" | "flush_l0" | "compact" | "reject";
  workspaceId: string;
  partitionId?: string;
  durationMs: number;
  count: number;
  bytes?: number;
  reason?: string;
}

export interface WorkspaceSequencerOptions {
  workspaceId: string;
  /** Optional partition ID when sharding a workspace across multiple Sequencer DOs. */
  partitionId?: string;
  schema: SchemaDescriptor;
  sql?: SqlStorageLike;
  r2: R2BucketLike;
  segmentCodec?: SegmentCodec;
  /** Optional pre-loaded `syncbase-wasm` module (used synchronously when provided; auto-loaded otherwise). */
  wasm?: SyncbaseServerWasmModule;
  /** Optional explicit storage engine (defaults to Rust `WasmLocalEngine` when WASM is available). */
  engine?: LocalEngineAdapter;
  commands?: CommandDefinition<any>[];
  beforeWrite?: BeforeWriteHook;
  fanoutTargets?: FanoutTarget[];
  /** Number of WAL events before flushing an immutable L0 segment to R2. */
  flushThresholdEvents?: number;
  /**
   * Controls when L0 R2 flushes execute after hitting `flushThresholdEvents`:
   * - `"inline"` (default): await flush before returning from `commitBatch`
   * - `"background"`: launch double-buffered flush off the commit hot path (via `waitUntil`)
   * - `"alarm"`: schedule DO alarm via `scheduleAlarm` and flush in `onAlarm()`
   */
  flushMode?: FlushMode;
  /** Delay in ms when scheduling alarm-driven flushes (`flushMode: "alarm"`, default: 250). */
  alarmFlushDelayMs?: number;
  /**
   * Controls how Fan-out DO broadcasts execute after committing a batch:
   * - `"inline"` (default): await fan-out before returning from `commitBatch`
   * - `"background"`: enqueue ordered fan-out pushes via `waitUntil` so slow shards never stall writes
   */
  fanoutMode?: FanoutMode;
  /** Cloudflare DO `ctx.storage.setAlarm` callback used when `flushMode === "alarm"`. */
  scheduleAlarm?: (scheduledTimeMs: number) => Promise<void> | void;
  /** Cloudflare DO `ctx.waitUntil` callback used for background flush & fan-out work. */
  waitUntil?: (promise: Promise<unknown>) => void;
  /**
   * Server-side CRDT compactors keyed by `"Model.field"` or `"*"` wildcard.
   * When provided, L0 flushes collapse accumulated CRDT `updates[]` into a single
   * checkpoint so cold loads never replay thousands of tiny updates.
   */
  crdtCompactors?: Record<string, CrdtMergeFn>;
  /** Guardrail: maximum serialized byte size for a single mutation (default: 262_144 = 256 KB). */
  maxMutationBytes?: number;
  /** Guardrail: maximum mutations accepted per user entry in a batch (default: 500). */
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
 * Authoritative single-writer Sequencer Durable Object logic for one workspace
 * (or one workspace partition when `partitionId` is set).
 *
 * - Keeps DO SQLite tiny: only the manifest, dedup cache, and uncompacted hot WAL.
 * - Supports multi-user coalesced commits (`commitMultiUserBatch`) with single-transaction
 *   batched SQLite writes chunked to Cloudflare DO SQLite's 100-param limit.
 * - Flushes immutable L0 segments + `manifest.json` to R2 (inline, double-buffered background,
 *   or DO alarm) so bootstraps and partial loads are served by stateless Workers + edge cache.
 * - Executes validation hooks and semantic commands deterministically and fans out
 *   committed delta batches to Fan-out DOs (inline or ordered background queue).
 */
export class WorkspaceSequencer {
  readonly workspaceId: string;
  readonly partitionId?: string;
  readonly schema: SchemaDescriptor;
  readonly schemaVersion: number;
  readonly minClientSchemaVersion: number;
  readonly migrations: MigrationRegistry;

  private readonly _sql?: SqlStorageLike;
  private readonly _r2: R2BucketLike;
  private readonly _explicitCodec: boolean;
  private readonly _explicitEngine: boolean;
  private readonly _commands: CommandDefinition<any>[];
  private readonly _commandMap = new Map<string, CommandDefinition<any>>();
  private _codec: SegmentCodec;
  private readonly _beforeWrite?: BeforeWriteHook;
  private readonly _fanoutTargets: FanoutTarget[];
  private readonly _flushThreshold: number;
  private readonly _flushMode: FlushMode;
  private readonly _alarmFlushDelayMs: number;
  private readonly _fanoutMode: FanoutMode;
  private readonly _scheduleAlarm?: (scheduledTimeMs: number) => Promise<void> | void;
  private readonly _waitUntil?: (promise: Promise<unknown>) => void;
  private readonly _crdtCompactors?: Record<string, CrdtMergeFn>;
  private readonly _maxMutationBytes: number;
  private readonly _maxMutationsPerBatch: number;
  private readonly _rateLimitPerSec: number;
  private readonly _onMetric?: (event: SyncbaseMetricEvent) => void;
  private readonly _rateBuckets = new Map<string, { tokens: number; lastMs: number }>();
  private _engine: LocalEngineAdapter;
  private _engineBackend: "wasm" | "memory";

  private _manifest: WorkspaceManifest;
  private _wal: CommittedEvent[] = [];
  private _dirtyKeys = new Set<string>();
  private _dedup = new Map<string, number>();
  private _nextSegmentNum = 1;
  /**
   * `uninitialized --ensureInitialized()--> initializing --ok--> ready`
   * (`--error--> uninitialized`, so the next call retries). Restoring awaits R2
   * segment reads, so every caller waits on the same promise instead of
   * running against a half-restored manifest, WAL and dedup table.
   */
  private _init:
    | { status: "uninitialized" }
    | { status: "initializing"; promise: Promise<void> }
    | { status: "ready" } = { status: "uninitialized" };
  /** At most one L0 flush runs at a time; later callers wait, then flush what is left. */
  private _flush: { status: "idle" } | { status: "flushing"; promise: Promise<SegmentMeta | null> } =
    { status: "idle" };
  /** `alarm` flush mode: `unscheduled --scheduleAlarmFlush()--> scheduled --onAlarm()--> unscheduled`. */
  private _alarm: "unscheduled" | "scheduled" = "unscheduled";
  private _fanoutQueue: Promise<void> = Promise.resolve();

  constructor(options: WorkspaceSequencerOptions) {
    this.workspaceId = options.workspaceId;
    this.partitionId = options.partitionId;
    this.schema = options.schema;
    this.schemaVersion = Math.max(1, options.schemaVersion ?? 1);
    this.minClientSchemaVersion = Math.max(
      1,
      Math.min(this.schemaVersion, options.minClientSchemaVersion ?? 1),
    );
    this.migrations = toMigrationRegistry(options.migrations);
    this._sql = options.sql;
    this._r2 = options.r2;
    this._explicitCodec = options.segmentCodec !== undefined;
    this._explicitEngine = options.engine !== undefined || options.wasm !== undefined;
    this._commands = [...(options.commands ?? [])];
    this._codec =
      options.segmentCodec ??
      (options.wasm ? createWasmSegmentCodec(options.wasm) : JsonFallbackSegmentCodec);
    this._beforeWrite = options.beforeWrite;
    this._fanoutTargets = options.fanoutTargets ?? [];
    this._flushThreshold = options.flushThresholdEvents ?? 200;
    this._flushMode = options.flushMode ?? "inline";
    this._alarmFlushDelayMs = options.alarmFlushDelayMs ?? 250;
    this._fanoutMode = options.fanoutMode ?? "inline";
    this._scheduleAlarm = options.scheduleAlarm;
    this._waitUntil = options.waitUntil;
    this._crdtCompactors = options.crdtCompactors;
    this._maxMutationBytes = options.maxMutationBytes ?? 262_144;
    this._maxMutationsPerBatch = options.maxMutationsPerBatch ?? 500;
    this._rateLimitPerSec = options.rateLimitPerSec ?? 0;
    this._onMetric = options.onMetric;
    if (options.engine) {
      this._engine = options.engine;
      this._engineBackend = options.engine instanceof WasmLocalEngine ? "wasm" : "memory";
    } else if (options.wasm) {
      this._engine = new WasmLocalEngine(options.wasm, options.schema);
      this._engineBackend = "wasm";
    } else {
      this._engine = new MemoryLocalEngine(options.schema);
      this._engineBackend = "memory";
    }

    for (const cmd of this._commands) {
      this._commandMap.set(cmd.name, cmd);
      this._engine.registerCommand(cmd);
    }

    this._manifest = {
      generation: 0,
      headSeq: 0,
      flushedSeq: 0,
      tombstoneWatermark: 0,
      schemaVersion: this.schemaVersion,
      segments: [],
      ...(options.partitionId ? { partitionId: options.partitionId } : {}),
    };
  }

  /** Initialize DO SQLite tables (idempotent) and restore manifest + hot WAL. */
  async ensureInitialized(): Promise<void> {
    const cur = this._init;
    if (cur.status === "ready") return;
    if (cur.status === "initializing") return cur.promise;
    const promise = this.restoreFromStorage().then(
      () => {
        this._init = { status: "ready" };
      },
      (err: unknown) => {
        this._init = { status: "uninitialized" };
        throw err;
      },
    );
    this._init = { status: "initializing", promise };
    return promise;
  }

  /** Active storage engine backing this sequencer (`"wasm"` by default when available). */
  get engineBackend(): "wasm" | "memory" {
    return this._engineBackend;
  }

  private async restoreFromStorage(): Promise<void> {
    if (!this._explicitEngine || !this._explicitCodec) {
      const wasm = await loadDefaultWasmModule();
      if (wasm) {
        if (!this._explicitEngine) {
          this._engine = new WasmLocalEngine(wasm, this.schema);
          this._engineBackend = "wasm";
          for (const cmd of this._commands) {
            this._engine.registerCommand(cmd);
          }
        }
        if (!this._explicitCodec) {
          this._codec = createWasmSegmentCodec(wasm);
        }
      }
    }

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
        const parsed = deserializeWalPayload(w.op_json);
        const ev: CommittedEvent = {
          seq: w.seq,
          clientEventId: w.client_event_id,
          op: parsed.op,
          ...(parsed.syncGroups ? { syncGroups: parsed.syncGroups } : {}),
          ...(parsed.removedSyncGroups ? { removedSyncGroups: parsed.removedSyncGroups } : {}),
          ...(this.partitionId ? { partitionId: this.partitionId } : {}),
        };
        this._wal.push(ev);
        this._dirtyKeys.add(`${ev.op.model}\x1f${ev.op.id}`);
        if (ev.op.op === "batch") {
          for (const inner of ev.op.ops) {
            this._dirtyKeys.add(`${inner.model}\x1f${inner.id}`);
          }
        }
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

  /**
   * Lamport clock floor bump used by `PartitionedWorkspaceSequencer.moveRowPartition`
   * so a row copied into a quieter destination shard receives a strictly higher seq than
   * the source shard's tombstone, guaranteeing order-independent convergence across shards.
   */
  async ensureSeqFloor(minSeq: number): Promise<void> {
    await this.ensureInitialized();
    if (minSeq > this._manifest.headSeq) {
      this._manifest.headSeq = minSeq;
      if (this._sql) {
        this.persistManifestToSql();
      }
    }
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
   * Commit a single user's batch of mutations. Delegates to `commitMultiUserBatch`
   * so all single-user and cross-user coalesced writes share one fast commit path.
   */
  async commitBatch(params: CommitBatchEntry): Promise<ServerBatch> {
    return this.commitMultiUserBatch([params]);
  }

  /**
   * Commit a coalesced multi-user batch (e.g. gathered from many concurrent clients
   * on a Fan-out DO into a single Sequencer RPC).
   *
   * - Validates each user's mutations under that user's own identity, syncGroups,
   *   rate bucket, per-user batch limit, and `beforeWrite` hook so one bad write
   *   rejects only itself and never penalizes innocent neighbors.
   * - Persists WAL + dedup + manifest in a single batched SQLite transaction chunked
   *   under Cloudflare DO SQLite's 100-parameter limit.
   * - Supports inline, double-buffered background, or DO alarm L0 flushing and
   *   inline or ordered background fan-out delivery.
   */
  async commitMultiUserBatch(entries: CommitBatchEntry[]): Promise<ServerBatch> {
    const startMs = Date.now();
    await this.ensureInitialized();

    const committed: CommittedEvent[] = [];
    const rejected: RejectedEvent[] = [];
    const ackedClientEventIds: string[] = [];
    const subHashesBySeq: Record<number, number[]> = {};
    const evictionsBySeq: Record<number, RowEviction[]> = {};
    const walRowsToPersist: Array<{ seq: number; clientEventId: string; opJson: string }> = [];
    const dedupRowsToPersist: Array<{ clientEventId: string; seq: number }> = [];

    for (const entry of entries) {
      const allowedGroups = new Set(entry.syncGroups);
      const clientVer = entry.clientSchemaVersion;

      if (clientVer !== undefined && clientVer < this.minClientSchemaVersion) {
        for (const mut of entry.mutations) {
          const ids = mut.coalescedClientEventIds?.length
            ? Array.from(new Set([mut.clientEventId, ...mut.coalescedClientEventIds]))
            : [mut.clientEventId];
          for (const cid of ids) {
            rejected.push({
              clientEventId: cid,
              reason: `upgrade_required: client schema v${clientVer} < min v${this.minClientSchemaVersion}`,
            });
          }
        }
        continue;
      }

      for (let idx = 0; idx < entry.mutations.length; idx++) {
        const mut = entry.mutations[idx]!;
        const allEventIds = mut.coalescedClientEventIds?.length
          ? Array.from(new Set([mut.clientEventId, ...mut.coalescedClientEventIds]))
          : [mut.clientEventId];

        // Idempotency check for client retries: do not re-apply, but acknowledge
        // the already-committed IDs so clients whose original delta was dropped
        // (or who rebootstrapped from R2) can drain their pending queue cleanly.
        if (allEventIds.every((id) => this._dedup.has(id))) {
          for (const cid of allEventIds) ackedClientEventIds.push(cid);
          continue;
        }

        if (idx >= this._maxMutationsPerBatch) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: `batch limit exceeded (max ${this._maxMutationsPerBatch})`,
            });
          }
          continue;
        }

        if (this._rateLimitPerSec > 0 && !this.consumeRateToken(entry.userId)) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: "rate limit exceeded",
            });
          }
          this._onMetric?.({
            type: "reject",
            workspaceId: this.workspaceId,
            partitionId: this.partitionId,
            durationMs: 0,
            count: allEventIds.length,
            reason: "rate_limit",
          });
          continue;
        }

        const estBytes = estimateOpBytes(mut.op);
        if (estBytes > this._maxMutationBytes) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: `mutation payload too large (${estBytes} > ${this._maxMutationBytes} bytes)`,
            });
          }
          this._onMetric?.({
            type: "reject",
            workspaceId: this.workspaceId,
            partitionId: this.partitionId,
            durationMs: 0,
            count: allEventIds.length,
            bytes: estBytes,
            reason: "payload_too_large",
          });
          continue;
        }

        let opToApply = mut.op;
        if (clientVer !== undefined && clientVer < this.schemaVersion) {
          if (!this.migrations.canMigrate(clientVer, this.schemaVersion)) {
            for (const cid of allEventIds) {
              rejected.push({
                clientEventId: cid,
                reason: `no migration path from client schema v${clientVer} to v${this.schemaVersion}`,
              });
            }
            continue;
          }
          const upgraded = this.migrations.migrateMutationOp(
            opToApply,
            clientVer,
            this.schemaVersion,
          );
          if (!upgraded) {
            for (const cid of allEventIds) {
              rejected.push({
                clientEventId: cid,
                reason: `mutation dropped by schema migration v${clientVer}->v${this.schemaVersion}`,
              });
            }
            continue;
          }
          opToApply = upgraded;
        }
        const currentRow = this._engine.get(opToApply.model, opToApply.id);
        const prevRawRow = this._engine.getRawConfirmed
          ? this._engine.getRawConfirmed(opToApply.model, opToApply.id)
          : currentRow;

        // Default authorization check #1: if the existing row has syncGroups, user must intersect them.
        if (
          currentRow &&
          currentRow.syncGroups.length > 0 &&
          !currentRow.syncGroups.some((g) => allowedGroups.has(g))
        ) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: "forbidden: user lacks sync group access to target row",
            });
          }
          continue;
        }

        // Default authorization check #2: user cannot create rows in, or move rows into,
        // syncGroups they do not belong to (unless explicitly rewritten by a beforeWrite hook).
        const requestedTargetGroups = extractOpSyncGroups(opToApply);
        if (
          requestedTargetGroups.length > 0 &&
          !requestedTargetGroups.every((g) => allowedGroups.has(g))
        ) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: "forbidden: user lacks sync group access to target sync groups",
            });
          }
          continue;
        }

        if (this._beforeWrite) {
          const verdict = await this._beforeWrite({
            workspaceId: this.workspaceId,
            userId: entry.userId,
            userSyncGroups: allowedGroups,
            op: opToApply,
            currentRow,
          });
          if (!verdict.ok) {
            for (const cid of allEventIds) {
              rejected.push({
                clientEventId: cid,
                reason: verdict.reason,
              });
            }
            continue;
          }
          if (verdict.op) {
            opToApply = verdict.op;
          }
        }

        // Bug 5 fix: expand semantic Command ops authoritatively on the Sequencer so
        // WAL and broadcast deltas carry deterministic primitive ops (clients with
        // partial/filtered state never re-run commands against incomplete views).
        if (opToApply.op === "command") {
          const def = this._commandMap.get(opToApply.name);
          if (!def) {
            for (const cid of allEventIds) {
              rejected.push({
                clientEventId: cid,
                reason: `unknown command '${opToApply.name}'`,
              });
            }
            continue;
          }
          let expanded: MutationOp[];
          try {
            expanded = def.apply({
              model: opToApply.model,
              id: opToApply.id,
              current: currentRow,
              payload: opToApply.payload,
            });
          } catch (err) {
            const msg = err instanceof Error ? err.message : String(err);
            for (const cid of allEventIds) {
              rejected.push({
                clientEventId: cid,
                reason: `command '${opToApply.name}' failed: ${msg}`,
              });
            }
            continue;
          }
          if (expanded.length === 0) {
            for (const cid of allEventIds) {
              rejected.push({
                clientEventId: cid,
                reason: `command '${opToApply.name}' produced no operations`,
              });
            }
            continue;
          }
          const cmdGroups = opToApply.syncGroups;
          if (expanded.length === 1) {
            const single = expanded[0]!;
            opToApply =
              cmdGroups && cmdGroups.length > 0 && extractOpSyncGroups(single).length === 0
                ? withOpSyncGroups(single, cmdGroups)
                : single;
          } else {
            opToApply = {
              op: "batch",
              model: opToApply.model,
              id: opToApply.id,
              ops: expanded,
              ...(cmdGroups && cmdGroups.length > 0 ? { syncGroups: cmdGroups } : {}),
            };
          }
        }

        // Decision 1A guard: Patch and CrdtUpdate never revive a deleted row.
        // Rejecting them at the Sequencer prevents broadcasting dead-row patches that
        // would create ghost partial rows on freshly bootstrapped clients (which do not
        // hold server-side tombstones).
        if (
          prevRawRow &&
          isRowDeleted(prevRawRow) &&
          (opToApply.op === "patch" || opToApply.op === "crdtUpdate")
        ) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: "conflict: cannot patch or update a deleted row",
            });
          }
          continue;
        }

        const seq = this._manifest.headSeq + 1;
        const ev: CommittedEvent = {
          seq,
          clientEventId: mut.clientEventId,
          op: opToApply,
          ...(this.partitionId ? { partitionId: this.partitionId } : {}),
          ...(mut.coalescedClientEventIds?.length
            ? { coalescedClientEventIds: [...allEventIds] }
            : {}),
        };

        await this._engine.applyServerBatch({
          events: [ev],
          rejected: [],
          headSeq: seq,
          ...(this.partitionId
            ? { partitionId: this.partitionId, partitionSeqs: { [this.partitionId]: seq } }
            : {}),
        });

        // Attach the row's effective syncGroups onto the committed event so Fan-out and
        // /sync/delta never leak Patch/Delete/CrdtUpdate ops that omitted syncGroups.
        const updatedRaw = this._engine.getRawConfirmed
          ? this._engine.getRawConfirmed(opToApply.model, opToApply.id)
          : this._engine.get(opToApply.model, opToApply.id);
        const effectiveGroups =
          updatedRaw && updatedRaw.syncGroups.length > 0
            ? [...updatedRaw.syncGroups]
            : prevRawRow && prevRawRow.syncGroups.length > 0
              ? [...prevRawRow.syncGroups]
              : extractOpSyncGroups(opToApply);
        if (effectiveGroups.length > 0) {
          ev.syncGroups = effectiveGroups;
        }

        // Detect row sync-group transitions:
        // (1) Removal: record removedSyncGroups so Fan-out and /sync/delta evict stale copies.
        // (2) Addition: when an existing row becomes visible to new syncGroups, materialize
        //     its full live scalar + CRDT state on ev.op so newly-authorized online clients
        //     receive prior fields (like CRDT counters/docs) instead of a partial delta.
        const prevGroups = prevRawRow?.syncGroups ?? [];
        if (prevGroups.length > 0) {
          const nextGroupSet = new Set(effectiveGroups);
          const removedFromGroups = prevGroups.filter((g) => !nextGroupSet.has(g));
          if (removedFromGroups.length > 0) {
            ev.removedSyncGroups = removedFromGroups;
            evictionsBySeq[seq] = [
              {
                key: { model: opToApply.model, id: opToApply.id },
                removedFromGroups,
                keptGroups: effectiveGroups,
              },
            ];
          }
        }
        if (
          prevRawRow &&
          updatedRaw &&
          !isRowDeleted(updatedRaw) &&
          (isRowDeleted(prevRawRow) ||
            (prevGroups.length > 0 &&
              (effectiveGroups.length === 0 ||
                effectiveGroups.some((g) => !prevGroups.includes(g)))))
        ) {
          const materialized = buildFullRowSyncOp(
            opToApply.model,
            opToApply.id,
            updatedRaw,
            effectiveGroups,
            opToApply.op === "put" ? "put" : "patch",
          );
          if (materialized) {
            opToApply = materialized;
            ev.op = materialized;
          }
        }

        this._manifest.headSeq = seq;
        this._wal.push(ev);
        for (const cid of allEventIds) {
          this._dedup.set(cid, seq);
          dedupRowsToPersist.push({ clientEventId: cid, seq });
        }
        this._dirtyKeys.add(`${opToApply.model}\x1f${opToApply.id}`);
        if (opToApply.op === "batch") {
          for (const inner of opToApply.ops) {
            this._dirtyKeys.add(`${inner.model}\x1f${inner.id}`);
          }
        }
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
          walRowsToPersist.push({
            seq,
            clientEventId: mut.clientEventId,
            opJson: serializeWalPayload(opToApply, ev.syncGroups, ev.removedSyncGroups),
          });
        }
      }
    }

    if (committed.length > 0 && this._sql) {
      this.persistBatchToSql(walRowsToPersist, dedupRowsToPersist);
    }

    // Flush hot WAL into an immutable R2 L0 segment when threshold reached.
    if (this._wal.length >= this._flushThreshold) {
      if (this._flushMode === "inline") {
        await this.flushL0ToR2();
      } else if (this._flushMode === "background") {
        this.scheduleBackgroundFlush();
      } else if (this._flushMode === "alarm") {
        await this.scheduleAlarmFlush();
      }
    }

    const partitionFields = this.partitionId
      ? {
          partitionId: this.partitionId,
          partitionSeqs: { [this.partitionId]: this._manifest.headSeq },
        }
      : {};

    const result: ServerBatch = {
      events: committed,
      rejected,
      headSeq: this._manifest.headSeq,
      ...(ackedClientEventIds.length > 0 ? { ackedClientEventIds } : {}),
      ...partitionFields,
    };

    // Push committed deltas out to Fan-out DOs (inline or ordered off-path queue).
    if (committed.length > 0 && this._fanoutTargets.length > 0) {
      const broadcastBatch: ServerBatch = {
        events: committed,
        rejected: [],
        headSeq: this._manifest.headSeq,
        ...partitionFields,
      };
      const hasEvictions = Object.keys(evictionsBySeq).length > 0;
      if (this._fanoutMode === "background") {
        this.enqueueBackgroundFanout(
          broadcastBatch,
          subHashesBySeq,
          hasEvictions ? evictionsBySeq : undefined,
        );
      } else {
        await Promise.all(
          this._fanoutTargets.map((t) =>
            t.broadcastDelta(
              broadcastBatch,
              subHashesBySeq,
              hasEvictions ? evictionsBySeq : undefined,
            ),
          ),
        );
      }
    }

    if (committed.length > 0) {
      this._onMetric?.({
        type: "commit",
        workspaceId: this.workspaceId,
        partitionId: this.partitionId,
        durationMs: Date.now() - startMs,
        count: committed.length,
      });
    }

    return result;
  }

  /** Handler to call from Cloudflare DO `alarm()` when `flushMode === "alarm"`. */
  async onAlarm(): Promise<SegmentMeta | null> {
    this._alarm = "unscheduled";
    return this.flushL0ToR2();
  }

  /** Await any in-flight background L0 flush and queued background fan-out broadcasts. */
  async waitForBackgroundWork(): Promise<void> {
    while (this._flush.status === "flushing") {
      await this._flush.promise;
    }
    await this._fanoutQueue;
  }

  private scheduleBackgroundFlush(): void {
    if (this._flush.status === "flushing") return;
    const p = this.flushL0ToR2().catch(() => null);
    this._waitUntil?.(p);
  }

  private async scheduleAlarmFlush(): Promise<void> {
    if (!this._scheduleAlarm) {
      // Fallback when no alarm scheduler is wired: run as background flush.
      this.scheduleBackgroundFlush();
      return;
    }
    if (this._alarm === "scheduled") return;
    this._alarm = "scheduled";
    try {
      await this._scheduleAlarm(Date.now() + this._alarmFlushDelayMs);
    } catch (err) {
      // No alarm is pending, so let the next commit try again.
      this._alarm = "unscheduled";
      throw err;
    }
  }

  private enqueueBackgroundFanout(
    broadcastBatch: ServerBatch,
    subHashesBySeq: Record<number, number[]>,
    evictionsBySeq?: Record<number, RowEviction[]>,
  ): void {
    const deliverWithRetry = async (target: FanoutTarget) => {
      let lastErr: unknown;
      for (let attempt = 0; attempt < 3; attempt++) {
        try {
          await target.broadcastDelta(broadcastBatch, subHashesBySeq, evictionsBySeq);
          return;
        } catch (err) {
          lastErr = err;
        }
      }
      this._onMetric?.({
        type: "reject",
        workspaceId: this.workspaceId,
        partitionId: this.partitionId,
        durationMs: 0,
        count: broadcastBatch.events.length,
        reason: `fanout_error: ${lastErr instanceof Error ? lastErr.message : String(lastErr)}`,
      });
    };

    const task = this._fanoutQueue
      .catch(() => {})
      .then(async () => {
        await Promise.all(this._fanoutTargets.map(deliverWithRetry));
      });
    this._fanoutQueue = task.catch(() => {});
    this._waitUntil?.(task);
  }

  /**
   * Persist WAL rows, dedup entries, and updated manifest in one synchronous SQLite
   * transaction using multi-row INSERTs chunked to Cloudflare's 100-param limit.
   */
  private persistBatchToSql(
    walRows: Array<{ seq: number; clientEventId: string; opJson: string }>,
    dedupRows: Array<{ clientEventId: string; seq: number }>,
  ): void {
    const sql = this._sql;
    if (!sql) return;

    const run = () => {
      // 3 params per row -> max 33 rows = 99 bound params (< 100 DO SQLite limit).
      const WAL_CHUNK = 33;
      for (let i = 0; i < walRows.length; i += WAL_CHUNK) {
        const slice = walRows.slice(i, i + WAL_CHUNK);
        const placeholders = slice.map(() => "(?, ?, ?)").join(", ");
        const params: unknown[] = [];
        for (const r of slice) {
          params.push(r.seq, r.clientEventId, r.opJson);
        }
        sql.exec(
          `INSERT INTO sb_wal (seq, client_event_id, op_json) VALUES ${placeholders}`,
          ...params,
        );
      }

      // 2 params per row -> max 50 rows = 100 bound params (<= 100 DO SQLite limit).
      const DEDUP_CHUNK = 50;
      for (let i = 0; i < dedupRows.length; i += DEDUP_CHUNK) {
        const slice = dedupRows.slice(i, i + DEDUP_CHUNK);
        const placeholders = slice.map(() => "(?, ?)").join(", ");
        const params: unknown[] = [];
        for (const r of slice) {
          params.push(r.clientEventId, r.seq);
        }
        sql.exec(
          `INSERT OR IGNORE INTO sb_dedup (client_event_id, seq) VALUES ${placeholders}`,
          ...params,
        );
      }

      this.persistManifestToSql();
    };

    if (sql.transactionSync) {
      sql.transactionSync(run);
    } else {
      run();
    }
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
   *
   * Double-buffered & concurrency-safe: commits arriving while R2 `put` is in flight
   * accumulate into a fresh dirty set and WAL tail above `flushUpToSeq` without blocking
   * or losing writes.
   */
  async flushL0ToR2(): Promise<SegmentMeta | null> {
    // Loop, because several callers can wake from the same flush: the first one
    // to resume starts the next flush and the others wait for that one in turn.
    while (this._flush.status === "flushing") {
      await this._flush.promise.catch(() => null);
      if (this._dirtyKeys.size === 0) return null;
    }

    const promise = this.performFlushL0ToR2();
    this._flush = { status: "flushing", promise };
    try {
      return await promise;
    } finally {
      this._flush = { status: "idle" };
    }
  }

  private async performFlushL0ToR2(): Promise<SegmentMeta | null> {
    const startMs = Date.now();
    await this.ensureInitialized();
    if (this._dirtyKeys.size === 0) return null;

    // Double-buffer snapshot BEFORE any async I/O so concurrent commits remain intact.
    const flushUpToSeq = this._manifest.headSeq;
    const snapshotKeys = new Set(this._dirtyKeys);
    this._dirtyKeys.clear();

    const rows: Array<{ key: RowKey; row: RowState }> = [];
    const syncGroupSet = new Set<string>();
    let minSeq = Number.MAX_SAFE_INTEGER;
    let maxSeq = 0;

    for (const compound of snapshotKeys) {
      const [model, id] = compound.split("\x1f") as [string, string];
      const rawRow = this._engine.getRawConfirmed
        ? this._engine.getRawConfirmed(model, id)
        : this._engine.get(model, id);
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

    const segId = `seg-l0-${String(this._nextSegmentNum++).padStart(6, "0")}-s${flushUpToSeq}`;
    const bytes = this._codec.buildSegment(this.schema, rows, segId, 0, this.schemaVersion);
    const r2Key = this.segmentR2Key(segId);

    try {
      await this._r2.put(r2Key, bytes, {
        httpMetadata: {
          contentType: "application/octet-stream",
          cacheControl: "public, max-age=31536000, immutable",
        },
      });
    } catch (err) {
      // Restore dirty keys on transient R2 failure so the next flush retries them.
      for (const k of snapshotKeys) this._dirtyKeys.add(k);
      throw err;
    }

    const meta: SegmentMeta = {
      id: segId,
      level: 0,
      minSeq: minSeq === Number.MAX_SAFE_INTEGER ? flushUpToSeq : minSeq,
      maxSeq: maxSeq || flushUpToSeq,
      byteSize: bytes.byteLength,
      rowCount: rows.length,
      syncGroups: Array.from(syncGroupSet),
      schemaVersion: this.schemaVersion,
    };

    this._manifest.generation += 1;
    this._manifest.flushedSeq = Math.max(this._manifest.flushedSeq, flushUpToSeq);
    this._manifest.schemaVersion = this.schemaVersion;
    this._manifest.segments.push(meta);
    this._wal = this._wal.filter((e) => e.seq > flushUpToSeq);

    if (this._sql) {
      const sql = this._sql;
      const commitSql = () => {
        sql.exec("DELETE FROM sb_wal WHERE seq <= ?", flushUpToSeq);
        this.persistManifestToSql();
      };
      if (sql.transactionSync) {
        sql.transactionSync(commitSql);
      } else {
        commitSql();
      }
    }
    await this.publishManifestToR2();

    this._onMetric?.({
      type: "flush_l0",
      workspaceId: this.workspaceId,
      partitionId: this.partitionId,
      durationMs: Date.now() - startMs,
      count: rows.length,
      bytes: bytes.byteLength,
    });

    // If new writes crossed the threshold while we were uploading, chain another flush in background mode.
    if (this._flushMode === "background" && this._wal.length >= this._flushThreshold) {
      const followUp = Promise.resolve().then(() => this.flushL0ToR2()).catch(() => null);
      this._waitUntil?.(followUp);
    }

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
    const partitionFields = this.partitionId
      ? {
          partitionId: this.partitionId,
          partitionSeqs: { [this.partitionId]: this._manifest.headSeq },
        }
      : {};

    if (afterSeq < this._manifest.flushedSeq && this._manifest.headSeq > afterSeq) {
      return {
        events: [],
        rejected: [],
        headSeq: this._manifest.headSeq,
        ...partitionFields,
        ...(this.partitionId ? { rebootstrapPartitions: [this.partitionId] } : {}),
        rebootstrapRequired: true,
        hasMore: false,
      };
    }

    const allowed = new Set(syncGroups);
    const matching: CommittedEvent[] = [];
    const evictedMap = new Map<string, RowKey>();

    for (const ev of this._wal) {
      if (ev.seq <= afterSeq) continue;
      const groups =
        ev.syncGroups && ev.syncGroups.length > 0
          ? ev.syncGroups
          : extractOpSyncGroups(ev.op);
      const k = `${ev.op.model}\x1f${ev.op.id}`;
      const isAllowed = groups.length === 0 || groups.some((g) => allowed.has(g));
      if (isAllowed) {
        matching.push(ev);
        evictedMap.delete(k);
      } else if (ev.removedSyncGroups?.some((g) => allowed.has(g))) {
        evictedMap.set(k, { model: ev.op.model, id: ev.op.id });
      }
    }
    const evictedKeys = Array.from(evictedMap.values());

    const limit = options?.limit ?? 0;
    const hasMore = limit > 0 && matching.length > limit;
    const events = hasMore ? matching.slice(0, limit) : matching;
    return {
      events,
      rejected: [],
      headSeq: this._manifest.headSeq,
      ...partitionFields,
      rebootstrapRequired: false,
      hasMore,
      ...(evictedKeys.length > 0 ? { evictedKeys } : {}),
    };
  }

  /**
   * Direct query helper for hot unflushed rows (used to merge with R2 segments).
   * Includes tombstones and metadata-only shadows for dirty keys that moved out of
   * `syncGroups` so `EdgeSegmentReader` never resurrects deleted or revoked rows
   * from older R2 segments.
   */
  readHotRows(syncGroups: string[], model?: string): Array<{ key: RowKey; row: RowState }> {
    const allowed = new Set(syncGroups);
    const out: Array<{ key: RowKey; row: RowState }> = [];
    const seen = new Set<string>();

    // First include all dirty unflushed keys (including tombstones and moved-out shadows).
    for (const compound of this._dirtyKeys) {
      const [m, id] = compound.split("\x1f") as [string, string];
      if (model && m !== model) continue;
      const raw = this._engine.getRawConfirmed
        ? this._engine.getRawConfirmed(m, id)
        : this._engine.get(m, id);
      if (!raw) continue;
      seen.add(compound);
      const isAllowed =
        raw.syncGroups.length === 0 || raw.syncGroups.some((g) => allowed.has(g));
      if (isAllowed) {
        out.push({ key: { model: m, id }, row: raw });
      } else {
        // Metadata-only shadow (no field data) so EdgeSegmentReader drops stale R2 copies.
        out.push({
          key: { model: m, id },
          row: {
            fields: {},
            deletedAt: raw.deletedAt,
            recreatedSeq: raw.recreatedSeq ?? 0,
            syncGroupsSeq: raw.syncGroupsSeq ?? 0,
            syncGroups: [...raw.syncGroups],
            updatedSeq: raw.updatedSeq,
          },
        });
      }
    }

    // Also include any live rows in the engine not in _dirtyKeys (e.g. when R2 has not flushed).
    const models = model ? [model] : Object.keys(this.schema.models);
    for (const m of models) {
      for (const item of this._engine.scanModel(m)) {
        const compound = `${item.key.model}\x1f${item.key.id}`;
        if (seen.has(compound)) continue;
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

  /** Look up one authoritative row directly (used by partition migration handoffs). */
  getAuthoritativeRow(model: string, id: string): RowState | null {
    return this._engine.get(model, id);
  }

  r2Prefix(): string {
    return this.partitionId
      ? `workspaces/${this.workspaceId}/partitions/${encodeURIComponent(this.partitionId)}`
      : `workspaces/${this.workspaceId}`;
  }

  segmentR2Key(segId: string): string {
    return `${this.r2Prefix()}/segments/${segId}.sbseg`;
  }

  manifestR2Key(): string {
    return `${this.r2Prefix()}/manifest.json`;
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

function buildFullRowSyncOp(
  model: string,
  id: string,
  row: RowState,
  syncGroups: string[],
  scalarKind: "put" | "patch",
): MutationOp | null {
  const scalarFields: Record<string, ScalarValue> = {};
  const crdtOps: MutationOp[] = [];
  for (const [name, fv] of Object.entries(row.fields)) {
    if (fv.kind === "scalar") {
      scalarFields[name] = fv.value;
    } else if (fv.kind === "crdt") {
      const updates = fv.value.updates;
      const checkpoint = fv.value.checkpoint;
      if (checkpoint && checkpoint.byteLength > 0) {
        crdtOps.push({
          op: "crdtUpdate",
          model,
          id,
          field: name,
          update: new Uint8Array(checkpoint),
          ...(syncGroups.length > 0 ? { syncGroups: [...syncGroups] } : {}),
        });
      }
      for (const u of updates) {
        crdtOps.push({
          op: "crdtUpdate",
          model,
          id,
          field: name,
          update: new Uint8Array(u.bytes),
          ...(syncGroups.length > 0 ? { syncGroups: [...syncGroups] } : {}),
        });
      }
    }
  }
  const scalarOp: MutationOp =
    scalarKind === "put"
      ? {
          op: "put",
          model,
          id,
          fields: scalarFields,
          syncGroups: [...syncGroups],
        }
      : {
          op: "patch",
          model,
          id,
          fields: scalarFields,
          ...(syncGroups.length > 0 ? { syncGroups: [...syncGroups] } : {}),
        };
  if (crdtOps.length === 0) return scalarOp;
  return {
    op: "batch",
    model,
    id,
    ops: [scalarOp, ...crdtOps],
    ...(syncGroups.length > 0 ? { syncGroups: [...syncGroups] } : {}),
  };
}

function extractOpSyncGroups(op: MutationOp): string[] {
  if ("syncGroups" in op && Array.isArray(op.syncGroups)) {
    return op.syncGroups;
  }
  return [];
}

function withOpSyncGroups(op: MutationOp, groups: string[]): MutationOp {
  if (op.op === "crdtCheckpoint") return op;
  return { ...op, syncGroups: [...groups] };
}

function serializeWalPayload(
  op: MutationOp,
  syncGroups?: string[],
  removedSyncGroups?: string[],
): string {
  if ((syncGroups && syncGroups.length > 0) || (removedSyncGroups && removedSyncGroups.length > 0)) {
    return JSON.stringify({
      __sbEv: 1,
      op: serializeOpValue(op),
      ...(syncGroups && syncGroups.length > 0 ? { syncGroups } : {}),
      ...(removedSyncGroups && removedSyncGroups.length > 0 ? { removedSyncGroups } : {}),
    });
  }
  return serializeOp(op);
}

function deserializeWalPayload(json: string): {
  op: MutationOp;
  syncGroups?: string[];
  removedSyncGroups?: string[];
} {
  const raw = JSON.parse(json) as
    | {
        __sbEv: 1;
        op: MutationOp & { update?: number[]; checkpoint?: number[]; ops?: unknown[] };
        syncGroups?: string[];
        removedSyncGroups?: string[];
      }
    | (MutationOp & { update?: number[]; checkpoint?: number[]; ops?: unknown[] });
  if (raw && typeof raw === "object" && "__sbEv" in raw && raw.__sbEv === 1) {
    return {
      op: deserializeOpValue(raw.op),
      ...(Array.isArray(raw.syncGroups) && raw.syncGroups.length > 0
        ? { syncGroups: raw.syncGroups }
        : {}),
      ...(Array.isArray(raw.removedSyncGroups) && raw.removedSyncGroups.length > 0
        ? { removedSyncGroups: raw.removedSyncGroups }
        : {}),
    };
  }
  return { op: deserializeOpValue(raw as MutationOp & { update?: number[]; checkpoint?: number[]; ops?: unknown[] }) };
}

function serializeOpValue(op: MutationOp): unknown {
  if (op.op === "crdtUpdate") {
    return { ...op, update: Array.from(op.update) };
  }
  if (op.op === "crdtCheckpoint") {
    return { ...op, checkpoint: Array.from(op.checkpoint) };
  }
  if (op.op === "batch") {
    return { ...op, ops: op.ops.map(serializeOpValue) };
  }
  return op;
}

function serializeOp(op: MutationOp): string {
  return JSON.stringify(serializeOpValue(op));
}

function deserializeOpValue(raw: MutationOp & { update?: number[]; checkpoint?: number[]; ops?: unknown[] }): MutationOp {
  if (raw.op === "crdtUpdate" && Array.isArray(raw.update)) {
    return { ...raw, update: new Uint8Array(raw.update) };
  }
  if (raw.op === "crdtCheckpoint" && Array.isArray(raw.checkpoint)) {
    return { ...raw, checkpoint: new Uint8Array(raw.checkpoint) };
  }
  if (raw.op === "batch" && Array.isArray(raw.ops)) {
    return {
      ...raw,
      ops: raw.ops.map((inner) =>
        deserializeOpValue(inner as MutationOp & { update?: number[]; checkpoint?: number[]; ops?: unknown[] }),
      ),
    };
  }
  return raw;
}

function deserializeOp(json: string): MutationOp {
  const raw = JSON.parse(json) as MutationOp & { update?: number[]; checkpoint?: number[]; ops?: unknown[] };
  return deserializeOpValue(raw);
}

function estimateOpBytes(op: MutationOp): number {
  if (op.op === "crdtUpdate") return op.update.byteLength + 128;
  if (op.op === "crdtCheckpoint") return op.checkpoint.byteLength + 128;
  if (op.op === "batch") return op.ops.reduce((acc, inner) => acc + estimateOpBytes(inner), 64);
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
    let maxFoldedSeq = entry.value.checkpointCoveredSeq ?? 0;
    for (const u of entry.value.updates) {
      parts.push(u.bytes);
      if (u.seq > maxFoldedSeq) maxFoldedSeq = u.seq;
    }
    const merged = merge(parts);
    nextFields[fieldName] = {
      seq: entry.seq,
      kind: "crdt",
      value: { checkpoint: merged, checkpointCoveredSeq: maxFoldedSeq, updates: [] },
    };
    mutated = true;
  }
  return mutated ? { ...row, fields: nextFields } : row;
}
