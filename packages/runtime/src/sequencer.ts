import {
  type CommandDefinition,
  type CommittedEvent,
  type DeclarativeMigration,
  type MigrationRegistry,
  type PendingMutation,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type SchemaMigration,
  type ServerBatch,
  generateId,
  isRowDeleted,
  toMigrationRegistry,
} from "@syncbase/client";
import { RustEngine } from "./rust-engine.ts";
import { EdgeSegmentReader } from "./compactor.ts";
import { OutboxRunner, type OutboxHost, type OutboxTransaction } from "./outbox-runner.ts";
import { encodeTuple, expiredReceipts, fingerprint, LeaseLostError, OutboxStage, type OutboxOptions, type OutboxWalOp, type ReceiptRetention,
  type StoredJob, type WorkspaceCommand } from "./outbox.ts";
import { fullTextLength } from "./row-merge.ts";
import {
  type R2BucketLike,
  type SegmentCodec,
  type SegmentMeta,
  type SqlStorageLike,
  type WorkspaceManifest,
} from "./bindings.ts";
import {
  type BeforeWriteHook,
  type CommitBatchEntry,
  type CommitPipelineContext,
  type ServerCommandDefinition,
  type RowEviction,
  type SyncbaseMetricEvent,
  mutationOpRowKeys,
  planTransaction,
} from "./commit-pipeline.ts";
import { type CrdtMergeFn, compactRowCrdtFields } from "./crdt-row-compaction.ts";
import { WalFencedError, mapWithConcurrency } from "./epoch-wal.ts";
import {
  DoSqliteWalStore,
  type CommandReceipt,
  type TransactionSnapshot,
  type FanoutBus,
  OutputGate,
  type WalBatch,
  type WalStore,
  eventClientIds,
} from "./host-adapters.ts";
import {
  CompactionCheckpoint,
  hasExpiredCheckpoints,
  reclaimExpiredCheckpoints,
  withCheckpoints,
} from "./checkpoints.ts";
import {
  DEFAULT_L0_FAN_IN,
  type LeveledCompactionOptions,
  type LeveledCompactionResult,
  type OrphanSweepOptions,
  type OrphanSweepResult,
  sweepOrphans,
} from "./leveled-compaction.ts";
import {
  DEFAULT_CHECKPOINT_LIFETIME_MS,
  DEFAULT_MAX_SYNC_GROUPS_PER_SEGMENT,
  DEFAULT_TOMBSTONE_RETENTION_MS,
  type ManifestV2,
  MemoryLevelsManifestCache,
  ObjectManifestStore,
  type ResolvedManifest,
  capSyncGroups,
  emptyManifestV2,
  levelsManifestKeys,
  recordSeqCheckpoint,
  manifestFlatView,
  resolveAllSegments,
  segmentObjectKey,
  sortLevelSegments,
  toManifestV2,
  uniqueObjectId,
  writeLevelsManifest,
} from "./manifest-v2.ts";
import {
  type KeyPrefixMode,
  type ObjectStoreLike,
  type SegmentBlockCache,
  objectStoreAsR2Bucket,
  workspaceStoragePrefix,
  wrapR2Bucket,
} from "./object-store.ts";
import {
  DeltaFold,
  catchUpFromPacks,
  encodeDeltaPack,
  estimateEventBytes,
  packObjectKey,
  visibleSegmentBytes,
} from "./pack.ts";
import { RowSource, encodeDedupRow, isSystemModel, rowKeyBounds, segmentFooterLoc } from "./row-source.ts";
import {
  type IndexCompactionResult,
  type IndexCompactionStepOptions,
  indexCompactionOptionsJson,
  indexNeedsReindex,
} from "./index-compaction.ts";
import {
  IndexLevelsCache,
  type IndexTailRow,
  type IndexUpdate,
  type SyncbaseIndexWasm,
  type TailSnapshot,
  applyIndexUpdate,
  consolidateIndex,
  putIndexFile,
} from "./search-index.ts";
import {
  type SyncbaseServerWasmModule,
  createWasmSegmentCodec,
  loadDefaultWasmModule,
} from "./wasm-codec.ts";
import {
  type CompactStepOptions,
  type CompactStepResult,
  WorkspaceCompactor,
} from "./workspace-compactor.ts";

export { type CrdtMergeFn, compactRowCrdtFields } from "./crdt-row-compaction.ts";

export type {
  BeforeWriteHook,
  CommitBatchEntry,
  RowEviction,
  SyncbaseMetricEvent,
  WriteHookContext,
} from "./commit-pipeline.ts";

export interface FanoutTarget {
  broadcastDelta(
    batch: ServerBatch,
    eventSubHashes: Record<number, number[]>,
    evictionsBySeq?: Record<number, RowEviction[]>,
  ): Promise<void>;
}


export type FlushMode = "inline" | "background" | "alarm";
export type FanoutMode = "inline" | "background";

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

export interface WorkspaceSequencerOptions extends ReceiptRetention {
  storagePrefix?: string;
  onDurableEvents?(events: CommittedEvent[]): void;
  scopeKey?: string;
  scopeAcl?: () => NonNullable<CommitPipelineContext["scopeAcl"]>;
  isFenced?: () => boolean;
  onCommittedInSqlTx?: (sql: SqlStorageLike, events: CommittedEvent[]) => void;
  workspaceId: string;
  /** Optional partition ID when sharding a workspace across multiple Sequencer DOs. */
  partitionId?: string;
  schema: SchemaDescriptor;
  sql?: SqlStorageLike;
  /** Segment storage. Optional when `objectStore` is given. */
  r2?: R2BucketLike;
  /**
   * Conditional-write object store (`MemoryObjectStore`, `S3ObjectStore`,
   * `wrapR2Bucket(env.BUCKET)`, ...). When omitted, `r2` is wrapped with
   * `wrapR2Bucket`.
   */
  objectStore?: ObjectStoreLike;
  /** `"plain"` (default) or `"hashed"` object key prefixes (`workspaceStoragePrefix`). */
  keyPrefixMode?: KeyPrefixMode;
  /**
   * Write an immutable delta pack (`packs/<lastSeq>-<firstSeq>.sbpack`) at
   * every consolidation, before the WAL is trimmed, and serve `readDelta`
   * from packs for a client behind the hot WAL (default: `true`).
   */
  deltaPacks?: boolean;
  /**
   * Catch-up cutoff: serve a far-behind client from packs while
   * `packBytes + walBytes <= visibleSegmentBytes * catchUpFactor`
   * (default 1.0), and tell it to re-bootstrap otherwise.
   */
  catchUpFactor?: number;
  /**
   * Consolidate once the hot WAL holds about this many bytes, alongside
   * `flushThresholdEvents` (default: 256 KB; 0 turns it off).
   */
  flushThresholdBytes?: number;
  /**
   * Run leveled compaction after a consolidation leaves `l0FanIn` (default 8)
   * or more `l0` segments. `true` uses the default options.
   *
   * It runs in a `WorkspaceCompactor` of this sequencer, fenced by
   * `manifest.compactorEpoch`. Leave it off to compact elsewhere (another
   * process, worker or Durable Object running its own `WorkspaceCompactor`
   * on the same store): the sequencer picks up what that compactor swaps in.
   * When another compactor claims the workspace while this is on, the
   * sequencer stops compacting on its own.
   */
  autoCompaction?: LeveledCompactionOptions | boolean;
  /**
   * Options of the search index's compaction over tiered runs (RFC 0003
   * section 6.3), run by the same trigger as row compaction
   * (`autoCompaction`) and by `compactLeveled()`. Defaults: `fanIn` 8,
   * 16 MB files.
   */
  indexCompaction?: IndexCompactionStepOptions;
  /**
   * How long delete markers stay in segments (default 30 days). Every
   * consolidation records a `{ seq, atMs }` checkpoint in the manifest and
   * raises `tombstoneWatermark` to the newest checkpoint older than this;
   * bottom-level compaction then drops the tombstones at or below it. `0`
   * drops them as soon as they reach the bottom level; `null` or `Infinity`
   * never advances the watermark. Delta packs keep every delete event, so
   * catch-up is unaffected; a client that merges a bootstrap into rows it
   * kept for longer than this can keep a row deleted in the meantime.
   */
  tombstoneRetentionMs?: number | null;
  /**
   * How long the objects a compaction replaced (segments, index files, levels
   * objects) stay in the store (default 15 minutes), so a reader that loaded
   * `manifest.json` before the compaction still finds them. The compaction
   * pins them with a checkpoint in the manifest; once it expired, the next
   * compaction or `sweepOrphans` removes it and deletes them. `0` deletes
   * them right after the swap: a concurrent read then starts over on the new
   * manifest. Must exceed the longest read plus the clock skew between hosts.
   */
  checkpointLifetimeMs?: number;
  /** Cap of a segment's `syncGroups` list (default 64); above it the list is omitted. */
  maxSyncGroupsPerSegment?: number;
  /** Segment codec (default: the WASM codec of `wasm`). Must be a WASM codec: the server writes the search index. */
  segmentCodec?: SegmentCodec;
  /**
   * The `syncbase-wasm` module. Optional in Bun and Node, where it is loaded
   * on first use; required where it cannot be (Cloudflare Workers:
   * `initSyncbaseWasmSync`).
   */
  wasm?: SyncbaseServerWasmModule;
  /** Explicit hot engine (default: a rows-only `RustEngine`). */
  engine?: RustEngine;
  commands?: CommandDefinition<any>[];
  serverCommands?: ServerCommandDefinition<any>[];
  outbox?: OutboxOptions;
  outboxHost?: OutboxHost;
  /** Keep receipts for commands even without server commands or an outbox. */
  durableReceipts?: boolean;
  policies?: CommitPipelineContext["policies"];
  resolvePartition?: CommitPipelineContext["resolvePartition"];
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
  /** Cache for immutable segment footers and data blocks. */
  blockCache?: SegmentBlockCache;
  /** Rows kept in the `RowSource` LRU (default 2 000). */
  rowCacheSize?: number;
  /**
   * Once more than this many rows are loaded, flushed rows are evicted from
   * memory after an L0 flush (default 20 000; needs an engine with `evictRows`).
   */
  maxLoadedRows?: number;
  /**
   * Hot WAL of a multi-node owner (`ObjectEpochWalStore`, `FollowerWalStore`),
   * replacing the default `DoSqliteWalStore`. `sql` is not used. A commit is
   * acknowledged and fanned out only once `append` resolved for it and every
   * earlier batch (see `speculativeRelay`). On wake the sequencer calls
   * `recover`, makes what it returns durable in a segment and a pack, and only
   * then raises `manifest.epoch` to `ownerEpoch`, in that one manifest swap.
   */
  walStore?: WalStore;
  /** Owner epoch from `own.json` (default 0). Must be > 0 for a fenced `walStore`. */
  ownerEpoch?: number;
  /**
   * With `walStore`: fan a committed batch out at once, stamped with
   * `durableSeq`, and follow up with a watermark batch when its WAL append
   * lands (RFC 0002 section 8.1). Default false: hold everything until durable.
   */
  speculativeRelay?: boolean;
  /** Committed batches are also published here, for fan-out shards in other processes. */
  fanoutBus?: FanoutBus;
  /** A newer owner fenced this one. The sequencer accepts nothing more; the host must drop it. */
  onFenced?: () => void;
}

/** Entries of `WorkspaceSequencer._tailChanges` kept at most. */
const MAX_TAIL_CHANGES = 1 << 16;

/** A row whose tail state may have changed (`WorkspaceSequencer._tailChanges`). */
interface TailChange {
  rev: number;
  /** The event's seq; 0 for a hydration or an eviction. */
  seq: number;
  /** `model\x1fid`. */
  key: string;
}

/** A tail read (`readTail`, `readDurableTail`) of one model, and what it was read at. */
interface TailMemo {
  stamp: string;
  tails: Record<string, TailSnapshot>;
  generation: number;
  flushedSeq: number;
  /** `_tailRev` and `_durableSeq` when read. */
  rev: number;
  durableSeq: number;
  /** The rows of `tails`, by `model\x1fid`. */
  byKey: Map<string, IndexTailRow>;
}

class RecoveryRootChanged extends Error {}

function recoveryChanged(a: ManifestV2, b: ManifestV2) {
  return a.formatVersion !== b.formatVersion || a.epoch !== b.epoch || a.flushedSeq !== b.flushedSeq ||
    a.flushedCommitPosition !== b.flushedCommitPosition || a.txStateSnapshotKey !== b.txStateSnapshotKey;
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
  private readonly _objectStore: ObjectStoreLike;
  private readonly _keyPrefixMode: KeyPrefixMode;
  private readonly _deltaPacks: boolean;
  private readonly _catchUpFactor: number;
  private readonly _flushThresholdBytes: number;
  private readonly _autoCompaction: LeveledCompactionOptions | null;
  private readonly _indexCompaction: IndexCompactionStepOptions;
  /** Fingerprint of `schema` + `schemaVersion` (RFC 0003 reindex), once the WASM codec is known. */
  private _indexFingerprint: string | null = null;
  private _lastIndexCompaction: IndexCompactionResult[] = [];
  private readonly _tombstoneRetentionMs: number | null;
  private readonly _checkpointLifetimeMs: number;
  private readonly _maxSyncGroupsPerSegment: number;
  /** Root last read from or written to `manifest.json`, and its etag (`null`: not created yet). */
  private _root: ManifestV2 | null = null;
  private _rootEtag: string | null = null;
  /** `_root` with its segments resolved, as `readResolvedManifest` returns it (one object per root). */
  private _resolvedRoot: ResolvedManifest | null = null;
  private readonly _levelsCache = new MemoryLevelsManifestCache();
  /** Parsed index levels objects (immutable); compaction writes through it. */
  private readonly _indexLevelsCache = new IndexLevelsCache();
  /** Serializes root swaps and reloads, so a reload never overwrites a newer root. */
  private _manifestLock: Promise<unknown> = Promise.resolve();
  private _compaction: Promise<unknown> | null = null;
  /** Runs this sequencer's compactions under its own `manifest.compactorEpoch` (created on first use). */
  private _compactor: WorkspaceCompactor | null = null;
  /** Estimated bytes of `_wal` (tracked only when something uses it). */
  private _walBytes = 0;
  private readonly _commands: CommandDefinition<any>[];
  private readonly _commandMap = new Map<string, CommandDefinition<any>>();
  private _codec!: SegmentCodec;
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
  private _engine!: RustEngine;

  private readonly _blockCache?: SegmentBlockCache;
  private readonly _rowCacheSize: number;
  private readonly _maxLoadedRows: number;
  private readonly _walStore?: DoSqliteWalStore;
  /** Multi-node hot WAL (`walStore` option). When set, `_sql` and `_walStore` are unset. */
  private readonly _extWal?: WalStore;
  private readonly _ownerEpoch: number;
  private readonly _speculativeRelay: boolean;
  private readonly _fanoutBus?: FanoutBus;
  private readonly _onFenced?: () => void;
  private readonly _gate: OutputGate;
  /** Everything `<= _durableSeq` is in the external WAL or in segments. */
  private _durableSeq = 0;
  /**
   * With `walStore`: for each row events above `_durableSeq` changed, the row
   * as it was before each of them, in seq order (`row` only when it was in
   * the tail then), until that event is durable. `readDurableTail` shows the
   * first one above `_durableSeq`.
   */
  private readonly _preImages = new Map<string, Array<{ seq: number; inTail: boolean; row: RowState | null }>>();
  private _nextBatchNum = 1;
  private _commitPosition = 0;
  /** In commit order. */
  private readonly _receipts = new Map<string, CommandReceipt>();
  /** Commands up to this seq left only a dedup entry (null: the source keeps no receipts yet). */
  private _receiptsFrom: number | null = null;
  private readonly _jobs = new Map<string, StoredJob>();
  readonly outboxRunner: OutboxRunner;
  private _outboxDirtyGen = 0;
  private _flushedOutboxGen = 0;
  private get privateDirty() { return this.receiptsDirty || this._outboxDirtyGen !== this._flushedOutboxGen; }
  private _receiptGen = 0;
  private _flushedReceiptGen = 0;
  private get receiptsDirty() { return this._receiptGen !== this._flushedReceiptGen; }
  get commitPosition() { return this._commitPosition; }
  private get usesReceipts() {
    return !!(this.options.outbox || this.options.serverCommands?.length || this.options.durableReceipts ||
      this._receiptsFrom !== null || this._root?.formatVersion === 4);
  }
  /** Set once an append failed or was fenced: memory is ahead of the WAL and nothing more is accepted. */
  private _walBroken: unknown = null;
  private _fencedNotified = false;
  /** Serializes planning (and durable snapshots) so WAL batches are contiguous in seq. */
  private _commitLock: Promise<void> = Promise.resolve();
  private _watermarkQueued = false;
  private _busTail: Promise<unknown> = Promise.resolve();
  /** Point lookups into segments plus cold `__sb_dedup` checks. */
  private _rowSource?: RowSource;
  /** Keys whose segment state is merged into the engine. */
  private readonly _loadedKeys = new Set<string>();
  private _commitsInFlight = 0;
  private readonly _commitCtx: CommitPipelineContext;

  private _manifest: WorkspaceManifest;
  private _wal: CommittedEvent[] = [];
  private _dirtyKeys = new Set<string>();
  /** Keys of the consolidation in flight: not dirty any more, not in a segment yet. */
  private _flushingKeys: ReadonlySet<string> | null = null;
  /** Set from a consolidation's manifest swap until its rows' bases are updated (see `readTail`). */
  private _publishing: Promise<void> | null = null;
  /** Bumped whenever a consolidation finished publishing: flushed document ids changed. */
  private _tailGeneration = 0;
  /** Writes to the engine (events applied, rows hydrated or evicted): part of `tailStamp`. */
  private _engineWrites = 0;
  /** `readTail` per model, valid while `tailStamp()` is the one it was read at. */
  private readonly _tailMemo = new Map<string, TailMemo>();
  /** `readDurableTail` per model, valid while `durableTailStamp()` is the one it was read at. */
  private readonly _durableTailMemo = new Map<string, TailMemo>();
  /**
   * Rows whose tail state may have changed, oldest first: `rev` numbers the entries, `seq` is
   * the event's (0 for a hydration or an eviction). A memo of one tail generation brings itself
   * up to date by reading again only the rows entered after it (`readDurableTail`: the rows of
   * events that became durable since, and of later hydrations and evictions).
   */
  private _tailChanges: TailChange[] = [];
  private _tailRev = 0;
  /** Largest `rev` and `seq` of the entries dropped from `_tailChanges`: older memos read the whole tail. */
  private _tailChangesDropped = { rev: 0, seq: 0 };
  /** Full-text lengths of the flushed versions under tail rows, by row and document id; of one `_tailGeneration`. */
  private _flushedLens = { generation: -1, byKey: new Map<string, { docId: number | null; lens: Record<string, number> }>() };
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

  constructor(private readonly options: WorkspaceSequencerOptions) {
    this.workspaceId = options.workspaceId;
    this.partitionId = options.partitionId;
    this.schema = options.schema;
    this.schemaVersion = Math.max(1, options.schemaVersion ?? 1);
    this.minClientSchemaVersion = Math.max(
      1,
      Math.min(this.schemaVersion, options.minClientSchemaVersion ?? 1),
    );
    this.migrations = toMigrationRegistry(options.migrations);
    this._extWal = options.walStore;
    this._ownerEpoch = Math.max(0, options.ownerEpoch ?? 0);
    this._speculativeRelay = options.walStore !== undefined && options.speculativeRelay === true;
    if (options.speculativeRelay && this.usesReceipts) throw new Error("speculativeRelay is incompatible with durable commands");
    if (this.usesReceipts && !options.sql && !this._extWal) throw new Error("durable commands require SQLite or a WAL store");
    this._fanoutBus = options.fanoutBus;
    this._onFenced = options.onFenced;
    this._gate = new OutputGate({ speculativeRelay: this._speculativeRelay });
    this._sql = options.walStore ? undefined : options.sql;
    this._deltaPacks = options.deltaPacks ?? true;
    const objectStore =
      options.objectStore ?? (options.r2 ? wrapR2Bucket(options.r2) : undefined);
    if (!objectStore) {
      throw new Error("WorkspaceSequencer: pass `objectStore` or `r2`");
    }
    this._objectStore = objectStore;
    const r2 = options.r2 ?? objectStoreAsR2Bucket(objectStore);
    this._r2 = r2;
    let reader: EdgeSegmentReader | undefined;
    this.outboxRunner = new OutboxRunner({ workspaceId: this.workspaceId, scopeKey: options.scopeKey, jobs: this._jobs,
      transact: tx => this.commitOutbox(tx), snapshot: fn => this.withDurableSnapshot(fn), waitUntil: options.waitUntil,
      getRow: (model, id) => this.getAuthoritativeRow(model, id),
      query: spec => {
        reader ??= new EdgeSegmentReader(r2, this._codec, { storagePrefix: this.r2Prefix(), schemaVersion: this.schemaVersion });
        return reader.readDeclarativeQuery({ workspaceId: this.workspaceId, schema: this.schema, spec, syncGroups: undefined,
          tail: async model => ({ "": (await this.readDurableTail(model))[this.partitionId ?? ""]! }) });
      },
    }, options.outbox, options.outboxHost);
    this._keyPrefixMode = options.keyPrefixMode ?? "plain";
    this._catchUpFactor = options.catchUpFactor ?? 1.0;
    this._flushThresholdBytes = Math.max(0, options.flushThresholdBytes ?? 256 * 1024);
    this._autoCompaction = options.autoCompaction
      ? options.autoCompaction === true
        ? {}
        : options.autoCompaction
      : null;
    this._indexCompaction = options.indexCompaction ?? {};
    this._maxSyncGroupsPerSegment =
      options.maxSyncGroupsPerSegment ?? DEFAULT_MAX_SYNC_GROUPS_PER_SEGMENT;
    this._tombstoneRetentionMs =
      options.tombstoneRetentionMs === undefined ? DEFAULT_TOMBSTONE_RETENTION_MS : options.tombstoneRetentionMs;
    this._checkpointLifetimeMs = Math.max(0, options.checkpointLifetimeMs ?? DEFAULT_CHECKPOINT_LIFETIME_MS);
    this._commands = [...(options.commands ?? [])];
    const codecWasm = (options.segmentCodec as { searchIndex?: unknown } | undefined)?.searchIndex as
      | SyncbaseServerWasmModule
      | undefined;
    const wasm = options.wasm ?? codecWasm;
    if (options.segmentCodec && !codecWasm) {
      throw new Error("WorkspaceSequencer: `segmentCodec` must be a WASM codec (createWasmSegmentCodec)");
    }
    // Without a module here, `ensureInitialized()` loads the default one.
    if (options.segmentCodec) this._codec = options.segmentCodec;
    else if (wasm) this._codec = createWasmSegmentCodec(wasm);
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
    this._onMetric = options.onMetric && (metric => {
      try { options.onMetric!(metric); } catch { /* Metrics cannot affect commits. */ }
    });
    this._blockCache = options.blockCache;
    this._rowCacheSize = options.rowCacheSize ?? 2_000;
    this._maxLoadedRows = options.maxLoadedRows ?? 20_000;
    this._walStore = this._sql
      ? new DoSqliteWalStore(this._sql, { partitionId: options.partitionId })
      : undefined;
    for (const cmd of this._commands) this._commandMap.set(cmd.name, cmd);
    if (options.engine) this.useEngine(options.engine);
    else if (wasm) this.useEngine(new RustEngine(wasm, options.schema));

    this._manifest = {
      generation: 0,
      headSeq: 0,
      flushedSeq: 0,
      tombstoneWatermark: 0,
      schemaVersion: this.schemaVersion,
      segments: [],
      ...(options.partitionId ? { partitionId: options.partitionId } : {}),
    };

    this._commitCtx = {
      authMode: options.scopeKey ? "scope" : "row",
      scopeKey: options.scopeKey,
      get scopeAcl() { return options.scopeAcl?.(); },
      workspaceId: this.workspaceId,
      partitionId: this.partitionId,
      schema: this.schema,
      schemaVersion: this.schemaVersion,
      minClientSchemaVersion: this.minClientSchemaVersion,
      migrations: this.migrations,
      commands: this._commandMap,
      serverCommands: new Map(options.serverCommands?.map(cmd => [cmd.name, cmd])),
      policies: options.policies,
      resolvePartition: options.resolvePartition,
      claimPartition: options.resolvePartition && this.partitionId && !options.scopeKey
        ? this.partitionClaim(this.partitionId) : undefined,
      beforeWrite: this._beforeWrite,
      maxMutationBytes: this._maxMutationBytes,
      maxMutationsPerBatch: this._maxMutationsPerBatch,
      rateLimitPerSec: this._rateLimitPerSec,
      consumeRateToken: (userId) => this.consumeRateToken(userId),
      onMetric: this._onMetric,
      view: {
        headSeq: () => this._manifest.headSeq,
        getRow: (model, id) => this._engine.get(model, id),
        getRawRow: (model, id) => this.rawRow(model, id),
        prefetchRows: (keys) => this.ensureRowsLoaded(keys),
        hasClientEventIds: (ids) => this.hasClientEventIds(ids),
        applyEvent: async (ev) => {
          this.notePreImages([ev]);
          await this.engineWrite(() =>
            this._engine.applyServerBatch({
              events: [ev],
              rejected: [],
              headSeq: ev.seq,
              ...(this.partitionId
                ? { partitionId: this.partitionId, partitionSeqs: { [this.partitionId]: ev.seq } }
                : {}),
            }),
          );
        },
        applyEvents: async (events) => {
          this.notePreImages(events);
          const headSeq = events[events.length - 1]!.seq;
          await this.engineWrite(() =>
            this._engine.applyServerBatch({
              events,
              rejected: [],
              headSeq,
              ...(this.partitionId
                ? { partitionId: this.partitionId, partitionSeqs: { [this.partitionId]: headSeq } }
                : {}),
            }),
          );
        },
        recordCommitted: (ev, clientEventIds) => {
          this._manifest.headSeq = ev.seq;
          this._wal.push(ev);
          if (this._flushThresholdBytes > 0) this._walBytes += estimateEventBytes(ev);
          for (const cid of clientEventIds) {
            this._dedup.set(cid, ev.seq);
            this._rowSource?.recordDedup(cid, ev.seq);
          }
          this.markDirty(ev);
          this._rowSource?.recordCommittedBatch([ev]);
        },
      },
    };
  }

  /** The search index exports of the WASM codec (`undefined` only before initialization). */
  private get searchIndex(): SyncbaseIndexWasm | undefined {
    return (this._codec as { searchIndex?: SyncbaseIndexWasm }).searchIndex;
  }

  private indexFingerprint(wasm: SyncbaseIndexWasm): string {
    this._indexFingerprint ??= wasm.indexSchemaFingerprint(JSON.stringify(this.schema), this.schemaVersion);
    return this._indexFingerprint;
  }

  /** Index steps the last `compactLeveled()` / `compactIndex()` ran. */
  get lastIndexCompaction(): IndexCompactionResult[] {
    return this._lastIndexCompaction;
  }

  /** Row source for lazy segment reads (undefined before initialization). */
  get rowSource(): RowSource | undefined {
    return this._rowSource;
  }

  /** Flushed ids live in `__sb_dedup` segment rows. */
  hasClientEventIds(ids: string[]): boolean | Promise<boolean> {
    if (ids.every(id => this._dedup.has(id))) return true;
    if (!this._rowSource || !this._manifest.flushedSeq) return false;
    return this._rowSource.hasClientEventIds(ids);
  }

  private async committedBeforeReceipts(id: string): Promise<boolean> {
    if (!this._receiptsFrom) return false;
    const seq = this._dedup.get(id) ?? await this._rowSource?.lookupClientEventSeq(id);
    return seq != null && seq <= this._receiptsFrom;
  }

  /** Rows currently merged into the in-memory engine from segments. */
  get loadedRowCount(): number {
    return this._loadedKeys.size;
  }

  private rawRow(model: string, id: string): RowState | null {
    return this._engine.getRawConfirmed
      ? this._engine.getRawConfirmed(model, id)
      : this._engine.get(model, id);
  }

  /** After the event was applied: its rows are in the tail, as of it. */
  private markDirty(ev: CommittedEvent): void {
    const key = `${ev.op.model}\x1f${ev.op.id}`;
    this._dirtyKeys.add(key);
    this.noteTailChange(key, ev.seq);
    if (ev.op.op === "batch") {
      for (const inner of ev.op.ops) {
        const k = `${inner.model}\x1f${inner.id}`;
        this._dirtyKeys.add(k);
        this.noteTailChange(k, ev.seq);
      }
    }
  }

  private noteTailChange(key: string, seq: number): void {
    this._tailChanges.push({ rev: ++this._tailRev, seq, key });
    if (this._tailChanges.length > MAX_TAIL_CHANGES) {
      this.pruneTailChanges();
      // Memos far behind read the whole tail again.
      if (this._tailChanges.length > MAX_TAIL_CHANGES / 2) this.dropTailChanges(this._tailChanges.length - MAX_TAIL_CHANGES / 4);
    }
  }

  /** Drop the entries no memo needs, nor one read now: what later reads cannot see change. */
  private pruneTailChanges(): void {
    let minRev = Infinity;
    // A memo read now needs the events that become durable after it.
    let minSeq = this._extWal ? this._durableSeq : Infinity;
    for (const m of this._tailMemo.values()) minRev = Math.min(minRev, m.rev);
    for (const m of this._durableTailMemo.values()) {
      minRev = Math.min(minRev, m.rev);
      minSeq = Math.min(minSeq, m.durableSeq);
    }
    let n = 0;
    for (const e of this._tailChanges) {
      if (e.rev > minRev || e.seq > minSeq) break;
      n++;
    }
    this.dropTailChanges(n);
  }

  private dropTailChanges(n: number): void {
    if (n <= 0) return;
    const dropped = this._tailChanges.splice(0, n);
    const d = this._tailChangesDropped;
    for (const e of dropped) {
      d.rev = Math.max(d.rev, e.rev);
      d.seq = Math.max(d.seq, e.seq);
    }
  }

  /**
   * Read-through: merge the segment state of `keys` into the engine unless it
   * is there already. Returns nothing (no await needed) when all are loaded.
   */
  private ensureRowsLoaded(keys: readonly RowKey[]): Promise<void> | void {
    if (!this._rowSource) return;
    const missing = keys.filter(
      (key) => !isSystemModel(key.model) && !this._loadedKeys.has(`${key.model}\x1f${key.id}`),
    );
    if (missing.length === 0) return;
    return this.loadRows(this._rowSource, missing);
  }

  private async loadRows(source: RowSource, missing: RowKey[]): Promise<void> {
    const found = await source.getSegmentRows(missing);
    const rows: Array<{ key: RowKey; row: RowState }> = [];
    for (const key of missing) {
      const k = `${key.model}\x1f${key.id}`;
      if (this._loadedKeys.has(k)) continue;
      this._loadedKeys.add(k);
      const row = found.get(k);
      if (row) rows.push({ key, row });
    }
    // `hydrateRows` joins with what the engine holds, so a row that got a WAL
    // event before its segment state arrived still converges.
    if (rows.length === 0) return;
    try {
      await this.engineWrite(() => this._engine.hydrateRows(rows));
    } finally {
      // Once written: a tail read in between must not pass for one after it.
      for (const { key } of rows) this.noteTailChange(`${key.model}\x1f${key.id}`, 0);
    }
  }

  /**
   * Read-through: drop flushed rows from memory once more than `maxLoadedRows`
   * are loaded. Only rows that are not dirty are dropped (their state is in
   * segments), and never while a commit is between reading and applying.
   */
  private evictColdRows(): void {
    if (!this._rowSource || this._commitsInFlight > 0) return;
    if (this._loadedKeys.size <= this._maxLoadedRows || !this._engine.evictRows) return;
    const evict: RowKey[] = [];
    let excess = this._loadedKeys.size - this._maxLoadedRows;
    for (const k of this._loadedKeys) {
      if (excess <= 0) break;
      if (this._dirtyKeys.has(k)) continue;
      const [model, id] = k.split("\x1f") as [string, string];
      evict.push({ model, id });
      excess--;
    }
    if (evict.length === 0) return;
    for (const key of evict) {
      const k = `${key.model}\x1f${key.id}`;
      this._loadedKeys.delete(k);
      // Not dirty, but maybe in the consolidation in flight.
      if (this._flushingKeys?.has(k)) this.noteTailChange(k, 0);
    }
    this._engine.evictRows(evict);
    this._engineWrites++;
  }

  /**
   * Run a write to the engine. `tailStamp` changes once it ran (also when it
   * failed part way), never before: a tail read meanwhile must not pass for
   * one read after the write.
   */
  private async engineWrite<T>(write: () => T | Promise<T>): Promise<T> {
    try {
      return await write();
    } finally {
      this._engineWrites++;
    }
  }

  /** Initialize DO SQLite tables (idempotent) and restore manifest + hot WAL. */
  async ensureInitialized(): Promise<void> {
    this.assertWalHealthy();
    const cur = this._init;
    if (cur.status === "ready") return;
    if (cur.status === "initializing") return cur.promise;
    const promise = this.restoreFromStorage().then(
      () => {
        this._init = { status: "ready" };
        if (this._jobs.size && !this.options.outboxHost?.manualStart) this.outboxRunner.changed();
      },
      (err: unknown) => {
        this._init = { status: "uninitialized" };
        throw err;
      },
    );
    this._init = { status: "initializing", promise };
    return promise;
  }

  /** Active hot engine backing this sequencer. */
  get engineBackend(): "wasm" | "custom" {
    return this._engine instanceof RustEngine ? "wasm" : "custom";
  }

  private useEngine(engine: RustEngine): void {
    this._engine = engine;
    // The hot engine serves point reads and key scans; queries run on the
    // index reader over the tail, so it keeps no postings (RFC 0003 9.7).
    engine.setRowsOnly(true);
    // Its durable state is the sequencer's WAL and the segments: it keeps no log of its own.
    engine.setUnlogged(true);
    for (const cmd of this._commands) engine.registerCommand(cmd);
  }

  private async restoreFromStorage(): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.restoreOnce();
      } catch (error) {
        if (!(error instanceof RecoveryRootChanged) || attempt >= 15) throw error;
        // A predecessor flushed while we sealed its WAL. Neither the staged
        // tail nor its cached row bases belong to the next recovery cut.
        const wasm = this._engine.wasmModule;
        this._engine.raw.free?.();
        this.useEngine(new RustEngine(wasm, this.schema));
        this._loadedKeys.clear();
        this._dedup.clear();
        this._manifest.headSeq = this._manifest.flushedSeq = this._durableSeq = 0;
      }
    }
  }

  private async restoreOnce(): Promise<void> {
    if (!this._engine || !this._codec) {
      const wasm = await loadDefaultWasmModule();
      if (!this._engine) this.useEngine(new RustEngine(wasm, this.schema));
      this._codec ??= createWasmSegmentCodec(wasm);
    }

    this._rowSource = new RowSource({
      store: this._r2,
      codec: this._codec,
      segments: () => this._manifest.segments,
      segmentKey: (id) => this.segmentR2Key(id),
      blockCache: this._blockCache,
      maxCachedRows: this._rowCacheSize,
      schemaVersion: this.schemaVersion,
      // A compaction outside this process may have replaced the segment list.
      onSegmentMissing: () => {
        if (this._extWal && this._init.status === "initializing") throw new RecoveryRootChanged();
        return this.refreshManifest();
      },
      migrateRows: (rows, fromVersion) =>
        this.migrations.canMigrate(fromVersion, this.schemaVersion)
          ? this.migrations.migrateRows(rows, fromVersion, this.schemaVersion)
          : rows,
    });

    if (this._sql && this._walStore) {
      this._sql.exec(`
        CREATE TABLE IF NOT EXISTS sb_manifest (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          json TEXT NOT NULL
        );
      `);
      this._walStore.ensureSchema();

      const [saved] = this._sql.exec<{ json: string | null; walHead: number }>(
        "SELECT (SELECT json FROM sb_manifest WHERE id = 1) AS json, COALESCE(MAX(seq), 0) AS walHead FROM sb_wal",
      ).toArray();
      if (saved?.json) {
        this._manifest = JSON.parse(saved.json) as WorkspaceManifest;
        this._nextSegmentNum = this._manifest.generation + this._manifest.segments.length + 1;
      }
      // Older owners could publish stale maintenance counters after a durable commit.
      if (saved && saved.walHead > this._manifest.headSeq) {
        this._manifest.headSeq = saved.walHead;
        this.persistManifestToSql();
      }
      // The segment list comes from the object store, before anything reads it.
      await this.restoreRootFromStore();
      ({ commitPosition: this._commitPosition, receiptsFrom: this._receiptsFrom } =
        this._walStore.openSource(this.workspaceId, this.options.scopeKey, this._manifest.headSeq, this.usesReceipts));
      for (const receipt of this._walStore.readReceipts()) this._receipts.set(receipt.key, receipt);
      for (const job of this._walStore.readOutbox()) this.setOutboxJob(job);

      for (const d of this._walStore.readDedup()) {
        this._dedup.set(d.clientEventId, d.seq);
        this._rowSource.recordDedup(d.clientEventId, d.seq);
      }

      for (const ev of this._walStore.readEvents()) {
        this._wal.push(ev);
        this.markDirty(ev);
      }
      if (this._flushThresholdBytes > 0) this._walBytes = this.sumWalBytes();
      if (this._wal.length > 0) {
        // The WAL folds over the segment state of just the rows it touches.
        const touched: RowKey[] = [];
        for (const compound of this._dirtyKeys) {
          const [model, id] = compound.split("\x1f") as [string, string];
          touched.push({ model, id });
        }
        await this.ensureRowsLoaded(touched);
        await this.engineWrite(() =>
          this._engine.applyServerBatch({ events: this._wal, rejected: [], headSeq: this._manifest.headSeq }),
        );
      }
    } else {
      await this.restoreRootFromStore();
      if (this._extWal) {
        await this.recoverExternalWal(this._extWal);
      }
    }
  }

  /**
   * Multi-node wake. `recover` seals the WAL of every earlier epoch and
   * returns the batches the manifest does not cover yet. They are consolidated
   * into a segment and a pack in the same manifest swap that raises
   * `manifest.epoch` to this owner's epoch: later recoveries only look at
   * epochs `>= manifest.epoch`, so the epoch must never be raised first.
   */
  private async recoverExternalWal(wal: WalStore): Promise<void> {
    const root = this._root!;
    const epoch = this._ownerEpoch;
    if (epoch > 0 && root.epoch > epoch) {
      this.failWal(new WalFencedError(`manifest epoch ${root.epoch} is ahead of owner epoch ${epoch}`));
      throw this._walBroken;
    }
    const flushedSeq = root.flushedSeq;
    if (this.usesReceipts && this._speculativeRelay) throw new Error("speculativeRelay is incompatible with v4");
    this._commitPosition = root.flushedCommitPosition ?? flushedSeq;
    this._receiptsFrom = root.receiptsFrom ?? null;
    this._receipts.clear();
    this._jobs.clear();
    this._flushedOutboxGen = this._outboxDirtyGen;
    this._flushedReceiptGen = this._receiptGen;
    if (root.txStateSnapshotKey) {
      const obj = await this._objectStore!.get(root.txStateSnapshotKey);
      if (!obj || obj === "not-modified") throw new Error("missing transaction snapshot");
      const state: TransactionSnapshot = JSON.parse(await obj.text());
      if (state.commitPosition !== this._commitPosition) throw new Error("transaction snapshot cut mismatch");
      for (const receipt of state.receipts) this._receipts.set(receipt.key, receipt);
      for (const job of state.outbox ?? []) this.setOutboxJob(job);
    }
    this._manifest.flushedSeq = Math.max(this._manifest.flushedSeq, flushedSeq);
    let batches: WalBatch[];
    try {
      batches = await wal.recover(epoch, root.epoch, flushedSeq, root.flushedCommitPosition);
      if (root.formatVersion === 3 && batches.some(b => b.formatVersion === 4)) throw new Error("v4 WAL without v4 manifest");
    } catch (err) {
      if (err instanceof WalFencedError) this.failWal(err);
      else {
        // A trim can also look like a gap before we reach the takeover CAS.
        const latest = await this._manifestStore.load();
        if (latest && recoveryChanged(root, latest.manifest)) throw new RecoveryRootChanged();
      }
      throw err;
    }
    // A retry of this wake starts from a clean hot tail.
    this._preImages.clear();
    this._wal = [];
    this._dirtyKeys.clear();
    // Memos of the tail before do not carry over.
    this._tailGeneration++;
    this._nextBatchNum = wal.nextSlot?.(epoch) ?? 1;
    for (const b of batches) {
      this._commitPosition = b.commitPosition ?? b.lastSeq;
      for (const receipt of b.receipts ?? []) {
        if (this._receipts.has(receipt.key)) throw new Error("duplicate durable receipt");
        this._receipts.set(receipt.key, receipt);
        this._receiptGen++;
      }
      if (b.outboxOps) this.applyOutbox(b.outboxOps);
      if (b.epoch === epoch && b.batchNum >= this._nextBatchNum) this._nextBatchNum = b.batchNum + 1;
      for (const ev of b.events) {
        if (ev.seq <= Math.max(flushedSeq, this._wal[this._wal.length - 1]?.seq ?? 0)) continue;
        this._wal.push(ev);
        this.markDirty(ev);
        for (const cid of eventClientIds(ev)) {
          this._dedup.set(cid, ev.seq);
          this._rowSource?.recordDedup(cid, ev.seq);
        }
      }
    }
    if (this._wal.length > 0) {
      this._manifest.headSeq = Math.max(this._manifest.headSeq, this._wal[this._wal.length - 1]!.seq);
      const touched: RowKey[] = [];
      for (const compound of this._dirtyKeys) {
        const [model, id] = compound.split("\x1f") as [string, string];
        touched.push({ model, id });
      }
      await this.ensureRowsLoaded(touched);
      await this.engineWrite(() =>
        this._engine.applyServerBatch({ events: this._wal, rejected: [], headSeq: this._manifest.headSeq }),
      );
      this._rowSource?.recordCommittedBatch(this._wal);
    }
    if (this._flushThresholdBytes > 0) this._walBytes = this.sumWalBytes();
    this._durableSeq = this._manifest.headSeq;

    const migrate = root.formatVersion === 3 && this.usesReceipts;
    if (epoch > root.epoch || migrate) {
      if (this._dirtyKeys.size || this.privateDirty) await this.performFlushL0ToR2(true);
      // The last legacy tail must be consolidated and trimmed under v3 semantics.
      await this.withManifestLock(() => this.swapRoot(current => {
        if (migrate && current.formatVersion === 3) {
          return { ...current, epoch, formatVersion: 4, flushedCommitPosition: current.flushedSeq, receiptsFrom: current.flushedSeq };
        }
        return current.epoch >= epoch ? null : { ...current, epoch };
      }));
      if (migrate) {
        this._commitPosition = this._root!.flushedCommitPosition!;
        this._receiptsFrom = this._root!.receiptsFrom!;
      }
    }
  }

  private sumWalBytes(): number {
    let n = 0;
    for (const ev of this._wal) n += estimateEventBytes(ev);
    return n;
  }

  private shouldFlush(): boolean {
    return (
      this._wal.length >= this._flushThreshold || this._receiptGen - this._flushedReceiptGen >= this._flushThreshold ||
      this._outboxDirtyGen - this._flushedOutboxGen >= this._flushThreshold ||
      (this._flushThresholdBytes > 0 && this._walBytes >= this._flushThresholdBytes)
    );
  }

  // ---------------------------------------------------------------------------
  // Manifest v2 root
  // ---------------------------------------------------------------------------

  private get _manifestStore(): ObjectManifestStore {
    return new ObjectManifestStore(this._objectStore!, this.r2Prefix());
  }

  private withManifestLock<T>(fn: () => Promise<T>): Promise<T> {
    const run = this._manifestLock.then(fn, fn);
    this._manifestLock = run.catch(() => {});
    return run;
  }

  /** Point the in-memory segment list at `root` (its `l0` plus resolved levels). */
  private async adoptRoot(root: ManifestV2, etag: string | null): Promise<void> {
    const segments = await resolveAllSegments(this._objectStore, this.r2Prefix(), root, {
      cache: this._levelsCache,
    });
    this._root = root;
    this._rootEtag = etag;
    this._resolvedRoot = { manifest: root, segments, view: manifestFlatView(root, segments.all) };
    this._manifest.segments = segments.all;
    this._manifest.tombstoneWatermark = Math.max(
      this._manifest.tombstoneWatermark,
      root.tombstoneWatermark,
    );
    this._rowSource?.pruneSegments();
  }

  /**
   * Wake: `manifest.json` in the object store is the authority for the segment
   * list and `flushedSeq`; DO SQLite keeps `headSeq` and the hot WAL.
   */
  private async restoreRootFromStore(): Promise<void> {
    const loaded = await this._manifestStore.load();
    if (!loaded) {
      await this.adoptRoot(
        emptyManifestV2({ schemaVersion: this.schemaVersion, partitionId: this.partitionId }),
        null,
      );
      return;
    }
    const root = loaded.manifest;
    await this.adoptRoot(root, loaded.etag);
    this._manifest.headSeq = Math.max(this._manifest.headSeq, root.flushedSeq);
    this._manifest.schemaVersion = Math.max(this._manifest.schemaVersion ?? 1, root.schemaVersion);
    if (root.flushedSeq > this._manifest.flushedSeq) {
      // A consolidation swapped the root and crashed before trimming the WAL:
      // segments and a pack already hold everything up to `root.flushedSeq`.
      this._manifest.flushedSeq = root.flushedSeq;
      if (this._sql && this._walStore) {
        const wal = this._walStore;
        wal.transaction(() => {
          wal.deleteUpTo(root.flushedSeq, { trimDedup: true });
          this.persistManifestToSql();
        });
      }
    }
    this._nextSegmentNum = Math.max(this._nextSegmentNum, this._manifest.segments.length + 1);
  }

  /**
   * Reload `manifest.json` (a conditional GET when a root is cached) and
   * adopt its segment list. Call after a compaction that ran outside this
   * sequencer; consolidation and `RowSource` 404s do it on their own.
   */
  async refreshManifest(): Promise<void> {
    await this.ensureInitialized();
    await this.withManifestLock(async () => {
      const store = this._manifestStore;
      const loaded = this._rootEtag ? await store.loadIfChanged(this._rootEtag) : await store.load();
      if (!loaded || loaded === "not-modified") return;
      await this.adoptRoot(loaded.manifest, loaded.etag);
      this.persistManifestToSql();
    });
  }

  /** The root manifest as last read or written (`null` before initialization). */
  get manifestV2(): ManifestV2 | null {
    return this._root ? toManifestV2({ ...this._root, l0: [...this._root.l0] }) : null;
  }

  /**
   * v2: CAS-swap the root to `update(current)`, reloading and reapplying
   * `update` when another writer (a compaction) swapped first. `update`
   * returns `null` when the latest root already has the change.
   */
  private async swapRoot(
    update: (current: ManifestV2) => Promise<ManifestV2 | null> | ManifestV2 | null,
  ): Promise<void> {
    const store = this._manifestStore;
    for (let attempt = 0; attempt < 16; attempt++) {
      const current = toManifestV2(this._root!);
      const next = await update(current);
      if (!next) return;
      this.assertCanPublish();
      const res = await store.swap(this._rootEtag, next);
      if (res !== "conflict") {
        await this.adoptRoot(next, res.etag);
        return;
      }
      const latest = await store.load();
      if (!latest) {
        // The manifest object vanished (a wiped workspace): create it again.
        this._rootEtag = null;
        continue;
      }
      const ownEpoch = Math.max(this._root?.epoch ?? 0, this._ownerEpoch);
      if (latest.manifest.epoch > ownEpoch) {
        const message = `Manifest fenced: epoch ${latest.manifest.epoch} took over from ${ownEpoch}`;
        if (this._extWal) {
          this.failWal(new WalFencedError(message));
          throw this._walBroken;
        }
        throw new Error(message);
      }
      if (this._extWal && this._init.status === "initializing" && recoveryChanged(current, latest.manifest)) {
        throw new RecoveryRootChanged();
      }
      await this.adoptRoot(latest.manifest, latest.etag);
    }
    throw new Error("Manifest swap kept conflicting");
  }

  /**
   * The `manifest.compactorEpoch` this sequencer's compactor holds: `null`
   * before its first compaction, and once another compactor fenced it.
   */
  get compactorEpoch(): number | null {
    return this._compactor && !this._compactor.fenced ? this._compactor.compactorEpoch : null;
  }

  /**
   * This sequencer's `WorkspaceCompactor`. `reclaim`: when another compactor
   * fenced it, start a new one, which claims the workspace back.
   */
  private embeddedCompactor(reclaim: boolean): WorkspaceCompactor {
    if (!this._compactor || (reclaim && this._compactor.fenced)) {
      this._compactor = new WorkspaceCompactor({
        store: this._objectStore,
        prefix: this.r2Prefix(),
        schema: this.schema,
        codec: this._codec,
        schemaVersion: this.schemaVersion,
        migrations: this.migrations,
        crdtCompactors: this._crdtCompactors,
        checkpointLifetimeMs: this._checkpointLifetimeMs,
        compaction: {
          maxSyncGroupsPerSegment: this._maxSyncGroupsPerSegment,
          tombstoneRetentionMs: this._tombstoneRetentionMs,
          ...this._autoCompaction,
        },
        indexCompaction: this._indexCompaction,
        levelsCache: this._levelsCache,
        indexLevelsCache: this._indexLevelsCache,
      });
    }
    return this._compactor;
  }

  /**
   * Run at most one bounded, streaming compaction slice (row or index) and
   * adopt the result when a step lands. Designed for Durable Object alarms
   * and other memory-/subrequest-bounded hosts: persist `result.checkpoint`
   * when `result.status === "in_progress"` and re-arm while
   * `result.status === "in_progress" || result.moreDue`.
   */
  async compactStep(options?: CompactStepOptions): Promise<CompactStepResult> {
    await this.ensureInitialized();
    await this.reclaimCheckpoints();
    const compactor = this.embeddedCompactor(true);
    const claimed = compactor.compactorEpoch;
    const res = await compactor.compactStep(options);
    if (res.status === "compacted" || compactor.compactorEpoch !== claimed) {
      await this.refreshManifest();
    }
    if (res.kind === "rows" && res.rows?.status === "compacted") {
      this._rowSource?.invalidate();
      this._onMetric?.({
        type: "compact",
        workspaceId: this.workspaceId,
        partitionId: this.partitionId,
        durationMs: 0,
        count: res.rows.outputs.length,
        bytes: res.rows.outputs.reduce((n, s) => n + s.byteSize, 0),
      });
    } else if (res.kind === "index" && res.index?.status === "compacted") {
      this._lastIndexCompaction = [res.index];
      this._onMetric?.({
        type: "compact",
        workspaceId: this.workspaceId,
        partitionId: this.partitionId,
        durationMs: 0,
        count: res.index.outputs.length,
        bytes: res.index.bytesWritten,
      });
    }
    return res;
  }

  /**
   * Run leveled compaction for this workspace now and adopt the result.
   * `force` compacts `l0` even below `l0FanIn`. The sequencer's compactor
   * claims `manifest.compactorEpoch` first, which fences a
   * `WorkspaceCompactor` running elsewhere.
   */
  async compactLeveled(
    options?: LeveledCompactionOptions & { force?: boolean },
  ): Promise<LeveledCompactionResult[]> {
    await this.ensureInitialized();
    return this.runCompaction(this.embeddedCompactor(true), options);
  }

  private async runCompaction(
    compactor: WorkspaceCompactor,
    options?: LeveledCompactionOptions & { force?: boolean },
  ): Promise<LeveledCompactionResult[]> {
    // The compactor's steps do this too, but on a manifest this sequencer then has not read.
    await this.reclaimCheckpoints();
    const claimed = compactor.compactorEpoch;
    const results = await compactor.compactLeveled(options);
    // The claim swapped the manifest too: without a reload the next consolidation's swap conflicts once.
    if (results.length > 0 || compactor.compactorEpoch !== claimed) {
      await this.refreshManifest();
    }
    if (results.length > 0) {
      this._rowSource?.invalidate();
      for (const r of results) {
        if (r.status !== "compacted") continue;
        this._onMetric?.({
          type: "compact",
          workspaceId: this.workspaceId,
          partitionId: this.partitionId,
          durationMs: 0,
          count: r.outputs.length,
          bytes: r.outputs.reduce((n, s) => n + s.byteSize, 0),
        });
      }
    }
    await this.runIndexCompaction(compactor, options?.force === true);
    return results;
  }

  /**
   * Run the search index's leveled compaction now (and a reindex when the
   * schema's index definitions or version changed). `force` merges every
   * index file into one level, dropping the delete lists.
   */
  async compactIndex(options?: IndexCompactionStepOptions): Promise<IndexCompactionResult[]> {
    await this.ensureInitialized();
    await this.reclaimCheckpoints();
    return this.runIndexCompaction(this.embeddedCompactor(true), options?.force === true, options);
  }

  private async runIndexCompaction(
    compactor: WorkspaceCompactor,
    force: boolean,
    options?: IndexCompactionStepOptions,
  ): Promise<IndexCompactionResult[]> {
    if (!this.searchIndex) return (this._lastIndexCompaction = []);
    const claimed = compactor.compactorEpoch;
    const results = await compactor.compactIndex({ ...options, force });
    this._lastIndexCompaction = results;
    if (results.length > 0 || compactor.compactorEpoch !== claimed) {
      await this.refreshManifest();
    }
    for (const r of results) {
      if (r.status !== "compacted") continue;
      this._onMetric?.({
        type: "compact",
        workspaceId: this.workspaceId,
        partitionId: this.partitionId,
        durationMs: 0,
        count: r.outputs.length,
        bytes: r.bytesWritten,
      });
    }
    return results;
  }

  /**
   * `sweepOrphans` for this workspace, once no flush or compaction of this
   * sequencer is in flight: removes the expired checkpoints with the objects
   * they kept, and deletes the unreferenced `segments/`, `index/` and
   * `manifests/` objects older than `graceMs` (default 10 minutes), including
   * what crashed steps of this sequencer's own compactor left behind. A
   * fenced multi-node owner deletes nothing. `kinds` and `dryRun`: see
   * `sweepOrphans`; a dry run removes no checkpoint and deletes nothing.
   */
  async sweepOrphans(
    options?: Omit<OrphanSweepOptions, "ownerEpoch" | "compactorEpoch" | "levelsCache">,
  ): Promise<OrphanSweepResult> {
    await this.ensureInitialized();
    await this.waitForBackgroundWork();
    const sweep = { ...options, ...(this._extWal ? { ownerEpoch: this._ownerEpoch } : {}) };
    // The compactor queues the sweep behind its steps.
    const swept = await (this._compactor && !this._compactor.fenced
      ? this._compactor.sweepOrphans(sweep)
      : sweepOrphans(this._objectStore, this.r2Prefix(), { ...sweep, levelsCache: this._levelsCache }));
    // Removing a checkpoint swapped the manifest: read it before the next swap of this sequencer.
    if (swept.expiredCheckpoints.length > 0) await this.refreshManifest();
    return swept;
  }

  /**
   * Remove the expired checkpoints from the root and delete the objects they
   * kept (what compactions replaced a checkpoint lifetime ago). Every
   * compaction and every consolidation does this, whoever compacts the
   * workspace; a host without a garbage collector (`sweepOrphans`) can call
   * it from a timer so a workspace that went idle right after a compaction
   * sheds them too. A fenced multi-node owner removes nothing.
   */
  async reclaimCheckpoints(): Promise<void> {
    await this.ensureInitialized();
    if (!hasExpiredCheckpoints(this._root)) return;
    await this.withManifestLock(() =>
      reclaimExpiredCheckpoints(this._objectStore, this.r2Prefix(), {
        cache: this._levelsCache,
        indexLevelsCache: this._indexLevelsCache,
        ...(this._extWal ? { ownerEpoch: this._ownerEpoch } : {}),
      }),
    );
    await this.refreshManifest();
  }

  /** After a consolidation: compaction when `autoCompaction` has a step due, else only what expired. */
  private maybeAutoCompact(): Promise<unknown> | null {
    const auto = this._autoCompaction;
    if (!this._root || this._compaction) return this._compaction;
    // Not while waking: `compactLeveled` waits for initialization, and a
    // takeover's consolidation runs inside it (awaited in inline mode, a
    // deadlock). The next consolidation starts it.
    if (this._init.status !== "ready") return null;
    const wasm = this.searchIndex;
    const due =
      auto !== null &&
      // Another compactor claimed the workspace: compaction is its job now.
      !this._compactor?.fenced &&
      (this._root.l0.length >= Math.max(1, auto.l0FanIn ?? DEFAULT_L0_FAN_IN) ||
        (wasm !== undefined &&
          (wasm.indexJobDue(JSON.stringify(this._root.index), indexCompactionOptionsJson(this._indexCompaction)) ||
            indexNeedsReindex(this._root.index, this.indexFingerprint(wasm), this._manifest.segments.length > 0))));
    if (!due && !hasExpiredCheckpoints(this._root)) return null;
    const run = (due ? this.runCompaction(this.embeddedCompactor(false)) : this.reclaimCheckpoints())
      .catch((err: unknown) => {
        this._onMetric?.({
          type: "reject",
          workspaceId: this.workspaceId,
          partitionId: this.partitionId,
          durationMs: 0,
          count: 0,
          reason: `compaction_error: ${err instanceof Error ? err.message : String(err)}`,
        });
      })
      .finally(() => {
        if (this._compaction === run) this._compaction = null;
      });
    this._compaction = run;
    return run;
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
    return this.commitEntries(entries, this._commitCtx);
  }

  /** A write-once reservation, shared by all shards and retained across deletes.
   * A retry after a failed WAL write can only use the same partition. */
  private partitionClaim(pid: string): (key: RowKey) => Promise<boolean> {
    const prefix = workspaceStoragePrefix(this.workspaceId, undefined, this._keyPrefixMode);
    return async ({ model, id }) => {
      const key = `${prefix}/owners/${await fingerprint([model, id])}`;
      if (await this._objectStore.put(key, pid, { onlyIf: { absent: true } }) !== "conflict") return true;
      const owner = await this._objectStore.get(key);
      if (!owner || owner === "not-modified") throw new Error("owner unavailable");
      return await owner.text() === pid;
    };
  }

  /**
   * Reserve this partition's existing rows in the owner directory. Needed once for a
   * dynamically routed workspace written before the directory existed: run it for the `live`
   * rows of every partition, then for the `deleted` ones, so that a row which moved belongs to
   * the partition that still shows it. Safe to repeat. `conflicts` belong to another partition.
   */
  async claimPartitionRows(rows: "live" | "deleted"): Promise<{ claimed: number; conflicts: RowKey[] }> {
    if (!this.partitionId || this.options.scopeKey) throw new Error("claimPartitionRows requires a workspace partition");
    await this.flushL0ToR2();
    await this.refreshManifest();
    const found = new Map<string, { key: RowKey; deletedAt: number; recreatedSeq: number }>();
    for (const segment of this._manifest.segments) {
      const object = await this._r2.get(this.segmentR2Key(segment.id));
      if (!object) throw new Error(`segment ${segment.id} was replaced while reading; run claimPartitionRows again`);
      let items: Array<{ key: RowKey; row: RowState }> = this._codec.readRows(new Uint8Array(await object.arrayBuffer()));
      const version = segment.schemaVersion ?? 1;
      if (version < this.schemaVersion && this.migrations.canMigrate(version, this.schemaVersion)) {
        items = this.migrations.migrateRows(items, version, this.schemaVersion);
      }
      for (const { key, row } of items) {
        if (isSystemModel(key.model)) continue;
        const id = JSON.stringify([key.model, key.id]);
        const seen = found.get(id);
        found.set(id, { key, deletedAt: Math.max(seen?.deletedAt ?? -1, row.deletedAt ?? -1),
          recreatedSeq: Math.max(seen?.recreatedSeq ?? 0, row.recreatedSeq ?? 0) });
      }
    }
    const keys = [...found.values()].filter(r => (r.deletedAt >= r.recreatedSeq) === (rows === "deleted")).map(r => r.key);
    const claimed = await mapWithConcurrency(keys, 16, this.partitionClaim(this.partitionId));
    const conflicts = keys.filter((_, i) => !claimed[i]);
    return { claimed: keys.length - conflicts.length, conflicts };
  }

  async commitPartitionBatch(entries: CommitBatchEntry[], resolver: import("./partitioned-sequencer.ts").PartitionResolver): Promise<ServerBatch> {
    const pid = this.partitionId;
    if (!pid) throw new Error("Missing partition ID");
    return this.commitEntries(entries, {
      ...this._commitCtx,
      resolvePartition: (op, groups) => resolver.resolveOp(op, groups),
      claimPartition: resolver.fixedByKey ? undefined : this.partitionClaim(pid),
    });
  }

  /** Host-only entry point. Trust never comes from an RPC or mutation property. */
  async commitTrusted(entry: CommitBatchEntry): Promise<ServerBatch> {
    return this.commitEntries([entry], { ...this._commitCtx, trusted: true });
  }

  async commitProjection(scopeKey: string, command: WorkspaceCommand) {
    if (!command.idempotencyKey || this.options.scopeKey) throw new Error("invalid workspace projection");
    const { name, id, payload } = structuredClone(command);
    const key = encodeTuple(["scope-proj", this.workspaceId, scopeKey, command.idempotencyKey]);
    return this.commitOutbox({ write: { command: { name, id, payload } }, terminal: true,
      receipt: { key, fingerprint: await fingerprint({ name, id, payload }) } });
  }

  private async commitOutbox(tx: OutboxTransaction) {
    const { command, mutations = [] } = tx.write ?? {};
    if (command && mutations.length) throw new Error("choose command or mutations");
    if (mutations.some(op => op.op === "batch" || op.op === "command")) throw new Error("expected primitive mutations");
    const ops = [...mutations];
    if (command) {
      const def = this._commitCtx.serverCommands?.get(command.name);
      ops.push({ ...command, op: "command", model: def?.model ?? "" });
    }
    const entry = { userId: "_outbox", syncGroups: [], mutations: ops.map((op, localSeq) => ({ op, localSeq, clientEventId: crypto.randomUUID() })) };
    return this.commitEntries([entry], { ...this._commitCtx, trusted: true, rateLimitPerSec: 0,
      terminal: tx.terminal }, undefined, tx);
  }

  /** `owners` and `tokens`: claims and rate limit verdicts of an attempt that lost a row to another partition. */
  private async prepare(ctx: CommitPipelineContext, entries: CommitBatchEntry[], tx?: OutboxTransaction,
    owners = new Map<string, boolean>(), tokens: boolean[] = []): Promise<Awaited<ReturnType<typeof planTransaction>>> {
    const position = this._commitPosition + 1;
    const receipt = tx?.receipt;
    const prior = receipt && this._receipts.get(receipt.key);
    if (prior) {
      if (prior.fingerprint !== receipt!.fingerprint) throw new Error("receipt_conflict");
      const replay = await planTransaction(ctx, [], position, this._receipts, false);
      replay.replayHead = prior.domainSeq;
      return replay;
    }
    tx?.verify?.();
    if (tx?.write?.command && !ctx.serverCommands?.has(tx.write.command.name)) throw new Error("unknown server command");
    // Only explicitly speculative sources publish provisional events.
    if (this._speculativeRelay) return planTransaction(ctx, entries, position, this._receipts, false);
    const stage = new OutboxStage(this._jobs, position, this.options.outbox);
    await tx?.stage?.(stage);
    const scratch = new RustEngine(this._engine.wasmModule, this.schema);
    scratch.setRowsOnly(true);
    scratch.setUnlogged(true);
    const loaded = new Set<string>();
    const seen = new Set<string>();
    let head = this._manifest.headSeq;
    let token = 0;
    const claim = ctx.claimPartition;
    const unclaimed = new Map<string, RowKey>();
    const apply = async (events: CommittedEvent[]) => {
      scratch.applyCommitted({ events, headSeq: events.at(-1)!.seq, rejected: [] });
    };
    try {
      const plan = await planTransaction({ ...ctx, stage,
        consumeRateToken: userId => tokens[token++] ??= ctx.consumeRateToken(userId),
        claimPartition: claim && (key => {
          const k = JSON.stringify([key.model, key.id]);
          if (!owners.has(k)) unclaimed.set(k, key);
          return owners.get(k) ?? true;
        }), view: {
        headSeq: () => head,
        getRow: (model, id) => scratch.get(model, id),
        getRawRow: (model, id) => scratch.getRawConfirmed(model, id),
        prefetchRows: async keys => {
          const fresh = keys.filter(k => !loaded.has(JSON.stringify([k.model, k.id])));
          if (!fresh.length) return;
          await this.ensureRowsLoaded(fresh);
          const rows = [];
          for (const key of fresh) {
            loaded.add(JSON.stringify([key.model, key.id]));
            const row = this.rawRow(key.model, key.id);
            if (row) rows.push({ key, row });
          }
          if (rows.length) await scratch.hydrateRows(rows);
        },
        hasClientEventIds: ids => this.hasClientEventIds(ids.filter(id => !seen.has(id))),
        committedBeforeReceipts: id => this.committedBeforeReceipts(id),
        applyEvent: ev => apply([ev]), applyEvents: apply,
        recordCommitted: (ev, ids) => { head = ev.seq; for (const id of ids) seen.add(id); },
      } }, entries, position, this._receipts, this.usesReceipts && !tx);
      if (tx && plan.rejected.length) {
        plan.events.length = 0;
        return plan;
      }
      if (claim && unclaimed.size) {
        // Claim what the whole commit creates at once, and only rows whose writes were accepted.
        const written = new Set(plan.events.flatMap(ev => ev.routes!.map(r => JSON.stringify([r.model, r.id]))));
        const claims = [...unclaimed].filter(([k]) => written.has(k));
        await mapWithConcurrency(claims, 16, async ([k, key]) => { owners.set(k, await claim(key)); });
        if (claims.some(([k]) => !owners.get(k))) return await this.prepare(ctx, entries, tx, owners, tokens);
      }
      if (stage.abortLanes.size) plan.abort = this.outboxRunner.capture(stage.abortLanes);
      if (receipt) plan.receipts.push({ ...receipt, commitPosition: position, domainSeq: head, createdAt: Date.now() });
      plan.outboxOps = stage.finish(this._receipts, plan.receipts);
      if (plan.receipts.length) {
        const receiptKeys = expiredReceipts([...this._receipts.values(), ...plan.receipts], this.options);
        if (receiptKeys.length) plan.outboxOps.push({ receiptKeys });
      }
      if (this.options.outboxHost?.beforeAppend && plan.outboxOps.length) {
        let at = Infinity;
        // A settlement can unblock a previously admitted lane successor without changing its record.
        for (const job of stage.merged()) {
          if (job.status === "pending") at = Math.min(at, job.deliverAt);
          if (job.status === "running") at = Math.min(at, job.leaseExpiresAt);
        }
        if (Number.isFinite(at)) await this.options.outboxHost.beforeAppend(at);
      }
      return plan;
    } finally {
      scratch.raw.free?.();
    }
  }

  private setOutboxJob(job: StoredJob) {
    // Older records counted claims in attempts. They cannot distinguish a
    // failure from a deferral, so preserve ordering and start a new retry budget.
    if (job.leaseEpoch === undefined) job = { ...job, leaseEpoch: job.attempts, attempts: 0 };
    this._jobs.set(job.id, job);
  }

  private applyOutbox(ops: OutboxWalOp[]) {
    for (const op of ops) {
      if ("job" in op) this.setOutboxJob(op.job);
      else {
        if (op.prune) this._jobs.delete(op.prune);
        for (const key of op.receiptKeys) this._receipts.delete(key);
      }
    }
    if (this._extWal && ops.length) this._outboxDirtyGen++;
  }

  private adopt({ events, receipts, outboxOps, abort }: Awaited<ReturnType<typeof planTransaction>>): void {
    try {
      if (events.length) {
        this._engine.applyCommitted({ events, rejected: [], headSeq: events.at(-1)!.seq });
        this._engineWrites++;
        for (const ev of events) this._commitCtx.view.recordCommitted(ev, eventClientIds(ev));
      }
      for (const receipt of receipts) this._receipts.set(receipt.key, receipt);
      if (this._extWal && receipts.length) this._receiptGen++;
      this.applyOutbox(outboxOps);
      this._commitPosition++;
      abort?.();
      if (outboxOps.length) this.outboxRunner.changed();
    } catch (err) {
      this.failWal(err);
      throw err;
    }
  }

  async commitSystemMutations(mutations: PendingMutation[], inTransaction?: () => void): Promise<ServerBatch> {
    if (mutations.length > 400 || mutations.some(m => this.schema.models[m.op.model]?.syncMode !== "query-only" || !["put", "patch", "delete"].includes(m.op.op))) {
      throw new Error("invalid projection chunk");
    }
    return this.commitEntries([{ userId: "_search", syncGroups: [], mutations }], {
      ...this._commitCtx, allowQueryOnlyWrites: true, beforeWrite: undefined, rateLimitPerSec: 0, maxMutationsPerBatch: 400,
    }, inTransaction);
  }

  private commitEntries(entries: CommitBatchEntry[], ctx: CommitPipelineContext, inTransaction?: () => void, tx?: OutboxTransaction) {
    const run = () => this.commitAdmitted(entries, ctx, inTransaction, tx);
    return this.options.outboxHost?.admit?.(run) ?? run();
  }

  private async commitAdmitted(entries: CommitBatchEntry[], ctx: CommitPipelineContext, inTransaction?: () => void, tx?: OutboxTransaction): Promise<ServerBatch> {
    const startMs = Date.now();
    await this.ensureInitialized();
    if (this._extWal) return this.commitToExternalWal(this._extWal, entries, startMs, ctx, tx);

    const unlock = await this.lockCommits();
    let plan: Awaited<ReturnType<typeof planTransaction>>;
    let committedHeadSeq: number;
    try {
      this.assertWalHealthy();
      if (this.options.isFenced?.()) throw tx ? new LeaseLostError() : new Error("scope_deleted");
      this._commitsInFlight++;
      try {
        plan = await this.prepare(ctx, entries, tx);
      } finally {
        this._commitsInFlight--;
      }
      if (plan.replayHead === undefined) tx?.verify?.();
      if (this.options.isFenced?.()) throw tx ? new LeaseLostError() : new Error("scope_deleted");
      if (plan.events.length || plan.receipts.length || plan.outboxOps.length || (inTransaction && !plan.rejected.length)) {
        this.persistBatchToSql(plan.events, plan.receipts, plan.outboxOps, plan.rejected.length ? undefined : inTransaction);
        this.adopt(plan);
      }
      committedHeadSeq = plan.replayHead ?? this._manifest.headSeq;
    } finally {
      unlock();
    }
    const { events: committed, rejected, ackedClientEventIds, subHashesBySeq, evictionsBySeq } = plan;

    const partitionFields = this.partitionId
      ? {
          partitionId: this.partitionId,
          partitionSeqs: { [this.partitionId]: committedHeadSeq },
        }
      : {};

    const result: ServerBatch = {
      ...(plan.requestResults.length && { requestResults: plan.requestResults }),
      events: committed,
      rejected,
      headSeq: committedHeadSeq,
      ...(ackedClientEventIds.length > 0 ? { ackedClientEventIds } : {}),
      ...partitionFields,
    };

    // Push committed deltas out to Fan-out DOs (inline or ordered off-path queue).
    if (committed.length > 0 && this._fanoutTargets.length > 0) {
      const broadcastBatch: ServerBatch = {
        events: committed,
        rejected: [],
        headSeq: committedHeadSeq,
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
        const send = this._fanoutQueue.then(() => Promise.all(
          this._fanoutTargets.map((t) =>
            t.broadcastDelta(
              broadcastBatch,
              subHashesBySeq,
              hasEvictions ? evictionsBySeq : undefined,
            ),
          ),
        )).then(() => {});
        this._fanoutQueue = send.catch(() => {});
        await this._fanoutQueue;
      }
    }

    if (this.shouldFlush()) {
      if (this._flushMode === "inline") await this.flushL0ToR2();
      else if (this._flushMode === "background") this.scheduleBackgroundFlush();
      else await this.scheduleAlarmFlush();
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

  // ---------------------------------------------------------------------------
  // Multi-node hot WAL (`walStore`): output gate, speculative relay, fencing
  // ---------------------------------------------------------------------------

  /** Highest seq in the durable WAL or in segments (`headSeq` without `walStore`). */
  get durableSeq(): number {
    return this._extWal ? this._durableSeq : this._manifest.headSeq;
  }

  async getHeadSeq() {
    await this.ensureInitialized();
    this.assertWalHealthy();
    const headSeq = this.durableSeq;
    return { headSeq, ...(this.partitionId ? { partitionSeqs: { [this.partitionId]: headSeq } } : {}) };
  }

  /**
   * Highest seq a reader may be shown: `headSeq`, except with a multi-node
   * WAL and no speculative relay, where events still waiting for their append
   * are held back.
   */
  get visibleHeadSeq(): number {
    return this._extWal && !this._speculativeRelay
      ? Math.max(this._durableSeq, this._manifest.flushedSeq)
      : this._manifest.headSeq;
  }

  get ownerEpoch(): number {
    return this._ownerEpoch;
  }

  get speculativeRelay(): boolean {
    return this._speculativeRelay;
  }

  /** True once a newer owner fenced this sequencer. */
  get fenced(): boolean {
    return this._walBroken instanceof WalFencedError;
  }

  /** True once a WAL append failed or was fenced: the host must drop this sequencer. */
  get walBroken(): boolean {
    return this._walBroken !== null;
  }

  private failWal(err: unknown): void {
    this.outboxRunner.stop();
    this._walBroken ??= err;
    if (err instanceof WalFencedError && !this._fencedNotified) {
      this._fencedNotified = true;
      this._onFenced?.();
    }
  }

  private assertWalHealthy(): void {
    if (this._walBroken === null) return;
    if (this._walBroken instanceof WalFencedError) throw new WalFencedError(this._walBroken.message);
    throw new Error(
      `WorkspaceSequencer stopped after a failed WAL append: ${
        this._walBroken instanceof Error ? this._walBroken.message : String(this._walBroken)
      }`,
    );
  }

  /** Resolves with the unlock function once every earlier holder has released. */
  lockCommits(): Promise<() => void> {
    let release!: () => void;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const prev = this._commitLock;
    this._commitLock = prev.then(() => held);
    return prev.then(() => release);
  }

  /**
   * Run `fn` at a moment when everything in memory is durable: commits are
   * held back and every WAL append in flight has resolved. Hosts read hot rows
   * and the head through this, so a bootstrap never shows a write that a crash
   * could still take back. SQLite snapshots also exclude an in-progress plan.
   */
  async withDurableSnapshot<T>(fn: () => T | Promise<T>): Promise<T> {
    await this.ensureInitialized();
    const unlock = await this.lockCommits();
    try {
      if (this._extWal) await this._gate.idle();
      this.assertWalHealthy();
      return await fn();
    } finally {
      unlock();
    }
  }

  private async commitToExternalWal(
    wal: WalStore,
    entries: CommitBatchEntry[],
    startMs: number,
    ctx: CommitPipelineContext,
    tx?: OutboxTransaction,
  ): Promise<ServerBatch> {
    this.assertWalHealthy();
    const unlock = await this.lockCommits();
    let gated: Promise<ServerBatch>;
    let committedCount = 0;
    let acked = false;
    // An earlier flush can finish during append. Pin the base rows until adoption.
    this._commitsInFlight++;
    try {
      if (this.options.isFenced?.()) throw tx ? new LeaseLostError() : new Error("scope_deleted");
      this.assertWalHealthy();
      let plan: Awaited<ReturnType<typeof planTransaction>>;
      const headBefore = this._manifest.headSeq;
      try {
        plan = await this.prepare(ctx, entries, tx);
      } catch (err) {
        // Events planned before the failure are in memory but not in the WAL.
        if (this._manifest.headSeq !== headBefore) this.failWal(err);
        throw err;
      }
      const { events: committed, rejected, ackedClientEventIds, subHashesBySeq, evictionsBySeq } = plan;
      committedCount = committed.length;
      acked = ackedClientEventIds.length > 0;
      const headSeq = plan.replayHead ?? committed.at(-1)?.seq ?? this._manifest.headSeq;
      const hasEvictions = Object.keys(evictionsBySeq).length > 0;
      const partitionFields = this.partitionId
        ? { partitionId: this.partitionId, partitionSeqs: { [this.partitionId]: headSeq } }
        : {};

      let durability: Promise<unknown> = Promise.resolve();
      let walBatch: WalBatch | null = null;
      if (committed.length || plan.receipts.length || plan.outboxOps.length) {
        tx?.verify?.();
        if (this.options.isFenced?.()) throw tx ? new LeaseLostError() : new Error("scope_deleted");
        const batchNum = this._nextBatchNum++;
        walBatch = {
          ...(this.usesReceipts && { formatVersion: 4, commitPosition: this._commitPosition + 1, receipts: plan.receipts }),
          ...(plan.outboxOps.length && { outboxOps: plan.outboxOps }),
          batchId: generateId(),
          epoch: this._ownerEpoch,
          batchNum,
          firstSeq: committed[0]?.seq ?? 0,
          lastSeq: committed.at(-1)?.seq ?? 0,
          events: committed,
          ...(Object.keys(subHashesBySeq).length > 0 ? { subHashesBySeq } : {}),
          ...(hasEvictions ? { evictionsBySeq } : {}),
        };
        durability = wal.append(this._ownerEpoch, batchNum, walBatch).then((res) => {
          if (res === "fenced") throw new WalFencedError();
        });
        durability.catch((err: unknown) => this.failWal(err));
        if (!this._speculativeRelay) {
          await durability;
          this.adopt(plan);
          this._durableSeq = headSeq;
          if (committed.length) this.notifyDurable(committed);
        }
      }
      const lastSeq = walBatch?.lastSeq ?? 0;
      const batch = walBatch;

      gated = this._gate.gate(
        durability,
        async () => {
          // Read at release time: with speculative relay this is the watermark
          // the batch goes out with; everything above it is provisional.
          const stamp = this._speculativeRelay ? { durableSeq: this._durableSeq } : {};
          if (batch && committed.length) {
            await this.fanOutCommitted(
              { events: committed, rejected: [], headSeq, ...partitionFields, ...stamp },
              subHashesBySeq,
              hasEvictions ? evictionsBySeq : undefined,
              batch,
            ).catch(() => {});
          }
          return {
            ...(plan.requestResults.length && { requestResults: plan.requestResults }),
            events: committed,
            rejected,
            headSeq,
            ...(ackedClientEventIds.length > 0 ? { ackedClientEventIds } : {}),
            ...partitionFields,
            ...stamp,
          } satisfies ServerBatch;
        },
        () => {
          if (lastSeq > this._durableSeq) {
            this._durableSeq = lastSeq;
            this.notifyDurable(committed);
            for (const [key, pre] of this._preImages) {
              while (pre.length > 0 && pre[0]!.seq <= lastSeq) pre.shift();
              if (pre.length === 0) this._preImages.delete(key);
            }
            if (this._speculativeRelay) this.scheduleWatermark();
          }
        },
      );
      gated.catch(() => {});
    } finally {
      this._commitsInFlight--;
      unlock();
    }

    if (this.shouldFlush()) {
      if (this._flushMode === "inline") await this.flushL0ToR2();
      else if (this._flushMode === "background") this.scheduleBackgroundFlush();
      else await this.scheduleAlarmFlush();
    }

    let result: ServerBatch;
    try {
      result = await gated;
    } catch (err) {
      if (this._walBroken !== null) this.assertWalHealthy();
      throw err;
    }
    if (this._speculativeRelay && acked) {
      // An idempotent retry is acknowledged for good: the original must be durable first.
      await this._gate.idle();
      this.assertWalHealthy();
      result = { ...result, durableSeq: this._durableSeq };
    }
    if (committedCount > 0) {
      this._onMetric?.({
        type: "commit",
        workspaceId: this.workspaceId,
        partitionId: this.partitionId,
        durationMs: Date.now() - startMs,
        count: committedCount,
      });
    }
    return result;
  }

  private notifyDurable(events: CommittedEvent[]): void {
    try { this.options.onDurableEvents?.(events); } catch { /* Notification cannot undo durable adoption. */ }
  }

  /** Push a committed batch to the fan-out targets and the fan-out bus. */
  private async fanOutCommitted(
    broadcastBatch: ServerBatch,
    subHashesBySeq: Record<number, number[]>,
    evictionsBySeq: Record<number, RowEviction[]> | undefined,
    walBatch: WalBatch,
  ): Promise<void> {
    if (this._fanoutBus) {
      this.publishToBus({
        workspaceKey: this.r2Prefix(),
        batch: { batchId: walBatch.batchId, epoch: walBatch.epoch, batchNum: walBatch.batchNum,
          firstSeq: walBatch.firstSeq, lastSeq: walBatch.lastSeq, events: walBatch.events, subHashesBySeq, evictionsBySeq },
        ...(this.options.scopeAcl && { scopeAcl: this.options.scopeAcl() }),
        ...(broadcastBatch.durableSeq !== undefined ? { durableSeq: broadcastBatch.durableSeq } : {}),
      });
    }
    if (this._fanoutTargets.length === 0) return;
    if (this._fanoutMode === "background") {
      this.enqueueBackgroundFanout(broadcastBatch, subHashesBySeq, evictionsBySeq);
    } else {
      await Promise.all(
        this._fanoutTargets.map((t) => t.broadcastDelta(broadcastBatch, subHashesBySeq, evictionsBySeq)),
      );
    }
  }

  /** Not awaited by commits: a slow shard must not hold acknowledgements back. */
  private publishToBus(message: Parameters<FanoutBus["publish"]>[0]): void {
    const sent = this._fanoutBus!.publish(message).catch((err: unknown) => {
      this._onMetric?.({
        type: "reject",
        workspaceId: this.workspaceId,
        partitionId: this.partitionId,
        durationMs: 0,
        count: message.batch.events.length,
        reason: `fanout_bus_error: ${err instanceof Error ? err.message : String(err)}`,
      });
    });
    this._busTail = Promise.all([this._busTail, sent]);
  }

  /**
   * Speculative relay: tell every socket how far the WAL is durable now, so
   * authors release the mutations they held and collaborators stop treating
   * those events as provisional. Several advances in one tick send one batch.
   */
  private scheduleWatermark(): void {
    if (this._watermarkQueued) return;
    this._watermarkQueued = true;
    const send = this._fanoutQueue.then(async () => {
      this._watermarkQueued = false;
      const headSeq = this._manifest.headSeq;
      const durableSeq = this._durableSeq;
      const watermark: ServerBatch = {
        events: [],
        rejected: [],
        headSeq,
        ...(this.partitionId
          ? { partitionId: this.partitionId, partitionSeqs: { [this.partitionId]: headSeq } }
          : {}),
        durableSeq,
      };
      if (this._fanoutBus) {
        this.publishToBus({
          workspaceKey: this.r2Prefix(),
          batch: {
            batchId: `watermark-${durableSeq}`,
            epoch: this._ownerEpoch,
            batchNum: 0,
            firstSeq: headSeq + 1,
            lastSeq: headSeq,
            events: [],
          },
          durableSeq,
        });
      }
      await Promise.allSettled(this._fanoutTargets.map((t) => t.broadcastDelta(watermark, {})));
    });
    this._fanoutQueue = send.catch(() => {});
    this._waitUntil?.(send);
  }

  /** Handler to call from Cloudflare DO `alarm()` when `flushMode === "alarm"`. */
  async onAlarm(): Promise<SegmentMeta | null> {
    this._alarm = "unscheduled";
    return this.flushL0ToR2();
  }

  /** Await any in-flight background L0 flush and queued background fan-out broadcasts. */
  async waitForBackgroundWork(): Promise<void> {
    await this._commitLock;
    while (this._flush.status === "flushing" || this._compaction) {
      if (this._flush.status === "flushing") await this._flush.promise.catch(() => null);
      if (this._compaction) await this._compaction;
      await this._commitLock;
    }
    await this._fanoutQueue;
    if (this._extWal) {
      await this._gate.idle();
      await this._fanoutQueue;
      await this._busTail;
    }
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
  private persistBatchToSql(events: CommittedEvent[], receipts: CommandReceipt[], ops: OutboxWalOp[], inTransaction?: () => void): void {
    const wal = this._walStore;
    if (!wal) return;
    wal.transaction(() => {
      wal.insertEvents(events);
      wal.recordTransaction(this._commitPosition + 1, receipts, ops);
      this.options.onCommittedInSqlTx?.(this._sql!, events);
      inTransaction?.();
      this.persistManifestToSql(events.at(-1)?.seq);
    });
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
    }

    const promise = this.performFlushL0ToR2();
    this._flush = { status: "flushing", promise };
    try {
      return await promise;
    } finally {
      this._flush = { status: "idle" };
    }
  }

  /** `duringInit`: the takeover consolidation, run from inside `ensureInitialized()`. */
  private async performFlushL0ToR2(duringInit = false): Promise<SegmentMeta | null> {
    const startMs = Date.now();
    if (!duringInit) await this.ensureInitialized();
    // Multi-node WAL: only durable events may reach a segment, or a fenced
    // owner could publish writes the new owner never recovered. Hold commits
    // until the snapshot below is taken and every append in flight has landed.
    const unlockCommits = duringInit ? null : await this.lockCommits();
    try {
      return await this.flushSnapshotToR2(startMs, unlockCommits);
    } finally {
      unlockCommits?.();
    }
  }

  private async flushSnapshotToR2(
    startMs: number,
    unlockCommits: (() => void) | null,
  ): Promise<SegmentMeta | null> {
    if (unlockCommits) {
      await this._gate.idle();
      this.assertWalHealthy();
    }

    if (!this._dirtyKeys.size && !this.privateDirty) return null;
    const generation = this._receiptGen;
    const outboxGeneration = this._outboxDirtyGen;
    const cut = this._commitPosition;
    const snapshot = this._extWal && this._root?.formatVersion === 4 ? {
      flushedCommitPosition: cut,
      txStateSnapshotKey: `${this.r2Prefix()}/txstate/${this._ownerEpoch}/${cut}/${uniqueObjectId()}.json`,
    } : undefined;
    const state = snapshot && JSON.stringify({ commitPosition: cut, receipts: [...this._receipts.values()],
      outbox: [...this._jobs.values()] } satisfies TransactionSnapshot);
    const uploadState = async () => {
      if (!snapshot || !state) return;
      const put = await this._objectStore!.put(snapshot.txStateSnapshotKey, state, { onlyIf: { absent: true } });
      if (put === "conflict") throw new Error("transaction snapshot key conflict");
    };
    if (!this._dirtyKeys.size) {
      unlockCommits?.();
      await uploadState();
      await this.withManifestLock(() => this.swapRoot(current => ({ ...current, ...snapshot, epoch: this._ownerEpoch })));
      this._flushedReceiptGen = generation;
      this._flushedOutboxGen = outboxGeneration;
      await this._extWal!.trim(cut);
      return null;
    }

    if (this._rowSource) {
      // Read-through: a segment row is the row's full state, so every dirty row
      // must have its flushed state merged in first. Commits and WAL replay load
      // what they touch already; this only reads when one of them did not.
      const dirty: RowKey[] = [];
      for (const compound of this._dirtyKeys) {
        const [model, id] = compound.split("\x1f") as [string, string];
        dirty.push({ model, id });
      }
      const loading = this.ensureRowsLoaded(dirty);
      if (loading) await loading;
      if (this._dirtyKeys.size === 0) return null;
    }

    // Double-buffer snapshot BEFORE any async I/O so concurrent commits remain intact.
    const flushUpToSeq = this._manifest.headSeq;
    const prevFlushedSeq = this._manifest.flushedSeq;
    const snapshotKeys = new Set(this._dirtyKeys);
    this._dirtyKeys.clear();
    this._flushingKeys = snapshotKeys;
    let settlePublishing: (() => void) | null = null;
    const endPublishing = (published: boolean) => {
      this._flushingKeys = null;
      if (published) this._tailGeneration++;
      this._publishing = null;
      settlePublishing?.();
      settlePublishing = null;
    };
    // The deltas this consolidation covers, kept forever in a pack.
    const packEvents = this._deltaPacks ? this._wal.filter((e) => e.seq <= flushUpToSeq) : null;
    // Client event ids this flush covers, written as `__sb_dedup` rows so they
    // outlive the WAL trim. `createdAt` is the consolidation time.
    const dedupSnapshot: Array<[string, number]> = [];
    for (const [cid, seq] of this._dedup) {
      if (seq <= flushUpToSeq) dedupSnapshot.push([cid, seq]);
    }

    const rows: Array<{ key: RowKey; row: RowState }> = [];
    const syncGroupSet = new Set<string>();
    // A row without sync groups is visible to everyone, so a segment holding one
    // must never be skipped by sync group: its list stays empty ("do not skip").
    let hasPublicRow = false;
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
      if (row.syncGroups.length === 0) hasPublicRow = true;
    }
    const userRowCount = rows.length;
    for (const [cid, seq] of dedupSnapshot) rows.push(encodeDedupRow(cid, seq, startMs));
    rows.sort((a, b) =>
      a.key.model.localeCompare(b.key.model) || a.key.id.localeCompare(b.key.id),
    );

    // Unique per attempt and per owner: a fenced owner's upload must never
    // overwrite a segment the new owner named.
    const segId = `seg-l0-${String(this._nextSegmentNum++).padStart(6, "0")}-s${flushUpToSeq}-${uniqueObjectId()}`;
    const r2Key = this.segmentR2Key(segId);
    // RFC 0003 section 8.1: with the WASM codec, the segment carries a
    // document id per row and an L0 index file covers the rows whose index
    // entries changed, against each row's flushed version.
    const wasm = this.searchIndex;
    let bytes: Uint8Array;
    let indexFile: { id: string; bytes: Uint8Array } | null = null;
    let indexUpdate: IndexUpdate | null = null;
    let flushedDocIds: Array<number | null> | null = null;
    if (wasm && this._rowSource) {
      const bases = await this._rowSource.flushedBases(rows.filter((r) => !isSystemModel(r.key.model)).map((r) => r.key));
      const indexFileId = `idx-c-${uniqueObjectId()}`;
      const out = consolidateIndex(wasm, {
        schemaJson: JSON.stringify(this.schema),
        index: this._root!.index,
        fingerprint: this.indexFingerprint(wasm),
        rows: rows.map(({ key, row }) => {
          const base = bases.get(`${key.model}\x1f${key.id}`) ?? null;
          return { key, row, old: base?.row ?? null, oldDocId: base?.docId ?? null };
        }),
        segmentId: segId,
        indexFileId,
        schemaVersion: this.schemaVersion,
        ...((this._codec as { blockSize?: number }).blockSize !== undefined
          ? { blockSize: (this._codec as { blockSize?: number }).blockSize }
          : {}),
      });
      bytes = out.segment;
      indexUpdate = out.update;
      flushedDocIds = out.docIds;
      if (out.indexFile) indexFile = { id: indexFileId, bytes: out.indexFile };
    } else {
      bytes = this._codec.buildSegment(this.schema, rows, segId, 0, this.schemaVersion);
    }

    const meta: SegmentMeta = {
      id: segId,
      level: 0,
      minSeq: minSeq === Number.MAX_SAFE_INTEGER ? flushUpToSeq : minSeq,
      maxSeq: maxSeq || flushUpToSeq,
      byteSize: bytes.byteLength,
      rowCount: rows.length,
      syncGroups: capSyncGroups(syncGroupSet, this._maxSyncGroupsPerSegment, hasPublicRow),
      schemaVersion: this.schemaVersion,
      ...(rowKeyBounds(rows) ?? {}),
      footer: segmentFooterLoc(bytes),
    };
    const immutable = {
      contentType: "application/octet-stream",
      cacheControl: "public, max-age=31536000, immutable",
    };

    // The snapshot is taken: commits may go on while it uploads.
    unlockCommits?.();
    try {
      await uploadState();
      await this._objectStore!.put(r2Key, bytes, { httpMetadata: immutable });
      if (packEvents) {
        // Before the manifest swap and the WAL trim, so the deltas never exist
        // nowhere. The key is the seq range the consolidation covers;
        // "conflict" means an earlier attempt already wrote this exact range.
        await this._objectStore!.put(
          packObjectKey(this.r2Prefix(), prevFlushedSeq + 1, flushUpToSeq),
          encodeDeltaPack(packEvents),
          { httpMetadata: immutable, onlyIf: { absent: true } },
        );
      }
      // Uploaded before the swap, named only by it: a failed or fenced swap
      // leaves an orphan for the sweeper.
      if (indexFile) await putIndexFile(this._objectStore!, this.r2Prefix(), indexFile.id, indexFile.bytes);
      // From here until the row bases below are updated, readers of the
      // tail wait: the manifest may already name the new document ids.
      this._publishing = new Promise<void>((resolve) => {
        settlePublishing = resolve;
      });
      await this.withManifestLock(() =>
        this.swapRoot((current) =>
          // Already there: the swap landed but its response was lost.
          current.l0.some((s) => s.id === meta.id)
            ? null
            : {
                ...current,
                ...snapshot,
                // Ids and statistics change in the same swap as the rows.
                index: wasm && indexUpdate ? applyIndexUpdate(wasm, current.index, indexUpdate) : current.index,
                // A takeover raises the epoch in the swap that makes its recovered batches durable.
                epoch: Math.max(current.epoch, this._ownerEpoch),
                flushedSeq: Math.max(current.flushedSeq, flushUpToSeq),
                l0: [...current.l0, meta],
                schemaVersion: Math.max(current.schemaVersion, this.schemaVersion),
                // `startMs` is before the snapshot: nothing in it was deleted later.
                ...recordSeqCheckpoint(
                  current,
                  Math.max(current.flushedSeq, flushUpToSeq),
                  startMs,
                  this._tombstoneRetentionMs,
                ),
              },
        ),
      );
    } catch (err) {
      // Restore dirty keys on a failed upload or swap so the next flush retries
      // them. An uploaded segment stays behind for the orphan sweeper.
      for (const k of snapshotKeys) this._dirtyKeys.add(k);
      endPublishing(false);
      throw err;
    }

    try {
      this._flushedReceiptGen = generation;
      this._flushedOutboxGen = outboxGeneration;
      await this.afterConsolidationSwap(flushUpToSeq, dedupSnapshot, flushedDocIds, rows);
    } finally {
      endPublishing(true);
    }
    this.evictColdRows();

    this._onMetric?.({
      type: "flush_l0",
      workspaceId: this.workspaceId,
      partitionId: this.partitionId,
      durationMs: Date.now() - startMs,
      count: userRowCount,
      bytes: bytes.byteLength,
    });

    // If new writes crossed the threshold while we were uploading, chain another flush in background mode.
    if (this._flushMode === "background" && this.shouldFlush()) {
      const followUp = Promise.resolve().then(() => this.flushL0ToR2()).catch(() => null);
      this._waitUntil?.(followUp);
    }

    const compaction = this.maybeAutoCompact();
    if (compaction) {
      if (this._flushMode === "inline") await compaction;
      else this._waitUntil?.(compaction);
    }

    return meta;
  }

  /** Bookkeeping after a consolidation's manifest swap: counters, WAL trim, row bases. */
  private async afterConsolidationSwap(
    flushUpToSeq: number,
    dedupSnapshot: Array<[string, number]>,
    flushedDocIds: Array<number | null> | null,
    rows: Array<{ key: RowKey; row: RowState }>,
  ): Promise<void> {
    this._manifest.generation += 1;
    this._manifest.flushedSeq = Math.max(this._manifest.flushedSeq, flushUpToSeq);
    if (this._extWal && this._root) {
      // A consolidation by the previous owner may have landed just before the takeover swap.
      this._manifest.flushedSeq = Math.max(this._manifest.flushedSeq, this._root.flushedSeq);
      this._manifest.headSeq = Math.max(this._manifest.headSeq, this._manifest.flushedSeq);
      this._durableSeq = Math.max(this._durableSeq, this._manifest.flushedSeq);
    }
    this._manifest.schemaVersion = this.schemaVersion;
    this._wal = this._wal.filter((e) => e.seq > flushUpToSeq);
    if (this._flushThresholdBytes > 0) this._walBytes = this.sumWalBytes();

    if (this._sql) {
      const sql = this._sql;
      const commitSql = () => {
        sql.exec("DELETE FROM sb_wal WHERE seq <= ?", flushUpToSeq);
        sql.exec("DELETE FROM sb_dedup WHERE seq <= ?", flushUpToSeq);
        this.persistManifestToSql();
      };
      this._walStore!.transaction(commitSql);
    }
    if (this._extWal) {
      try {
        await this._extWal.trim(this._root?.flushedCommitPosition ?? flushUpToSeq);
      } catch (err) {
        // The manifest already covers these batches; the next trim removes them.
        this._onMetric?.({
          type: "reject",
          workspaceId: this.workspaceId,
          partitionId: this.partitionId,
          durationMs: 0,
          count: 0,
          reason: `wal_trim_error: ${err instanceof Error ? err.message : String(err)}`,
        });
      }
    }
    if (this._rowSource) {
      // The segment answers for these ids from here on.
      for (const [cid, seq] of dedupSnapshot) {
        if (this._dedup.get(cid) === seq) this._dedup.delete(cid);
      }
      this._rowSource.markFlushed(flushUpToSeq);
      if (flushedDocIds) {
        const written: Array<{ key: RowKey; row: RowState; docId: number | null }> = [];
        rows.forEach(({ key, row }, i) => {
          if (!isSystemModel(key.model)) written.push({ key, row, docId: flushedDocIds![i] ?? null });
        });
        this._rowSource.recordFlushed(written, (k) => this._dirtyKeys.has(k));
      }
    }
  }

  /**
   * Atomically swap compacted segments in the manifest (called by the out-of-band Compactor).
   * The removed segments and the levels objects the swap replaces are deleted
   * here: after `checkpointLifetimeMs`, or at once when it is 0.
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
    await this.reclaimCheckpoints();
    const removeSet = new Set(params.removeIds);
    const addedIds = new Set(params.addSegments.map((s) => s.id));
    const store = this._objectStore;
    const prefix = this.r2Prefix();
    // What the swap replaces stays behind a checkpoint (see `checkpoints.ts`);
    // one per attempt, as a rebase changes what is replaced.
    let pin = null as CompactionCheckpoint | null;
    await this.withManifestLock(() =>
      this.swapRoot(async (current) => {
        // The checkpoint object of an attempt that lost the swap goes.
        await pin?.aborted(current.checkpoints);
        const resolved = await resolveAllSegments(store, prefix, current, { cache: this._levelsCache });
        const levelSegments = [
          ...resolved.levels.filter((s) => !removeSet.has(s.id)),
          ...params.addSegments.filter((s) => s.level >= 1),
        ].sort((a, b) => a.level - b.level);
        const byLevel = new Map<number, SegmentMeta[]>();
        for (const seg of levelSegments) byLevel.set(seg.level, [...(byLevel.get(seg.level) ?? []), seg]);
        const flat = Array.from(byLevel.values()).flatMap((segs) => sortLevelSegments(segs));
        pin = new CompactionCheckpoint(
          store,
          prefix,
          [
            ...resolved.all
              .filter((s) => removeSet.has(s.id) && !addedIds.has(s.id))
              .map((s) => segmentObjectKey(prefix, s.id)),
            ...levelsManifestKeys(current.levels),
          ],
          { lifetimeMs: this._checkpointLifetimeMs },
        );
        return withCheckpoints(
          {
            ...current,
            l0: [
              ...current.l0.filter((s) => !removeSet.has(s.id)),
              ...params.addSegments.filter((s) => s.level < 1),
            ],
            levels: flat.length > 0 ? await writeLevelsManifest(store, prefix, flat) : null,
            tombstoneWatermark: Math.max(current.tombstoneWatermark, params.tombstoneWatermark ?? 0),
            schemaVersion: Math.max(current.schemaVersion, params.schemaVersion ?? 1),
          },
          await pin.apply(current.checkpoints),
        );
      }),
    );
    await pin?.committed();
    if (params.schemaVersion !== undefined) {
      this._manifest.schemaVersion = Math.max(this._manifest.schemaVersion ?? 1, params.schemaVersion);
    }
    this._manifest.generation += 1;
    this._rowSource?.invalidate();
    this.persistManifestToSql();
    return this.manifest;
  }

  /**
   * Read recent hot-tail delta events filtered by `syncGroups` with optional pagination.
   * Signals `rebootstrapRequired: true` if `afterSeq` fell behind the trimmed WAL window.
   */
  async readDelta(
    afterSeq: number,
    syncGroups: string[] | undefined,
    options?: import("@syncbase/client").DeltaOptions & { evictionPartition?: string },
  ): Promise<ServerBatch> {
    await this.ensureInitialized();
    const partitionFields = this.partitionId
      ? {
          partitionId: this.partitionId,
          partitionSeqs: { [this.partitionId]: this._manifest.headSeq },
        }
      : {};

    const target = options?.through?.headSeq ?? Infinity;
    // A flush can replace the WAL while pack reads await storage. Pair the
    // original tail with its head so no page jumps over the newly flushed range.
    const wal = this._wal;
    const visibleHead = Math.min(target, options?.through ? this.durableSeq : this.visibleHeadSeq);
    let fold = new DeltaFold(syncGroups, afterSeq, options);
    if (afterSeq < this._manifest.flushedSeq && this._manifest.headSeq > afterSeq) {
      // Behind the hot WAL: catch up from delta packs when that reads fewer
      // bytes than a bootstrap would, and packs reach back to the cursor.
      const flushedSeq = Math.min(this._manifest.flushedSeq, target);
      const caughtUp = this._deltaPacks
        ? await catchUpFromPacks(this._objectStore!, this.r2Prefix(), {
            limit: options?.limit, subscriptions: options?.subscriptions,
            afterSeq,
            flushedSeq,
            syncGroups,
            walBytes: this._flushThresholdBytes > 0 ? this._walBytes : this.sumWalBytes(),
            visibleSegmentBytes: syncGroups ? visibleSegmentBytes(this._manifest.segments, syncGroups) : Infinity,
            factor: this._catchUpFactor,
            cache: this._blockCache,
          })
        : null;
      if (!caughtUp || caughtUp.status !== "ok") {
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
      fold = caughtUp.fold;
    }

    // The hot tail. `fold` skips whatever a pack already delivered. With a
    // multi-node WAL and no speculative relay, events still waiting for their
    // append are not visible yet.
    for (const ev of wal) {
      if (fold.full) break;
      if (ev.seq <= visibleHead) fold.push(ev);
    }
    if (fold.legacy) return {
      events: [], rejected: [], headSeq: afterSeq, rebootstrapRequired: true, hasMore: false,
      ...(this.partitionId ? { rebootstrapPartitions: [this.partitionId] } : {}),
    };
    const evictedKeys = fold.evictions(this.partitionId ?? options?.evictionPartition);
    const hasMore = fold.full && fold.lastSeq < visibleHead;
    const covered = hasMore ? fold.lastSeq : visibleHead;
    return {
      events: fold.events,
      rejected: [],
      headSeq: covered,
      ...(this.partitionId
        ? { partitionId: this.partitionId, partitionSeqs: { [this.partitionId]: covered } }
        : {}),
      rebootstrapRequired: false,
      hasMore,
      ...(evictedKeys.length > 0 ? { evictedKeys } : {}),
      ...(this._speculativeRelay && this._durableSeq < visibleHead ? { durableSeq: this._durableSeq } : {}),
    };
  }

  /**
   * Direct query helper for hot unflushed rows (used to merge with R2 segments).
   * Includes tombstones and metadata-only shadows for dirty keys that moved out of
   * `syncGroups` so `EdgeSegmentReader` never resurrects deleted or revoked rows
   * from older R2 segments.
   */
  readHotRows(syncGroups: string[] | undefined, model?: string): Array<{ key: RowKey; row: RowState }> {
    this.assertWalHealthy();
    const allowed = new Set(syncGroups);
    const out: Array<{ key: RowKey; row: RowState }> = [];
    const seen = new Set<string>();

    // First include all dirty unflushed keys (including tombstones and moved-out shadows).
    for (const compound of this._flushingKeys ? new Set([...this._dirtyKeys, ...this._flushingKeys]) : this._dirtyKeys) {
      const [m, id] = compound.split("\x1f") as [string, string];
      if (model && m !== model) continue;
      const raw = this._engine.getRawConfirmed
        ? this._engine.getRawConfirmed(m, id)
        : this._engine.get(m, id);
      if (!raw) continue;
      seen.add(compound);
      const isAllowed =
        !syncGroups || raw.syncGroups.length === 0 || raw.syncGroups.some((g) => allowed.has(g));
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
          !syncGroups || item.row.syncGroups.length === 0 ||
          item.row.syncGroups.some((g) => allowed.has(g))
        ) {
          out.push(item);
        }
      }
    }
    return out;
  }

  /**
   * The tail of `model` for the edge reader (RFC 0003 section 9.4): every
   * row not in a segment yet (dirty, or in the consolidation in flight),
   * tombstones included, in full, with the document id and full-text
   * lengths of the flushed version it supersedes, and the `flushedSeq` of
   * the manifest those ids belong to. A reader holding a manifest with
   * another `flushedSeq` reloads whichever is older. Rows are not filtered
   * by sync group: the executor authorizes them. Keyed by partition id
   * (`""` without partitions).
   *
   * Until the tail changes, every call returns the object of the first one
   * (its `rows` array tells a reader that what it derived from the rows
   * still holds): callers must not change it.
   */
  async readTail(model: string, _partitionIds?: readonly string[]): Promise<Record<string, TailSnapshot>> {
    return this.readTailAt(model, false);
  }

  /**
   * `readTail` as of `durableSeq`: what a crash cannot take back. Rows that
   * WAL appends still in flight changed show their state before those
   * appends, and `headSeq` is the durable one. Unlike reading `readTail`
   * through `withDurableSnapshot`, it waits for no commit or append. Without
   * `walStore` everything is durable at once: it is `readTail`.
   */
  async readDurableTail(model: string): Promise<Record<string, TailSnapshot>> {
    await this.ensureInitialized();
    if (!this._extWal) return this.readTail(model);
    this.assertWalHealthy();
    return this.readTailAt(model, true);
  }

  private async readTailAt(model: string, durable: boolean): Promise<Record<string, TailSnapshot>> {
    await this.ensureInitialized();
    const fullText = (this.schema.models[model]?.fields ?? []).filter((f) => f.fullText).map((f) => f.name);
    const memos = durable ? this._durableTailMemo : this._tailMemo;
    const pid = this.partitionId ?? "";
    const prefix = `${model}\x1f`;
    for (let attempt = 0; ; attempt++) {
      while (this._publishing) await this._publishing;
      // From here to the bases read nothing yields: the rows, the pre-images
      // and the stamp are of one moment.
      const stamp = durable ? this.durableTailStamp() : this.tailStamp();
      const memo = memos.get(model);
      if (memo?.stamp === stamp) return memo.tails;
      const generation = this._tailGeneration;
      const flushedSeq = this._manifest.flushedSeq;
      const durableSeq = this._durableSeq;
      const headSeq = durable ? Math.max(durableSeq, flushedSeq) : this._manifest.headSeq;
      const rev = this._tailRev;
      // A memo of this generation (same rows unflushed, same flushed versions under them) is
      // brought up to date: only the rows changed since it are read again.
      const dropped = this._tailChangesDropped;
      const prev =
        memo &&
        memo.generation === generation &&
        memo.flushedSeq === flushedSeq &&
        memo.rev >= dropped.rev &&
        (!durable || memo.durableSeq >= dropped.seq)
          ? memo
          : undefined;
      const candidates = new Set<string>();
      if (prev) {
        for (const e of this._tailChanges) {
          if (!e.key.startsWith(prefix)) continue;
          // Durable: an event's rows change when it becomes durable, not when it is applied.
          const changed = durable && e.seq > 0 ? e.seq > prev.durableSeq && e.seq <= durableSeq : e.rev > prev.rev;
          if (changed) candidates.add(e.key);
        }
      } else {
        for (const k of this._dirtyKeys) if (k.startsWith(prefix)) candidates.add(k);
        for (const k of this._flushingKeys ?? []) if (k.startsWith(prefix)) candidates.add(k);
      }
      const found: Array<{ compound: string; key: RowKey; row: RowState }> = [];
      const gone: RowKey[] = [];
      for (const compound of candidates) {
        const id = compound.slice(prefix.length);
        let row: RowState | null = null;
        if (this._dirtyKeys.has(compound) || this._flushingKeys?.has(compound)) {
          const pre = durable ? this._preImages.get(compound)?.find((p) => p.seq > durableSeq) : undefined;
          // Changed by appends in flight: as it was before them (not in the tail then: in segments, or absent).
          if (pre) row = pre.inTail ? pre.row : null;
          else row = this.rawRow(model, id);
        }
        if (row) found.push({ compound, key: { model, id }, row });
        else if (prev?.byKey.has(compound)) gone.push({ model, id });
      }
      // A row's flushed version is the same one until the next consolidation publishes.
      const fresh = found.filter((f) => !prev?.byKey.has(f.compound)).map((f) => f.key);
      const bases = this._rowSource && fresh.length > 0 ? await this._rowSource.flushedBases(fresh) : null;
      if (this._publishing || this._tailGeneration !== generation) {
        if (attempt >= 8) throw new Error("readTail: consolidations kept landing; retry");
        continue;
      }
      if (this._flushedLens.generation !== generation) this._flushedLens = { generation, byKey: new Map() };
      const lensByKey = this._flushedLens.byKey;
      const byKey = new Map(prev?.byKey);
      for (const k of gone) byKey.delete(`${k.model}\x1f${k.id}`);
      const upserts: IndexTailRow[] = [];
      for (const { compound, key, row } of found) {
        const before = prev?.byKey.get(compound);
        if (before) {
          // The same pre-image: nothing changed.
          if (before.row === row) continue;
          const t: IndexTailRow = { key, row, flushedDocId: before.flushedDocId, flushedLens: before.flushedLens ?? {} };
          byKey.set(compound, t);
          upserts.push(t);
          continue;
        }
        const base = bases?.get(compound) ?? null;
        const flushedDocId = base?.docId ?? null;
        const known = lensByKey.get(compound);
        let flushedLens: Record<string, number>;
        if (known && known.docId === flushedDocId) {
          flushedLens = known.lens;
        } else {
          flushedLens = {};
          if (base && !isRowDeleted(base.row)) {
            for (const f of fullText) {
              const e = base.row.fields[f];
              if (e?.kind === "scalar" && typeof e.value === "string") {
                const n = fullTextLength(e.value);
                if (n > 0) flushedLens[f] = n;
              }
            }
          }
          lensByKey.set(compound, { docId: flushedDocId, lens: flushedLens });
        }
        const t: IndexTailRow = { key, row, flushedDocId, flushedLens };
        byKey.set(compound, t);
        upserts.push(t);
      }
      const base = prev?.tails[pid];
      let snapshot: TailSnapshot;
      if (base && upserts.length === 0 && gone.length === 0) {
        // Same rows: the same array tells a reader that what it derived from them still holds.
        snapshot = { rows: base.rows, flushedSeq, headSeq };
      } else {
        snapshot = { rows: [...byKey.values()], flushedSeq, headSeq };
        if (base) snapshot.delta = { base: base.rows, upserts, removed: gone };
      }
      const tails = { [pid]: snapshot };
      // The rows were read at `stamp` and `rev`: a write since then makes the next call read again.
      memos.set(model, { stamp, tails, generation, flushedSeq, rev, durableSeq, byKey });
      this.pruneTailChanges();
      return tails;
    }
  }

  /**
   * Record the state before `events` of every row they change
   * (`readDurableTail`). Call before applying them; `events` change distinct rows.
   */
  private notePreImages(events: readonly CommittedEvent[]): void {
    if (!this._extWal) return;
    for (const ev of events) {
      for (const key of mutationOpRowKeys(ev.op)) {
        const compound = `${key.model}\x1f${key.id}`;
        let pre = this._preImages.get(compound);
        if (!pre) this._preImages.set(compound, (pre = []));
        while (pre.length > 0 && pre[0]!.seq <= this._durableSeq) pre.shift();
        if (pre[pre.length - 1]?.seq === ev.seq) continue;
        const inTail = this._dirtyKeys.has(compound) || (this._flushingKeys?.has(compound) ?? false);
        pre.push({ seq: ev.seq, inTail, row: inTail ? this.rawRow(key.model, key.id) : null });
      }
    }
  }

  /**
   * Changes whenever the durable tail may have: durability advancing, or a
   * consolidation starting, failing or publishing. Events above `durableSeq`
   * are not in it, so commits alone leave it.
   */
  private durableTailStamp(): string {
    return [this._tailGeneration, this._manifest.flushedSeq, this._durableSeq, this._flushingKeys?.size ?? -1].join(":");
  }

  /**
   * The root manifest this sequencer holds, with its segments resolved: what
   * `readResolvedManifest` returns for its prefix, without reading
   * `manifest.json`. The same object until the root changes. `null` before
   * initialization.
   */
  currentResolvedManifest(): ResolvedManifest | null {
    return this._resolvedRoot;
  }

  /**
   * Changes whenever the tail of a model may have: a commit or a hydration
   * (the engine's rows, the head), a consolidation starting, failing or
   * publishing (which rows are unflushed, their flushed versions).
   */
  private tailStamp(): string {
    return [
      this._tailGeneration,
      this._manifest.flushedSeq,
      this._manifest.headSeq,
      this._engineWrites,
      this._dirtyKeys.size,
      this._flushingKeys?.size ?? -1,
    ].join(":");
  }

  /** Look up one authoritative row, loading it from segments first when it is cold. */
  async getAuthoritativeRow(model: string, id: string): Promise<RowState | null> {
    await this.ensureInitialized();
    await this.ensureRowsLoaded([{ model, id }]);
    return this._engine.get(model, id);
  }

  r2Prefix(): string {
    return this.options.storagePrefix ?? workspaceStoragePrefix(this.workspaceId, this.partitionId, this._keyPrefixMode);
  }

  hasDirtyOrFlushingRows(): boolean {
    return this._dirtyKeys.size > 0 || this.privateDirty || this._flushingKeys !== null;
  }

  segmentR2Key(segId: string): string {
    return `${this.r2Prefix()}/segments/${segId}.sbseg`;
  }

  manifestR2Key(): string {
    return `${this.r2Prefix()}/manifest.json`;
  }

  private assertCanPublish(): void {
    this.assertWalHealthy();
    if (this.options.isFenced?.()) throw new Error("scope_deleted");
    if (this._ownerEpoch && (this._root?.epoch ?? 0) > this._ownerEpoch) throw new WalFencedError();
  }

  private persistManifestToSql(headSeq = this._manifest.headSeq): void {
    if (!this._sql) return;
    this.assertCanPublish();
    // The object store holds the segment list, so SQLite keeps only the counters.
    this._sql.exec(
      `INSERT INTO sb_manifest (id, json) VALUES (1, ?)
       ON CONFLICT(id) DO UPDATE SET json = json_set(excluded.json, '$.headSeq',
         MAX(COALESCE(json_extract(sb_manifest.json, '$.headSeq'), 0), json_extract(excluded.json, '$.headSeq')))`,
      JSON.stringify({ ...this._manifest, headSeq, segments: [] }),
    );
  }
}
