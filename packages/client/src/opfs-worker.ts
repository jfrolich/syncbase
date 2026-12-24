import { decodeRow, decodeRows, encodeRows } from "./row-codec.ts";
import type { CommandDefinition } from "./command.ts";
import { type DeclarativeMigration, type MigrationRegistry, type SchemaMigration, setMigrationWasm, toMigrationRegistry } from "./migration.ts";
import { isPartitioned, type PartitionResolver } from "./partitions.ts";
import type { IdClash, MutationOp, PartitionCursorMap, PendingMutation, RowKey, ServerBatch } from "./types.ts";
import { decodeWire, encodeWire } from "./wire.ts";
import type { HostTrace } from "./host-trace.ts";
import { schemaFingerprint } from "./schema.ts";
import { parseScopeKey } from "./decorators.ts";
import type { SchemaDescriptor } from "./types.ts";

interface SourceProgress {
  workspaceCursor: number;
  scopeSeqs: Record<string, number>;
  scopeMeta: Record<string, { lastDetachedAtMs: number }>;
}

function emptyProgress(): SourceProgress {
  return { workspaceCursor: 0, scopeSeqs: {}, scopeMeta: {} };
}
import { commandApply, opToRustJson, rustJsonToOp, type RustWasmEngineInstance, type RustWasmModule } from "./engine-binding.ts";
import type { BroadcastChannelLike, WebLocksLike } from "./shared-syncbase-host.ts";

interface SyncAccessHandleLike {
  getSize(): number;
  truncate(newSize: number): void;
  read(buffer: ArrayBufferView, options?: { at?: number }): number;
  write(buffer: ArrayBufferView, options?: { at?: number }): number;
  flush(): void;
  close(): void;
}

interface WritableFileStreamLike {
  write(data: Uint8Array): Promise<void>;
  close(): Promise<void>;
}

export interface OpfsFileHandleLike {
  createSyncAccessHandle?(): Promise<SyncAccessHandleLike>;
  createWritable?(): Promise<WritableFileStreamLike>;
  getFile?(): Promise<{ arrayBuffer(): Promise<ArrayBuffer> }>;
}

export interface OpfsDirectoryHandleLike {
  getDirectoryHandle(name: string, options?: { create?: boolean }): Promise<OpfsDirectoryHandleLike>;
  getFileHandle(name: string, options?: { create?: boolean }): Promise<OpfsFileHandleLike>;
  removeEntry(name: string, options?: { recursive?: boolean }): Promise<void>;
  /** The entry names (`FileSystemDirectoryHandle.keys()`); without it nothing is swept. */
  keys?(): AsyncIterable<string>;
}

/** What `pending.sbw1` holds. */
interface SavedPending {
  schemaVersion: number;
  writes: PendingMutation[];
}

interface OpfsDirs {
  dbDir: OpfsDirectoryHandleLike;
  /** The engine's stored objects: segments and index files. */
  objDir: OpfsDirectoryHandleLike;
}

/**
 * `uninitialized --init ok--> ready`. A failed `init` stays `uninitialized`, so
 * the engine is never used half-restored. `dirs` is `null` when the worker has
 * no OPFS (the engine then runs in memory only).
 */
type OpfsWorkerHostState =
  | { status: "uninitialized" }
  | {
      status: "ready";
      dbName: string;
      engine: RustWasmEngineInstance;
      dirs: OpfsDirs | null;
      /**
       * Live writes of the default view the host applied and the server has not settled, by
       * `clientEventId` (RFC 0004 section 6.5): saved in `pending.sbw1` before an update
       * acknowledges them.
       */
      livePending: Map<string, PendingMutation>;
      dirtySinceFlush: number;
      /** Stored object of the engine -> its file in OPFS, for every one whose bytes are on disk. */
      objectsOnDisk: Map<string, string>;
      /** Every object file in OPFS, also those only the saved manifest names: deleted once a newer manifest is saved. */
      files: Set<string>;
      /** Per-partition cursors of a partitioned workspace (the host's sync loop keeps them, `host-sync.ts`). */
      partitionSeqs: PartitionCursorMap;
      /**
       * The sync groups whose rows the replica holds, all of them up to its cursors. `null` until a
       * bootstrap finished: nothing is saved before that, so a saved manifest always names a
       * complete replica, and a kill leaves the old one or the new one.
       */
      syncGroups: string[] | null;
      /** What the engine's stored objects cover, as of the last flush: saved with them. */
      flushed: Coverage;
      /** `manifest.json` as last written (`null`: not written by this host, or the write failed). */
      savedManifest: string | null;
    };

/** What a replica covers: the cursors of its sources, its sync groups and partial slices. */
interface Coverage {
  progress: SourceProgress;
  partitionSeqs: PartitionCursorMap;
  syncGroups: string[] | null;
  slicesJson: string;
}

function noCoverage(): Coverage {
  return { progress: emptyProgress(), partitionSeqs: {}, syncGroups: null, slicesJson: "[]" };
}

type ReadyHost = Extract<OpfsWorkerHostState, { status: "ready" }>;

/**
 * Layout version of `manifest.json`. A replica written in another layout is discarded and
 * re-synced; the writes not sent yet stay. It saves the engine's own stored state (RFC 0004 section 10.6): every
 * segment and index file the engine names, under file names unique per session (see
 * `writeObject`), and its manifest, so a reopen decodes and indexes nothing.
 */
const OPFS_FORMAT = 5;

export interface OpfsWorkerHostOptions {
  /** Auto-flush dirty L0 `SBSEG001` segments to OPFS after this many server batches (default: 40). */
  autoFlushThreshold?: number;
  /**
   * Also flush this long after the last change (default: 300 ms), so that closing the
   * app soon after a small sync still leaves a replica to reopen from. `0` disables it.
   */
  idleFlushMs?: number;
  /** Compact the local segments into one once this many exist (default: 8). */
  compactAtSegments?: number;
  /** Optional custom OPFS root directory provider (for deterministic unit tests). */
  getOpfsRoot?: () => Promise<OpfsDirectoryHandleLike | null>;
  /**
   * The browser's OPFS replica is opened by one host at a time: with the default root and Web
   * Locks available, the host holds the lock `syncbase-db:<dbName>` while it lives. Each build
   * of an app has a worker of its own, so after a deploy a tab opened or reloaded while a tab
   * of the build before is open starts a second host. It asks the one that holds the lock to
   * hand the replica over (`onDatabaseTakeover`) and has it a moment later.
   *
   * This is called when the holder does not hand it over (a build from before hand-overs, or a
   * host that hangs: no answer within a second). The host then runs without the saved replica
   * for as long as it lives: it loads from the server as on a first visit, and saves nothing.
   */
  onDatabaseUnavailable?: () => void;
  /**
   * A host of another build asked for the replica this host holds (`from`: the worker it runs
   * in, `null` when it runs in none a tab could connect to). Called once. The lock is released
   * when the returned promise settles, and this host must not touch the replica after that:
   * save what it holds, tell its tabs where to go, and close. Without it this host keeps the
   * replica while it lives.
   */
  onDatabaseTakeover?: (from: HostAddress | null) => void | Promise<void>;
  /** The worker this host runs in: sent along when it asks another host for the replica. */
  address?: HostAddress;
  /**
   * The Web Locks and the channel of the replica's lock (default: `navigator.locks` and
   * `BroadcastChannel`). For tests: with them the lock is also held with a custom root.
   * `ackMs`: how long a holder has to say it hands over (default 1,000).
   */
  databaseLock?: { locks: WebLocksLike; createChannel: (name: string) => BroadcastChannelLike; ackMs?: number };
  /**
   * Time budget of one step of a background job (flush, compaction, index merge,
   * checkpoint, eviction; RFC 0004 section 10.3) or of a server batch or hydration slice, in
   * ms (default: 3). The engine checks it between units of work, so a step runs up to about
   * one unit over it (steps of about 4 ms): a query waits for at most one step and one live
   * update part, under 8 ms.
   */
  stepBudgetMs?: number;
  /**
   * Run one step of a job (`priority` 2; 1 under back-pressure) or of a large server batch or
   * hydration (1). `SharedSyncbaseHost` queues it behind live queries (priority 0); the
   * default runs it after a macrotask yield, so messages that arrived meanwhile are handled
   * first.
   */
  scheduleStep?: (step: () => void, priority: 1 | 2) => Promise<void>;
  /** Phases of the open, ingests and jobs (benchmarks, `host-trace.ts`). */
  trace?: HostTrace;
  /**
   * Back-pressure (RFC 0004 section 10.3): while a flush runs and the active memtable holds
   * more rows than this, flush steps queue with server batches and hydration slices
   * (priority 1); past twice this, ingest waits for the flush to finish (default: 50,000).
   */
  maxMemtableRows?: number;
  /** A server batch or rows frame up to this many bytes is applied in one call; larger ones in slices (default: 64 KB). */
  ingestDirectBytes?: number;
  /** Events or rows per ingest slice; a slice is one engine write (default: 64). */
  ingestSlice?: number;
  /**
   * The app's commands (`defineCommand`), run by the engine (RFC 0004 section 8.5): a `command`
   * op of a live write expands against the engine's row, and again on every rebase. Registered
   * on every engine this host opens, before its pending writes are restored.
   */
  commands?: ReadonlyArray<CommandDefinition<any>> | Readonly<Record<string, CommandDefinition<any>>>;
  /**
   * How the server splits the workspace. With a split by sync group, field or a custom rule the
   * host fills in the partition of each write (`MutationOp.partition`).
   */
  partitions?: PartitionResolver;
  /** `idClashes` or `droppedWrites` changed. */
  onNotice?: () => void;
  /**
   * The app's schema version (default 1), saved with the replica. A replica saved at an older
   * version is migrated when the host opens it (`migrations`, rows and the host's pending
   * writes); one saved at a newer version, or with no path, is discarded and bootstrapped again.
   * A replica saved at this version under another schema (an index or a field added without a
   * new version) is rebuilt from its rows.
   */
  schemaVersion?: number;
  /** Forward migrations between schema versions (`defineMigration`, declarative migrations). */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
}

/**
 * What the host did with the replica it found (`openedReplica`): opened it as saved, migrated
 * it from an older schema version, rebuilt its indexes from its rows because it was saved under
 * another schema of the same version, or discarded it.
 */
export type OpenedReplicaOutcome = "same" | "migrated" | "rebuilt" | "discarded";

/** Outcome of a job step (`stepJob`). */
interface JobStepResult {
  state: "idle" | "running" | "done";
  kind?: string;
  segment?: { id: string } | null;
  /** Rows the job changed (an eviction); their JSON comes from `takeJobAffected`. */
  affectedCount?: number;
}

/** A write that will not reach the server, or that it refused when the tab that made it was closed. */
export interface DroppedWrite {
  clientEventId: string;
  op: MutationOp;
  error: string;
}

const MAX_NOTICES = 100;

/** `op`, naming the partition the engine settled for it. */
export function withPartition(op: MutationOp, partition: string | undefined): MutationOp {
  return partition === undefined || partition === op.partition ? op : { ...op, partition };
}

/** Resolve after one macrotask, so pending messages and timers run first. */
export function yieldMacrotask(): Promise<void> {
  if (typeof MessageChannel === "function") {
    return new Promise((resolve) => {
      const ch = new MessageChannel();
      ch.port1.onmessage = () => {
        ch.port1.close();
        resolve();
      };
      ch.port2.postMessage(null);
    });
  }
  return new Promise((resolve) => setTimeout(resolve, 0));
}

/**
 * Off-main-thread browser Worker / SharedWorker host persisting `syncbase-wasm`
 * immutable `SBSEG001` segments, manifest, and pending offline mutations durably
 * onto OPFS.
 *
 * Uses `FileSystemSyncAccessHandle` in Dedicated Workers and transparently falls
 * back to OPFS `createWritable()` / `getFile()` in SharedWorkers (where
 * `createSyncAccessHandle` is unavailable in Chrome/Safari).
 *
 * Idempotent `init`: when multiple tabs connect to one `SharedWorker`, Tab 2+
 * immediately attach to the single already-warm Rust WASM memory image without
 * re-reading OPFS or duplicating memory!
 */
export class OpfsWorkerHost {
  private readonly _wasm: RustWasmModule;
  private readonly _autoFlushThreshold: number;
  private readonly _idleFlushMs: number;
  private readonly _compactAtSegments: number;
  private readonly _stepBudgetMs: number;
  private readonly _scheduleStep: (step: () => void, priority: 1 | 2) => Promise<void>;
  /** Server batches and hydrations in order: a slice never runs ahead of an earlier ingest. */
  private _ingest: Promise<unknown> = Promise.resolve();
  private _ingesting = 0;
  private readonly _maxMemtableRows: number;
  private readonly _ingestDirectBytes: number;
  private readonly _ingestSlice: number;
  private _idleTimer: ReturnType<typeof setTimeout> | null = null;
  /** Object files the sweep at open removed (none named by the manifest it opened). */
  private _orphanSweep: Promise<number> = Promise.resolve(0);
  /** Serializes flushes and compactions, so two never write the manifest at once. */
  private _io: Promise<unknown> = Promise.resolve();
  /**
   * Bumped whenever confirmed state is cleared. A tab that has not seen the latest
   * clear may still hold markers for slices whose rows are gone, so its reports are ignored.
   */
  private _resetEpoch = 0;
  /** Prefix of every object file this host writes, so files of different sessions never share a name. */
  private readonly _fileNonce = `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;
  private readonly _getOpfsRoot: () => Promise<OpfsDirectoryHandleLike | null>;
  private _state: OpfsWorkerHostState = { status: "uninitialized" };
  private _initInFlight: Promise<{
    headSeq: number;
    opfs: boolean;
    alreadyWarm: boolean;
    hasSnapshot: boolean;
    schemaVersion: number;
  }> | null = null;

  private readonly _commands: ReadonlyArray<CommandDefinition<any>>;
  private readonly _partitions?: PartitionResolver;
  private readonly _onNotice?: () => void;

  /** IDs two partitions share, as met since this host opened (the first `MAX_NOTICES`). */
  readonly idClashes = new Map<string, IdClash>();
  /** The open tab that made each waiting write, by `clientEventId`: it hears of a reject. */
  private readonly _writers = new Map<string, string>();
  /** Writes this client gave up (the first `MAX_NOTICES`). */
  readonly droppedWrites: DroppedWrite[] = [];

  constructor(wasm: RustWasmModule, options: OpfsWorkerHostOptions = {}) {
    this._wasm = wasm;
    setMigrationWasm(wasm);
    const defs = options.commands;
    this._commands = Array.isArray(defs) ? defs : Object.values(defs ?? {});
    this._partitions = options.partitions;
    this._onNotice = options.onNotice;
    this._autoFlushThreshold = options.autoFlushThreshold ?? 40;
    this._idleFlushMs = options.idleFlushMs ?? 300;
    this._compactAtSegments = options.compactAtSegments ?? 8;
    this._stepBudgetMs = options.stepBudgetMs ?? 3;
    this._maxMemtableRows = options.maxMemtableRows ?? 50_000;
    this._ingestDirectBytes = options.ingestDirectBytes ?? 64 * 1024;
    this._ingestSlice = options.ingestSlice ?? 64;
    this._schemaVersion = options.schemaVersion ?? 1;
    this._migrations = toMigrationRegistry(options.migrations);
    this._scheduleStep =
      options.scheduleStep ??
      (async (step) => {
        await yieldMacrotask();
        step();
      });
    this._customRoot = options.getOpfsRoot !== undefined;
    this._onDatabaseUnavailable = options.onDatabaseUnavailable;
    this._onDatabaseTakeover = options.onDatabaseTakeover;
    this._address = options.address;
    this._databaseLock = options.databaseLock;
    this._trace = options.trace;
    this._getOpfsRoot =
      options.getOpfsRoot ??
      (async () => {
        if (typeof navigator === "undefined" || !navigator.storage?.getDirectory) {
          return null;
        }
        return (await navigator.storage.getDirectory()) as unknown as OpfsDirectoryHandleLike;
      });
  }

  private readonly _customRoot: boolean;
  private readonly _onDatabaseUnavailable?: () => void;
  private readonly _onDatabaseTakeover?: (from: HostAddress | null) => void | Promise<void>;
  private readonly _address?: HostAddress;
  private readonly _databaseLock?: { locks: WebLocksLike; createChannel: (name: string) => BroadcastChannelLike; ackMs?: number };
  /** The replica locks this host asked for, by name, and the outcome: asked once each. */
  private readonly _databaseLocks = new Map<string, Promise<LockOutcome>>();
  /** The replica came from a host that was running: its tabs may still show rows of it. */
  tookOver = false;
  private readonly _trace?: HostTrace;

  get isReady(): boolean {
    return this._state.status === "ready";
  }

  /** The engine once `init` succeeded (live queries run on it, `SharedSyncbaseHost`). */
  get engine(): RustWasmEngineInstance | null {
    return this._state.status === "ready" ? this._state.engine : null;
  }

  /** The schema the engine was opened with (JSON), once ready. */
  private readonly _schemaVersion: number;
  private readonly _migrations: MigrationRegistry;

  /** The app's schema version this host runs (`OpfsWorkerHostOptions.schemaVersion`). */
  get schemaVersion(): number {
    return this._schemaVersion;
  }

  /** How the replica was opened: `migrated` from an older version, `discarded` (newer, or no path). */
  get openedReplica(): { savedVersion: number; outcome: OpenedReplicaOutcome } | null {
    return this._openedReplica;
  }

  private _openedReplica: { savedVersion: number; outcome: OpenedReplicaOutcome } | null = null;

  get schemaJson(): string | null {
    return this._state.status === "ready" ? this._schemaJson : null;
  }

  private _schemaJson: string | null = null;
  // A speculative prefix may disappear on failover. Keep its original writes in
  // pending.sbw1 and the last durable manifest and its objects intact until then.
  private provisional = false;
  // Rows left the segments while a flush may be running, whose coverage still counts them: a purge,
  // a clear, or a hydration with a row that replaces one of another partition. No save until a
  // flush that started after it.
  private segmentsBehind = false;
  private heldWrites: PendingMutation[] = [];

  setProvisional(active: boolean, held: PendingMutation[]) {
    const ready = this.requireReady();
    const released = this.heldWrites.length > held.length;
    this.heldWrites = held;
    if (released) void this.savePendingFile(ready);
    if (this.provisional && !active) this.scheduleIdleFlush(ready);
    this.provisional = active;
  }

  private progress = emptyProgress();
  readonly drafts = new Map<string, Map<string, { scopeKey: string; op: PendingMutation["op"] }>>();

  get workspaceCursor() { return this.progress.workspaceCursor; }
  get scopeSeqs() { return this.progress.scopeSeqs; }
  get scopeMeta() { return this.progress.scopeMeta; }

  advanceSource(cursor: number, key?: string) {
    if (key) this.scopeSeqs[key] = cursor;
    else this.progress.workspaceCursor = cursor;
    this.scheduleIdleFlush(this.requireReady());
  }

  markDetached(key: string) {
    this.scopeMeta[key] = { lastDetachedAtMs: Date.now() };
    this.scheduleIdleFlush(this.requireReady());
  }

  async forgetScope(key: string) {
    delete this.scopeSeqs[key];
    delete this.scopeMeta[key];
    await this.flushL0();
  }

  scopeModels(key: string) {
    const { kind } = parseScopeKey(key);
    const schema = JSON.parse(this.schemaJson!) as SchemaDescriptor;
    return Object.values(schema.models).filter(m => m.scope?.kind === kind);
  }

  replaceScopeConfirmed(key: string, rows: Uint8Array) {
    const ready = this.requireReady();
    const models = this.scopeModels(key).map(m => [m.name, m.scope!.foreignKey]);
    return this.serialized(async () => {
      ready.engine.replaceScopeConfirmed!(JSON.stringify(models), parseScopeKey(key).id, rows);
      this.afterWrite(ready);
    });
  }
  /** `schemaFingerprint` of `_schemaJson`: saved with the replica, which is indexed for that schema. */
  private _schemaHash = "";

  get hasOpfs(): boolean {
    return this._state.status === "ready" && this._state.dirs !== null;
  }

  /**
   * Open the engine with `schemaJson` and restore the replica `dbName` (once: a second call
   * answers with the open engine's cursor).
   */
  async init(schemaJson: string, dbName: string): Promise<{
    headSeq: number;
    opfs: boolean;
    alreadyWarm: boolean;
    hasSnapshot: boolean;
    schemaVersion: number;
    resetEpoch: number;
  }> {
    const res = await this.initOnce(schemaJson, dbName);
    return { ...res, resetEpoch: this._resetEpoch };
  }

  /** A sync page has one publication point. No flush can capture the rows
   * without their source cursors, or publish an intermediate eviction. */
  applySyncPage(publish: (engine: RustWasmEngineInstance) => void): Promise<void> {
    const ready = this.requireReady();
    return this.serialized(async () => {
      publish(ready.engine);
      this.afterSettle(ready);
      this.afterWrite(ready);
    });
  }

  /** Apply a server batch (wire JSON); one over `ingestDirectBytes` is applied in slices. Answers with the affected rows (or their number, sliced). */
  async applyServerBatch(batchJson: string): Promise<unknown> {
    const ready = this.requireReady();
    const affected = await this.ingest(
      ready,
      batchJson.length,
      () => ready.engine.applyServerBatch(batchJson),
      [() => ready.engine.beginServerBatch(batchJson)],
    );
    this.afterSettle(ready);
    return affected;
  }

  /** Whether an ingest of `bytes` now runs in steps (over `ingestDirectBytes`, or behind another one). */
  ingestsInSteps(bytes: number): boolean {
    return this._ingesting > 0 || bytes > this._ingestDirectBytes;
  }

  /**
   * Merge a rows frame (`encodeRows`) into the confirmed state, in slices when large. Several
   * frames (a large slice encoded in parts) are one ingest: tabs see none of it before all of it,
   * and the engine holds one part at a time (a 16,700-row slice as one frame was 20 MB copied
   * into WebAssembly memory, which never shrinks: RFC 0004 section 10.8).
   */
  async hydrateRows(rows: Uint8Array | readonly Uint8Array[], headSeq?: number): Promise<unknown> {
    const ready = this.requireReady();
    const head = headSeq !== undefined ? BigInt(headSeq) : undefined;
    const parts = rows instanceof Uint8Array ? [rows] : rows;
    const bytes = parts.reduce((n, p) => n + p.byteLength, 0);
    return this.ingest(
      ready,
      parts.length === 1 ? bytes : Infinity,
      () => ready.engine.hydrateRows(parts[0]!, head),
      parts.map((p, i) => () => ready.engine.beginHydrate(p, i === parts.length - 1 ? head : undefined)),
    );
  }

  /** Flush the memtable into a segment and save it (a stepped job). */
  flushL0(): Promise<{ id: string } | null> {
    return this.flushL0Internal(this.requireReady());
  }

  /** Compact every segment into one (a stepped job) and save the replica. */
  compactAll(tombstoneWatermark: number): Promise<{ id: string } | null> {
    const ready = this.requireReady();
    return this.serialized(async () => {
      const done = await this.runJob(ready, "compact", Number(tombstoneWatermark));
      await this.runDueJobs(ready);
      if (!done?.segment) return null;
      await this.flushNow(ready);
      return done.segment;
    });
  }

  /** Fold the engine's replay log into a checkpoint, or merge every index run (stepped jobs). */
  runMaintenance(kind: "checkpoint" | "indexMerge"): Promise<boolean> {
    const ready = this.requireReady();
    return this.serialized(async () => {
      const res = await this.runJob(ready, kind, kind === "indexMerge" ? 1 : undefined);
      await this.runDueJobs(ready);
      return res !== null;
    });
  }

  /**
   * Evict rows as a stepped job (RFC 0004 section 10.3); returns how many rows it changed. With
   * `atSeq`, a row the server wrote again after the eviction was decided stays. A tagged
   * eviction only applies to rows owned by its source partition.
   */
  async evictRows(keys: NonNullable<ServerBatch["evictedKeys"]>, atSeq?: number): Promise<number> {
    const ready = this.requireReady();
    return this.serialized(async () => {
      const kept = keys.filter(({ model, id, seq = atSeq, partitionId }) => {
        if (seq === undefined && partitionId === undefined) return true;
        const bytes = ready.engine.getRawConfirmed?.(model, id);
        if (!bytes) return true;
        const row = decodeRow(bytes);
        return (seq === undefined || row.updatedSeq <= seq) && (!partitionId || !row.partition || row.partition === partitionId);
      });
      if (!kept.length) return 0;
      const done = await this.runJob(ready, "evict", undefined, JSON.stringify(kept));
      await this.runDueJobs(ready);
      if (done) await this.flushNow(ready);
      return done?.affectedCount ?? 0;
    });
  }

  /** Take rows out at once, before anything reads the replica just opened, and save it without them. */
  evictAtOpen(keys: RowKey[]): void {
    const ready = this.requireReady();
    this.segmentsBehind = true;
    ready.engine.evictRows!(JSON.stringify(keys));
    void this.flushL0Internal(ready).catch(() => {});
  }

  /** Drop every row whose non-empty sync groups miss `syncGroups`; returns how many went. */
  purge(syncGroups: string[]): number {
    const ready = this.requireReady();
    this.segmentsBehind = true;
    const affected = JSON.parse(ready.engine.purgeUnauthorizedRows!(JSON.stringify(syncGroups))) as Array<{ deleted?: boolean }>;
    this.scheduleIdleFlush(ready);
    // Rows that went (others are listed when the overlays were rebuilt around them).
    return affected.filter((a) => a.deleted).length;
  }

  /** The host's sync cursor, pending writes and loaded-slice markers (`SyncedStore`). */
  syncState(): { headSeq: number; pending: number; slicesJson: string; resetEpoch: number; opfs: boolean } {
    const ready = this.requireReady();
    return {
      headSeq: Number(ready.engine.headSeq()),
      pending: ready.livePending.size,
      slicesJson: this.slicesJson,
      resetEpoch: this._resetEpoch,
      opfs: ready.dirs !== null,
    };
  }

  /** Planner report (wire JSON) for a wire `QuerySpec`, in the optimistic view or a named overlay. */
  explain(specJson: string, analyze: boolean, overlay?: string): unknown {
    const eng = this.requireReady().engine;
    try {
      return JSON.parse(
        overlay !== undefined ? eng.explainInOverlayJson!(overlay, specJson, null, analyze) : eng.explainJson!(specJson, null, analyze),
      );
    } catch (err) {
      throw err instanceof Error ? err : new Error(String(err));
    }
  }

  /**
   * Clear the confirmed state. The app's clear removes the saved replica and the pending writes
   * too. A rebootstrap (`keepPending`) leaves both: the saved replica stays until the new one is
   * complete (`markComplete`) and the next manifest replaces it.
   */
  async clearOpfs(keepPending = false): Promise<{ resetEpoch: number }> {
    const ready = this.requireReady();
    // Synchronous part first: requests that arrive while the files are being removed see a clean engine.
    this._resetEpoch++;
    const resetEpoch = this._resetEpoch;
    if (!keepPending) ready.livePending.clear();
    ready.partitionSeqs = {};
    ready.syncGroups = null;
    this.segmentsBehind = true;
    this.progress = emptyProgress();
    ready.engine.resetConfirmedState?.();
    // Behind a flush that runs: it saves nothing any more.
    await this.serialized(async () => {
      if (keepPending || !ready.dirs) return;
      ready.objectsOnDisk.clear();
      ready.files.clear();
      ready.savedManifest = null;
      await this.wipeConfirmedFiles(ready.dirs);
      try {
        await ready.dirs.dbDir.removeEntry("pending.sbw1");
      } catch {}
      try {
        await ready.dirs.dbDir.removeEntry("pending.sbw1.bak");
      } catch {}
    });
    return { resetEpoch };
  }

  private async initOnce(
    schemaJson: string,
    dbName: string,
  ): Promise<{ headSeq: number; opfs: boolean; alreadyWarm: boolean; hasSnapshot: boolean; schemaVersion: number }> {
    if (this._state.status === "ready") {
      return {
        headSeq: Number(this._state.engine.headSeq()),
        opfs: this._state.dirs !== null,
        alreadyWarm: true,
        hasSnapshot: true,
        schemaVersion: this._schemaVersion,
      };
    }
    if (this._initInFlight) {
      const first = await this._initInFlight;
      return { ...first, alreadyWarm: true, hasSnapshot: true };
    }

    const promise = (async () => {
      const tOpen = this._trace?.now() ?? 0;
      this._schemaJson = schemaJson;
      this._schemaHash = schemaFingerprint(schemaJson);
      let engine: RustWasmEngineInstance | null = null;
      const tDirs = this._trace?.now() ?? 0;
      const dirs = await this.openOpfs(dbName);
      this._trace?.add("open.dirs", tDirs);
      let writes: PendingMutation[] = [];
      let covers = noCoverage();
      const objectsOnDisk = new Map<string, string>();
      let files = new Set<string>();
      let savedVersion = this._schemaVersion;
      // A replica is indexed for the schema that saved it. One saved before the schema's hash
      // was recorded may be any schema's, so it counts as another.
      let savedUnderThisSchema = true;
      let migrated = false;
      if (dirs) {
        const tRestore = this._trace?.now() ?? 0;
        const restored = await this.restoreFromOpfs(schemaJson, dirs, objectsOnDisk);
        this._trace?.add("open.restore", tRestore, { n: objectsOnDisk.size });
        if (restored === null) {
          // Another layout, or a file is missing: a partial replica with a cursor would never
          // be repaired by catch-up, so start empty and let the client bootstrap again.
          objectsOnDisk.clear();
          await this.wipeConfirmedFiles(dirs);
        } else {
          engine = restored.engine;
          if (restored.covers) covers = restored.covers;
          if (restored.schemaVersion !== null) savedVersion = restored.schemaVersion;
          if (restored.engine) savedUnderThisSchema = restored.schemaHash === this._schemaHash;
        }
        // Files a session wrote without a manifest naming them (it crashed between an object
        // and its manifest, or before deleting what a compaction replaced) are never read again:
        // removed in the background. This session's files have their own prefix (`_fileNonce`),
        // so none of them is a candidate.
        files = new Set(objectsOnDisk.values());
        this._orphanSweep = this.sweepOrphans(dirs.objDir, new Set(files));
        const saved = await this.readPending(dirs.dbDir);
        if (saved) {
          writes = saved.writes;
          // No replica: the file names the version this browser was last used with.
          if (restored?.schemaVersion === null) savedVersion = saved.schemaVersion;
          if (saved.schemaVersion !== this._schemaVersion) {
            if (saved.schemaVersion < this._schemaVersion && this._migrations.canMigrate(saved.schemaVersion, this._schemaVersion)) {
              writes = this._migrations.migratePendingMutations(writes, saved.schemaVersion, this._schemaVersion);
            } else {
              const error = `it was saved by version ${saved.schemaVersion} of the app's schema, which version ${this._schemaVersion} cannot read`;
              this._unsavedDrops.push(...writes.map(({ clientEventId, op }) => ({ clientEventId, op, error })));
              writes = [];
            }
            // Not saved (the storage is full): the next open migrates the file again.
            await this.writePending(dirs, writes).catch(() => {});
          }
        }
        if (savedVersion === this._schemaVersion && engine && !savedUnderThisSchema) {
          // Same version, another schema: the rows stand, the indexes are this schema's only
          // once they are built from them. The cursors, loaded slices and pending writes stay.
          const head = engine.headSeq();
          const rows = engine.exportConfirmedRows!(false);
          engine = this.newEngine(schemaJson);
          objectsOnDisk.clear();
          engine.hydrateRows(rows, head);
          migrated = true;
          this._openedReplica = { savedVersion, outcome: "rebuilt" };
        } else if (savedVersion !== this._schemaVersion) {
          // The replica was saved by another version of the app (RFC 0004 section 8.9).
          const canMigrate = savedVersion < this._schemaVersion && this._migrations.canMigrate(savedVersion, this._schemaVersion);
          const old = engine ?? this.newEngine(schemaJson);
          const head = old.headSeq();
          const rows = canMigrate ? this._migrations.migrateRows(decodeRows(old.exportConfirmedRows!(false)), savedVersion, this._schemaVersion) : [];
          engine = this.newEngine(schemaJson);
          // The saved replica stays until the migrated rows (or a bootstrap's) are saved: a kill
          // before that migrates it again.
          objectsOnDisk.clear();
          if (canMigrate) {
            engine.hydrateRows(encodeRows(rows), head);
            migrated = true;
          } else {
            covers = noCoverage();
          }
          this._openedReplica = { savedVersion, outcome: canMigrate ? "migrated" : "discarded" };
        } else {
          this._openedReplica = { savedVersion, outcome: "same" };
        }
      }
      engine ??= this.newEngine(schemaJson);
      // The pending writes go back into the engine (commands are registered).
      const livePending = new Map<string, PendingMutation>();
      for (const p of writes.sort((a, b) => a.localSeq - b.localSeq)) {
        const refused = this.restoreWrite(engine, p);
        if (refused) this._unsavedDrops.push(refused);
        else livePending.set(p.clientEventId, p);
      }
      // Reported once the file no longer lists them, or a later open could take one and send it.
      // When the storage is full, a later save reports them, or the next open drops them again.
      if (dirs && this._unsavedDrops.length) await this.writePending(dirs, [...livePending.values()]).catch(() => {});
      // Due jobs (index merges, checkpoints) are stepped by this host, never run inside a write.
      engine.setDeferJobs(true);
      this.progress = structuredClone(covers.progress);
      this._state = {
        status: "ready",
        dbName,
        engine,
        dirs,
        livePending,
        dirtySinceFlush: 0,
        objectsOnDisk,
        files,
        partitionSeqs: { ...covers.partitionSeqs },
        syncGroups: covers.syncGroups,
        flushed: covers,
        savedManifest: null,
      };
      // A migrated replica is saved again at once (segments of the new version, then the manifest).
      if (migrated) void this.flushL0().catch(() => {});
      const headSeq = Number(engine.headSeq());
      this._trace?.add("open", tOpen, { n: livePending.size });
      return {
        headSeq,
        schemaVersion: this._schemaVersion,
        opfs: dirs !== null,
        alreadyWarm: false,
        hasSnapshot: covers.syncGroups !== null || livePending.size > 0,
      };
    })();

    this._initInFlight = promise;
    try {
      return await promise;
    } finally {
      this._initInFlight = null;
    }
  }

  private flushL0Internal(ready: ReadyHost): Promise<{ id: string } | null> {
    return this.serialized(() => this.flushNow(ready));
  }

  /**
   * `flushL0Internal` for a caller that holds the `serialized` chain. No manifest is saved without
   * it: a page or scope snapshot takes the rows it changes out of the segments, and the engine
   * then holds them in memory only, so the segments alone lack rows the saved cursor covers.
   */
  private async flushNow(ready: ReadyHost): Promise<{ id: string } | null> {
    if (this.provisional) return null;
    if (this._idleTimer) {
      clearTimeout(this._idleTimer);
      this._idleTimer = null;
    }
    ready.dirtySinceFlush = 0;
    const tFlush = this._trace?.now() ?? 0;
    const rowsBefore = ready.engine.memtableRows();
    // The flush job freezes the memtable as it starts (same tick): every row the current
    // markers cover is in the frozen memtable, and batches applied while the job steps and
    // the writes below are in flight go to the new memtable, not covered by this cursor.
    const covers: Coverage = {
      progress: structuredClone(this.progress),
      partitionSeqs: { ...ready.partitionSeqs },
      syncGroups: ready.syncGroups,
      slicesJson: this.slicesJson,
    };
    this.segmentsBehind = false;
    const done = await this.runJob(ready, "flush");
    ready.flushed = covers;
    // The pending file first: a manifest whose state settled a write never sits next to a
    // file that still lists it (a reopen would send it again). Then the new objects, the
    // manifest last: a crash at any await leaves the previous manifest naming complete files.
    if (this.settleLiveWrites(ready) || this._saveErrors.has("writes")) await this.savePendingFile(ready);
    await this.persistManifest(ready);
    this._trace?.add("flush", tFlush, { n: rowsBefore });
    await this.runDueJobs(ready);
    await this.compactIfNeeded(ready);
    if (this.segmentsBehind) return this.flushNow(ready);
    return done?.segment ?? null;
  }

  /**
   * Run one engine job to completion in steps of `stepBudgetMs`, each scheduled with
   * `scheduleStep` (behind live queries), so the engine answers queries and takes writes
   * between steps. One job at a time: callers hold the `serialized` chain.
   */
  private async runJob(ready: ReadyHost, kind: string, arg?: number, keysJson?: string): Promise<JobStepResult | null> {
    const engine = ready.engine;
    // One job at a time: a job started outside this host's chain (a tool, a test) finishes first.
    while (engine.jobKind()) {
      await this._scheduleStep(() => void engine.stepJob(this._stepBudgetMs), 2);
    }
    if (!engine.startJob(kind, arg ?? null, keysJson ?? null)) return null;
    for (;;) {
      let res: JobStepResult = { state: "idle" };
      await this._scheduleStep(() => {
        res = JSON.parse(engine.stepJob(this._stepBudgetMs)) as JobStepResult;
      }, engine.jobKind() === "flush" && engine.memtableRows() > this._maxMemtableRows ? 1 : 2);
      if (res.state !== "running") {
        await this.reclaim(ready);
        return res.state === "done" ? res : null;
      }
    }
  }

  /** Jobs the engine finds due (index merges after flushes, checkpoints of a long replay log). */
  private async runDueJobs(ready: ReadyHost): Promise<void> {
    for (let kind = ready.engine.dueJob(); kind; kind = ready.engine.dueJob()) {
      await this.runJob(ready, "due");
    }
  }

  /** Release memory finished jobs left, in steps. */
  private async reclaim(ready: ReadyHost): Promise<void> {
    let done = false;
    while (!done) {
      await this._scheduleStep(() => {
        done = ready.engine.reclaimStep(5_000);
      }, 2);
    }
  }

  /**
   * Apply a server batch or snapshot rows. A small one with no ingest in flight is one engine
   * call; a large one is applied in slices of `ingestSlice` events or rows, about
   * `stepBudgetMs` per step through `scheduleStep` (priority 1), in order behind earlier
   * ingests. Each slice is a prefix of the server's history (RFC 0004 section 10.3), so
   * reads between slices see a state the server had. Resolves with the affected rows (one
   * call) or their number (slices; nobody reads the rows of a host request: tabs get live
   * updates).
   */
  private async ingest(ready: ReadyHost, bytes: number, direct: () => string, begins: ReadonlyArray<() => void>): Promise<unknown> {
    const engine = ready.engine;
    if (this._ingesting === 0 && bytes <= this._ingestDirectBytes) {
      const affected = JSON.parse(direct());
      this.afterWrite(ready);
      return affected;
    }
    this._ingesting++;
    const run = this._ingest.then(async () => {
      try {
        const t0 = this._trace?.now() ?? 0;
        let busy = 0;
        let steps = 0;
        let total = 0;
        for (const begin of begins) {
          // Decoding the request (a copy of a large rows frame) is a step of its own.
          await this._scheduleStep(() => {
            const s = performance.now();
            begin();
            busy += performance.now() - s;
          }, 1);
          let out: number | undefined;
          while (out === undefined) {
            // Memory bound: past twice the threshold, wait for the running flush to publish.
            while (engine.jobKind() === "flush" && engine.memtableRows() > 2 * this._maxMemtableRows) {
              await this.jobsIdle();
            }
            await this._scheduleStep(() => {
              const s = performance.now();
              out = engine.ingestStep(this._stepBudgetMs, this._ingestSlice);
              busy += performance.now() - s;
              steps++;
              this.afterWrite(ready);
            }, 1);
          }
          total += out;
        }
        this._trace?.add("ingest", t0, { n: steps, bytes, busyMs: busy });
        return total;
      } finally {
        this._ingesting--;
      }
    });
    this._ingest = run.catch(() => {});
    return run;
  }

  /**
   * A new write as the engine takes it. Where writes must name a partition, the engine settles
   * which: the named one, else `shown`, the one of the row the tab shows, else the one of the row
   * the engine shows, else what the data gives.
   */
  engineOp(engine: RustWasmEngineInstance, op: MutationOp, groups: readonly string[], opts: { scopeKey?: string; shown?: string } = {}): string {
    const raw = opToRustJson(op);
    const resolver = this._partitions;
    if (!opts.scopeKey && (op.partition !== undefined || (resolver && isPartitioned(resolver, op.model)))) {
      raw.route = { partition: op.partition ?? opts.shown, dataPartition: resolver && op.op === "put" ? this.dataPartition(resolver, op, groups) : undefined };
    }
    return JSON.stringify(raw);
  }

  /** The partition the data of a new row gives. */
  private dataPartition(resolver: PartitionResolver, op: MutationOp, groups: readonly string[]): string | undefined {
    try {
      return resolver.resolveOp(op, groups);
    } catch {
      // It gives none: the engine refuses the write.
    }
  }

  /**
   * Put a write the engine had accepted before back into it, in the partition it had and with its
   * `localSeq`, so it keeps its place before every newer write. The engine may refuse it now (an unknown command, or one that expands to an invalid write): then it is
   * returned, to be dropped as a reject would.
   */
  restoreWrite(engine: RustWasmEngineInstance, p: PendingMutation): DroppedWrite | undefined {
    try {
      engine.applyLocal(p.clientEventId, JSON.stringify({ ...opToRustJson(p.op), localSeq: p.localSeq, ...(p.op.partition !== undefined && { partition: p.op.partition }) }));
    } catch (err) {
      return { clientEventId: p.clientEventId, op: p.op, error: err instanceof Error ? err.message : String(err) };
    }
  }

  /**
   * Those of the refused writes no open tab made (it closed, or an earlier host saved them), to
   * report once the batch that says so applied.
   */
  refusedWrites(rejected: ServerBatch["rejected"]): DroppedWrite[] {
    return rejected.flatMap(({ clientEventId, reason }) => {
      const p = !this._writers.has(clientEventId) && this._state.status === "ready" ? this._state.livePending.get(clientEventId) : undefined;
      return p ? [{ clientEventId, op: p.op, error: reason }] : [];
    });
  }

  /** A tab closed: `droppedWrites` reports the rejects of its writes from now on. */
  forgetWriter(tab: string): void {
    for (const [cid, writer] of this._writers) if (writer === tab) this._writers.delete(cid);
  }

  /** Dropped writes `pending.sbw1` may still list: a restart would send them, so they are not reported yet. */
  private readonly _unsavedDrops: DroppedWrite[] = [];

  /** Report writes that were dropped, once `pending.sbw1` no longer lists them. */
  reportDropped(dropped: DroppedWrite[]): void {
    for (const d of dropped) {
      console.warn(`syncbase: dropped a write to ${d.op.model} '${d.op.id}': ${d.error}`);
      if (this.droppedWrites.length < MAX_NOTICES) this.droppedWrites.push(d);
    }
  }

  private takeIdClashes(ready: ReadyHost): void {
    const json = ready.engine.takeIdClashes?.();
    if (!json) return;
    this.segmentsBehind = true;
    let found = false;
    for (const clash of JSON.parse(json) as IdClash[]) {
      const id = `${clash.key.model}\0${clash.key.id}`;
      if (this.idClashes.has(id) || this.idClashes.size >= MAX_NOTICES) continue;
      this.idClashes.set(id, clash);
      found = true;
      console.warn(`syncbase: ${clash.key.model} '${clash.key.id}' exists in partitions '${clash.shown}' and '${clash.hidden}': showing the one in '${clash.shown}'`);
    }
    if (found) this._onNotice?.();
  }

  /** After a server batch or hydration slice: flush when enough piled up, else later when idle. */
  private afterWrite(ready: ReadyHost): void {
    this.takeIdClashes(ready);
    ready.dirtySinceFlush++;
    if (ready.dirtySinceFlush >= this._autoFlushThreshold) {
      // Not awaited: the flush steps through the host's queue, behind this request.
      void this.flushL0Internal(ready).catch(() => {});
    } else {
      this.scheduleIdleFlush(ready);
      if (ready.engine.dueJob() === "checkpoint") void this.serialized(() => this.runDueJobs(ready)).catch(() => {});
    }
  }

  private _replacing = 0;

  /** A rebootstrap is replacing the confirmed state: live updates wait until it is done. */
  get replacing(): boolean {
    return this._replacing > 0;
  }

  /**
   * Hold live updates while the confirmed state is replaced over several requests (a
   * rebootstrap, RFC 0004 section 6.8): tabs keep the screen they have until `endReplace`.
   */
  beginReplace(): void {
    this._replacing++;
  }

  endReplace(): void {
    this._replacing = Math.max(0, this._replacing - 1);
  }

  /** Per-partition cursors (the host's sync loop). Saved in `manifest.json` with the next flush. */
  get partitionSeqs(): PartitionCursorMap {
    return this._state.status === "ready" ? this._state.partitionSeqs : {};
  }

  setPartitionSeqs(seqs: PartitionCursorMap): void {
    const ready = this.requireReady();
    ready.partitionSeqs = { ...seqs };
    this.scheduleIdleFlush(ready);
  }

  /** The sync groups whose rows the replica holds (`null` while it is not complete), saved with the next flush. */
  get syncGroups(): string[] | null {
    return this._state.status === "ready" ? this._state.syncGroups : null;
  }

  /** Whether the replica holds every row its cursors and sync groups say it does (see `ReadyHost.syncGroups`). */
  get complete(): boolean {
    return this._state.status === "ready" && this._state.syncGroups !== null;
  }

  /** A bootstrap of `groups` is in (the next flush saves the replica in place of the one saved before), or it holds fewer groups now. */
  setSyncGroups(groups: readonly string[]): void {
    const ready = this.requireReady();
    ready.syncGroups = [...groups];
    this.scheduleIdleFlush(ready);
  }

  private _slices: (() => string) | null = null;

  /** What the replica holds of partial models (JSON array, `HostSync`), saved with every flush. */
  get slicesJson(): string {
    return this._slices?.() ?? (this._state.status === "ready" ? this._state.flushed.slicesJson : "[]");
  }

  /** From now on `slices` says what to save. */
  saveSlicesFrom(slices: () => string): void {
    this._slices = slices;
  }

  slicesChanged(): void {
    this.scheduleIdleFlush(this.requireReady());
  }

  /** Whether acknowledged writes survive a restart of this host (it has OPFS). */
  get durable(): boolean {
    return this._state.status === "ready" && this._state.dirs !== null;
  }

  /**
   * A live write of the default view the engine applied: saved to `pending.sbw1`. Resolves once
   * the file holds it (at once without OPFS); `liveDurable` covers every write tracked so far.
   */
  trackLiveWrite(p: PendingMutation, tab?: string): Promise<void> {
    const ready = this.requireReady();
    if (tab) this._writers.set(p.clientEventId, tab);
    ready.livePending.set(p.clientEventId, p);
    this._pendingIds = "";
    return this.savePendingFile(ready);
  }

  /**
   * Track writes an overlay promote moved into the default view's queue (`pending`: as
   * `promoteOverlay` reports them); resolves once `pending.sbw1` holds them.
   */
  adoptLiveWrites(pending: Array<{ localSeq: number; clientEventId: string; op: Record<string, any>; partition?: string }>, overlay?: string, tab?: string): Promise<void> {
    const ready = this.requireReady();
    let added = false;
    for (const p of pending) {
      if (ready.livePending.has(p.clientEventId)) continue;
      if (tab) this._writers.set(p.clientEventId, tab);
      const scopeKey = overlay && this.drafts.get(overlay)?.get(p.clientEventId)?.scopeKey;
      ready.livePending.set(p.clientEventId, { localSeq: p.localSeq, clientEventId: p.clientEventId, op: withPartition(rustJsonToOp(p.op), p.partition), ...(scopeKey && { scopeKey }) });
      added = true;
    }
    this._pendingIds = "";
    return added || this.settleLiveWrites(ready) ? this.savePendingFile(ready) : this._pendingWrite;
  }

  /**
   * Resolves once every live write tracked so far is in `pending.sbw1`, and the file no longer
   * lists writes the engine settled since (a confirm, a reject, an eviction that dropped them),
   * so a restart never brings one back. Called before every live update.
   */
  liveDurable(): Promise<void> {
    if (this._state.status === "ready" && this.settleLiveWrites(this._state)) void this.savePendingFile(this._state);
    return this._pendingWrite;
  }

  /** Live writes of the default view the host holds for the server (settled ones go before each update). */
  get livePendingCount(): number {
    return this._state.status === "ready" ? this._state.livePending.size : 0;
  }

  /** Live writes still pending in the engine (what the host sends upstream), in order. */
  liveWrites(): PendingMutation[] {
    if (this._state.status !== "ready") return [];
    // Writes settled here leave the file too: forgotten without a save, a restart brought a
    // rejected write back (`sync loop, regression seed 1286499365`).
    if (this.settleLiveWrites(this._state)) void this.savePendingFile(this._state);
    return [...this._state.livePending.values()].sort((a, b) => a.localSeq - b.localSeq);
  }

  /** The engine's pending writes when `settleLiveWrites` last ran: several calls per write ask. Empty once a write was tracked. */
  private _pendingIds = "";

  /** Forget live writes the engine no longer has pending (confirmed, rejected, dropped); whether any went. */
  private settleLiveWrites(ready: ReadyHost): boolean {
    const dropped = ready.engine.takeDroppedWrites?.();
    if (dropped) {
      const error = "its row left this client before the server confirmed the write: access to it ended, or the app evicted it";
      this._unsavedDrops.push(...(JSON.parse(dropped) as Array<{ clientEventId: string; op: Record<string, any>; partition?: string }>)
        .map((p) => ({ clientEventId: p.clientEventId, op: withPartition(rustJsonToOp(p.op), p.partition), error })));
      void this.savePendingFile(ready);
    }
    if (ready.livePending.size === 0) return false;
    const json = ready.engine.pendingClientEventIds?.() ?? "[]";
    if (json === this._pendingIds) return false;
    this._pendingIds = json;
    const pending = new Set(JSON.parse(json) as string[]);
    let gone = false;
    for (const cid of ready.livePending.keys()) {
      if (!pending.has(cid)) {
        ready.livePending.delete(cid);
        this._writers.delete(cid);
        gone = true;
      }
    }
    return gone;
  }

  /** After server batches: rewrite the file when they settled live writes. */
  private afterSettle(ready: ReadyHost): void {
    if (this.settleLiveWrites(ready)) void this.savePendingFile(ready);
  }

  private _pendingWrite: Promise<void> = Promise.resolve();
  private _pendingQueued = false;
  /** Saves of `pending.sbw1` queued or running. */
  private _pendingSaves = 0;

  /**
   * Whether every live write tracked so far is in `pending.sbw1` now (no save queued or
   * running): an update may acknowledge them without waiting (RFC 0004 section 6.5).
   */
  get liveWritesDurable(): boolean {
    return this._pendingSaves === 0;
  }

  /**
   * Write `pending.sbw1`: the host's pending writes of the default view.
   * Writes run one at a time; requests made while one is queued share it (it reads the
   * state when it starts), so every change made before a call is in the file it resolves on.
   */
  private savePendingFile(ready: ReadyHost): Promise<void> {
    if (this._pendingQueued) return this._pendingWrite;
    this._pendingQueued = true;
    this._pendingSaves++;
    this._pendingWrite = this._pendingWrite.then(async () => {
      this._pendingQueued = false;
      try {
        await this.writePendingNow(ready);
      } finally {
        this._pendingSaves--;
      }
    });
    return this._pendingWrite;
  }

  private async writePendingNow(ready: ReadyHost): Promise<void> {
    if (!ready.dirs) return this.reportUnsavedDrops(this._unsavedDrops.length);
    const pending = new Map(ready.livePending);
    for (const m of this.heldWrites) pending.set(m.clientEventId, m);
    try {
      await this.writePending(ready.dirs, [...pending.values()].sort((a, b) => a.localSeq - b.localSeq));
      this.saved("writes");
    } catch (err) {
      // The writes stay in memory and are sent; the next flush saves them again.
      this.saved("writes", err);
    }
  }

  /** Save `pending.sbw1`: the unsent writes, and the schema version they are written for. */
  private async writePending(dirs: OpfsDirs, writes: PendingMutation[]): Promise<void> {
    // One dropped while the file is written may still be in it: the next save reports that one.
    const dropped = this._unsavedDrops.length;
    await this.writeCrashSafeOpfsFile(dirs.dbDir, "pending.sbw1", encodeWire({ schemaVersion: this._schemaVersion, writes } satisfies SavedPending));
    this.reportUnsavedDrops(dropped);
  }

  private reportUnsavedDrops(n: number): void {
    if (n === 0) return;
    this.reportDropped(this._unsavedDrops.splice(0, n));
    this._onNotice?.();
  }

  /**
   * Read `pending.sbw1`, falling back to `pending.sbw1.bak` if the primary file
   * was truncated or corrupted by a mid-write crash or `QuotaExceededError`.
   */
  private async readPending(dbDir: OpfsDirectoryHandleLike): Promise<SavedPending | null> {
    for (const name of ["pending.sbw1", "pending.sbw1.bak"] as const) {
      const bytes = await this.readOpfsFile(dbDir, name);
      try {
        if (!bytes?.length) throw new Error("no file");
        const saved = decodeWire<SavedPending>(bytes);
        if (Array.isArray(saved.writes)) return saved;
      } catch {
        // Try backup slot
      }
      this._torn.add("pending.sbw1");
    }
    return null;
  }

  /** An engine with the app's commands registered, unlogged. */
  private newEngine(schemaJson: string): RustWasmEngineInstance {
    const engine = new this._wasm.WasmEngine(schemaJson);
    this.prepareEngine(engine);
    return engine;
  }

  private prepareEngine(engine: RustWasmEngineInstance): void {
    // A replica is saved and reopened from its flushed state only (`persistManifest`): the
    // engine's WAL and replay log would hold every unflushed row a second time.
    engine.setUnlogged?.(true);
    // A partial copy of the server's rows: a patch of a row it lacks is kept incomplete and
    // hidden until a put or a hydration completes it (RFC 0004 10.9).
    engine.setReplica?.(true);
    for (const def of this._commands) {
      if (!engine.registerCommand) throw new Error("syncbase-wasm bundle cannot run commands (rebuild it)");
      engine.registerCommand(def.name, commandApply(def));
    }
  }

  /** Resolves once every job queued so far finished. */
  jobsIdle(): Promise<void> {
    return this._io.then(() => {});
  }

  /** Resolves once every job, server batch or hydration and `pending.sbw1` write queued so far finished. */
  async idle(): Promise<void> {
    for (;;) {
      const io = this._io;
      const ingest = this._ingest;
      const pending = this._pendingWrite;
      await Promise.all([io, ingest, pending]);
      if (io === this._io && ingest === this._ingest && pending === this._pendingWrite) return;
    }
  }

  private serialized<T>(task: () => Promise<T>): Promise<T> {
    const run = this._io.then(task, task);
    this._io = run.catch(() => {});
    return run;
  }

  private scheduleIdleFlush(ready: ReadyHost): void {
    if (this._idleFlushMs <= 0 || !ready.dirs) return;
    if (this._idleTimer) clearTimeout(this._idleTimer);
    this._idleTimer = setTimeout(() => {
      this._idleTimer = null;
      if (this._state === ready) void this.flushL0Internal(ready).catch(() => {});
    }, this._idleFlushMs);
  }

  /**
   * Idle flushes and partial loads leave many small segments: merge them and delete the replaced
   * files. Part of a flush (`flushNow`): no page came in since, so the segments can be saved.
   */
  private async compactIfNeeded(ready: ReadyHost): Promise<void> {
    if (!ready.dirs || this.segmentRuns(ready) < this._compactAtSegments) return;
    const done = await this.runJob(ready, "compact", 0);
    await this.runDueJobs(ready);
    if (!done) return;
    await this.persistManifest(ready);
  }

  private async sweepOrphans(objDir: OpfsDirectoryHandleLike, named: Set<string>): Promise<number> {
    if (!objDir.keys) return 0;
    const t0 = this._trace?.now() ?? 0;
    const orphans: string[] = [];
    try {
      for await (const name of objDir.keys()) {
        if (!named.has(name) && !name.startsWith(`${this._fileNonce}-`)) orphans.push(name);
      }
    } catch {
      return 0;
    }
    let n = 0;
    for (const name of orphans) {
      try {
        await objDir.removeEntry(name);
        n++;
      } catch {}
    }
    if (n > 0) this._trace?.add("open.sweep", t0, { n });
    return n;
  }

  /** The object files the sweep at open removed (tests). */
  orphansSwept(): Promise<number> {
    return this._orphanSweep;
  }

  /**
   * Segments a read may have to merge: each flushed (level 0) segment, and the outputs of the
   * last compaction as one (they cover disjoint key ranges, RFC 0004 section 10.10).
   */
  private segmentRuns(ready: ReadyHost): number {
    const manifest = JSON.parse(ready.engine.manifestJson()) as { segments?: Array<{ level?: number }> };
    const segs = manifest.segments ?? [];
    const l0 = segs.filter((seg) => !seg.level).length;
    return l0 + (l0 < segs.length ? 1 : 0);
  }

  private storedKeys(ready: ReadyHost): string[] {
    return JSON.parse(ready.engine.storedObjectKeys!()) as string[];
  }

  private requireReady(): ReadyHost {
    if (this._state.status !== "ready") throw new Error("OpfsWorkerHost not initialized");
    return this._state;
  }

  /** Whether this host holds the replica's lock, or the newer host that denied takeover. */
  private holdDatabaseLock(name: string): Promise<LockOutcome> {
    let held = this._databaseLocks.get(name);
    if (!held) {
      held = acquireLock(name, {
        ...(this._onDatabaseTakeover ? { onTakeover: this._onDatabaseTakeover } : {}),
        ...(this._address ? { address: this._address } : {}),
        ...this._databaseLock,
      });
      this._databaseLocks.set(name, held);
    }
    return held;
  }

  private async openOpfs(dbName: string): Promise<OpfsDirs | null> {
    try {
      const root = await this._getOpfsRoot();
      if (!root) return null;
      const clean = dbName.replace(/[^a-zA-Z0-9._-]/g, "_");
      if (!this._customRoot || this._databaseLock) {
        const lock = await this.holdDatabaseLock(`syncbase-db:${clean}`);
        if (!lock.held) {
          if (lock.deniedBy !== undefined && this._onDatabaseTakeover) {
            // A newer build already holds the replica and declined takeover: hand our tabs over to it.
            await this._onDatabaseTakeover(lock.deniedBy);
            return null;
          }
          // Another host keeps the replica: this one runs without it, as where there is no OPFS.
          this._onDatabaseUnavailable?.();
          return null;
        }
        this.tookOver = lock.handedOver === true;
      }
      const dbDir = await root.getDirectoryHandle(`syncbase-${clean}`, { create: true });
      const objDir = await dbDir.getDirectoryHandle("objects", { create: true });
      return { dbDir, objDir };
    } catch {
      return null;
    }
  }

  /**
   * Open the replica saved by an earlier session: the engine reopened from its stored manifest
   * and objects (nothing decoded or indexed), with the loaded-slice markers. `{ engine: null }`
   * when there is no replica, `null` when it cannot be used (other layout, a missing or
   * unreadable file).
   */
  private async restoreFromOpfs(
    schemaJson: string,
    { dbDir, objDir }: OpfsDirs,
    objectsOnDisk: Map<string, string>,
  ): Promise<{
    engine: RustWasmEngineInstance | null;
    covers?: Coverage;
    schemaVersion: number | null;
    /** `schemaFingerprint` of the schema the replica was saved under (`null`: not recorded). */
    schemaHash: string | null;
  } | null> {
    const primaryBytes = await this.readOpfsFile(dbDir, "manifest.json");
    const backupBytes = await this.readOpfsFile(dbDir, "manifest.json.bak");
    if (!primaryBytes && !backupBytes) {
      return { engine: null, schemaVersion: null, schemaHash: null };
    }
    for (const manifestBytes of [primaryBytes, backupBytes]) {
      // Only the backup is good: the next save writes the primary first.
      if (manifestBytes === backupBytes) this._torn.add("manifest.json");
      if (!manifestBytes || manifestBytes.length === 0) continue;
      let manifest: {
        format?: number;
        engine?: unknown;
        files?: Record<string, string>;
        loadedSlices?: unknown[];
        partitionSeqs?: PartitionCursorMap;
        workspaceCursor?: number;
        scopeSeqs?: SourceProgress["scopeSeqs"];
        scopeMeta?: SourceProgress["scopeMeta"];
        syncGroups?: string[];
        schemaVersion?: number;
        schemaHash?: string;
      };
      try {
        manifest = JSON.parse(new TextDecoder().decode(manifestBytes));
      } catch {
        continue;
      }
      if (manifest.format !== OPFS_FORMAT || !manifest.engine || !manifest.files || !this._wasm.WasmEngine.openStored) {
        continue;
      }
      const keys = Object.keys(manifest.files);
      const blobs: Uint8Array[] = [];
      let allPresent = true;
      const loadedMap = new Map<string, string>();
      for (const key of keys) {
        const bytes = await this.readOpfsFile(objDir, manifest.files[key]!);
        if (!bytes) {
          allPresent = false;
          break;
        }
        blobs.push(bytes);
        loadedMap.set(key, manifest.files[key]!);
      }
      if (!allPresent) continue;
      let engine: RustWasmEngineInstance;
      // A store this build cannot open (an older format, corrupt bytes) is unusable like a missing
      // file: try the backup slot, else the caller wipes it and the client bootstraps again.
      try {
        engine = this._wasm.WasmEngine.openStored(schemaJson, JSON.stringify(manifest.engine), JSON.stringify(keys), blobs);
      } catch {
        continue;
      }
      objectsOnDisk.clear();
      for (const [k, v] of loadedMap) objectsOnDisk.set(k, v);
      this.prepareEngine(engine);
      return {
        engine,
        covers: {
          slicesJson: JSON.stringify(manifest.loadedSlices ?? []),
          partitionSeqs: manifest.partitionSeqs ?? {},
          progress: { workspaceCursor: manifest.workspaceCursor ?? 0, scopeSeqs: manifest.scopeSeqs ?? {}, scopeMeta: manifest.scopeMeta ?? {} },
          syncGroups: manifest.syncGroups ?? [],
        },
        // A replica saved before versions were recorded is version 1.
        schemaVersion: typeof manifest.schemaVersion === "number" ? manifest.schemaVersion : 1,
        schemaHash: typeof manifest.schemaHash === "string" ? manifest.schemaHash : null,
      };
    }
    return null;
  }

  /** Remove the saved confirmed state (manifest and segments); the offline queue file is kept. */
  private async wipeConfirmedFiles(dirs: OpfsDirs): Promise<void> {
    try {
      await dirs.dbDir.removeEntry("manifest.json");
    } catch {}
    try {
      await dirs.dbDir.removeEntry("manifest.json.bak");
    } catch {}
    try {
      await dirs.dbDir.removeEntry("objects", { recursive: true });
    } catch {}
    try {
      await dirs.dbDir.removeEntry("segments", { recursive: true });
    } catch {}
    try {
      dirs.objDir = await dirs.dbDir.getDirectoryHandle("objects", { create: true });
    } catch {}
  }

  /**
   * Write one stored object under a file name unique to this session: an object id the engine
   * makes after a reopen can repeat one an earlier session wrote without naming it in a manifest
   * (it crashed in between), and a file a saved manifest names must never be overwritten.
   */
  private async writeObject(ready: ReadyHost, key: string, bytes: Uint8Array): Promise<void> {
    if (!ready.dirs) return;
    // `seg-…` objects are `SBSEG001` segments, `index/idx-…` objects `SBIDX001` index files.
    const file = key.startsWith("index/") ? `${this._fileNonce}-${key.slice("index/".length)}.sbidx` : `${this._fileNonce}-${key}.sbseg`;
    ready.files.add(file);
    await this.writeOpfsFile(ready.dirs.objDir, file, bytes);
    ready.objectsOnDisk.set(key, file);
  }

  /**
   * Save the engine's stored state: the objects it names that are not on disk yet, then
   * `manifest.json` with its stored manifest (the flushed state, RFC 0004 section 10.6) and what
   * it covers, then delete the object files the manifest no longer names. The state is taken at
   * once (a job publishing meanwhile does not mix in), and the manifest goes after the objects,
   * so a crash leaves the previous one naming complete files. A save that fails (the storage is
   * full) fails nothing else: `storageError` says so, and the next one makes up for it.
   */
  private async persistManifest(ready: ReadyHost): Promise<void> {
    const { engine, dirs, flushed, objectsOnDisk, files } = ready;
    if (this.provisional || this.segmentsBehind || !flushed.syncGroups || !dirs) return;
    const stored = JSON.parse(engine.storedManifestJson!()) as unknown;
    const keys = this.storedKeys(ready);
    const missing = keys.filter((k) => !objectsOnDisk.has(k)).map((k) => [k, engine.exportObject!(k)] as const);
    try {
      for (const [key, bytes] of missing) await this.writeObject(ready, key, bytes);
      const named = Object.fromEntries(keys.map((k) => [k, objectsOnDisk.get(k)!]));
      const manifest = JSON.stringify({
        format: OPFS_FORMAT,
        ...flushed.progress,
        partitionSeqs: flushed.partitionSeqs,
        syncGroups: flushed.syncGroups,
        loadedSlices: JSON.parse(flushed.slicesJson) as unknown[],
        engine: stored,
        files: named,
        schemaVersion: this._schemaVersion,
        schemaHash: this._schemaHash,
      });
      if (manifest !== ready.savedManifest) {
        ready.savedManifest = null;
        await this.writeCrashSafeOpfsFile(dirs.dbDir, "manifest.json", new TextEncoder().encode(manifest));
        ready.savedManifest = manifest;
        const live = new Set(Object.values(named));
        for (const key of [...objectsOnDisk.keys()]) if (!(key in named)) objectsOnDisk.delete(key);
        for (const file of [...files].filter((f) => !live.has(f))) {
          files.delete(file);
          await dirs.objDir.removeEntry(file).catch(() => {});
        }
      }
      this.saved("replica");
    } catch (err) {
      this.saved("replica", err);
    }
  }

  private readonly _saveErrors = new Map<"replica" | "writes", string>();

  /** Why the last save of the waiting writes, or else of the replica, failed (the storage is full); `null` when it did not. */
  get storageError(): string | null {
    return this._saveErrors.get("writes") ?? this._saveErrors.get("replica") ?? null;
  }

  private saved(what: "replica" | "writes", err?: unknown): void {
    const error = err === undefined ? undefined : err instanceof Error ? err.message : String(err);
    if (this._saveErrors.get(what) === error) return;
    if (error === undefined) this._saveErrors.delete(what);
    else {
      this._saveErrors.set(what, error);
      console.warn(`syncbase: could not save the ${what === "writes" ? "waiting writes" : "local replica"}: ${error}`);
    }
    this._onNotice?.();
  }

  /**
   * Two-phase crash-safe write for mutable OPFS metadata (`manifest.json`,
   * `pending.sbw1`): writes `${name}.bak` first and flushes it before writing
   * `${name}`. A mid-write tab/worker kill or `QuotaExceededError` after
   * `truncate(0)` on either slot always leaves the other slot holding a
   * complete, parseable version. After a write that left `${name}` torn, only the backup is
   * complete: the next one writes `${name}` first.
   */
  private async writeCrashSafeOpfsFile(
    dir: OpfsDirectoryHandleLike,
    name: string,
    bytes: Uint8Array,
  ): Promise<void> {
    const primary = async () => {
      this._torn.add(name);
      await this.writeOpfsFile(dir, name, bytes);
      this._torn.delete(name);
    };
    if (this._torn.has(name)) await primary();
    await this.writeOpfsFile(dir, `${name}.bak`, bytes);
    await primary();
  }

  /** Files whose primary slot a failed write left incomplete (`writeCrashSafeOpfsFile`). */
  private readonly _torn = new Set<string>();

  private async writeOpfsFile(
    dir: OpfsDirectoryHandleLike,
    name: string,
    bytes: Uint8Array,
  ): Promise<void> {
    const file = await dir.getFileHandle(name, { create: true });
    if (typeof file.createSyncAccessHandle === "function") {
      const handle = await file.createSyncAccessHandle();
      try {
        handle.truncate(0);
        handle.write(bytes, { at: 0 });
        handle.flush();
      } finally {
        handle.close();
      }
      return;
    }
    if (typeof file.createWritable === "function") {
      const writable = await file.createWritable();
      try {
        await writable.write(bytes);
      } finally {
        await writable.close();
      }
    }
  }

  private async readOpfsFile(
    dir: OpfsDirectoryHandleLike,
    name: string,
  ): Promise<Uint8Array | null> {
    try {
      const file = await dir.getFileHandle(name, { create: false });
      if (typeof file.createSyncAccessHandle === "function") {
        const handle = await file.createSyncAccessHandle();
        try {
          const size = handle.getSize();
          const buf = new Uint8Array(size);
          handle.read(buf, { at: 0 });
          return buf;
        } finally {
          handle.close();
        }
      }
      if (typeof file.getFile === "function") {
        const blob = await file.getFile();
        return new Uint8Array(await blob.arrayBuffer());
      }
      return null;
    } catch {
      return null;
    }
  }
}

  /**
   * The SharedWorker a host runs in, as a tab needs it to connect: `new SharedWorker(url, { name,
   * type })`. `protocol` is the host's `HOST_PROTOCOL`; `compat` hashes schema + protocol + command
   * names so incompatible builds reload instead of rebinding; `buildTime` (ms since epoch) lets a
   * newer build reject takeover asks from an older build.
   */
export interface HostAddress {
  url: string;
  name: string;
  /** A module worker (`type: "module"`). */
  module: boolean;
  protocol: number;
  /** Compatibility key (schema + protocol + command names). */
  compat?: string;
  /** Build timestamp (ms since epoch); older builds never evict newer ones. */
  buildTime?: number;
}

/** `held` with `handedOver`: another host had it. Not `held`: another host kept it, with `deniedBy` because it runs a newer build. */
type LockOutcome = { held: boolean; handedOver?: boolean; deniedBy?: HostAddress | null };

/** What a host posts on the channel named like the replica's lock to ask the holder for the replica, and the holder's answer. */
const TAKEOVER_MESSAGE = "syncbase:takeover";
const TAKEOVER_ACK = "syncbase:handing-over";
const TAKEOVER_DENY = "syncbase:keep";
/** A waiting host asks again this often: the holder may have taken the lock after the first ask. */
const TAKEOVER_ASK_MS = 250;
/** A holder that has not said it hands over after this long does not know how to. */
const TAKEOVER_ACK_MS = 1_000;
/** A holder that said so and still holds the lock after this long hangs. */
const TAKEOVER_DONE_MS = 10_000;

/**
 * Take the Web Lock `name` and hold it until a newer (or equal-age) host asks for it.
 * Resolves with `{ held, deniedBy }`: `held: true` when this host holds the lock (also without
 * Web Locks); `held: false` when another host kept it (`deniedBy` carries that holder's address
 * when it declined takeover because it is a newer build).
 *
 * When another host holds the lock, this one asks for it on the `BroadcastChannel` of the same
 * name. A holder with `onTakeover` checks `buildTime`: if the requester is strictly older
 * (`from.buildTime < own.buildTime`), the holder replies with `TAKEOVER_DENY` and its own address
 * so the older requester can redirect its tabs to the newer host instead of evicting it.
 * Otherwise the holder replies with `TAKEOVER_ACK`, runs `onTakeover` and releases the lock.
 * When takeover times out or is denied, the pending `locks.request` is aborted with an
 * `AbortController` so this host never leaks a queued waiter that would steal the lock later.
 */
async function acquireLock(
  name: string,
  on: {
    onTakeover?: (from: HostAddress | null) => void | Promise<void>;
    address?: HostAddress;
    locks?: WebLocksLike;
    createChannel?: (name: string) => BroadcastChannelLike;
    ackMs?: number;
  },
): Promise<LockOutcome> {
  const locks = on.locks ?? (globalThis as { navigator?: { locks?: WebLocksLike } }).navigator?.locks;
  if (!locks) return { held: true };
  const channel: BroadcastChannelLike | null = on.createChannel ? on.createChannel(name) : typeof BroadcastChannel !== "undefined" ? new BroadcastChannel(name) : null;
  type Message = { type?: unknown; from?: HostAddress | null } | null;
  let release = () => {};
  const released = new Promise<void>((resolve) => (release = resolve));
  const ownBuild = on.address?.buildTime;
  // The lock is held: until a newer host asks for the replica, else while this worker lives.
  const hold = (): Promise<void> => {
    const asked = (ev: { data: unknown }) => {
      const msg = ev.data as Message;
      if (msg?.type !== TAKEOVER_MESSAGE) return;
      const requesterBuild = msg.from?.buildTime;
      if (ownBuild !== undefined && requesterBuild !== undefined && requesterBuild < ownBuild) {
        channel?.postMessage({ type: TAKEOVER_DENY, from: on.address ?? null });
        return;
      }
      channel?.removeEventListener("message", asked);
      channel?.postMessage({ type: TAKEOVER_ACK });
      void Promise.resolve()
        .then(() => on.onTakeover?.(msg.from ?? null))
        .catch(() => {})
        .then(() => {
          channel?.close();
          release();
        });
    };
    if (on.onTakeover) channel?.addEventListener("message", asked);
    return released;
  };
  const got = await new Promise<boolean>((resolve) => {
    void locks.request(name, { ifAvailable: true, mode: "exclusive" }, async (lock) => {
      resolve(lock !== null);
      if (lock !== null) await hold();
    });
  });
  if (got) return { held: true };
  let acked = false;
  let settled = false;
  const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
  const timers: Array<ReturnType<typeof setTimeout>> = [];
  const result = await new Promise<LockOutcome>((resolve) => {
    const finish = (res: LockOutcome) => {
      if (settled) return;
      settled = true;
      if (!res.held) {
        try {
          controller?.abort();
        } catch {}
      }
      resolve(res);
    };
    const onMsg = (ev: { data: unknown }) => {
      const msg = ev.data as Message;
      if (msg?.type === TAKEOVER_ACK) {
        acked = true;
      } else if (msg?.type === TAKEOVER_DENY) {
        finish({ held: false, deniedBy: msg.from ?? null });
      }
    };
    channel?.addEventListener("message", onMsg);
    const ask = () => {
      if (!acked && !settled) channel?.postMessage({ type: TAKEOVER_MESSAGE, from: on.address ?? null });
    };
    ask();
    const asking = setInterval(ask, TAKEOVER_ASK_MS);
    const lockOpts = controller ? { mode: "exclusive" as const, signal: controller.signal } : { mode: "exclusive" as const };
    void locks
      .request(name, lockOpts, async () => {
        // Fallback when `locks` ignored `signal` (e.g. a minimal test double): drop the lock immediately.
        if (settled) return;
        finish({ held: true, handedOver: true });
        await hold();
      })
      .catch(() => {
        // Expected AbortError when the pending lock request was canceled on timeout or denial.
      });
    timers.push(setTimeout(() => !acked && finish({ held: false }), on.ackMs ?? TAKEOVER_ACK_MS));
    timers.push(setTimeout(() => finish({ held: false }), TAKEOVER_DONE_MS));
    const cleanup = () => {
      clearInterval(asking);
      timers.forEach(clearTimeout);
      channel?.removeEventListener("message", onMsg);
    };
    // Ensure timers and listeners are cleaned up as soon as `finish` runs.
    const prevResolve = resolve;
    resolve = (res) => {
      cleanup();
      prevResolve(res);
    };
  });
  if (!result.held) {
    channel?.close();
    if (result.deniedBy === undefined) {
      console.warn(`syncbase: another build of this app keeps the local database (${name}); running without it until this page is reloaded after that build's tabs are closed`);
    }
  }
  return result;
}
