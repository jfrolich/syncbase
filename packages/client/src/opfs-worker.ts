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
import { commandApply, opToRustJson, rustJsonToOp, type RustWasmEngineInstance, type RustWasmModule } from "./engine-binding.ts";
import type { BroadcastChannelLike, WebLocksLike } from "./shared-syncbase-host.ts";

/** The last event of each source that an engine holds (`Coverage::cursors`). */
export interface Cursors {
  workspace: number;
  partitions: PartitionCursorMap;
  scopes: Record<string, number>;
}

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

/** Whose data the replica is, and as of which clear (`OWNER_FILE`). */
interface Owner {
  clearId: string;
  userId: string | null;
}

/** What `pending.sbw1` holds. */
interface SavedPending {
  /** The clear the writes were made after: those of an earlier one are not read. */
  clearId: string;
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
      /** Stored object of the engine -> its file in OPFS, for every one whose bytes are on disk. */
      objectsOnDisk: Map<string, string>;
      /** Every object file in OPFS, also those only the saved manifest names: deleted once a newer manifest is saved. */
      files: Set<string>;
      /** `manifest.json` as last written (`null`: not written by this host, or the write failed). */
      savedManifest: string | null;
    };

type ReadyHost = Extract<OpfsWorkerHostState, { status: "ready" }>;

/**
 * Layout version of `manifest.json`. A replica written in another layout is discarded and
 * re-synced; the writes not sent yet stay. It saves the engine's own stored state (RFC 0004 section 10.6): every
 * segment and index file the engine names, under file names unique per session (see
 * `writeObject`), and its manifest, which also says what those cover (RFC 0007), so a reopen
 * decodes and indexes nothing.
 */
const OPFS_FORMAT = 6;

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
   * for as long as it lives: it loads from the server as on a first visit, saves nothing, and
   * `clear` throws, because the other host still has everything.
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
  /** How long to wait, in ms, for a file of the replica that another worker has open (default 1,000). */
  fileWaitMs?: number;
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
  /** Who made it. Another user, who goes on after a clear, does not hear of it. */
  userId?: string | null;
}

const MAX_NOTICES = 100;

/** Why a clear failed while another host has the replica open. */
const KEPT_BY_OTHER = "the saved data was not deleted: a tab with another version of the app has it open. Close that tab, reload this one and clear again";

/** Holds the `Owner`. */
const OWNER_FILE = "owner.json";

/**
 * The saved data is not this tab's to use. `"other-user"`: it belongs to another `userId`, whose
 * rows and unsent writes this tab must not see or send: call `clearPersistence()` to forget them, then
 * `connect()`. `"cleared"`: another tab cleared it (the user may have signed out), so the app
 * decides who goes on: call `connect()` again, or open a store for the new user. `"unreadable"`: the
 * browser cannot read it now. It is left as it is, with the unsent writes in it: `connect()` tries
 * again, and `clearPersistence()` deletes it.
 */
export class SavedDataError extends Error {
  constructor(readonly code: "other-user" | "cleared" | "unreadable") {
    super({
      "other-user": "the saved data is another user's: call clearPersistence() first",
      cleared: "the app cleared its saved data: connect this tab again",
      unreadable: "the browser cannot read the saved data: call connect() to try again, or clearPersistence() to delete it",
    }[code]);
  }
}

/** How Firefox and Safari say that a private window has no OPFS. */
const NO_STORAGE = ["SecurityError", "UnknownError"];
/** How browsers say that another worker has the file open (Safari: the second). */
const FILE_IN_USE = ["NoModificationAllowedError", "InvalidStateError"];
const nameOf = (err: unknown) => String((err as { name?: unknown } | null)?.name);

/** Rows did not go in: a clear, a lost group or a reload came after they were asked for. */
export class StaleReadError extends Error {
  constructor() {
    super("the replica was cleared, replaced or lost a group while rows were loading");
  }
}

async function removeFile(dir: OpfsDirectoryHandleLike, name: string, recursive = false): Promise<void> {
  try {
    await dir.removeEntry(name, { recursive });
  } catch (err) {
    if (nameOf(err) !== "NotFoundError") throw err;
  }
}

/** A list of a partial model as the engine names it: model, index, key. */
export type SavedSlice = [model: string, index: string, key: string];

/** A pending write as the engine reports it. */
function writeOf(p: { localSeq: number; clientEventId: string; op: Record<string, any>; partition?: string; scopeKey?: string }): PendingMutation {
  const op = rustJsonToOp(p.op);
  return {
    localSeq: p.localSeq, clientEventId: p.clientEventId,
    op: p.partition === undefined ? op : { ...op, partition: p.partition },
    ...(p.scopeKey && { scopeKey: p.scopeKey }),
  };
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
  /** Prefix of every object file this host writes, so files of different sessions never share a name. */
  private readonly _fileNonce = `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;
  private readonly _getOpfsRoot: () => Promise<OpfsDirectoryHandleLike | null>;
  private _state: OpfsWorkerHostState = { status: "uninitialized" };
  private _initInFlight: Promise<{
    clearId: string;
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
  /** Writes this client gave up (the first `MAX_NOTICES` of each user). */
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
    this._fileWaitMs = options.fileWaitMs ?? 1_000;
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

  private readonly _fileWaitMs: number;
  /** Until when the open waits for a file in use. */
  private _waitUntil = 0;
  private readonly _customRoot: boolean;
  private readonly _onDatabaseUnavailable?: () => void;
  private readonly _onDatabaseTakeover?: (from: HostAddress | null) => void | Promise<void>;
  private readonly _address?: HostAddress;
  private readonly _databaseLock?: { locks: WebLocksLike; createChannel: (name: string) => BroadcastChannelLike; ackMs?: number };
  /** The replica locks this host asked for, by name, and the outcome: asked once each. */
  private readonly _databaseLocks = new Map<string, Promise<LockOutcome>>();
  /** Another host has the replica open, so this one cannot delete it. */
  private _keptByOther = false;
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
  private _clearId = "";
  private _userId: string | null = null;
  /** `OWNER_FILE` as last written or read (`null`: neither, or the write failed). */
  private _savedOwner: string | null = null;
  private _ownerSave: Promise<void> = Promise.resolve();
  /**
   * Names the last clear of the saved data (`""`: never cleared), saved beside it: a tab that has
   * not connected since names another one, and may still show what the clear forgot.
   */
  get clearId(): string {
    return this._clearId;
  }

  /** The user whose data this is (`null`: nobody's since the last clear). */
  get userId(): string | null {
    return this._userId;
  }

  /** The data is `userId`'s from now on, when it is nobody's; whether it is theirs. */
  claim(userId: string): boolean {
    return (this._userId ??= userId) === userId;
  }

  /** Save whose data this is: before any row or write of it, which count only with it. */
  private saveOwner({ dbDir }: OpfsDirs): Promise<void> {
    const save = this._ownerSave.catch(() => {}).then(async () => {
      const owner = JSON.stringify({ clearId: this._clearId, userId: this._userId } satisfies Owner);
      if (owner === this._savedOwner) return;
      this._savedOwner = null;
      await this.writeCrashSafeOpfsFile(dbDir, OWNER_FILE, new TextEncoder().encode(owner));
      this._savedOwner = owner;
    });
    this._ownerSave = save;
    save.catch(() => {});
    return save;
  }

  private async readOwner(dbDir: OpfsDirectoryHandleLike): Promise<void> {
    let files = 0;
    for (const name of [OWNER_FILE, `${OWNER_FILE}.bak`]) {
      const bytes = await this.readOpfsFile(dbDir, name);
      if (bytes) files++;
      try {
        const text = new TextDecoder().decode(bytes!);
        const { clearId, userId } = JSON.parse(text) as Owner;
        this._clearId = clearId;
        this._userId = userId;
        this._savedOwner = text;
        return;
      } catch {
        this._torn.add(OWNER_FILE);
      }
    }
    // A kill leaves one of them whole. During the first save it can leave one that is not, before anything else is saved.
    if (files === 2) throw new Error(`${OWNER_FILE} is damaged`);
  }

  /** Whether a file saved after the clear `clearId` is of the user whose data this is. */
  private isOwned(clearId: string | undefined): boolean {
    return this._userId !== null && clearId === this._clearId;
  }
  private heldWrites: PendingMutation[] = [];

  setProvisional(active: boolean, held: PendingMutation[]) {
    const ready = this.requireReady();
    const released = this.heldWrites.length > held.length;
    this.heldWrites = held;
    if (released) void this.savePending(true);
    if (this.provisional && !active) this.scheduleIdleFlush(ready);
    this.provisional = active;
  }

  /** How far the rows of the replica, or of the copy of a load, follow the server. */
  cursors(of = this.requireReady().engine): Cursors { return JSON.parse(of.cursors()) as Cursors; }

  setCursors(change: (cursors: Cursors) => void, of = this.requireReady().engine): void {
    const cursors = this.cursors(of);
    change(cursors);
    of.setCursors(JSON.stringify(cursors));
    const ready = this.requireReady();
    if (of === ready.engine) this.scheduleIdleFlush(ready);
  }

  get workspaceCursor(): number { return this.engine ? this.cursors().workspace : 0; }
  /** Cursors of the partitions of a partitioned workspace. */
  get partitionSeqs(): PartitionCursorMap { return this.engine ? this.cursors().partitions : {}; }
  get scopeSeqs(): Record<string, number> { return this.engine ? this.cursors().scopes : {}; }

  async forgetScope(key: string) {
    this.setCursors(c => { delete c.scopes[key]; });
    await this.flushL0();
  }

  scopeModels(key: string) {
    const { kind } = parseScopeKey(key);
    const schema = JSON.parse(this.schemaJson!) as SchemaDescriptor;
    return Object.values(schema.models).filter(m => m.scope?.kind === kind);
  }

  /** Replace the rows of a room with a snapshot of it as of `cursor`. */
  replaceScopeConfirmed(key: string, rows: Uint8Array, cursor: number) {
    const ready = this.requireReady();
    const models = this.scopeModels(key).map(m => [m.name, m.scope!.foreignKey]);
    const token = ready.engine.readToken();
    return this.serialized(async () => {
      if (!ready.engine.checkRead(token)) throw new StaleReadError();
      ready.engine.replaceScopeConfirmed!(JSON.stringify(models), parseScopeKey(key).id, rows);
      this.setCursors(c => { c.scopes[key] = cursor; });
      this.afterWrite(ready);
    });
  }
  /** `schemaFingerprint` of `_schemaJson`: saved with the replica, which is indexed for that schema. */
  private _schemaHash = "";

  /**
   * Open the engine with `schemaJson` and restore the replica `dbName` (once: a second call
   * answers with the open engine's cursor). Without what it cannot read it would send old writes
   * after newer ones, so it throws a `SavedDataError` instead; call it again to try again.
   */
  async init(schemaJson: string, dbName: string): Promise<{
    clearId: string;
    headSeq: number;
    opfs: boolean;
    alreadyWarm: boolean;
    hasSnapshot: boolean;
    schemaVersion: number;
  }> {
    if (this._state.status === "ready") {
      return {
        clearId: this._clearId,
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
      this._waitUntil = Date.now() + this._fileWaitMs;
      let dirs: OpfsDirs | null;
      let saved: SavedPending | null = null;
      try {
        dirs = await this.openOpfs(dbName);
        this._trace?.add("open.dirs", tDirs);
        if (dirs) {
          await this.readOwner(dirs.dbDir);
          saved = await this.readPending(dirs.dbDir);
        }
      } catch (err) {
        console.warn(`syncbase: the browser cannot read the saved data: ${err instanceof Error ? err.message : String(err)}`);
        this._clearId = "";
        this._userId = this._savedOwner = null;
        throw new SavedDataError("unreadable");
      }
      let writes: PendingMutation[] = [];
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
          await this.wipeConfirmedFiles(dirs).catch(() => {});
        } else {
          engine = restored.engine;
          if (restored.schemaVersion !== null) savedVersion = restored.schemaVersion;
          if (restored.engine) savedUnderThisSchema = restored.schemaHash === this._schemaHash;
        }
        // Files a session wrote without a manifest naming them (it crashed between an object
        // and its manifest, or before deleting what a compaction replaced) are never read again:
        // removed in the background. This session's files have their own prefix (`_fileNonce`),
        // so none of them is a candidate.
        files = new Set(objectsOnDisk.values());
        this._orphanSweep = this.sweepOrphans(dirs.objDir, new Set(files));
        if (saved) {
          writes = saved.writes;
          // No replica: the file names the version this browser was last used with.
          if (restored?.schemaVersion === null) savedVersion = saved.schemaVersion;
          if (saved.schemaVersion !== this._schemaVersion) {
            if (saved.schemaVersion < this._schemaVersion && this._migrations.canMigrate(saved.schemaVersion, this._schemaVersion)) {
              writes = this._migrations.migratePendingMutations(writes, saved.schemaVersion, this._schemaVersion);
            } else {
              const error = `it was saved by version ${saved.schemaVersion} of the app's schema, which version ${this._schemaVersion} cannot read`;
              this.drop(writes.map(({ clientEventId, op }) => ({ clientEventId, op, error })));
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
          const coverage = engine.coverage();
          engine = this.newEngine(schemaJson);
          objectsOnDisk.clear();
          engine.hydrateRows(rows, head);
          engine.restoreCoverage(coverage);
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
            engine.restoreCoverage(old.coverage());
            migrated = true;
          }
          this._openedReplica = { savedVersion, outcome: canMigrate ? "migrated" : "discarded" };
        } else {
          this._openedReplica = { savedVersion, outcome: "same" };
        }
      }
      engine ??= this.newEngine(schemaJson);
      // The pending writes go back into the engine (commands are registered).
      const restoredWrites: PendingMutation[] = [];
      for (const p of writes.sort((a, b) => a.localSeq - b.localSeq)) {
        const refused = this.restoreWrite(engine, p);
        if (refused) this.drop([refused]);
        else restoredWrites.push(p);
      }
      // Reported once the file no longer lists them, or a later open could take one and send it.
      // When the storage is full, a later save reports them, or the next open drops them again.
      if (dirs && this._unsavedDrops.length) await this.writePending(dirs, restoredWrites).catch(() => {});
      this._savedVersion = engine.pendingVersion();
      // Due jobs (index merges, checkpoints) are stepped by this host, never run inside a write.
      engine.setDeferJobs(true);
      this._state = {
        status: "ready",
        dbName,
        engine,
        dirs,
        objectsOnDisk,
        files,
        savedManifest: null,
      };
      // A migrated replica is saved again at once (segments of the new version, then the manifest).
      if (migrated) void this.flushL0().catch(() => {});
      const headSeq = Number(engine.headSeq());
      this._trace?.add("open", tOpen, { n: restoredWrites.length });
      return {
        clearId: this._clearId,
        headSeq,
        schemaVersion: this._schemaVersion,
        opfs: dirs !== null,
        alreadyWarm: false,
        hasSnapshot: engine.groups() !== undefined || restoredWrites.length > 0,
      };
    })();

    this._initInFlight = promise;
    try {
      return await promise;
    } finally {
      this._initInFlight = null;
    }
  }

  /** A sync page of the replica, or of the copy of a load, has one publication point. No flush can
   * capture the rows without their source cursors, or publish an intermediate eviction. */
  applySyncPage(publish: (engine: RustWasmEngineInstance) => void, into = this.requireReady().engine): Promise<void> {
    const ready = this.requireReady();
    return this.serialized(async () => {
      publish(into);
      void this.savePending();
      this.afterWrite(ready, into);
    });
  }

  /**
   * Fill a second engine beside the replica (`fill`), which goes on meanwhile, then show its rows
   * instead of the replica's in one step; `shown` runs in the same turn. When `fill` fails, or a
   * clear or a lost group came in between, nothing changes. The next flush saves it in place of
   * the replica saved before.
   */
  async load(fill: (copy: RustWasmEngineInstance) => Promise<void>, shown: () => void): Promise<void> {
    const ready = this.requireReady();
    const copy = ready.engine.beginLoad();
    try {
      await fill(copy);
    } catch (err) {
      await this.serialized(async () => copy.discardLoad());
      throw err;
    }
    await this.serialized(async () => {
      ready.engine.finishLoad(copy);
      shown();
      void this.savePending();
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
    void this.savePending();
    return affected;
  }

  /**
   * Merge a rows frame (`encodeRows`) into the confirmed state, in slices when large. Several
   * frames (a large slice encoded in parts) are one ingest: tabs see none of it before all of it,
   * and the engine holds one part at a time (a 16,700-row slice as one frame was 20 MB copied
   * into WebAssembly memory, which never shrinks: RFC 0004 section 10.8).
   */
  async hydrateRows(rows: Uint8Array | readonly Uint8Array[], headSeq?: number, into = this.requireReady().engine): Promise<unknown> {
    const ready = this.requireReady();
    const head = headSeq !== undefined ? BigInt(headSeq) : undefined;
    const parts = rows instanceof Uint8Array ? [rows] : rows;
    const bytes = parts.reduce((n, p) => n + p.byteLength, 0);
    return this.ingest(
      ready,
      parts.length === 1 ? bytes : Infinity,
      () => into.hydrateRows(parts[0]!, head),
      parts.map((p, i) => () => into.beginHydrate(p, i === parts.length - 1 ? head : undefined)),
      into,
    );
  }

  /** Flush the memtable into a segment and save it (a stepped job). */
  flushL0(): Promise<{ id: string } | null> {
    const ready = this.requireReady();
    return this.serialized(() => this.flushNow(ready));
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
  async evictRows(keys: Array<RowKey & { seq?: number; partitionId?: string }>, atSeq?: number): Promise<number> {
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
    ready.engine.evictRows!(JSON.stringify(keys));
    void this.flushL0().catch(() => {});
  }

  /** Drop every row whose non-empty sync groups miss `syncGroups`; returns how many went. */
  purge(syncGroups: string[]): number {
    const ready = this.requireReady();
    const affected = JSON.parse(ready.engine.purgeUnauthorizedRows!(JSON.stringify(syncGroups))) as Array<{ deleted?: boolean }>;
    this.scheduleIdleFlush(ready);
    // Rows that went (others are listed when the overlays were rebuilt around them).
    return affected.filter((a) => a.deleted).length;
  }

  /** The host's sync cursor, pending writes and the lists it holds whole (`SyncedStore`). */
  syncState(): { headSeq: number; pending: number; slices: SavedSlice[]; opfs: boolean } {
    const ready = this.requireReady();
    return {
      headSeq: Number(ready.engine.headSeq()),
      pending: this.livePendingCount,
      slices: JSON.parse(ready.engine.slices()) as SavedSlice[],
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
   * Forget everything saved: the rows, what they cover, the drafts, the unsent writes
   * (`droppedWrites`) and whose they were. They leave the engine at once, and a load that runs ends; resolves once the
   * files are gone, and throws when the browser did not delete one, or save `clearId` (call it again).
   */
  async clear(clearId: string): Promise<void> {
    const ready = this.requireReady();
    ready.engine.clear();
    this.takeDropped(ready);
    this._clearId = clearId;
    this._userId = null;
    this.provisional = false;
    this.heldWrites = [];
    this.idClashes.clear();
    // Behind a save or a flush that runs, which would bring its files back.
    await Promise.all([this.savePending(true), this.serialized(async () => {
      if (!ready.dirs) return;
      ready.objectsOnDisk.clear();
      ready.files.clear();
      ready.savedManifest = null;
      // First: a clear that a kill interrupts still counts. A full storage has room for it after.
      const named = await this.saveOwner(ready.dirs).then(() => true, () => false);
      await this.wipeConfirmedFiles(ready.dirs);
      if (!named) await this.saveOwner(ready.dirs);
    })]);
    const error = this._saveErrors.get("writes");
    if (error !== undefined) throw new Error(`the unsent writes were not deleted: ${error}`);
    if (this._keptByOther) throw new Error(KEPT_BY_OTHER);
  }

  /** `clear` for saved data that `init` could not read. `init` opens what is left of it: nothing. */
  async clearUnread(dbName: string, clearId: string): Promise<void> {
    const dirs = await this.openOpfs(dbName);
    if (this._keptByOther) throw new Error(KEPT_BY_OTHER);
    if (!dirs) return;
    this._clearId = clearId;
    this._userId = this._savedOwner = null;
    await this.saveOwner(dirs);
    await this.writePending(dirs, []);
    await this.wipeConfirmedFiles(dirs);
  }

  /**
   * `flushL0` for a caller that holds the `serialized` chain. No manifest is saved without
   * it: a page or scope snapshot takes the rows it changes out of the segments, and the engine
   * then holds them in memory only, so the segments alone lack rows the saved cursor covers.
   */
  private async flushNow(ready: ReadyHost): Promise<{ id: string } | null> {
    if (this.provisional) return null;
    if (this._idleTimer) {
      clearTimeout(this._idleTimer);
      this._idleTimer = null;
    }
    this._dirty.delete(ready.engine);
    const tFlush = this._trace?.now() ?? 0;
    const rowsBefore = ready.engine.memtableRows();
    // The flush job freezes the memtable as it starts (same tick), and the engine records what the
    // replica covers with it: batches applied while the job steps and the writes below are in
    // flight go to the new memtable, and are not covered by what this saves.
    if (this._note) ready.engine.setNote(this._note());
    const done = await this.runJob(ready, "flush");
    // The pending file first: a manifest whose state settled a write never sits next to a
    // file that still lists it (a reopen would send it again). Then the new objects, the
    // manifest last: a crash at any await leaves the previous manifest naming complete files.
    await this.savePending(this._saveErrors.has("writes"));
    const whole = await this.persistManifest(ready);
    this._trace?.add("flush", tFlush, { n: rowsBefore });
    await this.runDueJobs(ready);
    await this.compactIfNeeded(ready);
    // Rows left the segments while the flush ran (a page took them into memory): once more.
    if (!whole) return this.flushNow(ready);
    return done?.segment ?? null;
  }

  /**
   * Run one engine job to completion in steps of `stepBudgetMs`, each scheduled with
   * `scheduleStep` (behind live queries), so the engine answers queries and takes writes
   * between steps. One job at a time: callers hold the `serialized` chain.
   */
  private async runJob(ready: ReadyHost, kind: string, arg?: number, keysJson?: string, engine = ready.engine): Promise<JobStepResult | null> {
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
        await this.reclaim(engine);
        return res.state === "done" ? res : null;
      }
    }
  }

  /** Jobs the engine finds due (index merges after flushes, checkpoints of a long replay log). */
  private async runDueJobs(ready: ReadyHost, engine = ready.engine): Promise<void> {
    for (let kind = engine.dueJob(); kind; kind = engine.dueJob()) {
      await this.runJob(ready, "due", undefined, undefined, engine);
    }
  }

  /** Release memory finished jobs left, in steps. */
  private async reclaim(engine: RustWasmEngineInstance): Promise<void> {
    let done = false;
    while (!done) {
      await this._scheduleStep(() => {
        done = engine.reclaimStep(5_000);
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
  private async ingest(ready: ReadyHost, bytes: number, direct: () => string, begins: ReadonlyArray<() => void>, engine = ready.engine): Promise<unknown> {
    const token = engine.readToken();
    if (this._ingesting === 0 && bytes <= this._ingestDirectBytes) {
      const affected = JSON.parse(direct());
      this.afterWrite(ready, engine);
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
            // What was fetched before a clear or a lost group stays out.
            if (!engine.checkRead(token)) throw new StaleReadError();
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
              this.afterWrite(ready, engine);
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
    const raw = { ...opToRustJson(op), scopeKey: opts.scopeKey } as Record<string, unknown>;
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
      engine.applyLocal(p.clientEventId, JSON.stringify({ ...opToRustJson(p.op), localSeq: p.localSeq, scopeKey: p.scopeKey, ...(p.op.partition !== undefined && { partition: p.op.partition }) }));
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
      const p = this._writers.has(clientEventId) ? undefined : this.liveWrites().find((w) => w.clientEventId === clientEventId);
      return p ? [{ clientEventId, op: p.op, error: reason }] : [];
    });
  }

  /** A tab closed: `droppedWrites` reports the rejects of its writes from now on. */
  forgetWriter(tab: string): void {
    for (const [cid, writer] of this._writers) if (writer === tab) this._writers.delete(cid);
  }

  /** Dropped writes `pending.sbw1` may still list: a restart would send them, so they are not reported yet. */
  private readonly _unsavedDrops: DroppedWrite[] = [];
  private drop(dropped: DroppedWrite[]): void {
    this._unsavedDrops.push(...dropped.map((d) => ({ ...d, userId: this._userId })));
  }

  /** Report writes that were dropped, once `pending.sbw1` no longer lists them. */
  reportDropped(dropped: DroppedWrite[]): void {
    for (const { userId = this._userId, ...d } of dropped) {
      console.warn(`syncbase: dropped a write to ${d.op.model} '${d.op.id}': ${d.error}`);
      if (this.droppedWrites.filter((o) => o.userId === userId).length < MAX_NOTICES) this.droppedWrites.push({ ...d, userId });
    }
  }

  private takeIdClashes(ready: ReadyHost): void {
    const json = ready.engine.takeIdClashes?.();
    if (!json) return;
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
  private afterWrite(ready: ReadyHost, engine = ready.engine): void {
    const dirty = (this._dirty.get(engine) ?? 0) + 1;
    const due = dirty >= this._autoFlushThreshold;
    this._dirty.set(engine, due ? 0 : dirty);
    if (engine !== ready.engine) {
      // The copy of a load is saved once it is the replica.
      if (due) void this.serialized(() => this.runJob(ready, "flush", undefined, undefined, engine).then(() => this.runDueJobs(ready, engine))).catch(() => {});
      return;
    }
    this.takeIdClashes(ready);
    if (due) {
      // Not awaited: the flush steps through the host's queue, behind this request.
      void this.flushL0().catch(() => {});
    } else {
      this.scheduleIdleFlush(ready);
      if (ready.engine.dueJob() === "checkpoint") void this.serialized(() => this.runDueJobs(ready)).catch(() => {});
    }
  }

  /** Slices applied to an engine since its last flush. */
  private readonly _dirty = new WeakMap<RustWasmEngineInstance, number>();
  private _held = 0;

  /** The replica changes in several steps that are one for the tabs (`asOneChange`): live updates wait. */
  get updatesHeld(): boolean {
    return this._held > 0;
  }

  async asOneChange<T>(work: () => Promise<T>): Promise<T> {
    this._held++;
    try {
      return await work();
    } finally {
      this._held--;
    }
  }

  /** The sync groups whose rows the replica holds, as the server gave them (`null` before the first bootstrap is whole). */
  get syncGroups(): string[] | null {
    const groups = this.engine?.groups();
    return groups === undefined ? null : JSON.parse(groups) as string[];
  }

  /** Whether the replica holds every row its cursors and sync groups say it does, of every instant model. */
  get complete(): boolean {
    return this.engine?.isComplete() ?? false;
  }

  private _note: (() => string) | null = null;

  /** From now on `note` says what the sync loop keeps beside the rows, saved with every flush. */
  saveNoteFrom(note: () => string): void {
    this._note = note;
  }

  noteChanged(): void {
    this.scheduleIdleFlush(this.requireReady());
  }

  /** Whether acknowledged writes survive a restart of this host (it has OPFS). */
  get durable(): boolean {
    return this._state.status === "ready" && this._state.dirs !== null;
  }

  /** `tab` made these writes: it hears of a reject itself while it is open. */
  wrote(clientEventIds: string[], tab: string): void {
    for (const cid of clientEventIds) this._writers.set(cid, tab);
  }

  /** The writes the server has not settled, in order: the engine's list (read again when it changed). */
  liveWrites(): PendingMutation[] {
    const engine = this.engine;
    if (!engine) return [];
    const version = engine.pendingVersion();
    if (this._writes?.version !== version) this._writes = { version, list: (JSON.parse(engine.pendingMutations!()) as Array<Parameters<typeof writeOf>[0]>).map(writeOf) };
    return [...this._writes.list];
  }
  private _writes: { version: number; list: PendingMutation[] } | null = null;

  /** The writes of every named overlay. */
  draftWrites(): PendingMutation[] {
    const { engine } = this.requireReady();
    return (JSON.parse(engine.listOverlays!()) as string[]).flatMap((name) => (JSON.parse(engine.overlayPending(name)) as Array<Parameters<typeof writeOf>[0]>).map(writeOf));
  }

  get livePendingCount(): number {
    return this.liveWrites().length;
  }

  /** Writes the engine gave up: reported once `pending.sbw1` no longer lists them. */
  private takeDropped(ready: ReadyHost): boolean {
    const dropped = ready.engine.takeDroppedWrites?.();
    if (!dropped) return false;
    this.drop((JSON.parse(dropped) as Array<Parameters<typeof writeOf>[0] & { error: string }>).map((d) => ({ clientEventId: d.clientEventId, op: writeOf(d).op, error: d.error })));
    return true;
  }

  private _pendingWrite: Promise<void> = Promise.resolve();
  private _pendingQueued = false;
  /** Saves of `pending.sbw1` queued or running. */
  private _pendingSaves = 0;
  /** `pendingVersion` of the engine's list as it is in `pending.sbw1`, or in the save that runs. */
  private _savedVersion = 0;

  /**
   * Whether `pending.sbw1` holds the engine's pending writes as they are now (no save queued or
   * running): an update may acknowledge them without waiting (RFC 0004 section 6.5).
   */
  get liveWritesDurable(): boolean {
    return this._pendingSaves === 0;
  }

  /**
   * Save the engine's pending writes to `pending.sbw1` when they changed since (or `always`), so
   * a restart sends those, and no write that was settled. Resolves once the file holds them (at
   * once without OPFS). Saves run one at a time; a queued one reads the list when it starts.
   * Called after every write and server batch and before every live update.
   */
  savePending(always = false): Promise<void> {
    const ready = this.requireReady();
    if (this.takeDropped(ready)) always = true;
    if (this._pendingQueued || (!always && ready.engine.pendingVersion() === this._savedVersion)) return this._pendingWrite;
    this._pendingQueued = true;
    this._pendingSaves++;
    this._pendingWrite = this._pendingWrite.then(async () => {
      this._pendingQueued = false;
      this._savedVersion = ready.engine.pendingVersion();
      try {
        await this.writePendingNow(ready);
      } finally {
        this._pendingSaves--;
      }
    });
    return this._pendingWrite;
  }

  private async writePendingNow(ready: ReadyHost): Promise<void> {
    const pending = new Map(this.liveWrites().map((m) => [m.clientEventId, m]));
    for (const cid of this._writers.keys()) if (!pending.has(cid)) this._writers.delete(cid);
    if (!ready.dirs) return this.reportUnsavedDrops(this._unsavedDrops.length);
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
    // Also when the storage is full. The slot that is complete goes last.
    const slots = ["pending.sbw1.bak", "pending.sbw1"];
    if (writes.length === 0) for (const name of this._torn.has("pending.sbw1") ? slots.reverse() : slots) await removeFile(dirs.dbDir, name);
    else {
      const bytes = encodeWire({ clearId: this._clearId, schemaVersion: this._schemaVersion, writes } satisfies SavedPending);
      await this.saveOwner(dirs);
      await this.writeCrashSafeOpfsFile(dirs.dbDir, "pending.sbw1", bytes);
    }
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
        if (!this.isOwned(saved.clearId)) await removeFile(dbDir, name);
        else if (Array.isArray(saved.writes)) return saved;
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
      if (this._state === ready) void this.flushL0().catch(() => {});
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
    const root = await this._getOpfsRoot().catch((err: unknown) => {
      if (NO_STORAGE.includes(nameOf(err))) return null;
      throw err;
    });
    if (!root) return null;
    // Two names never give one folder, or one user would open the saved data of another.
    const clean = encodeURIComponent(dbName);
    if (!this._customRoot || this._databaseLock) {
      const lock = await this.holdDatabaseLock(`syncbase-db:${clean}`);
      if (!lock.held) {
        this._keptByOther = true;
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
  }

  /**
   * Open the replica saved by an earlier session: the engine reopened from its stored manifest
   * and objects (nothing decoded or indexed), which says what it covers. `{ engine: null }`
   * when there is no replica, `null` when it cannot be used (other layout, a missing or
   * unreadable file).
   */
  private async restoreFromOpfs(
    schemaJson: string,
    { dbDir, objDir }: OpfsDirs,
    objectsOnDisk: Map<string, string>,
  ): Promise<{
    engine: RustWasmEngineInstance | null;
    schemaVersion: number | null;
    /** `schemaFingerprint` of the schema the replica was saved under (`null`: not recorded). */
    schemaHash: string | null;
  } | null> {
    const primaryBytes = await this.readRows(dbDir, "manifest.json");
    const backupBytes = await this.readRows(dbDir, "manifest.json.bak");
    if (!primaryBytes && !backupBytes) {
      return { engine: null, schemaVersion: null, schemaHash: null };
    }
    for (const manifestBytes of [primaryBytes, backupBytes]) {
      // Only the backup is good: the next save writes the primary first.
      if (manifestBytes === backupBytes) this._torn.add("manifest.json");
      if (!manifestBytes || manifestBytes.length === 0) continue;
      let manifest: {
        format?: number;
        clearId?: string;
        engine?: unknown;
        files?: Record<string, string>;
        schemaVersion?: number;
        schemaHash?: string;
      };
      try {
        manifest = JSON.parse(new TextDecoder().decode(manifestBytes));
      } catch {
        continue;
      }
      if (manifest.format !== OPFS_FORMAT || !this.isOwned(manifest.clearId) || !manifest.engine || !manifest.files || !this._wasm.WasmEngine.openStored) {
        continue;
      }
      const keys = Object.keys(manifest.files);
      const blobs: Uint8Array[] = [];
      let allPresent = true;
      const loadedMap = new Map<string, string>();
      for (const key of keys) {
        const bytes = await this.readRows(objDir, manifest.files[key]!);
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
        // A replica saved before versions were recorded is version 1.
        schemaVersion: typeof manifest.schemaVersion === "number" ? manifest.schemaVersion : 1,
        schemaHash: typeof manifest.schemaHash === "string" ? manifest.schemaHash : null,
      };
    }
    return null;
  }

  /** Remove the saved confirmed state (manifest and segments); the offline queue file is kept. */
  private async wipeConfirmedFiles(dirs: OpfsDirs): Promise<void> {
    for (const name of ["manifest.json", "manifest.json.bak", "objects"]) await removeFile(dirs.dbDir, name, true);
    dirs.objDir = await dirs.dbDir.getDirectoryHandle("objects", { create: true });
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
   * `manifest.json` with its stored manifest (the flushed state, RFC 0004 section 10.6, and what
   * it covers), then delete the object files the manifest no longer names. The state is taken at
   * once (a job publishing meanwhile does not mix in), and the manifest goes after the objects,
   * so a crash leaves the previous one naming complete files. A save that fails (the storage is
   * full) fails nothing else: `storageError` says so, and the next one makes up for it. `false`:
   * the segments lack rows (they are in memory), so nothing is saved before the next flush.
   */
  private async persistManifest(ready: ReadyHost): Promise<boolean> {
    const { engine, dirs, objectsOnDisk, files } = ready;
    // Before the first bootstrap is whole nothing is saved: a load starts over anyway.
    if (this.provisional || engine.groups() === undefined || !dirs) return true;
    const json = engine.storedManifestJson!();
    if (json === undefined) return false;
    const stored = JSON.parse(json) as unknown;
    const clearId = this._clearId;
    const keys = this.storedKeys(ready);
    const missing = keys.filter((k) => !objectsOnDisk.has(k)).map((k) => [k, engine.exportObject!(k)] as const);
    try {
      await this.saveOwner(dirs);
      for (const [key, bytes] of missing) await this.writeObject(ready, key, bytes);
      const named = Object.fromEntries(keys.map((k) => [k, objectsOnDisk.get(k)!]));
      const manifest = JSON.stringify({
        format: OPFS_FORMAT,
        clearId,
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
    return true;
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

  /** A file of the replica. The server has the rows too: one that cannot be read counts as missing. */
  private readRows(dir: OpfsDirectoryHandleLike, name: string): Promise<Uint8Array | null> {
    return this.readOpfsFile(dir, name).catch(() => null);
  }

  /** `null` when there is no such file; throws when it cannot be read, for one in use after a while. */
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
    } catch (err) {
      if (nameOf(err) === "NotFoundError") return null;
      if (!FILE_IN_USE.includes(nameOf(err)) || Date.now() >= this._waitUntil) throw err;
      await new Promise((r) => setTimeout(r, Math.min(25, this._fileWaitMs)));
      return this.readOpfsFile(dir, name);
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
