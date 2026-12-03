import { decodeRow, encodeRows } from "./row-codec.ts";
import type { OpfsWorkerRequest, OpfsWorkerResponse } from "./storage.ts";
import type { CommandDefinition } from "./command.ts";
import type { PendingMutation } from "./types.ts";
import { decodeWire, encodeWire } from "./wire.ts";
import { commandApply, opToRustJson, rustJsonToOp, type RustWasmEngineInstance, type RustWasmModule } from "./wasm-engine.ts";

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
}

interface OpfsDirs {
  dbDir: OpfsDirectoryHandleLike;
  segDir: OpfsDirectoryHandleLike;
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
      /** The mirror tabs' pending queue (`savePending`), as they sent it. */
      pendingBytes: Uint8Array | null;
      /**
       * Live writes of the default view the host applied and the server has not settled, by
       * `clientEventId` (RFC 0004 section 6.5): saved in `pending.sbw1` next to the mirror's
       * entries (marked `host`) before an update acknowledges them.
       */
      livePending: Map<string, PendingMutation>;
      dirtySinceFlush: number;
      /** Latest loaded partial-slice markers reported by a tab (JSON array). */
      slicesJson: string;
      /** Markers as of the last flush: every row they cover is in a segment on disk. */
      persistedSlicesJson: string;
      /** Engine segment id -> file stem in OPFS, for every segment whose bytes are on disk. */
      segmentsOnDisk: Map<string, string>;
      /** Head sequence as of the last flush: every event up to it is in a segment on disk. */
      persistedHeadSeq: number;
    };

type ReadyHost = Extract<OpfsWorkerHostState, { status: "ready" }>;

/**
 * Layout version of `manifest.json`. A replica written in another layout is discarded and
 * re-synced. Version 2 names segment files uniquely per session (see `writeSegment`).
 */
const OPFS_FORMAT = 2;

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
}

/** Outcome of a job step (`stepJob`). */
interface JobStepResult {
  state: "idle" | "running" | "done";
  kind?: string;
  segment?: { id: string } | null;
  /** Rows the job changed (an eviction); their JSON comes from `takeJobAffected`. */
  affectedCount?: number;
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
  /** Serializes flushes and compactions, so two never write the manifest at once. */
  private _io: Promise<unknown> = Promise.resolve();
  /**
   * Bumped whenever confirmed state is cleared. A tab that has not seen the latest
   * clear may still hold markers for slices whose rows are gone, so its reports are ignored.
   */
  private _resetEpoch = 0;
  /** Prefix of every segment file this host writes, so files of different sessions never share a name. */
  private readonly _fileNonce = `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 8)}`;
  private readonly _getOpfsRoot: () => Promise<OpfsDirectoryHandleLike | null>;
  private _state: OpfsWorkerHostState = { status: "uninitialized" };
  private _initInFlight: Promise<{
    headSeq: number;
    opfs: boolean;
    alreadyWarm: boolean;
    hasSnapshot: boolean;
  }> | null = null;

  private readonly _commands: ReadonlyArray<CommandDefinition<any>>;

  constructor(wasm: RustWasmModule, options: OpfsWorkerHostOptions = {}) {
    this._wasm = wasm;
    const defs = options.commands;
    this._commands = Array.isArray(defs) ? defs : Object.values(defs ?? {});
    this._autoFlushThreshold = options.autoFlushThreshold ?? 40;
    this._idleFlushMs = options.idleFlushMs ?? 300;
    this._compactAtSegments = options.compactAtSegments ?? 8;
    this._stepBudgetMs = options.stepBudgetMs ?? 3;
    this._maxMemtableRows = options.maxMemtableRows ?? 50_000;
    this._ingestDirectBytes = options.ingestDirectBytes ?? 64 * 1024;
    this._ingestSlice = options.ingestSlice ?? 64;
    this._scheduleStep =
      options.scheduleStep ??
      (async (step) => {
        await yieldMacrotask();
        step();
      });
    this._getOpfsRoot =
      options.getOpfsRoot ??
      (async () => {
        if (typeof navigator === "undefined" || !navigator.storage?.getDirectory) {
          return null;
        }
        return (await navigator.storage.getDirectory()) as unknown as OpfsDirectoryHandleLike;
      });
  }

  get isReady(): boolean {
    return this._state.status === "ready";
  }

  /** The engine once `init` succeeded (live queries run on it, `SharedSyncbaseHost`). */
  get engine(): RustWasmEngineInstance | null {
    return this._state.status === "ready" ? this._state.engine : null;
  }

  get hasOpfs(): boolean {
    return this._state.status === "ready" && this._state.dirs !== null;
  }

  async handle(req: OpfsWorkerRequest): Promise<OpfsWorkerResponse> {
    try {
      switch (req.type) {
        case "init": {
          const res = await this.initOnce(req.schemaJson, req.dbName);
          return { id: req.id, ok: true, result: { ...res, resetEpoch: this._resetEpoch } };
        }
        case "applyLocal": {
          const { engine: eng } = this.requireReady();
          const res = JSON.parse(eng.applyLocal(req.clientEventId, req.opJson));
          return { id: req.id, ok: true, result: res };
        }
        case "applyServerBatch": {
          const ready = this.requireReady();
          const affected = await this.ingest(
            ready,
            req.batchJson.length,
            () => ready.engine.applyServerBatch(req.batchJson),
            () => ready.engine.beginServerBatch(req.batchJson),
          );
          this.afterSettle(ready);
          return { id: req.id, ok: true, result: affected };
        }
        case "hydrateRows": {
          const ready = this.requireReady();
          const head = req.headSeq !== undefined ? BigInt(req.headSeq) : undefined;
          if (req.reset) this._replacing++;
          try {
            if (req.reset) {
              const cleared = await this.handle({ id: req.id, type: "clearOpfs", keepPending: true });
              if (!cleared.ok) return cleared;
            }
            const affected = await this.ingest(
              ready,
              req.rows.byteLength,
              () => ready.engine.hydrateRows(req.rows, head),
              () => ready.engine.beginHydrate(req.rows, head),
            );
            return { id: req.id, ok: true, result: affected };
          } finally {
            if (req.reset) this._replacing--;
          }
        }
        case "importSegment": {
          const ready = this.requireReady();
          const meta = JSON.parse(ready.engine.importSegment(req.segmentId, req.level, req.bytes));
          await this.serialized(async () => {
            await this.writeSegment(ready, req.segmentId, req.bytes);
            await this.persistManifest(ready);
          });
          return { id: req.id, ok: true, result: meta };
        }
        case "flushL0": {
          const ready = this.requireReady();
          const meta = await this.flushL0Internal(ready);
          return { id: req.id, ok: true, result: meta };
        }
        case "compactAll": {
          const ready = this.requireReady();
          const meta = await this.serialized(async () => {
            const done = await this.runJob(ready, "compact", Number(req.tombstoneWatermark));
            await this.runDueJobs(ready);
            if (!done?.segment) return null;
            await this.writeMissingSegments(ready);
            await this.persistManifest(ready);
            await this.removeReplacedSegments(ready);
            return done.segment;
          });
          return { id: req.id, ok: true, result: meta };
        }
        case "checkpoint":
        case "indexMerge": {
          const ready = this.requireReady();
          const done = await this.serialized(async () => {
            const res = await this.runJob(ready, req.type, req.type === "indexMerge" ? 1 : undefined);
            await this.runDueJobs(ready);
            return res !== null;
          });
          return { id: req.id, ok: true, result: done };
        }
        case "evictRows": {
          const ready = this.requireReady();
          const atSeq = req.atSeq;
          // A row the server wrote again after the eviction was decided stays.
          const keys =
            atSeq === undefined
              ? req.keys
              : req.keys.filter((k) => {
                  const bytes = ready.engine.getRawConfirmed?.(k.model, k.id);
                  return !bytes || decodeRow(bytes).updatedSeq <= atSeq;
                });
          const affected = keys.length === 0 ? 0 : await this.evictRows(keys);
          return { id: req.id, ok: true, result: affected };
        }
        case "purge": {
          const ready = this.requireReady();
          const affected = JSON.parse(ready.engine.purgeUnauthorizedRows!(JSON.stringify(req.syncGroups))) as Array<{ deleted?: boolean }>;
          this.scheduleIdleFlush(ready);
          // Rows that went (others are listed when the overlays were rebuilt around them).
          return { id: req.id, ok: true, result: affected.filter((a) => a.deleted).length };
        }
        case "syncState": {
          const ready = this.requireReady();
          return {
            id: req.id,
            ok: true,
            result: {
              headSeq: Number(ready.engine.headSeq()),
              pending: ready.livePending.size,
              slicesJson: ready.slicesJson,
              resetEpoch: this._resetEpoch,
              opfs: ready.dirs !== null,
            },
          };
        }
        case "get": {
          const { engine: eng } = this.requireReady();
          // Rows answer in the row codec (`decodeRow` / `decodeRows`).
          return { id: req.id, ok: true, result: eng.get(req.model, req.rowId) ?? null };
        }
        case "scanModel": {
          const { engine: eng } = this.requireReady();
          return { id: req.id, ok: true, result: eng.scanModel(req.model) };
        }
        case "scanIndex": {
          const { engine: eng } = this.requireReady();
          return { id: req.id, ok: true, result: eng.scanIndex(req.model, req.indexName, req.keyValue) };
        }
        case "query": {
          const { engine: eng } = this.requireReady();
          return { id: req.id, ok: true, result: runWorkerQuery(eng, req) };
        }
        case "exportSnapshot": {
          const ready = this.requireReady();
          const confirmedRows = ready.engine.exportConfirmedRows
            ? ready.engine.exportConfirmedRows(false)
            : encodeRows([]);
          return {
            id: req.id,
            ok: true,
            result: {
              headSeq: Number(ready.engine.headSeq()),
              confirmedRows,
              pendingBytes: ready.pendingBytes,
              opfs: ready.dirs !== null,
              slicesJson: ready.slicesJson,
              resetEpoch: this._resetEpoch,
            },
          };
        }
        case "saveSlices": {
          const ready = this.requireReady();
          const current = req.resetEpoch === undefined || req.resetEpoch === this._resetEpoch;
          if (current && ready.slicesJson !== req.slicesJson) {
            ready.slicesJson = req.slicesJson;
            this.scheduleIdleFlush(ready);
          }
          return { id: req.id, ok: true, result: null };
        }
        case "savePending": {
          const ready = this.requireReady();
          ready.pendingBytes = req.bytes;
          await this.savePendingFile(ready);
          return { id: req.id, ok: true, result: null };
        }
        case "clearOpfs": {
          const ready = this.requireReady();
          // Synchronous part first: requests that arrive while the files are being removed see a clean engine.
          this._resetEpoch++;
          const resetEpoch = this._resetEpoch;
          if (!req.keepPending) {
            ready.pendingBytes = null;
            ready.livePending.clear();
          }
          ready.slicesJson = "[]";
          ready.engine.resetConfirmedState?.();
          await this.serialized(async () => {
            ready.persistedSlicesJson = "[]";
            ready.persistedHeadSeq = 0;
            ready.segmentsOnDisk.clear();
            if (!ready.dirs) return;
            await this.wipeConfirmedFiles(ready.dirs);
            if (!req.keepPending) {
              try {
                await ready.dirs.dbDir.removeEntry("pending.sbw1");
              } catch {}
            }
          });
          return { id: req.id, ok: true, result: { resetEpoch } };
        }
      }
    } catch (err) {
      return {
        id: req.id,
        ok: false,
        error: err instanceof Error ? err.message : String(err),
      };
    }
  }

  private async initOnce(
    schemaJson: string,
    dbName: string,
  ): Promise<{ headSeq: number; opfs: boolean; alreadyWarm: boolean; hasSnapshot: boolean }> {
    if (this._state.status === "ready") {
      return {
        headSeq: Number(this._state.engine.headSeq()),
        opfs: this._state.dirs !== null,
        alreadyWarm: true,
        hasSnapshot: true,
      };
    }
    if (this._initInFlight) {
      const first = await this._initInFlight;
      return { ...first, alreadyWarm: true, hasSnapshot: true };
    }

    const promise = (async () => {
      let engine = this.newEngine(schemaJson);
      const dirs = await this.openOpfs(dbName);
      let pendingBytes: Uint8Array | null = null;
      let slicesJson = "[]";
      const segmentsOnDisk = new Map<string, string>();
      if (dirs) {
        const restored = await this.restoreSegmentsFromOpfs(engine, dirs, segmentsOnDisk);
        if (restored === null) {
          // Another layout, or a segment is missing: a partial replica with a cursor would never
          // be repaired by catch-up, so start empty and let the client bootstrap again.
          engine = this.newEngine(schemaJson);
          segmentsOnDisk.clear();
          await this.wipeConfirmedFiles(dirs);
        } else {
          slicesJson = restored;
        }
        pendingBytes = await this.readOpfsFile(dirs.dbDir, "pending.sbw1");
      }
      // The host's own writes go back into its engine (commands are registered); the
      // mirror's stay in the file for the tabs that restore them.
      const livePending = new Map<string, PendingMutation>();
      if (pendingBytes && pendingBytes.length > 0) {
        const all = decodeWire<Array<PendingMutation & { host?: boolean }>>(pendingBytes);
        const mirror = all.filter((p) => !p.host);
        for (const p of all.filter((p) => p.host).sort((a, b) => a.localSeq - b.localSeq)) {
          try {
            engine.applyLocal(p.clientEventId, JSON.stringify(opToRustJson(p.op)));
            livePending.set(p.clientEventId, { localSeq: p.localSeq, clientEventId: p.clientEventId, op: p.op });
          } catch {
            // Refused now (an unknown command): dropped, as a reject would.
          }
        }
        pendingBytes = mirror.length === all.length ? pendingBytes : mirror.length > 0 ? encodeWire(mirror) : null;
      }
      // Due jobs (index merges, checkpoints) are stepped by this host, never run inside a write.
      engine.setDeferJobs(true);
      this._state = {
        status: "ready",
        dbName,
        engine,
        dirs,
        pendingBytes,
        livePending,
        dirtySinceFlush: 0,
        slicesJson,
        persistedSlicesJson: slicesJson,
        segmentsOnDisk,
        persistedHeadSeq: Number(engine.headSeq()),
      };
      const headSeq = Number(engine.headSeq());
      return {
        headSeq,
        opfs: dirs !== null,
        alreadyWarm: false,
        hasSnapshot: headSeq > 0 || Boolean(pendingBytes && pendingBytes.length > 0) || livePending.size > 0,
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
    return this.serialized(async () => {
      if (this._idleTimer) {
        clearTimeout(this._idleTimer);
        this._idleTimer = null;
      }
      ready.dirtySinceFlush = 0;
      // The flush job freezes the memtable as it starts (same tick): every row the current
      // markers cover is in the frozen memtable, and batches applied while the job steps and
      // the writes below are in flight go to the new memtable, not covered by this cursor.
      const headSeq = Number(ready.engine.headSeq());
      const slicesJson = ready.slicesJson;
      const done = await this.runJob(ready, "flush");
      const changed = ready.persistedSlicesJson !== slicesJson || ready.persistedHeadSeq !== headSeq;
      ready.persistedSlicesJson = slicesJson;
      // Objects are written as the job produced them (new segment files first), the manifest
      // last: a crash at any await leaves the previous manifest naming complete files.
      const wrote = await this.writeMissingSegments(ready);
      ready.persistedHeadSeq = headSeq;
      // The pending file first: a manifest whose state settled a write never sits next to a
      // file that still lists it (a reopen would send it again).
      if (this.settleLiveWrites(ready)) await this.savePendingFile(ready);
      if (wrote || changed) await this.persistManifest(ready);
      await this.runDueJobs(ready);
      await this.compactIfNeeded(ready);
      return done?.segment ?? null;
    });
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
   * call) or their number (slices; nobody reads the rows of a host request: live tabs get
   * live updates, a mirror has its own).
   */
  private async ingest(ready: ReadyHost, bytes: number, direct: () => string, begin: () => void): Promise<unknown> {
    const engine = ready.engine;
    if (this._ingesting === 0 && bytes <= this._ingestDirectBytes) {
      const affected = JSON.parse(direct());
      this.afterWrite(ready);
      return affected;
    }
    this._ingesting++;
    const run = this._ingest.then(async () => {
      try {
        // Decoding the request (a copy of a large rows frame) is a step of its own.
        await this._scheduleStep(begin, 1);
        let out: number | undefined;
        while (out === undefined) {
          // Memory bound: past twice the threshold, wait for the running flush to publish.
          while (engine.jobKind() === "flush" && engine.memtableRows() > 2 * this._maxMemtableRows) {
            await this.jobsIdle();
          }
          await this._scheduleStep(() => {
            out = engine.ingestStep(this._stepBudgetMs, this._ingestSlice);
          }, 1);
          this.afterWrite(ready);
        }
        return out;
      } finally {
        this._ingesting--;
      }
    });
    this._ingest = run.catch(() => {});
    return run;
  }

  /** After a server batch or hydration slice: flush when enough piled up, else later when idle. */
  private afterWrite(ready: ReadyHost): void {
    ready.dirtySinceFlush++;
    if (ready.dirtySinceFlush >= this._autoFlushThreshold) {
      // Not awaited: the flush steps through the host's queue, behind this request.
      void this.flushL0Internal(ready).catch(() => {});
    } else {
      this.scheduleIdleFlush(ready);
      if (ready.engine.dueJob() === "checkpoint") void this.serialized(() => this.runDueJobs(ready)).catch(() => {});
    }
  }

  /** Evict rows as a stepped job (RFC 0004 section 10.3); returns how many rows it changed. */
  async evictRows(keys: Array<{ model: string; id: string }>): Promise<number> {
    const ready = this.requireReady();
    return this.serialized(async () => {
      const done = await this.runJob(ready, "evict", undefined, JSON.stringify(keys));
      await this.runDueJobs(ready);
      if (done) {
        await this.writeMissingSegments(ready);
        await this.persistManifest(ready);
        await this.removeReplacedSegments(ready);
      }
      return done?.affectedCount ?? 0;
    });
  }

  private _replacing = 0;

  /** A rebootstrap is replacing the confirmed state: live updates wait until it is done. */
  get replacing(): boolean {
    return this._replacing > 0;
  }

  /** Whether acknowledged writes survive a restart of this host (it has OPFS). */
  get durable(): boolean {
    return this._state.status === "ready" && this._state.dirs !== null;
  }

  /**
   * A live write of the default view the engine applied: saved to `pending.sbw1`. Resolves once
   * the file holds it (at once without OPFS); `liveDurable` covers every write tracked so far.
   */
  trackLiveWrite(p: PendingMutation): Promise<void> {
    const ready = this.requireReady();
    ready.livePending.set(p.clientEventId, p);
    return this.savePendingFile(ready);
  }

  /**
   * Track writes an overlay promote moved into the default view's queue (`pending`: as
   * `promoteOverlay` reports them); resolves once `pending.sbw1` holds them.
   */
  adoptLiveWrites(pending: Array<{ localSeq: number; clientEventId: string; op: Record<string, any> }>): Promise<void> {
    const ready = this.requireReady();
    let added = false;
    for (const p of pending) {
      if (ready.livePending.has(p.clientEventId)) continue;
      ready.livePending.set(p.clientEventId, { localSeq: p.localSeq, clientEventId: p.clientEventId, op: rustJsonToOp(p.op) });
      added = true;
    }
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
    this.settleLiveWrites(this._state);
    return [...this._state.livePending.values()].sort((a, b) => a.localSeq - b.localSeq);
  }

  /** Forget live writes the engine no longer has pending (confirmed, rejected, dropped); whether any went. */
  private settleLiveWrites(ready: ReadyHost): boolean {
    if (ready.livePending.size === 0) return false;
    const pending = new Set(JSON.parse(ready.engine.pendingClientEventIds?.() ?? "[]") as string[]);
    let gone = false;
    for (const cid of ready.livePending.keys()) {
      if (!pending.has(cid)) {
        ready.livePending.delete(cid);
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

  /**
   * Write `pending.sbw1`: the mirror's entries and the host's live writes (marked `host`).
   * Writes run one at a time; requests made while one is queued share it (it reads the
   * state when it starts), so every change made before a call is in the file it resolves on.
   */
  private savePendingFile(ready: ReadyHost): Promise<void> {
    if (this._pendingQueued) return this._pendingWrite;
    this._pendingQueued = true;
    this._pendingWrite = this._pendingWrite.then(async () => {
      this._pendingQueued = false;
      if (!ready.dirs) return;
      const live = [...ready.livePending.values()].map((p) => ({ ...p, host: true }));
      const bytes =
        live.length === 0
          ? (ready.pendingBytes ?? encodeWire([]))
          : encodeWire([...(ready.pendingBytes && ready.pendingBytes.length > 0 ? decodeWire<unknown[]>(ready.pendingBytes) : []), ...live]);
      try {
        await this.writeOpfsFile(ready.dirs.dbDir, "pending.sbw1", bytes);
      } catch {}
    });
    return this._pendingWrite;
  }

  /** An engine with the app's commands registered. */
  private newEngine(schemaJson: string): RustWasmEngineInstance {
    const engine = new this._wasm.WasmEngine(schemaJson);
    for (const def of this._commands) {
      if (!engine.registerCommand) throw new Error("syncbase-wasm bundle cannot run commands (rebuild it)");
      engine.registerCommand(def.name, commandApply(def));
    }
    return engine;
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

  /**
   * Write every segment the engine holds that is not in OPFS yet. Besides the L0
   * segment just flushed, that covers the segments `hydrateRows` builds directly
   * (bootstrap and partial loads), which never pass through the memtable.
   */
  private async writeMissingSegments(ready: ReadyHost): Promise<boolean> {
    if (!ready.dirs) return false;
    let wrote = false;
    for (const id of this.segmentIds(ready)) {
      if (ready.segmentsOnDisk.has(id)) continue;
      await this.writeSegment(ready, id, ready.engine.exportSegment(id));
      wrote = true;
    }
    return wrote;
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

  /** Idle flushes and partial loads leave many small segments: merge them and delete the replaced files. */
  private async compactIfNeeded(ready: ReadyHost): Promise<void> {
    if (!ready.dirs || this.segmentIds(ready).length < this._compactAtSegments) return;
    const done = await this.runJob(ready, "compact", 0);
    await this.runDueJobs(ready);
    if (!done) return;
    await this.writeMissingSegments(ready);
    await this.persistManifest(ready);
    await this.removeReplacedSegments(ready);
  }

  /** Delete the files of segments the engine no longer names (after the manifest that drops them). */
  private async removeReplacedSegments(ready: ReadyHost): Promise<void> {
    if (!ready.dirs) return;
    const live = new Set(this.segmentIds(ready));
    for (const [id, stem] of Array.from(ready.segmentsOnDisk)) {
      if (live.has(id)) continue;
      ready.segmentsOnDisk.delete(id);
      try {
        await ready.dirs.segDir.removeEntry(`${stem}.sbseg`);
      } catch {}
    }
  }

  private segmentIds(ready: ReadyHost): string[] {
    const manifest = JSON.parse(ready.engine.manifestJson()) as { segments?: Array<{ id: string }> };
    return (manifest.segments ?? []).map((seg) => seg.id);
  }

  private requireReady(): ReadyHost {
    if (this._state.status !== "ready") throw new Error("OpfsWorkerHost not initialized");
    return this._state;
  }

  private async openOpfs(dbName: string): Promise<OpfsDirs | null> {
    try {
      const root = await this._getOpfsRoot();
      if (!root) return null;
      const clean = dbName.replace(/[^a-zA-Z0-9._-]/g, "_");
      const dbDir = await root.getDirectoryHandle(`syncbase-${clean}`, { create: true });
      const segDir = await dbDir.getDirectoryHandle("segments", { create: true });
      return { dbDir, segDir };
    } catch {
      return null;
    }
  }

  /**
   * Import the replica saved by an earlier session. Returns its loaded-slice markers,
   * `"[]"` when there is no replica, or `null` when it cannot be used (other layout, missing or
   * unreadable file).
   */
  private async restoreSegmentsFromOpfs(
    engine: RustWasmEngineInstance,
    { dbDir, segDir }: OpfsDirs,
    segmentsOnDisk: Map<string, string>,
  ): Promise<string | null> {
    const manifestBytes = await this.readOpfsFile(dbDir, "manifest.json");
    if (!manifestBytes) return "[]";
    let manifest: {
      format?: number;
      segments?: Array<{ id: string; level: number }>;
      loadedSlices?: unknown[];
      headSeq?: number;
    };
    try {
      manifest = JSON.parse(new TextDecoder().decode(manifestBytes));
    } catch {
      return null;
    }
    if (manifest.format !== OPFS_FORMAT) return null;
    for (const seg of manifest.segments ?? []) {
      const bytes = await this.readOpfsFile(segDir, `${seg.id}.sbseg`);
      if (!bytes) return null;
      // Imported under its file stem, which no segment the engine creates later can be named.
      // A segment this build cannot read (an older segment format, corrupt bytes) makes the
      // replica unusable like a missing file: the caller wipes it and the client bootstraps again.
      try {
        engine.importSegment(seg.id, seg.level, bytes);
      } catch {
        return null;
      }
      segmentsOnDisk.set(seg.id, seg.id);
    }
    if (typeof manifest.headSeq === "number" && manifest.headSeq > Number(engine.headSeq())) {
      engine.hydrateRows(encodeRows([]), BigInt(manifest.headSeq));
    }
    return Array.isArray(manifest.loadedSlices) ? JSON.stringify(manifest.loadedSlices) : "[]";
  }

  /** Remove the saved confirmed state (manifest and segments); the offline queue file is kept. */
  private async wipeConfirmedFiles(dirs: OpfsDirs): Promise<void> {
    try {
      await dirs.dbDir.removeEntry("manifest.json");
    } catch {}
    try {
      await dirs.dbDir.removeEntry("segments", { recursive: true });
    } catch {}
    try {
      dirs.segDir = await dirs.dbDir.getDirectoryHandle("segments", { create: true });
    } catch {}
  }

  /**
   * Write one segment under a file name unique to this session. The engine restarts its segment
   * numbering whenever it is rebuilt from OPFS, so its own ids repeat across sessions: reusing
   * them as file names would overwrite a file that the saved manifest still refers to.
   */
  private async writeSegment(ready: ReadyHost, segmentId: string, bytes: Uint8Array): Promise<void> {
    if (!ready.dirs) return;
    const stem = `${this._fileNonce}-${segmentId}`;
    await this.writeOpfsFile(ready.dirs.segDir, `${stem}.sbseg`, bytes);
    ready.segmentsOnDisk.set(segmentId, stem);
  }

  private async persistManifest({
    engine,
    dirs,
    persistedSlicesJson,
    persistedHeadSeq,
    segmentsOnDisk,
  }: ReadyHost): Promise<void> {
    if (!dirs) return;
    const manifest = JSON.parse(engine.manifestJson()) as Record<string, unknown> & {
      segments?: Array<{ id: string }>;
    };
    // List only segments whose bytes are on disk, under their file stems.
    manifest.segments = (manifest.segments ?? []).flatMap((seg) => {
      const stem = segmentsOnDisk.get(seg.id);
      return stem === undefined ? [] : [{ ...seg, id: stem }];
    });
    manifest.format = OPFS_FORMAT;
    manifest.loadedSlices = JSON.parse(persistedSlicesJson) as unknown[];
    manifest.headSeq = persistedHeadSeq;
    const bytes = new TextEncoder().encode(JSON.stringify(manifest));
    await this.writeOpfsFile(dirs.dbDir, "manifest.json", bytes);
  }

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

/** Run one declarative query RPC against the worker's Rust engine: a query frame for `query`, wire JSON otherwise. */
function runWorkerQuery(
  eng: RustWasmEngineInstance,
  req: Extract<OpfsWorkerRequest, { type: "query" }>,
): unknown {
  const missing = (name: string): never => {
    throw new Error(`WasmEngine bundle does not export ${name}`);
  };
  const { overlay, specJson } = req;
  const analyze = req.analyze ?? false;
  try {
    switch (req.kind) {
      case "query":
        // A query frame (bytes): the caller decodes it with `queryResultFromFrame`.
        return overlay !== undefined
          ? (eng.queryInOverlay ?? missing("queryInOverlay")).call(eng, overlay, specJson, null)
          : (eng.query ?? missing("query")).call(eng, specJson, null);
      case "count":
        return overlay !== undefined
          ? (eng.countQueryInOverlayJson ?? missing("countQueryInOverlayJson")).call(eng, overlay, specJson, null)
          : (eng.countQueryJson ?? missing("countQueryJson")).call(eng, specJson, null);
      case "aggregate":
        return JSON.parse(
          overlay !== undefined
            ? (eng.aggregateInOverlayJson ?? missing("aggregateInOverlayJson")).call(eng, overlay, specJson, null)
            : (eng.aggregateJson ?? missing("aggregateJson")).call(eng, specJson, null),
        );
      case "explain":
        return JSON.parse(
          overlay !== undefined
            ? (eng.explainInOverlayJson ?? missing("explainInOverlayJson")).call(eng, overlay, specJson, null, analyze)
            : (eng.explainJson ?? missing("explainJson")).call(eng, specJson, null, analyze),
        );
    }
  } catch (err) {
    throw err instanceof Error ? err : new Error(String(err));
  }
}

export function attachOpfsWorker(wasm: RustWasmModule): OpfsWorkerHost {
  const host = new OpfsWorkerHost(wasm);
  const scope = globalThis as unknown as {
    onmessage: ((ev: MessageEvent<OpfsWorkerRequest>) => void) | null;
    postMessage: (msg: OpfsWorkerResponse) => void;
  };
  scope.onmessage = (ev) => {
    void host.handle(ev.data).then((res) => scope.postMessage(res));
  };
  return host;
}
