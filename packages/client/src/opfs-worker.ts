import type { OpfsWorkerRequest, OpfsWorkerResponse } from "./storage.ts";
import type { RustWasmEngineInstance, RustWasmModule } from "./wasm-engine.ts";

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
      pendingBytes: Uint8Array | null;
      dirtySinceFlush: number;
      /** Latest loaded partial-slice markers reported by a tab (JSON array). */
      slicesJson: string;
      /** Markers as of the last flush: every row they cover is in a segment on disk. */
      persistedSlicesJson: string;
      /** Segment ids whose bytes are in OPFS. */
      segmentsOnDisk: Set<string>;
      /** Head sequence as of the last flush: every event up to it is in a segment on disk. */
      persistedHeadSeq: number;
    };

type ReadyHost = Extract<OpfsWorkerHostState, { status: "ready" }>;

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
  private _idleTimer: ReturnType<typeof setTimeout> | null = null;
  /** Serializes flushes and compactions, so two never write the manifest at once. */
  private _io: Promise<unknown> = Promise.resolve();
  /**
   * Bumped whenever confirmed state is cleared. A tab that has not seen the latest
   * clear may still hold markers for slices whose rows are gone, so its reports are ignored.
   */
  private _resetEpoch = 0;
  private readonly _getOpfsRoot: () => Promise<OpfsDirectoryHandleLike | null>;
  private _state: OpfsWorkerHostState = { status: "uninitialized" };
  private _initInFlight: Promise<{
    headSeq: number;
    opfs: boolean;
    alreadyWarm: boolean;
    hasSnapshot: boolean;
  }> | null = null;

  constructor(wasm: RustWasmModule, options: OpfsWorkerHostOptions = {}) {
    this._wasm = wasm;
    this._autoFlushThreshold = options.autoFlushThreshold ?? 40;
    this._idleFlushMs = options.idleFlushMs ?? 300;
    this._compactAtSegments = options.compactAtSegments ?? 8;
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
          const affected = JSON.parse(ready.engine.applyServerBatch(req.batchJson));
          ready.dirtySinceFlush++;
          if (ready.dirtySinceFlush >= this._autoFlushThreshold) {
            await this.flushL0Internal(ready);
          } else {
            this.scheduleIdleFlush(ready);
          }
          return { id: req.id, ok: true, result: affected };
        }
        case "hydrateRows": {
          const ready = this.requireReady();
          const affected = JSON.parse(
            ready.engine.hydrateRows(
              req.rowsJson,
              req.headSeq !== undefined ? BigInt(req.headSeq) : undefined,
            ),
          );
          ready.dirtySinceFlush++;
          if (ready.dirtySinceFlush >= this._autoFlushThreshold) {
            await this.flushL0Internal(ready);
          } else {
            this.scheduleIdleFlush(ready);
          }
          return { id: req.id, ok: true, result: affected };
        }
        case "importSegment": {
          const ready = this.requireReady();
          const meta = JSON.parse(ready.engine.importSegment(req.segmentId, req.level, req.bytes));
          await this.serialized(async () => {
            await this.writeOpfsSegment(ready, req.segmentId, req.bytes);
            if (ready.dirs) ready.segmentsOnDisk.add(req.segmentId);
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
          const metaJson = ready.engine.compactAll(BigInt(req.tombstoneWatermark));
          if (!metaJson) return { id: req.id, ok: true, result: null };
          const meta = JSON.parse(metaJson) as { id: string };
          const bytes = ready.engine.exportSegment(meta.id);
          await this.serialized(async () => {
            await this.writeOpfsSegment(ready, meta.id, bytes);
            if (ready.dirs) ready.segmentsOnDisk.add(meta.id);
            await this.persistManifest(ready);
          });
          return { id: req.id, ok: true, result: meta };
        }
        case "get": {
          const { engine: eng } = this.requireReady();
          const json = eng.get(req.model, req.rowId);
          return { id: req.id, ok: true, result: json ? JSON.parse(json) : null };
        }
        case "scanModel": {
          const { engine: eng } = this.requireReady();
          const json = eng.scanModel(req.model);
          return { id: req.id, ok: true, result: JSON.parse(json) };
        }
        case "scanIndex": {
          const { engine: eng } = this.requireReady();
          const json = eng.scanIndex(req.model, req.indexName, req.keyValue);
          return { id: req.id, ok: true, result: JSON.parse(json) };
        }
        case "query": {
          const { engine: eng } = this.requireReady();
          return { id: req.id, ok: true, result: runWorkerQuery(eng, req) };
        }
        case "exportSnapshot": {
          const ready = this.requireReady();
          const confirmedJson = ready.engine.exportConfirmedRows
            ? ready.engine.exportConfirmedRows(false)
            : "[]";
          return {
            id: req.id,
            ok: true,
            result: {
              headSeq: Number(ready.engine.headSeq()),
              confirmedJson,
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
          if (ready.dirs) {
            await this.writeOpfsFile(ready.dirs.dbDir, "pending.sbw1", req.bytes);
          }
          return { id: req.id, ok: true, result: null };
        }
        case "clearOpfs": {
          const ready = this.requireReady();
          // Synchronous part first: requests that arrive while the files are being removed see a clean engine.
          this._resetEpoch++;
          const resetEpoch = this._resetEpoch;
          if (!req.keepPending) ready.pendingBytes = null;
          ready.slicesJson = "[]";
          ready.engine.resetConfirmedState?.();
          await this.serialized(async () => {
            ready.persistedSlicesJson = "[]";
            ready.persistedHeadSeq = 0;
            ready.segmentsOnDisk.clear();
            if (!ready.dirs) return;
            try {
              await ready.dirs.dbDir.removeEntry("manifest.json");
            } catch {}
            if (!req.keepPending) {
              try {
                await ready.dirs.dbDir.removeEntry("pending.sbw1");
              } catch {}
            }
            try {
              await ready.dirs.dbDir.removeEntry("segments", { recursive: true });
            } catch {}
            try {
              ready.dirs.segDir = await ready.dirs.dbDir.getDirectoryHandle("segments", {
                create: true,
              });
            } catch {}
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
      const engine = new this._wasm.WasmEngine(schemaJson);
      const dirs = await this.openOpfs(dbName);
      let pendingBytes: Uint8Array | null = null;
      let slicesJson = "[]";
      const segmentsOnDisk = new Set<string>();
      if (dirs) {
        slicesJson = await this.restoreSegmentsFromOpfs(engine, dirs, segmentsOnDisk);
        pendingBytes = await this.readOpfsFile(dirs.dbDir, "pending.sbw1");
      }
      this._state = {
        status: "ready",
        dbName,
        engine,
        dirs,
        pendingBytes,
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
        hasSnapshot: headSeq > 0 || Boolean(pendingBytes && pendingBytes.length > 0),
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
      // `flushL0` empties the memtable, so from here every row the current markers cover is in a segment.
      const metaJson = ready.engine.flushL0();
      // Captured in the same tick as `flushL0`: batches applied while the writes below are
      // in flight sit in the memtable, and must not be covered by the persisted cursor.
      const headSeq = Number(ready.engine.headSeq());
      const changed = ready.persistedSlicesJson !== ready.slicesJson || ready.persistedHeadSeq !== headSeq;
      ready.persistedSlicesJson = ready.slicesJson;
      const wrote = await this.writeMissingSegments(ready);
      ready.persistedHeadSeq = headSeq;
      if (wrote || changed) await this.persistManifest(ready);
      await this.compactIfNeeded(ready);
      return metaJson ? (JSON.parse(metaJson) as { id: string }) : null;
    });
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
      await this.writeOpfsSegment(ready, id, ready.engine.exportSegment(id));
      ready.segmentsOnDisk.add(id);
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
    if (!ready.engine.compactAll(0n)) return;
    await this.writeMissingSegments(ready);
    await this.persistManifest(ready);
    const live = new Set(this.segmentIds(ready));
    for (const id of Array.from(ready.segmentsOnDisk)) {
      if (live.has(id)) continue;
      ready.segmentsOnDisk.delete(id);
      try {
        await ready.dirs.segDir.removeEntry(`${id}.sbseg`);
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

  private async restoreSegmentsFromOpfs(
    engine: RustWasmEngineInstance,
    { dbDir, segDir }: OpfsDirs,
    segmentsOnDisk: Set<string>,
  ): Promise<string> {
    const manifestBytes = await this.readOpfsFile(dbDir, "manifest.json");
    if (!manifestBytes) return "[]";
    const manifest = JSON.parse(new TextDecoder().decode(manifestBytes)) as {
      segments?: Array<{ id: string; level: number }>;
      loadedSlices?: unknown[];
      headSeq?: number;
    };
    let complete = true;
    for (const seg of manifest.segments ?? []) {
      const bytes = await this.readOpfsFile(segDir, `${seg.id}.sbseg`);
      if (bytes) {
        engine.importSegment(seg.id, seg.level, bytes);
        segmentsOnDisk.add(seg.id);
      } else {
        complete = false;
      }
    }
    // The cursor and the "this slice is fully loaded" markers only hold when every segment was read back.
    if (complete && typeof manifest.headSeq === "number" && manifest.headSeq > Number(engine.headSeq())) {
      engine.hydrateRows("[]", BigInt(manifest.headSeq));
    }
    return complete && Array.isArray(manifest.loadedSlices) ? JSON.stringify(manifest.loadedSlices) : "[]";
  }

  private async writeOpfsSegment(
    { dirs }: ReadyHost,
    segmentId: string,
    bytes: Uint8Array,
  ): Promise<void> {
    if (!dirs) return;
    await this.writeOpfsFile(dirs.segDir, `${segmentId}.sbseg`, bytes);
  }

  private async persistManifest({
    engine,
    dirs,
    persistedSlicesJson,
    persistedHeadSeq,
  }: ReadyHost): Promise<void> {
    if (!dirs) return;
    const manifest = JSON.parse(engine.manifestJson()) as Record<string, unknown>;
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

/** Run one declarative query RPC against the worker's Rust engine; returns parsed wire JSON. */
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
        return JSON.parse(
          overlay !== undefined
            ? (eng.queryInOverlayJson ?? missing("queryInOverlayJson")).call(eng, overlay, specJson, null)
            : (eng.queryJson ?? missing("queryJson")).call(eng, specJson, null),
        );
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
