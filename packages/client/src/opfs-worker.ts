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
    };

type ReadyHost = Extract<OpfsWorkerHostState, { status: "ready" }>;

export interface OpfsWorkerHostOptions {
  /** Auto-flush dirty L0 `SBSEG001` segments to OPFS after this many server batches (default: 40). */
  autoFlushThreshold?: number;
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
          return { id: req.id, ok: true, result: res };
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
          }
          return { id: req.id, ok: true, result: affected };
        }
        case "importSegment": {
          const ready = this.requireReady();
          const meta = JSON.parse(ready.engine.importSegment(req.segmentId, req.level, req.bytes));
          await this.writeOpfsSegment(ready, req.segmentId, req.bytes);
          await this.persistManifest(ready);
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
          await this.writeOpfsSegment(ready, meta.id, bytes);
          await this.persistManifest(ready);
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
            },
          };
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
          ready.pendingBytes = null;
          ready.engine.resetConfirmedState?.();
          if (ready.dirs) {
            try {
              await ready.dirs.dbDir.removeEntry("manifest.json");
            } catch {}
            try {
              await ready.dirs.dbDir.removeEntry("pending.sbw1");
            } catch {}
            try {
              await ready.dirs.dbDir.removeEntry("segments", { recursive: true });
              ready.dirs.segDir = await ready.dirs.dbDir.getDirectoryHandle("segments", {
                create: true,
              });
            } catch {}
          }
          return { id: req.id, ok: true, result: null };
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
      if (dirs) {
        await this.restoreSegmentsFromOpfs(engine, dirs);
        pendingBytes = await this.readOpfsFile(dirs.dbDir, "pending.sbw1");
      }
      this._state = {
        status: "ready",
        dbName,
        engine,
        dirs,
        pendingBytes,
        dirtySinceFlush: 0,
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

  private async flushL0Internal(ready: ReadyHost): Promise<{ id: string } | null> {
    ready.dirtySinceFlush = 0;
    const metaJson = ready.engine.flushL0();
    if (!metaJson) return null;
    const meta = JSON.parse(metaJson) as { id: string };
    const bytes = ready.engine.exportSegment(meta.id);
    await this.writeOpfsSegment(ready, meta.id, bytes);
    await this.persistManifest(ready);
    return meta;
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
  ): Promise<void> {
    const manifestBytes = await this.readOpfsFile(dbDir, "manifest.json");
    if (!manifestBytes) return;
    const manifest = JSON.parse(new TextDecoder().decode(manifestBytes)) as {
      segments?: Array<{ id: string; level: number }>;
    };
    for (const seg of manifest.segments ?? []) {
      const bytes = await this.readOpfsFile(segDir, `${seg.id}.sbseg`);
      if (bytes) {
        engine.importSegment(seg.id, seg.level, bytes);
      }
    }
  }

  private async writeOpfsSegment(
    { dirs }: ReadyHost,
    segmentId: string,
    bytes: Uint8Array,
  ): Promise<void> {
    if (!dirs) return;
    await this.writeOpfsFile(dirs.segDir, `${segmentId}.sbseg`, bytes);
  }

  private async persistManifest({ engine, dirs }: ReadyHost): Promise<void> {
    if (!dirs) return;
    const bytes = new TextEncoder().encode(engine.manifestJson());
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
