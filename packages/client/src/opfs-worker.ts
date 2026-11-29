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

interface OpfsFileHandleLike {
  createSyncAccessHandle(): Promise<SyncAccessHandleLike>;
}

interface OpfsDirectoryHandleLike {
  getDirectoryHandle(name: string, options?: { create?: boolean }): Promise<OpfsDirectoryHandleLike>;
  getFileHandle(name: string, options?: { create?: boolean }): Promise<OpfsFileHandleLike>;
  removeEntry(name: string): Promise<void>;
}

/**
 * Dedicated browser Web Worker host persisting `syncbase-wasm` immutable segments
 * (`SBSEG001`) and manifest durably onto OPFS via `FileSystemSyncAccessHandle`.
 */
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
  | { status: "ready"; engine: RustWasmEngineInstance; dirs: OpfsDirs | null };

type ReadyHost = Extract<OpfsWorkerHostState, { status: "ready" }>;

export class OpfsWorkerHost {
  private readonly _wasm: RustWasmModule;
  private _state: OpfsWorkerHostState = { status: "uninitialized" };

  constructor(wasm: RustWasmModule) {
    this._wasm = wasm;
  }

  async handle(req: OpfsWorkerRequest): Promise<OpfsWorkerResponse> {
    try {
      switch (req.type) {
        case "init": {
          const engine = new this._wasm.WasmEngine(req.schemaJson);
          const dirs = await this.openOpfs(req.dbName);
          if (dirs) await this.restoreSegmentsFromOpfs(engine, dirs);
          this._state = { status: "ready", engine, dirs };
          return {
            id: req.id,
            ok: true,
            result: { headSeq: Number(engine.headSeq()) },
          };
        }
        case "applyLocal": {
          const { engine: eng } = this.requireReady();
          const res = JSON.parse(eng.applyLocal(req.clientEventId, req.opJson));
          return { id: req.id, ok: true, result: res };
        }
        case "applyServerBatch": {
          const { engine: eng } = this.requireReady();
          const affected = JSON.parse(eng.applyServerBatch(req.batchJson));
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
          const metaJson = ready.engine.flushL0();
          if (!metaJson) return { id: req.id, ok: true, result: null };
          const meta = JSON.parse(metaJson) as { id: string };
          const bytes = ready.engine.exportSegment(meta.id);
          await this.writeOpfsSegment(ready, meta.id, bytes);
          await this.persistManifest(ready);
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
        case "scanIndex": {
          const { engine: eng } = this.requireReady();
          const json = eng.scanIndex(req.model, req.indexName, req.keyValue);
          return { id: req.id, ok: true, result: JSON.parse(json) };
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

  private requireReady(): ReadyHost {
    if (this._state.status !== "ready") throw new Error("OpfsWorkerHost not initialized");
    return this._state;
  }

  private async openOpfs(dbName: string): Promise<OpfsDirs | null> {
    if (typeof navigator === "undefined" || !navigator.storage?.getDirectory) {
      return null;
    }
    const root = (await navigator.storage.getDirectory()) as unknown as OpfsDirectoryHandleLike;
    const dbDir = await root.getDirectoryHandle(`syncbase-${dbName}`, { create: true });
    const segDir = await dbDir.getDirectoryHandle("segments", { create: true });
    return { dbDir, segDir };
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
    const handle = await file.createSyncAccessHandle();
    try {
      handle.truncate(0);
      handle.write(bytes, { at: 0 });
      handle.flush();
    } finally {
      handle.close();
    }
  }

  private async readOpfsFile(
    dir: OpfsDirectoryHandleLike,
    name: string,
  ): Promise<Uint8Array | null> {
    try {
      const file = await dir.getFileHandle(name, { create: false });
      const handle = await file.createSyncAccessHandle();
      try {
        const size = handle.getSize();
        const buf = new Uint8Array(size);
        handle.read(buf, { at: 0 });
        return buf;
      } finally {
        handle.close();
      }
    } catch {
      return null;
    }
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
