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
export class OpfsWorkerHost {
  private readonly _wasm: RustWasmModule;
  private _engine: RustWasmEngineInstance | null = null;
  private _dbDir: OpfsDirectoryHandleLike | null = null;
  private _segDir: OpfsDirectoryHandleLike | null = null;

  constructor(wasm: RustWasmModule) {
    this._wasm = wasm;
  }

  async handle(req: OpfsWorkerRequest): Promise<OpfsWorkerResponse> {
    try {
      switch (req.type) {
        case "init": {
          this._engine = new this._wasm.WasmEngine(req.schemaJson);
          await this.openOpfs(req.dbName);
          await this.restoreSegmentsFromOpfs();
          return {
            id: req.id,
            ok: true,
            result: { headSeq: Number(this._engine.headSeq()) },
          };
        }
        case "applyLocal": {
          const eng = this.requireEngine();
          const res = JSON.parse(eng.applyLocal(req.clientEventId, req.opJson));
          return { id: req.id, ok: true, result: res };
        }
        case "applyServerBatch": {
          const eng = this.requireEngine();
          const affected = JSON.parse(eng.applyServerBatch(req.batchJson));
          return { id: req.id, ok: true, result: affected };
        }
        case "importSegment": {
          const eng = this.requireEngine();
          const meta = JSON.parse(eng.importSegment(req.segmentId, req.level, req.bytes));
          await this.writeOpfsSegment(req.segmentId, req.bytes);
          await this.persistManifest();
          return { id: req.id, ok: true, result: meta };
        }
        case "flushL0": {
          const eng = this.requireEngine();
          const metaJson = eng.flushL0();
          if (!metaJson) return { id: req.id, ok: true, result: null };
          const meta = JSON.parse(metaJson) as { id: string };
          const bytes = eng.exportSegment(meta.id);
          await this.writeOpfsSegment(meta.id, bytes);
          await this.persistManifest();
          return { id: req.id, ok: true, result: meta };
        }
        case "compactAll": {
          const eng = this.requireEngine();
          const metaJson = eng.compactAll(BigInt(req.tombstoneWatermark));
          if (!metaJson) return { id: req.id, ok: true, result: null };
          const meta = JSON.parse(metaJson) as { id: string };
          const bytes = eng.exportSegment(meta.id);
          await this.writeOpfsSegment(meta.id, bytes);
          await this.persistManifest();
          return { id: req.id, ok: true, result: meta };
        }
        case "get": {
          const eng = this.requireEngine();
          const json = eng.get(req.model, req.rowId);
          return { id: req.id, ok: true, result: json ? JSON.parse(json) : null };
        }
        case "scanIndex": {
          const eng = this.requireEngine();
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

  private requireEngine(): RustWasmEngineInstance {
    if (!this._engine) throw new Error("OpfsWorkerHost not initialized");
    return this._engine;
  }

  private async openOpfs(dbName: string): Promise<void> {
    if (typeof navigator === "undefined" || !navigator.storage?.getDirectory) {
      return;
    }
    const root = (await navigator.storage.getDirectory()) as unknown as OpfsDirectoryHandleLike;
    this._dbDir = await root.getDirectoryHandle(`syncbase-${dbName}`, { create: true });
    this._segDir = await this._dbDir.getDirectoryHandle("segments", { create: true });
  }

  private async restoreSegmentsFromOpfs(): Promise<void> {
    if (!this._dbDir || !this._segDir || !this._engine) return;
    const manifestBytes = await this.readOpfsFile(this._dbDir, "manifest.json");
    if (!manifestBytes) return;
    const manifest = JSON.parse(new TextDecoder().decode(manifestBytes)) as {
      segments?: Array<{ id: string; level: number }>;
    };
    for (const seg of manifest.segments ?? []) {
      const bytes = await this.readOpfsFile(this._segDir, `${seg.id}.sbseg`);
      if (bytes) {
        this._engine.importSegment(seg.id, seg.level, bytes);
      }
    }
  }

  private async writeOpfsSegment(segmentId: string, bytes: Uint8Array): Promise<void> {
    if (!this._segDir) return;
    await this.writeOpfsFile(this._segDir, `${segmentId}.sbseg`, bytes);
  }

  private async persistManifest(): Promise<void> {
    if (!this._dbDir || !this._engine) return;
    const bytes = new TextEncoder().encode(this._engine.manifestJson());
    await this.writeOpfsFile(this._dbDir, "manifest.json", bytes);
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
