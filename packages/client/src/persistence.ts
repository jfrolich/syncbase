/**
 * Durable browser persistence for `SyncedStore` using OPFS (Origin Private File
 * System) with automatic IndexedDB fallback, plus BroadcastChannel multi-tab
 * local write relay.
 *
 * Persists:
 * 1. Confirmed rows + `headSeq` + hydrated partial slices (for 0ms offline cold boot)
 * 2. Unconfirmed `PendingMutation[]` queue (survives reload and replays on reconnect)
 */

import type { PartitionCursorMap, PendingMutation, RowKey, RowState } from "./types.ts";
import { decodeWire, encodeWire } from "./wire.ts";

export interface PersistedStoreSnapshot {
  version: 1;
  schemaVersion?: number;
  headSeq: number;
  partitionSeqs?: PartitionCursorMap;
  rows: Array<{ key: RowKey; row: RowState }>;
  pendingMutations: PendingMutation[];
  loadedSlices: Array<{ model: string; indexName: string; keyValue: string }>;
  savedAt: number;
}

export interface SyncPersistence {
  readonly backendName: string;
  load(): Promise<PersistedStoreSnapshot | null>;
  save(snapshot: PersistedStoreSnapshot): Promise<void>;
  clear(): Promise<void>;
  /** Subscribe to same-origin peer-tab snapshot notifications (BroadcastChannel). */
  onPeerUpdate?(listener: (snapshot: PersistedStoreSnapshot) => void): () => void;
  close?(): void;
}

/**
 * In-memory persistence implementation useful for unit tests verifying offline
 * reload & pending-queue replay without a browser.
 */
export class MemoryPersistence implements SyncPersistence {
  readonly backendName = "memory";
  private _bytes: Uint8Array | null = null;

  async load(): Promise<PersistedStoreSnapshot | null> {
    if (!this._bytes) return null;
    return decodeWire<PersistedStoreSnapshot>(this._bytes);
  }

  async save(snapshot: PersistedStoreSnapshot): Promise<void> {
    this._bytes = encodeWire(snapshot);
  }

  async clear(): Promise<void> {
    this._bytes = null;
  }
}

interface OpfsDirLike {
  getDirectoryHandle(name: string, opts?: { create?: boolean }): Promise<OpfsDirLike>;
  getFileHandle(name: string, opts?: { create?: boolean }): Promise<OpfsFileLike>;
  removeEntry?(name: string): Promise<void>;
}

interface OpfsFileLike {
  getFile(): Promise<{ arrayBuffer(): Promise<ArrayBuffer> }>;
  createWritable?(): Promise<{
    write(data: Uint8Array): Promise<void>;
    close(): Promise<void>;
  }>;
}

type ResolvedBackend = { kind: "opfs"; dir: OpfsDirLike } | { kind: "indexeddb" } | { kind: "memory" };

type PersistenceBackendState =
  | { kind: "unresolved" }
  | { kind: "probing"; promise: Promise<ResolvedBackend> }
  | ResolvedBackend;

/**
 * Browser persistence that prefers OPFS (`navigator.storage.getDirectory`) and
 * falls back cleanly to IndexedDB if OPFS writable handles aren't available.
 * Also opens a `BroadcastChannel` so tabs sharing the same `name` observe
 * offline local writes immediately.
 */
export class BrowserPersistenceAdapter implements SyncPersistence {
  readonly name: string;
  /**
   * `unresolved --ensureBackend()--> probing --> opfs | indexeddb | memory`.
   * Only the `opfs` state carries a directory handle, so OPFS I/O cannot run
   * without one.
   */
  private _backend: PersistenceBackendState = { kind: "unresolved" };
  private _channel: BroadcastChannel | null = null;
  private readonly _peerListeners = new Set<(snap: PersistedStoreSnapshot) => void>();
  private readonly _tabId = Math.random().toString(36).slice(2);

  constructor(name: string) {
    this.name = name.replace(/[^a-zA-Z0-9._-]/g, "_");
    if (typeof BroadcastChannel !== "undefined") {
      try {
        this._channel = new BroadcastChannel(`syncbase-persist:${this.name}`);
        this._channel.onmessage = (ev) => {
          const data = ev.data as { tabId?: string; bytes?: Uint8Array } | undefined;
          if (!data || data.tabId === this._tabId || !(data.bytes instanceof Uint8Array)) return;
          try {
            const snap = decodeWire<PersistedStoreSnapshot>(data.bytes);
            for (const l of this._peerListeners) l(snap);
          } catch {
            // ignore malformed frame
          }
        };
      } catch {
        this._channel = null;
      }
    }
  }

  get backendName(): string {
    const b = this._backend;
    return b.kind === "unresolved" || b.kind === "probing" ? "memory" : b.kind;
  }

  private async ensureBackend(): Promise<ResolvedBackend> {
    const cur = this._backend;
    if (cur.kind === "unresolved") {
      const promise = this.probeBackend().then((resolved) => {
        this._backend = resolved;
        return resolved;
      });
      this._backend = { kind: "probing", promise };
      return promise;
    }
    if (cur.kind === "probing") return cur.promise;
    return cur;
  }

  private async probeBackend(): Promise<ResolvedBackend> {
    if (typeof navigator !== "undefined" && navigator.storage?.getDirectory) {
      try {
        const root = (await navigator.storage.getDirectory()) as unknown as OpfsDirLike;
        const dir = await root.getDirectoryHandle(`syncbase-${this.name}`, { create: true });
        // Probe createWritable support (Safari main thread sometimes lacks it and needs IDB fallback)
        const probe = await dir.getFileHandle(".probe", { create: true });
        if (typeof probe.createWritable === "function") {
          return { kind: "opfs", dir };
        }
      } catch {
        // fall through to IndexedDB
      }
    }
    if (typeof indexedDB !== "undefined") {
      return { kind: "indexeddb" };
    }
    return { kind: "memory" };
  }

  async load(): Promise<PersistedStoreSnapshot | null> {
    const backend = await this.ensureBackend();
    try {
      let bytes: Uint8Array | null = null;
      if (backend.kind === "opfs") {
        bytes = await this.readOpfs(backend.dir, "snapshot.sbw1");
      } else if (backend.kind === "indexeddb") {
        bytes = await this.readIdb();
      }
      if (!bytes || bytes.length === 0) return null;
      return decodeWire<PersistedStoreSnapshot>(bytes);
    } catch {
      return null;
    }
  }

  async save(snapshot: PersistedStoreSnapshot): Promise<void> {
    const backend = await this.ensureBackend();
    const bytes = encodeWire(snapshot);
    if (backend.kind === "opfs") {
      await this.writeOpfs(backend.dir, "snapshot.sbw1", bytes);
    } else if (backend.kind === "indexeddb") {
      await this.writeIdb(bytes);
    }
    try {
      this._channel?.postMessage({ tabId: this._tabId, bytes });
    } catch {
      // ignore closed channel
    }
  }

  async clear(): Promise<void> {
    const backend = await this.ensureBackend();
    if (backend.kind === "opfs") {
      try {
        await backend.dir.removeEntry?.("snapshot.sbw1");
      } catch {}
    } else if (backend.kind === "indexeddb") {
      await this.deleteIdb();
    }
  }

  onPeerUpdate(listener: (snapshot: PersistedStoreSnapshot) => void): () => void {
    this._peerListeners.add(listener);
    return () => this._peerListeners.delete(listener);
  }

  close(): void {
    this._channel?.close();
    this._channel = null;
    this._peerListeners.clear();
  }

  private async readOpfs(dir: OpfsDirLike, fileName: string): Promise<Uint8Array | null> {
    try {
      const fh = await dir.getFileHandle(fileName);
      const file = await fh.getFile();
      return new Uint8Array(await file.arrayBuffer());
    } catch {
      return null;
    }
  }

  private async writeOpfs(dir: OpfsDirLike, fileName: string, bytes: Uint8Array): Promise<void> {
    const fh = await dir.getFileHandle(fileName, { create: true });
    const writable = await fh.createWritable!();
    await writable.write(bytes);
    await writable.close();
  }

  private openIdb(): Promise<IDBDatabase> {
    return new Promise((resolve, reject) => {
      const req = indexedDB.open(`syncbase-persist-${this.name}`, 1);
      req.onupgradeneeded = () => {
        const db = req.result;
        if (!db.objectStoreNames.contains("kv")) db.createObjectStore("kv");
      };
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error);
    });
  }

  private async readIdb(): Promise<Uint8Array | null> {
    const db = await this.openIdb();
    try {
      return await new Promise<Uint8Array | null>((resolve, reject) => {
        const tx = db.transaction("kv", "readonly");
        const req = tx.objectStore("kv").get("snapshot");
        req.onsuccess = () => {
          const val = req.result;
          resolve(val instanceof Uint8Array ? val : val ? new Uint8Array(val) : null);
        };
        req.onerror = () => reject(req.error);
      });
    } finally {
      db.close();
    }
  }

  private async writeIdb(bytes: Uint8Array): Promise<void> {
    const db = await this.openIdb();
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction("kv", "readwrite");
        tx.objectStore("kv").put(bytes, "snapshot");
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
      });
    } finally {
      db.close();
    }
  }

  private async deleteIdb(): Promise<void> {
    const db = await this.openIdb();
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction("kv", "readwrite");
        tx.objectStore("kv").delete("snapshot");
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
      });
    } finally {
      db.close();
    }
  }
}
