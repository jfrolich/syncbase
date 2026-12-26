/**
 * Host-backed stores for the runtime suites (RFC 0004 Phase 2b): a `SyncedStore` on
 * `createInProcessHost`, whose sync loop (bootstrap, catch-up, live batches, partitions,
 * the speculative relay) runs in the host.
 */
import {
  type CommandDefinition,
  type ModelClass,
  type OpfsDirectoryHandleLike,
  type OpfsFileHandleLike,
  type PartitionResolver,
  type RowKey,
  type RowState,
  type RustWasmModule,
  type ServerBatch,
  SyncedStore,
  decodeRow,
  decodeRows,
  isRowDeleted,
  type SyncTransport,
  createInProcessHost,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";

export const hostWasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/** An in-memory OPFS root: a host reopened on it finds the replica the last one saved (`files`: its bytes, for tests). */
export function memoryOpfs(): OpfsDirectoryHandleLike & { files: Map<string, Uint8Array> } {
  const files = new Map<string, Uint8Array>();
  const dir = (prefix: string): OpfsDirectoryHandleLike => ({
    async getDirectoryHandle(name) {
      return dir(`${prefix}${name}/`);
    },
    async getFileHandle(name, opts) {
      const key = `${prefix}${name}`;
      if (!opts?.create && !files.has(key)) throw new DOMException(`Not found: ${key}`, "NotFoundError");
      const handle: OpfsFileHandleLike = {
        async createWritable() {
          return {
            async write(d: Uint8Array) {
              files.set(key, new Uint8Array(d));
            },
            async close() {},
          };
        },
        async getFile() {
          const b = files.get(key) ?? new Uint8Array();
          return {
            async arrayBuffer() {
              return b.slice().buffer;
            },
          };
        },
      };
      return handle;
    },
    async removeEntry(name) {
      const t = `${prefix}${name}`;
      for (const k of [...files.keys()]) if (k === t || k.startsWith(`${t}/`)) files.delete(k);
    },
  });
  return Object.assign(dir(""), { files });
}

/** A test transport: bootstrap of `rows`, empty catch-ups, batches the test emits (`emit`). */
export function emittingTransport(
  boot: { rows?: Array<{ key: { model: string; id: string }; row: unknown }>; headSeq?: number; partitionSeqs?: Record<string, number> } = {},
) {
  const listeners = new Set<(b: ServerBatch) => void>();
  const transport: SyncTransport = {
    connect: async ({ repair, syncGroups }) => repair?.(syncGroups as string[]),
    disconnect() {},
    async sendMutations() {},
    async updateSubscriptions() {},
    async fetchBootstrap() {
      return { rows: (boot.rows ?? []) as never, headSeq: boot.headSeq ?? 0, ...(boot.partitionSeqs ? { partitionSeqs: boot.partitionSeqs } : {}) };
    },
    async fetchPartial() {
      return { rows: [], firstSeq: 0 };
    },
    async fetchDelta(lastSeq: number) {
      return { events: [], rejected: [], headSeq: lastSeq };
    },
    sendAwareness() {},
    onServerBatch(l) {
      listeners.add(l);
      return () => listeners.delete(l);
    },
    onAwareness: () => () => {},
  };
  return {
    transport,
    emit(b: ServerBatch): void {
      for (const l of listeners) l(b);
    },
  };
}

export interface HostStoreOptions {
  models: ModelClass[];
  transport?: SyncTransport;
  commands?: ReadonlyArray<CommandDefinition<any>>;
  partitions?: PartitionResolver;
  retryBaseDelayMs?: number;
  clientId?: string;
  userId?: string;
  syncGroups?: string[];
  /** The OPFS root (default: none, an in-memory replica). */
  opfs?: OpfsDirectoryHandleLike | null;
  dbName?: string;
}

/** A store on its own in-process engine host (one tab). `dispose` closes both. */
export function hostStore(opts: HostStoreOptions) {
  const host = createInProcessHost({
    models: opts.models,
    wasm: hostWasm,
    ...(opts.transport ? { transport: opts.transport } : {}),
    ...(opts.commands ? { commands: opts.commands } : {}),
    ...(opts.partitions ? { partitions: opts.partitions } : {}),
    ...(opts.retryBaseDelayMs !== undefined ? { retryBaseDelayMs: opts.retryBaseDelayMs } : {}),
    dbName: opts.dbName ?? "runtime-test",
    opfsOptions: { getOpfsRoot: async () => opts.opfs ?? null, idleFlushMs: 0 },
  });
  const store = new SyncedStore({
    userId: "u", models: opts.models,
    host,
    ...(opts.clientId ? { clientId: opts.clientId } : {}),
    ...(opts.userId ? { userId: opts.userId } : {}),
    ...(opts.syncGroups ? { syncGroups: opts.syncGroups } : {}),
  });
  return {
    store,
    host,
    /** Every queued host task, live update and sync step ran, and the tab applied them. */
    async settled(): Promise<void> {
      await host.settled();
      await store.settled();
      await host.settled();
    },
    /** Save the replica (a flush), so a host reopened on the same OPFS root restores it. */
    async flush(): Promise<void> {
      await host.host.opfsHost!.flushL0();
    },
    /** The host engine's confirmed row (what a store's `engine.getConfirmed` was). */
    confirmed(model: string, id: string): RowState | null {
      const raw = host.host.opfsHost!.engine!.getRawConfirmed?.(model, id);
      return raw ? decodeRow(raw) : null;
    },
    /** The host engine's live confirmed rows of `model` (what a store's `engine.scanModel` was, with nothing pending). */
    confirmedRows(model: string): Array<{ key: RowKey; row: RowState }> {
      return decodeRows(host.host.opfsHost!.engine!.exportConfirmedRows!(false)).filter((r) => r.key.model === model && !isRowDeleted(r.row));
    },
    /** The host's cursor (its engine's head). */
    get headSeq(): number {
      return Number(host.host.opfsHost?.engine?.headSeq() ?? 0);
    },
    dispose(): void {
      store.dispose();
      host.host.dispose();
    },
  };
}
