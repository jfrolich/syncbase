// A `SyncedStore` as the hosted apps run it (RFC 0004): the engine host (the Rust engine and
// the one WebSocket to the room) in process, the store a tab of it over a port, with the
// main-thread cache. The e2e and hibernation scripts drive these, not stores with an engine of
// their own.
import { type Model, type ModelClass, type RustWasmModule, SyncedStore, type SyncTransport, createInProcessHost } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
let next = 0;

export function hostStore(opts: {
  models: ModelClass[];
  commands: any[];
  userId: string;
  syncGroups: string[];
  transport: SyncTransport;
  dehydrateAfterMs?: number;
}): SyncedStore {
  const host = createInProcessHost({
    models: opts.models,
    commands: opts.commands,
    wasm,
    transport: opts.transport,
    // One replica per store, in memory (no OPFS here).
    dbName: `e2e-${opts.userId}-${next++}`,
    opfsOptions: { getOpfsRoot: async () => null },
  });
  return new SyncedStore({
    models: opts.models,
    userId: opts.userId,
    syncGroups: opts.syncGroups,
    host,
    ...(opts.dehydrateAfterMs !== undefined ? { dehydrateAfterMs: opts.dehydrateAfterMs } : {}),
  });
}

/** Every row of `model` the store sees, once the host answered (a host-backed read is not synchronous). */
export async function allOf<T extends Model>(store: SyncedStore, model: ModelClass<T>): Promise<T[]> {
  const q = store.query(model);
  await store.preload(q);
  return q.all();
}
