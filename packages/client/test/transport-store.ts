/**
 * A store syncing over `transport` (a Node client of a test server): a `SyncedStore` on its own
 * in-process engine host without OPFS, watching every row of its models (a live query of each),
 * so `get` and `all` answer from its cache as the server's writes arrive. Disposing the store
 * disposes its host.
 */
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type CommandDefinition,
  type ModelClass,
  type RustWasmModule,
  type SyncTransport,
  SyncedStore,
  createInProcessHost,
} from "../src/index.ts";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

export function transportStore(opts: {
  models: ModelClass[];
  commands?: CommandDefinition<any>[];
  transport: SyncTransport;
  clientId?: string;
  userId?: string;
  syncGroups?: string[];
}): SyncedStore {
  const { models, commands, transport, ...rest } = opts;
  const host = createInProcessHost({
    models,
    wasm,
    transport,
    ...(commands ? { commands } : {}),
    opfsOptions: { getOpfsRoot: async () => null },
  });
  const store = new SyncedStore({ userId: "u", models, host, ...rest });
  for (const model of models) void store.preload(store.query(model)).catch(() => {});
  const dispose = store.dispose.bind(store);
  store.dispose = () => {
    dispose();
    host.host.dispose();
  };
  return store;
}
