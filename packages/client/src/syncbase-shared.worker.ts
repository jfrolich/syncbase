/**
 * Browser `SharedWorker` entrypoint hosting ONE `SharedSyncbaseHost`
 * (one Rust `syncbase-wasm` + OPFS `SBSEG001` engine and one WebSocket)
 * shared across all tabs of an origin.
 */

import { SharedSyncbaseHost, type SharedPortLike } from "./shared-syncbase-host.ts";
import type { RustWasmModule } from "./wasm-engine.ts";

let wasmPromise: Promise<RustWasmModule> | null = null;

async function loadBrowserWasm(): Promise<RustWasmModule> {
  if (!wasmPromise) {
    wasmPromise = (async () => {
      // Dynamic import keeps `@syncbase/client` decoupled from `@syncbase/wasm` in pure-TS tests.
      const mod = (await import("@syncbase/wasm")) as {
        loadSyncbaseWasm: () => Promise<RustWasmModule>;
      };
      return mod.loadSyncbaseWasm();
    })();
  }
  return wasmPromise;
}

const host = new SharedSyncbaseHost({ loadWasm: loadBrowserWasm });

interface SharedWorkerGlobalLike {
  onconnect: ((ev: { ports: ReadonlyArray<SharedPortLike> }) => void) | null;
}

(globalThis as unknown as SharedWorkerGlobalLike).onconnect = (ev) => {
  for (const port of ev.ports) {
    host.attachPort(port);
  }
};
