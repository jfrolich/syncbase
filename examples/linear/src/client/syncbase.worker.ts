/**
 * The engine host (RFC 0004): the Rust engine, the OPFS replica and the one connection to
 * the server, shared by every tab of the app. `createBrowserSyncbase` starts it as a
 * SharedWorker, or as the leader tab's dedicated worker where SharedWorker is missing.
 * Commands run here, so the host imports them with the models. The schema is the lockfile's
 * (`bun run lock`), the same one the tabs and the server use.
 */
import { serveSyncbaseHost } from "@syncbase/client";
import lockfile from "../../syncbase.lock.json";
import { LINEAR_COMMANDS, LINEAR_MODELS } from "../shared/models.ts";

const host = serveSyncbaseHost({ models: LINEAR_MODELS, lockfile, commands: LINEAR_COMMANDS });
// Handles for the worker's console and the browser benchmark (`benchmarks/browser`): the host,
// and the size of the engine's WebAssembly memory (not part of the JS heap).
Object.assign(globalThis, {
  __syncbaseHost: host,
  __syncbaseWasmBytes: async () => {
    const wasm = await import("@syncbase/wasm");
    // Initialized already by the host: returns its instance's exports.
    return (wasm.initSync as unknown as () => { memory: WebAssembly.Memory })().memory.buffer.byteLength;
  },
});
