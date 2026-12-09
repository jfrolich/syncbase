import init, * as wasm from "../pkg/syncbase_wasm.js";

let initialized = false;

export type WasmInitSource =
  | WebAssembly.Module
  | BufferSource
  | URL
  | string
  | Response;

/**
 * Initialize the compiled Rust `syncbase-wasm` module across runtimes:
 * - Cloudflare Workers: pass the statically imported `WebAssembly.Module` (`import wasmMod from "@syncbase/wasm/syncbase_wasm_bg.wasm"`).
 * - Browser / Dedicated Worker: pass a URL or omit to fetch relative to `syncbase_wasm.js`.
 * - Bun / Node (22.3 or later): omit to read the `.wasm` file next to this package from disk.
 */
export async function loadSyncbaseWasm(source?: WasmInitSource): Promise<typeof wasm> {
  if (initialized) {
    return wasm;
  }
  if (source instanceof WebAssembly.Module || ArrayBuffer.isView(source) || source instanceof ArrayBuffer) {
    wasm.initSync({ module: source });
    initialized = true;
    return wasm;
  }
  if (source !== undefined) {
    await init({ module_or_path: source });
    initialized = true;
    return wasm;
  }

  // Bun / Node: read the file from disk, so servers, tests and scripts need no setup. `fetch`
  // cannot load a `file:` URL there. `getBuiltinModule` keeps `node:fs` out of browser bundles.
  const wasmUrl = new URL("../pkg/syncbase_wasm_bg.wasm", import.meta.url);
  const fs = wasmUrl.protocol === "file:" ? builtinFs() : undefined;
  if (fs) {
    wasm.initSync({ module: fs.readFileSync(wasmUrl) });
    initialized = true;
    return wasm;
  }

  await init({ module_or_path: wasmUrl });
  initialized = true;
  return wasm;
}

/** `node:fs` where the runtime has it (Bun, Node 22.3 or later), without importing it. */
function builtinFs(): typeof import("node:fs") | undefined {
  const proc = (globalThis as { process?: { getBuiltinModule?: (id: string) => unknown } }).process;
  return proc?.getBuiltinModule?.("node:fs") as typeof import("node:fs") | undefined;
}

/**
 * Synchronous initializer for Cloudflare Workers when importing the `.wasm`
 * module statically.
 */
export function initSyncbaseWasmSync(module: WebAssembly.Module | BufferSource): typeof wasm {
  if (!initialized) {
    wasm.initSync({ module });
    initialized = true;
  }
  return wasm;
}

export * from "../pkg/syncbase_wasm.js";
