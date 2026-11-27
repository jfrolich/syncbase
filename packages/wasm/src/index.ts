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
 * - Bun / Node: omit to load `packages/wasm/pkg/syncbase_wasm_bg.wasm` directly from disk via `initSync`.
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

  // Bun / Node local file fallback so tests and CLI scripts need zero config.
  const wasmUrl = new URL("../pkg/syncbase_wasm_bg.wasm", import.meta.url);
  if (typeof Bun !== "undefined" && wasmUrl.protocol === "file:") {
    const bytes = await Bun.file(wasmUrl).arrayBuffer();
    wasm.initSync({ module: bytes });
    initialized = true;
    return wasm;
  }

  await init({ module_or_path: wasmUrl });
  initialized = true;
  return wasm;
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
