/**
 * The type of `import wasmModule from "@syncbase/wasm-blood/syncbase_wasm_bg.wasm"` on Cloudflare
 * Workers, which bundle a static `.wasm` import as a compiled module. Pass it to
 * `initSyncbaseWasmSync`.
 */
declare const wasmModule: WebAssembly.Module;
export default wasmModule;
