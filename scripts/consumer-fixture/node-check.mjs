// Plain Node: every package that is not Bun-only imports, and the engine loads from disk.
const names = ["@syncbase/reactive", "@syncbase/wasm", "@syncbase/client", "@syncbase/react", "@syncbase/runtime", "@syncbase/cf", "@syncbase/schema"];
for (const name of names) await import(name);
const { loadSyncbaseWasm } = await import("@syncbase/wasm");
const engine = await loadSyncbaseWasm();
if (typeof engine.WasmEngine !== "function") throw new Error("the engine loaded without WasmEngine");
console.log(`node ${process.version}: ${names.length} packages import, the engine loads`);
