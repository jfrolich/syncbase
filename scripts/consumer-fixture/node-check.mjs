// Plain Node: every package that is not Bun-only imports, the engine loads, and the schema parser reads TypeScript.
const names = ["@syncbase/reactive", "@syncbase/wasm", "@syncbase/client", "@syncbase/react", "@syncbase/runtime", "@syncbase/cf", "@syncbase/schema"];
for (const name of names) await import(name);
const { loadSyncbaseWasm } = await import("@syncbase/wasm");
const engine = await loadSyncbaseWasm();
if (typeof engine.WasmEngine !== "function") throw new Error("the engine loaded without WasmEngine");
const { parseSchemaFromTypeScript } = await import("@syncbase/schema");
const ir = await parseSchemaFromTypeScript("src/models.ts");
if (ir.models[0]?.name !== "Team") throw new Error(`unexpected parsed models: ${JSON.stringify(ir.models.map((m) => m.name))}`);
console.log(`node ${process.version}: ${names.length} packages import, the engine loads, schema parser read Team`);
