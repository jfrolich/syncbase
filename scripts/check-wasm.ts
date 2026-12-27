/**
 * Checks that `packages/wasm/binding.js` has the API of the generated
 * `packages/wasm-rust/pkg/syncbase_wasm.js`: the same exports, methods, getters and arity at run
 * time, and an API that `binding.d.ts` and Rust's generated declarations describe.
 *
 *   bun scripts/check-wasm.ts [REBUILT.wasm [PKG.wasm]]
 *
 * With a module, also that the binding starts it and gives it all it imports; with a second
 * that exists, that both have the same imports and exports and sizes within 5%.
 */
import { copyFileSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import * as blood from "../packages/wasm/binding.js";
import * as rust from "../packages/wasm-rust/pkg/syncbase_wasm.js";

const ROOT = path.resolve(import.meta.dir, "..");

/** `name/arity` of what a caller can reach. `__` names are the glue's own. */
function surface(module: Record<string, unknown>): string[] {
  const out: string[] = [];
  const add = (at: string, d: PropertyDescriptor) => {
    if (typeof d.value === "function") out.push(`${at}/${d.value.length}`);
    else out.push(`${at}:${d.get ? "get" : ""}${d.set ? "set" : ""}${"value" in d ? typeof d.value : ""}`);
  };
  for (const [name, value] of Object.entries(module)) {
    add(name, { value });
    const proto = typeof value === "function" ? (value.prototype as object | undefined) : undefined;
    if (!proto) continue;
    const statics = Object.getOwnPropertyDescriptors(value);
    for (const [key, d] of Object.entries(statics)) if (!["length", "name", "prototype"].includes(key) && !key.startsWith("__")) add(`${name}.${key}`, d);
    // The binding inherits `free` where the generated classes each define it.
    const seen = new Set<string>(["constructor"]);
    for (let p = proto; p !== Object.prototype; p = Object.getPrototypeOf(p) as object) {
      for (const key of Reflect.ownKeys(p)) {
        const at = String(key);
        if (seen.has(at) || at.startsWith("__")) continue;
        seen.add(at);
        add(`${name}#${at}`, Object.getOwnPropertyDescriptor(p, key)!);
      }
    }
  }
  return out.sort();
}

const [ours, theirs] = [surface(blood), surface(rust)];
const missing = theirs.filter((x) => !ours.includes(x));
const added = ours.filter((x) => !theirs.includes(x));
if (missing.length > 0 || added.length > 0) {
  console.error(`the binding differs from Rust's: missing ${JSON.stringify(missing)}, added ${JSON.stringify(added)}`);
  process.exit(1);
}

// A copy of the code without `binding.d.ts`, so that it is the code that is checked.
const dir = mkdtempSync(path.join(ROOT, "packages/wasm/.check-"));
try {
  copyFileSync(path.join(ROOT, "packages/wasm/binding.js"), path.join(dir, "code.js"));
  writeFileSync(
    path.join(dir, "check.ts"),
    `import * as code from "./code.js";
import type * as rust from "../../wasm-rust/pkg/syncbase_wasm.js";
import type * as declared from "../binding.js";
/** Methods by name: JavaScript has no declaration of \`Symbol.dispose\`, which the names above cover. */
type Api<M> = { [K in keyof M]: M[K] extends { prototype: infer P } ? { [N in keyof P & string]: P[N] } : M[K] };
declare const ours: Api<typeof code>;
export const api: Api<typeof rust> = ours;
/** \`binding.d.ts\` against Rust's, but for the exports of the module, which are each engine's own. */
type Shared<M> = Omit<Api<M>, "initSync" | "default">;
declare const theirs: Shared<typeof rust>;
declare const written: Shared<typeof declared>;
export const same: [Shared<typeof declared>, Shared<typeof rust>, Api<typeof declared>] = [theirs, written, ours];
export const names: Record<keyof typeof rust, unknown> & Record<Exclude<keyof typeof code, keyof typeof rust>, never> = code;
`,
  );
  writeFileSync(
    path.join(dir, "tsconfig.json"),
    JSON.stringify({ extends: "../../../tsconfig.base.json", compilerOptions: { noEmit: true, allowJs: true, checkJs: false, declaration: false, declarationMap: false, noImplicitAny: false, types: [] }, include: ["check.ts"] }),
  );
  const tsc = Bun.spawnSync([path.join(ROOT, "node_modules/.bin/tsrs"), "-p", path.join(dir, "tsconfig.json")], { stdout: "inherit", stderr: "inherit" });
  if (tsc.exitCode !== 0) process.exitCode = 1;
  else console.log(`The binding has the API of Rust's: ${ours.length} names with the same arity, and its declarations fit.`);
} finally {
  rmSync(dir, { recursive: true, force: true });
}

const [rebuiltFile, keptFile] = process.argv.slice(2);
const rebuilt = rebuiltFile === undefined ? undefined : readFileSync(rebuiltFile);
const kept = keptFile !== undefined && existsSync(keptFile) ? readFileSync(keptFile) : undefined;
if (rebuilt) {
  // Throws if an import is missing.
  blood.initSync({ module: rebuilt });
  if (kept) {
    const names = (bytes: BufferSource) => {
      const module = new WebAssembly.Module(bytes);
      return JSON.stringify([WebAssembly.Module.imports(module), WebAssembly.Module.exports(module)].map((list) => list.map((e) => `${e.name}:${e.kind}`).sort()));
    };
    if (names(rebuilt) !== names(kept)) {
      console.error(`WASM imports or exports drift: in pkg ${names(kept)}, rebuilt ${names(rebuilt)}`);
      process.exitCode = 1;
    }
    if (Math.abs(rebuilt.length - kept.length) > 0.05 * kept.length) {
      console.error(`WASM size drift: in pkg ${kept.length} bytes, rebuilt ${rebuilt.length} bytes (more than 5%)`);
      process.exitCode = 1;
    }
  }
}
