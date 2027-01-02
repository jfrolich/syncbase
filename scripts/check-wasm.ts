/**
 * Checks that `packages/wasm/binding.js` has the API that `binding.d.ts` declares: the same
 * exports, with the same methods and getters, of types that fit.
 *
 *   bun scripts/check-wasm.ts [REBUILT.wasm [PKG.wasm]]
 *
 * With a module, also that the binding starts it and gives it all it imports; with a second
 * that exists, that both have the same imports and exports and sizes within 5%.
 */
import { copyFileSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import * as binding from "../packages/wasm/binding.js";

const ROOT = path.resolve(import.meta.dir, "..");

// A copy of the code without `binding.d.ts`, so that it is the code that is checked.
const dir = mkdtempSync(path.join(ROOT, "packages/wasm/.check-"));
try {
  copyFileSync(path.join(ROOT, "packages/wasm/binding.js"), path.join(dir, "code.js"));
  writeFileSync(
    path.join(dir, "check.ts"),
    `import * as code from "./code.js";
import type * as declared from "../binding.js";
/** Methods by name: JavaScript has no declaration of \`Symbol.dispose\`. What begins with \`_\` is the code's own. */
type Names<P> = { [N in keyof P & string as N extends \`_\${string}\` ? never : N]: P[N] };
type Api<M> = { [K in keyof M]: M[K] extends { prototype: infer P } ? Names<P> : M[K] };
declare const ours: Api<typeof code>;
export const api: Api<typeof declared> = ours;
/** And nothing that is not declared. */
type Extra<A, B> = { [K in keyof A]: K extends keyof B ? Exclude<keyof A[K], keyof B[K]> : K }[keyof A];
export const extra: [Extra<Api<typeof code>, Api<typeof declared>>] extends [never] ? true : Extra<Api<typeof code>, Api<typeof declared>> = true;
`,
  );
  writeFileSync(
    path.join(dir, "tsconfig.json"),
    JSON.stringify({ extends: "../../../tsconfig.base.json", compilerOptions: { noEmit: true, allowJs: true, checkJs: false, declaration: false, declarationMap: false, noImplicitAny: false, types: [] }, include: ["check.ts"] }),
  );
  const tsc = Bun.spawnSync([path.join(ROOT, "node_modules/.bin/tsrs"), "-p", path.join(dir, "tsconfig.json")], { stdout: "inherit", stderr: "inherit" });
  if (tsc.exitCode !== 0) process.exitCode = 1;
  else console.log("The binding has the API that binding.d.ts declares.");
} finally {
  rmSync(dir, { recursive: true, force: true });
}

const [rebuiltFile, keptFile] = process.argv.slice(2);
const rebuilt = rebuiltFile === undefined ? undefined : readFileSync(rebuiltFile);
const kept = keptFile !== undefined && existsSync(keptFile) ? readFileSync(keptFile) : undefined;
if (rebuilt) {
  // Throws if an import is missing.
  binding.initSync({ module: rebuilt });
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
