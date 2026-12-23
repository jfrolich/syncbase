/**
 * Runs the test and fuzz suites on the Blood engine: `SYNCBASE_ENGINE=blood bun run test`.
 *
 * Preloaded into every Bun process of a suite (`BUN_OPTIONS`, so servers that a test starts
 * have it too), it answers imports of `@syncbase/wasm` with `@syncbase/wasm-blood`,
 * which has the same exports. Published packages know nothing of the variable.
 */
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { plugin, type BunPlugin } from "bun";

const PACKAGES = path.resolve(import.meta.dir, "../packages");
const BLOOD = path.join(PACKAGES, "wasm-blood");

export const onBlood = process.env.SYNCBASE_ENGINE === "blood";

/** The module that the suites load, for those that serve or bundle the file themselves. */
export const ENGINE_WASM = path.join(PACKAGES, onBlood ? "wasm-blood" : "wasm", "pkg/syncbase_wasm_bg.wasm");

/** Also for `Bun.build`, which does not use the plugins of the process. */
export const bloodEngine: BunPlugin = {
  name: "blood-engine",
  setup(build) {
    const answer = (module: string, more = "") => () => ({
      contents: `export * from ${JSON.stringify(path.join(BLOOD, module))};${more}`,
      loader: "js" as const,
    });
    build.onLoad({ filter: /[\\/]packages[\\/]wasm[\\/]src[\\/]index\.ts$/ }, answer("src/index.ts"));
    build.onLoad(
      { filter: /[\\/]packages[\\/]wasm[\\/]pkg[\\/]syncbase_wasm\.js$/ },
      answer("binding.js", `export { default } from ${JSON.stringify(path.join(BLOOD, "binding.js"))};`),
    );
    // A worker thread does not get the preloads of its process.
    build.onLoad({ filter: /[\\/]packages[\\/]node[\\/]src[\\/]compaction-worker\.ts$/ }, ({ path: file }) => {
      const start = "new Worker(new URL(import.meta.url), {";
      const parts = readFileSync(file, "utf8").split(start);
      if (parts.length !== 2) throw new Error(`${file} no longer starts its worker with \`${start}\``);
      return { contents: parts.join(`${start} preload: [${JSON.stringify(import.meta.path)}],`), loader: "ts" };
    });
  },
};

/** The environment of a suite's Bun processes. */
export function engineEnv(): Record<string, string | undefined> {
  if (!onBlood) return process.env;
  if (!existsSync(ENGINE_WASM)) throw new Error("packages/wasm-blood/pkg is not built: run ./scripts/build-wasm-blood.sh");
  return { ...process.env, BUN_OPTIONS: `${process.env.BUN_OPTIONS ?? ""} --preload=${import.meta.path}`.trim() };
}

if (onBlood) plugin(bloodEngine);
