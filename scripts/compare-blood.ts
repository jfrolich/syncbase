#!/usr/bin/env bun
/**
 * Compares the engine in Blood (`blood/`) with the one in Rust (`crates/`): builds both and
 * gives them the same random work, whose answers must be the same. Run it after a change to
 * either. It is randomized, so `bun run test` leaves it out.
 *
 *   bun run test:blood                      # everything
 *   bun run test:blood engine server        # only these parts
 *   bun run test:blood --seeds 2000         # longer; 200 seeds by default
 *   bun run test:blood engine --bench       # and the speed of both, where a comparison measures it
 *
 * Parts: `check` (blood check, lint and test), `engine` (storage, writes, queries, live queries,
 * as WebAssembly), `yjs` (documents), `server` (the HTTP server) and `ffi` (the native library).
 * Builds go to `target/blood-compare`.
 */
import { mkdirSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";

const ROOT = path.resolve(import.meta.dir, "..");
const BLOOD_DIR = path.join(ROOT, "blood");
const OUT = path.join(ROOT, "target/blood-compare");
const CARGO = path.join(OUT, "cargo");
const WASM = "wasm32-unknown-unknown";
const PARTS = ["check", "engine", "yjs", "server", "ffi"];

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: { seeds: { type: "string", default: "200" }, bench: { type: "boolean", default: false } },
});
const unknown = positionals.filter((name) => !PARTS.includes(name));
if (unknown.length > 0 || !/^[1-9]\d*$/.test(values.seeds)) {
  console.error(`Usage: bun run test:blood [${PARTS.join("|")}]... [--seeds N] [--bench]`);
  process.exit(2);
}
const bench = values.bench ? ["--bench"] : [];
const blood = process.env.BLOOD_BIN ?? Bun.which("blood") ?? path.join(os.homedir(), ".blood/bin/blood");
const cargoEnv = { CARGO_TARGET_DIR: CARGO };
const failures: string[] = [];
mkdirSync(OUT, { recursive: true });

async function run(cmd: string[], cwd = ROOT, env: Record<string, string> = {}): Promise<boolean> {
  console.log(`$ ${cmd.map((word) => path.isAbsolute(word) ? path.relative(cwd, word) || "." : word).join(" ")}`);
  const proc = Bun.spawn(cmd, { cwd, env: { ...process.env, ...env }, stdin: "ignore", stdout: "inherit", stderr: "inherit" });
  return (await proc.exited) === 0;
}
/** Without its builds a part cannot start. */
async function build(...args: Parameters<typeof run>): Promise<void> {
  if (!(await run(...args))) throw new Error(`the build failed: ${args[0].join(" ")}`);
}
/** Runs a comparison; the others still run if it fails. */
async function compare(name: string, ...args: Parameters<typeof run>): Promise<void> {
  const start = performance.now();
  const passed = await run(...args);
  console.log(`== ${name}: ${passed ? "passed" : "FAILED"} (${((performance.now() - start) / 1000).toFixed(1)} s)\n`);
  if (!passed) failures.push(name);
}

const parts: Record<string, () => Promise<void>> = {
  async check() {
    for (const command of ["check", "lint", "test"]) await compare(`blood ${command}`, [blood, command], BLOOD_DIR);
  },

  async engine() {
    const module = path.join(OUT, "trial.wasm");
    await build(["cargo", "build", "--release", "--target", WASM], path.join(BLOOD_DIR, "compare/rust"), cargoEnv);
    await build([blood, "build", "syncbase.trial", "--target", WASM, "--emit", "cdylib", "-o", module], BLOOD_DIR);
    const both = ["--rust", path.join(CARGO, WASM, "release/syncbase_trial_rust.wasm"), "--blood", module];
    for (const name of ["compare", "values", "index", "store", "query", "engine"]) {
      await compare(name, ["bun", `blood/compare/${name}.ts`, ...both, "--seeds", values.seeds, ...bench]);
    }
    // The packages as JavaScript sees them: Rust's as committed, Blood's from this source.
    const engine = path.join(OUT, "engine.wasm");
    await build([blood, "build", "syncbase.wasm", "--target", WASM, "--emit", "cdylib", "--opt", "z", "-o", engine], BLOOD_DIR);
    await compare("binding", ["bun", "blood/compare/binding.ts", "--module", engine, "--seeds", values.seeds]);
  },

  async yjs() {
    const module = path.join(OUT, "yjs.wasm");
    await build(["cargo", "build", "--release", "--target", WASM], path.join(BLOOD_DIR, "compare/yjs-rust"), cargoEnv);
    await build([blood, "build", "yjs", "--target", WASM, "--emit", "cdylib", "-o", module], BLOOD_DIR);
    const both = ["--rust", path.join(CARGO, WASM, "release/yjs_rust.wasm"), "--blood", module];
    await compare("yjs", ["bun", "blood/compare/yjs.ts", ...both, "--seeds", values.seeds, ...bench]);
  },

  async server() {
    const [server, probe] = [path.join(OUT, "server"), path.join(OUT, "server-probe")];
    // The Rust probe has to lie next to the Rust server.
    await build(["cargo", "build", "--release", "-p", "syncbase-server"], ROOT, cargoEnv);
    await build(["cargo", "build", "--release"], path.join(BLOOD_DIR, "compare/server-rust"), cargoEnv);
    await build([blood, "build", "server", "--release", "--lto", "full", "-o", server], BLOOD_DIR);
    await build([blood, "build", "compare/server-probe", "--release", "-o", probe], BLOOD_DIR);
    const [rustServer, rustProbe] = [path.join(CARGO, "release/syncbase-server"), path.join(CARGO, "release/syncbase-server-probe")];
    const temp = { TMPDIR: OUT };
    await compare("server workspace", ["python3", "compare/workspace.py", server, rustServer, ...bench], BLOOD_DIR, temp);
    for (const seed of ["1", "2", "3"]) await compare(`server audiences ${seed}`, ["python3", "compare/audiences.py", server, rustServer, "--seed", seed], BLOOD_DIR, temp);
    await compare("server reads", ["python3", "compare/reads.py", server, rustServer], BLOOD_DIR, temp);
    await compare("server faults", ["python3", "compare/faults.py", server, rustServer], BLOOD_DIR, temp);
    await compare("server parts", ["python3", "compare/server.py", probe, rustProbe, ...bench], BLOOD_DIR);
    await compare("tests of crates/syncbase-server", ["cargo", "test", "--no-fail-fast", "--", "--test-threads", "4"], path.join(BLOOD_DIR, "server-tests"), {
      ...cargoEnv,
      SYNCBASE_SERVER: server,
      SYNCBASE_SERVER_PROBE: probe,
    });
  },

  async ffi() {
    const file = `libsyncbase_ffi.${process.platform === "darwin" ? "dylib" : "so"}`;
    const lib = path.join(OUT, "ffi");
    // As a library that reports panics, which the release profile of the workspace does not.
    const unwind = { CARGO_TARGET_DIR: path.join(OUT, "cargo-unwind"), CARGO_PROFILE_RELEASE_PANIC: "unwind" };
    await build(["cargo", "build", "--release", "-p", "syncbase-ffi"], ROOT, unwind);
    await build([path.join(ROOT, "scripts/build-ffi-blood.sh"), process.platform === "darwin" ? "macos" : "linux", lib], ROOT, { BLOOD: blood });
    const env = { ...cargoEnv, SYNCBASE_FFI_LIB: path.join(lib, file), SYNCBASE_FFI_RUST: path.join(unwind.CARGO_TARGET_DIR, "release", file) };
    const cwd = path.join(BLOOD_DIR, "compare/ffi");
    await compare("ffi compare", ["cargo", "test", "--test", "compare"], cwd, { ...env, SYNCBASE_FFI_SEEDS: values.seeds });
    await compare("ffi stress", ["cargo", "test", "--test", "stress"], cwd, env);
    await compare("ffi memory", ["cargo", "test", "--test", "process", "--", "--include-ignored", "--test-threads", "1"], cwd, env);
    await compare("tests of crates/syncbase-ffi", ["cargo", "test", "--lib"], cwd, env);
  },
};

for (const name of PARTS) if (positionals.length === 0 || positionals.includes(name)) await parts[name]!();
if (failures.length > 0) {
  console.error(`FAILED: ${failures.join(", ")}`);
  process.exit(1);
}
console.log("Blood gives the answers of Rust.");
