#!/usr/bin/env bun
/**
 * Tests the engine (`blood/`) and compares it with an earlier version of itself: builds both and
 * gives them the same random work, whose answers must be the same. Run it after a change to
 * the engine. It is randomized, so `bun run test` leaves it out.
 *
 *   bun run test:blood                      # everything
 *   bun run test:blood engine server        # only these parts
 *   bun run test:blood --base v0.0.18       # against that commit
 *   bun run test:blood --seeds 2000         # longer; 200 seeds by default
 *   bun run test:blood fuzz --fuzz 180      # seconds for each target of the fuzzer; 20 by default
 *   bun run test:blood engine --bench       # and the speed of both, where a comparison measures it
 *
 * Without `--base` the earlier version is the commit that this branch left main at, or, if `blood/` is
 * still the same there, the one before the last change to it. A change that is meant to give other
 * answers fails here: see that nothing else differs.
 *
 * Parts: `check` (blood check, lint and test, and its tests of damaged files with more seeds),
 * `fuzz` (input that Blood's fuzzer makes by what code it reaches, and random queries), `engine`
 * (storage, writes, queries, live queries, as WebAssembly), `yjs` (documents), `server` (the HTTP
 * server) and `ffi` (the native library).
 * Builds go to `target/blood-compare`, and so does the compiler of the earlier version if it had another.
 */
import { existsSync, mkdirSync, readFileSync, renameSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";

const ROOT = path.resolve(import.meta.dir, "..");
const BLOOD_DIR = path.join(ROOT, "blood");
const OUT = path.join(ROOT, "target/blood-compare");
const WASM = "wasm32-unknown-unknown";
const PARTS = ["check", "fuzz", "engine", "yjs", "server", "ffi"];

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: { seeds: { type: "string", default: "200" }, fuzz: { type: "string", default: "20" }, bench: { type: "boolean", default: false }, base: { type: "string" } },
});
const unknown = positionals.filter((name) => !PARTS.includes(name));
if (unknown.length > 0 || ![values.seeds, values.fuzz].every((n) => /^[1-9]\d*$/.test(n))) {
  console.error(`Usage: bun run test:blood [${PARTS.join("|")}]... [--seeds N] [--fuzz SECONDS] [--base COMMIT] [--bench]`);
  process.exit(2);
}
const bench = values.bench ? ["--bench"] : [];
const blood = process.env.BLOOD_BIN ?? Bun.which("blood") ?? path.join(os.homedir(), ".blood/bin/blood");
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

function git(...args: string[]): string | undefined {
  const { exitCode, stdout } = Bun.spawnSync(["git", ...args], { cwd: ROOT, stderr: "ignore" });
  return exitCode === 0 ? stdout.toString().trim() : undefined;
}
function baseCommit(): string {
  const left = git("merge-base", "HEAD", "origin/main");
  const same = left !== undefined && git("diff", "--quiet", left, "--", "blood") !== undefined;
  const ref = values.base ?? (left !== undefined && !same ? left : `${git("rev-list", "-1", "HEAD", "--", "blood")}^`);
  const commit = git("rev-parse", "--verify", "--quiet", `${ref}^{commit}`);
  if (commit === undefined) throw new Error(`there is no commit ${ref} here: fetch more history, or name another with --base`);
  return commit;
}

/** The compiler of the earlier version: each can need its own. */
let priorBlood = blood;
let prior: Promise<string> | undefined;
/** The source of the earlier version, in a folder of its own, with its compiler in `priorBlood`. */
function priorSource(): Promise<string> {
  return (prior ??= (async () => {
    const commit = baseCommit(), dir = path.join(OUT, "prior", commit.slice(0, 12));
    console.log(`The earlier version: ${git("log", "-1", "--format=%h %s", commit)}\n`);
    if (!existsSync(dir)) {
      // Only the latest is kept, and a folder is there only when it is whole.
      rmSync(path.dirname(dir), { recursive: true, force: true });
      const part = `${dir}.part`;
      mkdirSync(part, { recursive: true });
      await build(["bash", "-c", `set -o pipefail; git archive ${commit} blood scripts packages/wasm packages/swift packages/kotlin | tar -x -C "$1"`, "bash", part]);
      renameSync(part, dir);
    }
    if (bloodVersion(dir) !== bloodVersion(ROOT)) {
      const home = path.join(OUT, "home");
      await build([path.join(dir, "scripts/install-blood.sh")], dir, { HOME: home });
      priorBlood = path.join(home, ".blood/bin/blood");
    }
    await build([priorBlood, "pkg", "fetch"], path.join(dir, "blood"));
    return dir;
  })());
}
function bloodVersion(source: string): string | undefined {
  return /^BLOOD_VERSION="(.*)"$/m.exec(readFileSync(path.join(source, "scripts/install-blood.sh"), "utf8"))?.[1];
}
/** Builds a package of both versions, and answers the files: the earlier one first. */
async function both(name: string, pkg: string, ...args: string[]): Promise<[string, string]> {
  const source = await priorSource();
  // Until Blood 0.0.30 the program was in `server` itself.
  const priorPkg = pkg === "server-main" && !existsSync(path.join(source, "blood", pkg)) ? "server" : pkg;
  const files: [string, string] = [path.join(source, "out", name), path.join(OUT, name)];
  mkdirSync(path.dirname(files[0]), { recursive: true });
  if (!existsSync(files[0])) await build([priorBlood, "build", priorPkg, ...args, "-o", files[0]], path.join(source, "blood"));
  await build([blood, "build", pkg, ...args, "-o", files[1]], BLOOD_DIR);
  return files;
}

const parts: Record<string, () => Promise<void>> = {
  async check() {
    for (const command of ["check", "lint", "test"]) await compare(`blood ${command}`, [blood, command], BLOOD_DIR);
    await compare("damaged files", [blood, "test", "core/damage_tests.blood", "--release", "--seeds", values.seeds], BLOOD_DIR);
  },

  async fuzz() {
    const file = "core/fuzz_tests.blood";
    await compare("fuzz", [blood, "test", file, "--fuzz", `${values.fuzz}s`], BLOOD_DIR);
    await compare("random input and queries", [blood, "test", file, "-k", "random", "--release", "--seeds", values.seeds], BLOOD_DIR);
  },

  async engine() {
    const [old, now] = await both("trial.wasm", "syncbase.trial", "--target", WASM, "--emit", "cdylib");
    for (const name of ["compare", "values", "index", "store", "query", "engine"]) {
      await compare(name, ["bun", `blood/compare/${name}.ts`, "--prior", old, "--current", now, "--seeds", values.seeds, ...bench]);
    }
    // The packages as JavaScript sees them.
    const [before, module] = await both("engine.wasm", "syncbase.wasm", "--target", WASM, "--emit", "cdylib", "--opt", "z");
    await compare("binding", ["bun", "blood/compare/binding.ts", "--prior", path.join(await priorSource(), "packages/wasm"), "--prior-module", before, "--module", module, "--seeds", values.seeds]);
  },

  async yjs() {
    const [old, now] = await both("yjs.wasm", "yjs", "--target", WASM, "--emit", "cdylib");
    await compare("yjs", ["bun", "blood/compare/yjs.ts", "--prior", old, "--current", now, "--seeds", values.seeds, ...bench]);
  },

  async server() {
    const [oldServer, server] = await both("server", "server-main", "--release", "--lto", "full");
    // Each probe has to lie next to its server.
    const [oldProbe, probe] = await both("server-probe", "compare/server-probe", "--release");
    const temp = { TMPDIR: OUT };
    // First, as it has fixed ports: the connections of the others may take those.
    await compare("server parts", ["python3", "compare/server.py", probe, oldProbe, ...bench], BLOOD_DIR);
    await compare("server workspace", ["python3", "compare/workspace.py", server, oldServer, ...bench], BLOOD_DIR, temp);
    for (const seed of ["1", "2", "3"]) await compare(`server audiences ${seed}`, ["python3", "compare/audiences.py", server, oldServer, "--seed", seed], BLOOD_DIR, temp);
    await compare("server reads", ["python3", "compare/reads.py", server, oldServer], BLOOD_DIR, temp);
    await compare("server faults", ["python3", "compare/faults.py", server, oldServer], BLOOD_DIR, temp);
    await compare("server tests", ["bun", "test", "./blood/server-tests"], ROOT, { SYNCBASE_SERVER: server, SYNCBASE_SERVER_PROBE: probe });
  },

  async ffi() {
    const system = process.platform === "darwin" ? "macos" : "linux";
    const source = await priorSource(), [old, now] = [path.join(source, "out/ffi"), path.join(OUT, "ffi")];
    if (!existsSync(old)) await build([path.join(source, "scripts/build-ffi.sh"), system, old], source, { BLOOD: priorBlood });
    await build([path.join(ROOT, "scripts/build-ffi.sh"), system, now], ROOT, { BLOOD: blood });
    const file = `libsyncbase_ffi.${system === "macos" ? "dylib" : "so"}`;
    const env = { SYNCBASE_FFI_LIB: path.join(now, file), SYNCBASE_FFI_PRIOR: path.join(old, file), SYNCBASE_FFI_SEEDS: values.seeds };
    for (const name of ["library", "compare", "stress", "process"]) {
      await compare(`ffi ${name}`, ["python3", `compare/ffi/test_${name}.py`], BLOOD_DIR, env);
    }
  },
};

for (const name of PARTS) if (positionals.length === 0 || positionals.includes(name)) await parts[name]!();
if (failures.length > 0) {
  console.error(`FAILED: ${failures.join(", ")}`);
  process.exit(1);
}
console.log("The engine passes, and gives the answers of the earlier version.");
