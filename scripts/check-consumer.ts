/**
 * Uses the packages the way an app that installed them from npm does.
 *
 *   bun run build && bun run scripts/check-consumer.ts
 *
 * Packs every public package, installs the tarballs into a copy of `scripts/consumer-fixture`
 * outside the repository, and then:
 * - type-checks the fixture with tsrs, with browser libraries only and no Bun types;
 * - imports the packages in plain Node and loads the engine there;
 * - builds the fixture with Vite and `@syncbase/vite`, including its engine-host worker.
 *
 * Exits 1 at the first step that fails.
 */

import { cpSync, existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const ROOT = path.resolve(import.meta.dir, "..");
const PACKAGES_DIR = path.join(ROOT, "packages");
const FIXTURE = path.join(import.meta.dir, "consumer-fixture");
/** Packages the fixture imports directly; the others come as their dependencies. */
const DIRECT = ["@syncbase/client", "@syncbase/react", "@syncbase/reactive", "@syncbase/runtime", "@syncbase/cf", "@syncbase/schema", "@syncbase/wasm", "@syncbase/vite"];

function run(step: string, cmd: string[], cwd: string): void {
  const proc = Bun.spawnSync(cmd, { cwd, stdout: "pipe", stderr: "pipe" });
  if (proc.exitCode !== 0) {
    console.error(`check-consumer: ${step} failed\n${proc.stdout.toString()}${proc.stderr.toString()}`);
    process.exit(1);
  }
  console.log(`ok    ${step}`);
}

const work = mkdtempSync(path.join(tmpdir(), "syncbase-consumer-"));
try {
  const tarballs: Record<string, string> = {};
  for (const folder of readdirSync(PACKAGES_DIR).sort()) {
    const dir = path.join(PACKAGES_DIR, folder);
    const manifest = Bun.file(path.join(dir, "package.json"));
    if (!(await manifest.exists())) continue;
    const pkg = (await manifest.json()) as { name: string; version: string; private?: boolean };
    if (pkg.private) continue;
    if (!existsSync(path.join(dir, "dist"))) {
      console.error(`check-consumer: ${pkg.name} has no dist: run 'bun run build' first`);
      process.exit(1);
    }
    const proc = Bun.spawnSync(["bun", "pm", "pack", "--destination", path.join(work, "tarballs"), "--quiet"], { cwd: dir, stdout: "pipe", stderr: "pipe" });
    const tarball = path.join(work, "tarballs", `${pkg.name.replace("@", "").replace("/", "-")}-${pkg.version}.tgz`);
    if (proc.exitCode !== 0 || !existsSync(tarball)) {
      console.error(`check-consumer: packing ${pkg.name} failed\n${proc.stderr.toString()}`);
      process.exit(1);
    }
    tarballs[pkg.name] = `file:${tarball}`;
  }

  const app = path.join(work, "app");
  cpSync(FIXTURE, app, { recursive: true });
  const manifest = (await Bun.file(path.join(app, "package.json")).json()) as { dependencies: Record<string, string>; overrides?: Record<string, string> };
  for (const name of DIRECT) manifest.dependencies[name] = tarballs[name]!;
  // The packages depend on each other by version, and those versions are not on npm before a release.
  manifest.overrides = tarballs;
  await Bun.write(path.join(app, "package.json"), JSON.stringify(manifest, null, 2));

  run("install the tarballs", ["bun", "install"], app);
  run("type-check with tsrs, browser libraries only", [path.join(ROOT, "node_modules/.bin/tsrs"), "-p", app], app);
  run("import in Node and load the engine", ["node", "node-check.mjs"], app);
  run("build with Vite and @syncbase/vite", [path.join(app, "node_modules/.bin/vite"), "build", "--logLevel", "warn"], app);
  console.log(`check-consumer: ${Object.keys(tarballs).length} packages work as installed`);
} finally {
  rmSync(work, { recursive: true, force: true });
}
