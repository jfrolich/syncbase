/**
 * Release check for the publishable workspace packages in `packages/`.
 *
 *   bun run scripts/check-packages.ts
 *
 * For every package that is not `private`:
 * - the metadata npm shows is there (name, version, description, license,
 *   homepage, repository with the package directory, public publishConfig, files);
 * - every `exports` and `bin` target exists on disk (run `bun run build` first) and is compiled
 *   output, not TypeScript source: an app's compiler and Node both reject source in `node_modules`;
 * - every `workspace:` dependency is itself a publishable package;
 * - `bun pm pack --dry-run` succeeds, contains every `exports` / `bin` target,
 *   and contains nothing outside `files` (no tests, fixtures or scratch files).
 *
 * Exits 1 with one line per problem.
 */

import { existsSync, readdirSync, statSync } from "node:fs";
import path from "node:path";

const ROOT = path.resolve(import.meta.dir, "..");
const PACKAGES_DIR = path.join(ROOT, "packages");
const REPOSITORY_URL = "https://github.com/jfrolich/syncbase.git";
const HOMEPAGE = "https://syncbase.org";
/** Files npm always packs next to the ones in `files`. */
const ALWAYS_PACKED = /^(package\.json|README(\.[^/]*)?|LICEN[CS]E(\.[^/]*)?)$/i;
const UNWANTED = [/(^|\/)(test|tests|__tests__|fixtures|node_modules)\//, /\.test\.tsx?$/, /\.tgz$/, /(^|\/)\.DS_Store$/, /\.log$/];

interface PackageJson {
  name?: string;
  version?: string;
  private?: boolean;
  description?: string;
  license?: string;
  homepage?: string;
  repository?: { type?: string; url?: string; directory?: string } | string;
  publishConfig?: { access?: string };
  files?: string[];
  exports?: unknown;
  bin?: string | Record<string, string>;
  dependencies?: Record<string, string>;
  peerDependencies?: Record<string, string>;
  optionalDependencies?: Record<string, string>;
}

interface Workspace {
  dir: string;
  folder: string;
  pkg: PackageJson;
}

/** Every file path an `exports` value points at, whatever its conditions. */
function exportTargets(value: unknown): string[] {
  if (typeof value === "string") return [value];
  if (Array.isArray(value)) return value.flatMap(exportTargets);
  if (value && typeof value === "object") return Object.values(value).flatMap(exportTargets);
  return [];
}

const normalize = (target: string) => target.replace(/^\.\//, "");

async function packedFiles(dir: string): Promise<{ files: string[]; error?: string }> {
  const proc = Bun.spawn(["bun", "pm", "pack", "--dry-run"], { cwd: dir, stdout: "pipe", stderr: "pipe" });
  const [stdout, stderr, code] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  const output = `${stdout}\n${stderr}`;
  if (code !== 0) return { files: [], error: `bun pm pack --dry-run exited ${code}: ${output.trim().slice(0, 400)}` };
  const files = [...output.matchAll(/^packed\s+\S+\s+(.+)$/gm)].map((m) => m[1]!.trim());
  if (files.length === 0) return { files, error: "bun pm pack --dry-run listed no files" };
  return { files };
}

async function checkPackage(ws: Workspace, all: Map<string, Workspace>): Promise<string[]> {
  const { pkg, dir, folder } = ws;
  const problems: string[] = [];
  const problem = (message: string) => problems.push(message);

  if (!pkg.name) problem("missing name");
  if (!pkg.version || !/^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/.test(pkg.version)) problem(`version is not semver: ${pkg.version}`);
  if (!pkg.description?.trim()) problem("missing description");
  if (pkg.license !== "Apache-2.0") problem(`license must be "Apache-2.0" (got ${JSON.stringify(pkg.license)})`);
  if (pkg.homepage !== HOMEPAGE) problem(`homepage must be ${HOMEPAGE}`);
  const repo = pkg.repository;
  if (!repo || typeof repo === "string") {
    problem("repository must be an object with type, url and directory");
  } else {
    if (repo.type !== "git") problem('repository.type must be "git"');
    if (repo.url !== REPOSITORY_URL) problem(`repository.url must be ${REPOSITORY_URL}`);
    if (repo.directory !== `packages/${folder}`) problem(`repository.directory must be packages/${folder}`);
  }
  if (pkg.publishConfig?.access !== "public") problem('publishConfig.access must be "public"');

  const files = pkg.files;
  if (!Array.isArray(files) || files.length === 0) {
    problem("missing files");
  } else {
    for (const entry of files) {
      if (!existsSync(path.join(dir, entry))) problem(`files entry does not exist: ${entry}`);
    }
  }
  if (existsSync(path.join(dir, "README.md")) && Array.isArray(files) && !files.includes("README.md")) {
    problem("README.md exists but is not in files");
  }

  const bins = typeof pkg.bin === "string" ? [pkg.bin] : Object.values(pkg.bin ?? {});
  const targets = [...new Set([...exportTargets(pkg.exports), ...bins])];
  if (targets.length === 0) problem("neither exports nor bin");
  for (const target of targets) {
    const abs = path.join(dir, target);
    if (!existsSync(abs) || !statSync(abs).isFile()) problem(`exports/bin target does not exist: ${target}`);
    if (/\.tsx?$/.test(target) && !target.endsWith(".d.ts")) problem(`exports/bin target is TypeScript source: ${target}`);
  }
  for (const bin of bins) {
    const abs = path.join(dir, bin);
    if (existsSync(abs) && !(await Bun.file(abs).text()).startsWith("#!")) problem(`bin has no shebang: ${bin}`);
  }

  for (const [field, deps] of Object.entries({
    dependencies: pkg.dependencies,
    peerDependencies: pkg.peerDependencies,
    optionalDependencies: pkg.optionalDependencies,
  })) {
    for (const [name, range] of Object.entries(deps ?? {})) {
      if (!range.startsWith("workspace:")) continue;
      const dep = all.get(name);
      if (!dep) problem(`${field}: ${name} is not a workspace package`);
      else if (dep.pkg.private) problem(`${field}: ${name} is private and would not be published`);
    }
  }

  const packed = await packedFiles(dir);
  if (packed.error) {
    problem(packed.error);
    return problems;
  }
  const inPack = new Set(packed.files);
  for (const target of targets) {
    if (!inPack.has(normalize(target))) problem(`exports/bin target is not in the tarball: ${target}`);
  }
  const allowed = (files ?? []).map((entry) => normalize(entry).replace(/\/+$/, ""));
  for (const file of packed.files) {
    if (UNWANTED.some((re) => re.test(file))) {
      problem(`tarball contains a test or scratch file: ${file}`);
    } else if (!ALWAYS_PACKED.test(file) && !allowed.some((entry) => file === entry || file.startsWith(`${entry}/`))) {
      problem(`tarball contains a file outside "files": ${file}`);
    }
  }
  return problems;
}

const workspaces = new Map<string, Workspace>();
for (const folder of readdirSync(PACKAGES_DIR).sort()) {
  const dir = path.join(PACKAGES_DIR, folder);
  const manifest = path.join(dir, "package.json");
  // packages/swift and packages/kotlin are not npm packages.
  if (!existsSync(manifest)) continue;
  const pkg = (await Bun.file(manifest).json()) as PackageJson;
  workspaces.set(pkg.name ?? folder, { dir, folder, pkg });
}

let failed = 0;
let checked = 0;
for (const ws of workspaces.values()) {
  const label = `${ws.pkg.name ?? ws.folder} (packages/${ws.folder})`;
  if (ws.pkg.private) {
    console.log(`skip  ${label}: private`);
    continue;
  }
  checked++;
  const problems = await checkPackage(ws, workspaces);
  if (problems.length === 0) {
    console.log(`ok    ${label}`);
    continue;
  }
  failed++;
  console.error(`FAIL  ${label}`);
  for (const p of problems) console.error(`        ${p}`);
}

if (checked === 0) {
  console.error("check-packages: no publishable package found in packages/");
  process.exit(1);
}
if (failed > 0) {
  console.error(`check-packages: ${failed} of ${checked} packages failed`);
  process.exit(1);
}
console.log(`check-packages: ${checked} packages ready to publish`);
