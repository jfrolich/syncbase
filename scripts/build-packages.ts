/**
 * Compiles the publishable workspace packages in `packages/` to `dist/` with tsrs:
 * JavaScript and `.d.ts` per package, which is what npm receives.
 *
 *   bun run build
 *
 * A package is compiled after the workspace packages it depends on, because its imports of
 * them resolve to their `dist/*.d.ts`, as they do for an app that installed them. Inside the
 * repository nothing runs `dist`: the root tsconfig's `paths` point every `@syncbase/*` name
 * at source, for tsrs, Bun, Vite and Wrangler alike.
 */

import { readdirSync, rmSync } from "node:fs";
import path from "node:path";

const ROOT = path.resolve(import.meta.dir, "..");
const PACKAGES_DIR = path.join(ROOT, "packages");
const TSRS = path.join(ROOT, "node_modules/.bin/tsrs");

interface Workspace {
  dir: string;
  name: string;
  deps: string[];
}

const workspaces = new Map<string, Workspace>();
for (const folder of readdirSync(PACKAGES_DIR).sort()) {
  const dir = path.join(PACKAGES_DIR, folder);
  const manifest = Bun.file(path.join(dir, "package.json"));
  if (!(await manifest.exists())) continue;
  const pkg = (await manifest.json()) as { name: string; private?: boolean; dependencies?: Record<string, string> };
  if (pkg.private) continue;
  workspaces.set(pkg.name, { dir, name: pkg.name, deps: Object.keys(pkg.dependencies ?? {}) });
}

/** Dependencies first. */
const order: Workspace[] = [];
const visiting = new Set<string>();
function visit(ws: Workspace): void {
  if (order.includes(ws)) return;
  if (visiting.has(ws.name)) throw new Error(`dependency cycle through ${ws.name}`);
  visiting.add(ws.name);
  for (const dep of ws.deps) {
    const depWs = workspaces.get(dep);
    if (depWs) visit(depWs);
  }
  visiting.delete(ws.name);
  order.push(ws);
}
for (const ws of workspaces.values()) visit(ws);

for (const ws of order) {
  rmSync(path.join(ws.dir, "dist"), { recursive: true, force: true });
  const proc = Bun.spawnSync([TSRS, "-p", path.join(ws.dir, "tsconfig.build.json")], { cwd: ROOT, stdout: "inherit", stderr: "inherit" });
  if (proc.exitCode !== 0) {
    console.error(`build: ${ws.name} failed`);
    process.exit(1);
  }
  console.log(`built ${ws.name}`);
}
