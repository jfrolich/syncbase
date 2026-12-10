// Builds the example apps into ./site, the Worker's static asset directory.
//
//   site/index.html                 landing page
//   site/<app>/app.html             the app shell, served by the Worker for /<app>/r/<room>/
//   site/<app>/assets/*             hashed Vite output, served straight from the edge
import { cpSync, existsSync, mkdirSync, renameSync, rmSync } from "node:fs";
import path from "node:path";

const ROOT = path.resolve(import.meta.dir, "..");
const EXAMPLES = path.resolve(ROOT, "..");
const SITE = path.join(ROOT, "site");

const APPS: Array<{ slug: string; dir: string }> = [
  { slug: "linear", dir: "linear" },
  { slug: "orchestrator", dir: "agent-orchestrator" },
  { slug: "canvas", dir: "canvas" },
  { slug: "docs", dir: "docs" },
  { slug: "spreadsheet", dir: "spreadsheet" },
];

rmSync(SITE, { recursive: true, force: true });
mkdirSync(SITE, { recursive: true });

for (const app of APPS) {
  const cwd = path.join(EXAMPLES, app.dir);
  const outDir = path.join(SITE, app.slug);
  // One build at a time: three parallel Vite builds need more memory than they save in time.
  const proc = Bun.spawnSync(
    [path.join(cwd, "node_modules/.bin/vite"), "build", "--base", `/${app.slug}/`, "--outDir", outDir, "--emptyOutDir", "--logLevel", "warn"],
    { cwd, stdout: "inherit", stderr: "inherit" },
  );
  if (proc.exitCode !== 0) throw new Error(`vite build failed for ${app.dir}`);
  renameSync(path.join(outDir, "index.html"), path.join(outDir, "app.html"));
  console.log(`built /${app.slug}/`);
}

cpSync(path.join(ROOT, "public"), SITE, { recursive: true });

// The landing page shares the website's typeface when the website's dependencies are installed.
const fonts = path.resolve(EXAMPLES, "../website/node_modules/geist/dist/fonts");
if (existsSync(fonts)) {
  mkdirSync(path.join(SITE, "fonts"), { recursive: true });
  cpSync(path.join(fonts, "geist-sans/Geist-Variable.woff2"), path.join(SITE, "fonts/Geist-Variable.woff2"));
  cpSync(path.join(fonts, "geist-mono/GeistMono-Variable.woff2"), path.join(SITE, "fonts/GeistMono-Variable.woff2"));
}
console.log(`site ready: ${SITE}`);
