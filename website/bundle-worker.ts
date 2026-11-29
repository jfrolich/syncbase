// Packs ./dist into one self-contained Worker module: dist-worker/worker.js.
// Text assets are embedded as strings, binary assets as base64.
import { mkdirSync, readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";
import { createHash } from "node:crypto";

const ROOT = import.meta.dir;
const DIST = join(ROOT, "dist");
const OUT = join(ROOT, "dist-worker");

const TYPES: Record<string, string> = {
  html: "text/html; charset=utf-8",
  css: "text/css; charset=utf-8",
  js: "text/javascript; charset=utf-8",
  md: "text/markdown; charset=utf-8",
  txt: "text/plain; charset=utf-8",
  svg: "image/svg+xml",
  woff2: "font/woff2",
};
const BINARY = new Set(["woff2"]);

function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? walk(p) : [p];
  });
}

const assets: Record<string, { type: string; etag: string; text?: string; b64?: string }> = {};
for (const file of walk(DIST)) {
  const path = "/" + relative(DIST, file);
  const ext = path.split(".").pop()!;
  const buf = readFileSync(file);
  const etag = `"${createHash("sha1").update(buf).digest("hex").slice(0, 16)}"`;
  const type = TYPES[ext] ?? "application/octet-stream";
  assets[path] = BINARY.has(ext) ? { type, etag, b64: buf.toString("base64") } : { type, etag, text: buf.toString("utf8") };
}

const handler = readFileSync(join(ROOT, "worker/handler.js"), "utf8");
mkdirSync(OUT, { recursive: true });
writeFileSync(join(OUT, "worker.js"), `const ASSETS = ${JSON.stringify(assets)};\n${handler}`);
console.log(`worker.js ${(statSync(join(OUT, "worker.js")).size / 1024).toFixed(0)} KB, ${Object.keys(assets).length} assets`);
