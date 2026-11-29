// Local preview: bundles, then serves the exact Worker that gets deployed.
import { spawnSync } from "node:child_process";
spawnSync("bun", ["bundle-worker.ts"], { cwd: import.meta.dir, stdio: "inherit" });
const worker = (await import(`./dist-worker/worker.js?t=${Date.now()}`)).default;
const port = Number(process.env.PORT ?? 4321);
Bun.serve({ port, fetch: (req) => worker.fetch(req) });
console.log(`http://localhost:${port}`);
