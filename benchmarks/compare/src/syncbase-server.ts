/**
 * The Syncbase server of the comparison, in its own process like the other
 * databases: what `syncbase serve --dev-auth --object-dir <dir>/objects` runs
 * (one cluster replica, follower WAL, automatic compaction, disk block cache),
 * with the benchmark's schema.
 *
 *   bun benchmarks/compare/src/syncbase-server.ts <data-dir> [port]
 *
 * Prints `listening <url>` once it serves.
 */

import path from "node:path";
import { FileSystemObjectStore, createClusterSyncbaseServer } from "../../../packages/node/src/index.ts";
import { SCHEMA, WORKSPACE_ID } from "./dataset.ts";

const dataDir = path.resolve(process.argv[2] ?? ".syncbase-bench");
const port = Number(process.argv[3] ?? 0);

const server = await createClusterSyncbaseServer({
  schema: SCHEMA,
  objectStore: new FileSystemObjectStore(path.join(dataDir, "objects")),
  dataDir,
  hostname: "127.0.0.1",
  port,
  // `--dev-auth`: the request says who it is.
  authenticate: (req) => {
    const userId = req.headers.get("x-user");
    if (!userId) return null;
    return {
      userId,
      workspaceId: req.headers.get("x-workspace") ?? "default",
      syncGroups: (req.headers.get("x-groups") ?? "").split(",").filter(Boolean),
    };
  },
  // The benchmark's pauses between phases must not hand the workspace back.
  idleEvictMs: 0,
});

console.log(`listening ${server.url}`);

// Commands from the benchmark driver, one per line on stdin; each answers with one line `<command> <text>`.
const commands: Record<string, () => Promise<string>> = {
  /** Let the automatic flushes and compactions the load started finish (nothing is forced). */
  async settle() {
    await server.sequencer(WORKSPACE_ID)?.waitForBackgroundWork();
    return "ok";
  },
  /** Flush the unflushed rows now (the server does it by itself every 200 events) and let the compactions finish. */
  async flush() {
    const seq = server.sequencer(WORKSPACE_ID);
    await seq?.flushL0ToR2();
    await seq?.waitForBackgroundWork();
    return "ok";
  },
  async describe() {
    const seq = server.sequencer(WORKSPACE_ID);
    if (!seq) return "workspace not loaded";
    const levels = new Map<number, number>();
    for (const s of seq.manifest.segments) levels.set(s.level, (levels.get(s.level) ?? 0) + 1);
    const perLevel = Array.from(levels, ([level, n]) => `L${level}: ${n}`).sort().join(", ");
    return `${seq.walSize} unflushed events and row segments ${perLevel || "none"} when the reads began`;
  },
};
(async () => {
  const decoder = new TextDecoder();
  const reader = Bun.stdin.stream().getReader();
  let buffered = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return;
    buffered += decoder.decode(value, { stream: true });
    let nl: number;
    while ((nl = buffered.indexOf("\n")) >= 0) {
      const name = buffered.slice(0, nl).trim();
      buffered = buffered.slice(nl + 1);
      const run = commands[name];
      console.log(`${name} ${run ? await run().catch((err) => `error: ${err}`) : "unknown command"}`);
    }
  }
})();

const stop = async () => {
  await server.stop({ release: true });
  process.exit(0);
};
process.on("SIGTERM", stop);
process.on("SIGINT", stop);
