import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import type { SchemaDescriptor } from "@syncbase/client";
import { MemoryObjectStore, type ObjectStoreLike, type SyncbaseMetricEvent } from "@syncbase/runtime";
import { type ClusterSyncbaseServer, FileSystemObjectStore, createClusterSyncbaseServer } from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

const SCHEMA: SchemaDescriptor = {
  models: {
    Note: {
      name: "Note",
      loadStrategy: "partial",
      fields: [
        { name: "body", fieldType: "string", indexed: false, lazy: false, fullText: true },
        { name: "team", fieldType: "string", indexed: true, lazy: false },
        { name: "n", fieldType: "number", indexed: true, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: [],
    },
  },
};
const WS = "ws-compaction";
const WORDS = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"];

const dirs: string[] = [];
const servers: ClusterSyncbaseServer[] = [];
afterEach(async () => {
  await Promise.allSettled(servers.splice(0).map((s) => s.stop({ release: false })));
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

async function start(opts: { store?: ObjectStoreLike; compactionWorker?: boolean; metrics?: SyncbaseMetricEvent[] }) {
  const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-compaction-worker-"));
  dirs.push(dir);
  const server = await createClusterSyncbaseServer({
    schema: SCHEMA,
    objectStore: opts.store ?? new FileSystemObjectStore(path.join(dir, "objects")),
    dataDir: path.join(dir, "data"),
    authenticate: (req) => ({ userId: req.headers.get("x-user") ?? "u", workspaceId: WS, syncGroups: ["g"] }),
    flushThresholdEvents: 4,
    autoCompaction: { l0FanIn: 3 },
    idleEvictMs: 0,
    ...(opts.compactionWorker !== undefined ? { compactionWorker: opts.compactionWorker } : {}),
    onMetric: (ev) => opts.metrics?.push(ev),
  });
  servers.push(server);
  let localSeq = 0;
  const post = async (pathname: string, body: unknown, user = "u") => {
    const res = await fetch(`${server.url}${pathname}`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-user": user },
      body: JSON.stringify(body),
    });
    if (res.status !== 200) throw new Error(`${pathname} ${res.status}: ${await res.text()}`);
    return (await res.json()) as any;
  };
  const mutate = (user: string, op: unknown) =>
    post("/sync/mutate", { mutations: [{ localSeq: ++localSeq, clientEventId: `${user}-${localSeq}`, op }] }, user);
  const query = async (spec: unknown) => ((await post("/sync/query", { spec })).hits as Array<Record<string, unknown>>);
  return { server, mutate, query };
}

/** 4 writers, each on its own rows (so the end state does not depend on the interleaving): puts, patches, deletes. */
async function writeWorkload(mutate: (user: string, op: unknown) => Promise<unknown>, round: number): Promise<void> {
  await Promise.all(
    Array.from({ length: 4 }, async (_, w) => {
      for (let i = 0; i < 3; i++) {
        const id = rid(`r${round}-${w}-${i}`);
        await mutate(`w${w}`, {
          op: "put",
          model: "Note",
          id,
          fields: { body: `${WORDS[(w + i) % WORDS.length]} ${WORDS[i % 3]} round${round}`, team: `t${i % 4}`, n: round * 1000 + w * 100 + i },
          syncGroups: ["g"],
        });
        if (i === 1) await mutate(`w${w}`, { op: "patch", model: "Note", id, fields: { body: `patched ${WORDS[w]} round${round}` } });
        if (i === 2) await mutate(`w${w}`, { op: "delete", model: "Note", id });
      }
    }),
  );
}

const QUERIES = [
  { model: "Note", sort: [{ field: "n", direction: "asc" }], limit: 1000 },
  { model: "Note", filter: { type: "eq", field: "team", value: "t1" }, sort: [{ field: "n", direction: "asc" }], limit: 1000 },
  { model: "Note", filter: { type: "text", field: "body", query: "patched" }, limit: 1000 },
  { model: "Note", filter: { type: "text", field: "body", query: "alpha round1" }, limit: 1000 },
];

/** The rows every query returns (not scores or seqs: they depend on how the writers interleaved). */
async function snapshot(query: (spec: unknown) => Promise<Array<Record<string, unknown>>>) {
  const out: string[][] = [];
  for (const spec of QUERIES) {
    const hits = await query(spec);
    out.push(hits.map((h) => JSON.stringify({ id: h.id, fields: h.fields })).sort());
  }
  return out;
}

describe("compaction in a worker thread", () => {
  test("compacts rows and the index off the main thread, with the same query results as in-process compaction", async () => {
    const metrics: SyncbaseMetricEvent[] = [];
    const store = new FileSystemObjectStore(mkdtempSync(path.join(os.tmpdir(), "syncbase-compaction-store-")));
    dirs.push(store.rootDir);
    const worker = await start({ store, metrics });
    const inline = await start({ compactionWorker: false });
    expect(worker.server.compactionWorker).not.toBeNull();
    expect(inline.server.compactionWorker).toBeNull();

    for (const round of [1, 2]) {
      await Promise.all([writeWorkload(worker.mutate, round), writeWorkload(inline.mutate, round)]);
      // A sweep with no grace while the worker may be mid-step must not take what that step uploaded.
      await worker.server.runGc({ graceMs: 0 });
    }
    for (const { server } of [worker, inline]) {
      await server.sequencer(WS)!.flushL0ToR2();
      await server.sequencer(WS)!.waitForBackgroundWork();
    }

    const seq = worker.server.sequencer(WS)!;
    // The worker compacted: levels exist, l0 is below the fan-in, and the owner's own compactor never claimed.
    expect(worker.server.compactionWorker!.stats.jobs).toBeGreaterThan(0);
    expect(metrics.some((m) => m.type === "compact")).toBe(true);
    expect(metrics.some((m) => m.type === "reject")).toBe(false);
    expect(seq.manifestV2!.levels).not.toBeNull();
    expect(seq.manifestV2!.l0.length).toBeLessThan(3);
    expect(seq.manifestV2!.compactorEpoch).toBeGreaterThan(0);
    expect(seq.compactorEpoch).toBeNull();

    const expected = await snapshot(inline.query);
    expect(expected[0]!.length).toBe(2 * 4 * 2); // Each writer deletes its third row.
    expect(expected[2]!.length).toBeGreaterThan(0);
    expect(await snapshot(worker.query)).toEqual(expected);

    // Stopping ends the worker thread.
    await worker.server.stop({ release: true });
    expect(worker.server.compactionWorker!.running).toBe(false);
    // A fresh owner over the same objects (the worker's manifest, nothing in memory) answers the same.
    expect(await snapshot((await start({ store, compactionWorker: false })).query)).toEqual(expected);
  }, 60_000);

  test("a manual compaction on the owner fences the worker's compactor, and the next job claims the workspace back", async () => {
    const { server, mutate } = await start({});
    await writeWorkload(mutate, 1);
    await server.sequencer(WS)!.waitForBackgroundWork();
    const seq = server.sequencer(WS)!;
    const workerEpoch = seq.manifestV2!.compactorEpoch;
    await seq.compactLeveled({ force: true });
    expect(seq.manifestV2!.compactorEpoch).toBe(workerEpoch + 1);
    await writeWorkload(mutate, 2);
    await seq.waitForBackgroundWork();
    expect(seq.manifestV2!.compactorEpoch).toBeGreaterThan(workerEpoch + 1);
    expect(seq.manifestV2!.l0.length).toBeLessThan(3);
  }, 60_000);

  test("without a filesystem store, compaction stays in the owner's thread", async () => {
    const metrics: SyncbaseMetricEvent[] = [];
    const { server, mutate } = await start({ store: new MemoryObjectStore(), metrics });
    expect(server.compactionWorker).toBeNull();
    await writeWorkload(mutate, 1);
    await server.sequencer(WS)!.waitForBackgroundWork();
    expect(metrics.some((m) => m.type === "compact")).toBe(true);
    expect(server.sequencer(WS)!.compactorEpoch).not.toBeNull();
  }, 60_000);
});
