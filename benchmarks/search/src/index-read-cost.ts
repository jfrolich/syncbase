/**
 * Read cost of the search index through the host loop:
 * `bun benchmarks/search/src/index-read-cost.ts <dir>`, where `<dir>` was
 * written by `SB_WRITE_COST_KEEP=<dir> bun benchmarks/search/src/write-cost.ts <rows>`.
 *
 * Runs every query class of the benchmark through the edge reader
 * (`runEdgeQuery`, the server path of RFC 0003 Phase 4b) over range reads of
 * the stored objects, without a tail. Cold: new caches (no footers, no
 * blocks, no levels). Warm: the cold run's caches, whose block cache holds
 * every range the cold run read, so nothing but `manifest.json` reaches the
 * store. Requests and bytes count what the execution asks for (`io` of the
 * explain), and `store` what reached the store.
 * Prints the index's runs and files and one table row per class.
 */

import { readFileSync } from "node:fs";
import path from "node:path";
import type { QuerySpec, WireQueryResult } from "../../../packages/client/src/index.ts";
import { FileSystemObjectStore } from "../../../packages/node/src/index.ts";
import {
  EdgeIndexCaches,
  ObjectManifestStore,
  type R2BucketLike,
  type RangeReadStats,
  type SegmentBlockCache,
  type SyncbaseIndexWasm,
  hasSearchIndex,
  indexFilesOf,
  resolveAllSegments,
  resolveIndexLevels,
  runEdgeQuery,
  workspaceStoragePrefix,
} from "../../../packages/runtime/src/index.ts";
import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import { SCHEMA } from "./generator.ts";
import type { WorkspaceMeta } from "./paths.ts";
import { buildQueryClasses } from "./query-classes.ts";

interface Run {
  rounds: number;
  requests: number;
  bytes: number;
  /** Requests and bytes that reached the store. */
  store: RangeReadStats;
  /** Wall time of the request (warm: CPU only, every range comes from the block cache). */
  ms: number;
  hits: number;
  total: number | null;
}

async function main() {
  const dir = path.resolve(process.argv[2] ?? "");
  const meta = JSON.parse(readFileSync(path.join(dir, "meta.json"), "utf8")) as WorkspaceMeta;
  const store = new FileSystemObjectStore(path.join(dir, "store"));
  const prefix = workspaceStoragePrefix(meta.workspaceId);
  const wasm = (await loadSyncbaseWasm()) as unknown as SyncbaseIndexWasm;
  if (!hasSearchIndex(wasm)) throw new Error("bundle without search index exports");
  const loaded = (await new ObjectManifestStore(store, prefix).load())!;
  const segments = await resolveAllSegments(store, prefix, loaded.manifest);
  const levels = await resolveIndexLevels(store, loaded.manifest.index);
  const files = indexFilesOf(loaded.manifest.index, levels);
  console.log(
    `${meta.rows} rows: ${segments.all.length} segments, ${loaded.manifest.index.runs.length} index runs, ${files.length} index files, ` +
      `${(files.reduce((n, f) => n + f.byteSize, 0) / 1e6).toFixed(1)} MB of index; runs (tier, files, MB): ` +
      loaded.manifest.index.runs
        .map((r) => `(${r.tier}, ${r.files?.length || levels?.runs[r.id]?.length || 0}, ${(r.byteSize / 1e6).toFixed(1)})`)
        .join(" "),
  );
  const run = async (spec: QuerySpec, groups: string[], caches: EdgeIndexCaches): Promise<Run> => {
    const stats: RangeReadStats = { requests: 0, bytes: 0 };
    const t = performance.now();
    const out = await runEdgeQuery({
      wasm,
      r2: store as unknown as R2BucketLike,
      schema: SCHEMA,
      schemaVersion: loaded.manifest.schemaVersion,
      kind: "query",
      spec,
      syncGroups: groups,
      partitions: [{ id: "", prefix }],
      readTail: async () => ({}),
      caches,
      explain: "analyze",
      stats,
    });
    const ms = performance.now() - t;
    const io = out.explain!.io as { rounds: number; requests: number; bytes: number };
    const res = JSON.parse(out.json!) as WireQueryResult;
    return { rounds: io.rounds, requests: io.requests, bytes: io.bytes, store: stats, ms, hits: res.hits.length, total: res.total ?? null };
  };
  /** An unbounded block cache: warm runs are served from memory. */
  const unboundedBlocks = (): SegmentBlockCache => {
    const m = new Map<string, Uint8Array>();
    return { get: (k) => m.get(k), set: (k, v) => void m.set(k, v) };
  };
  const kb = (n: number) => (n >= 1e6 ? `${(n / 1e6).toFixed(2)} MB` : `${Math.round(n / 1e3)} KB`);
  console.log("| class | hits | cold rounds | cold requests | cold bytes | warm rounds | warm requests | warm bytes | warm ms |");
  console.log("| --- | --- | --- | --- | --- | --- | --- | --- | --- |");
  for (const c of buildQueryClasses(meta)) {
    const caches = new EdgeIndexCaches({ blocks: unboundedBlocks() });
    const cold = await run(c.spec as QuerySpec, c.syncGroups, caches);
    const warms: Run[] = [];
    for (let i = 0; i < 5; i++) warms.push(await run(c.spec as QuerySpec, c.syncGroups, caches));
    const warm = warms.sort((a, b) => a.ms - b.ms)[2]!;
    if (warm.store.requests > 0) throw new Error(`warm run of ${c.id} reached the store`);
    console.log(
      `| ${c.id} | ${cold.total ?? cold.hits} | ${cold.rounds} | ${cold.requests} | ${kb(cold.bytes)} | ${warm.rounds} | ${warm.requests} | ${kb(warm.bytes)} | ${warm.ms.toFixed(1)} |`,
    );
  }
}

await main();
