/**
 * Read cost of the search index through the host loop:
 * `bun benchmarks/search/src/index-read-cost.ts <dir>`, where `<dir>` was
 * written by `SB_WRITE_COST_KEEP=<dir> bun benchmarks/search/src/write-cost.ts <rows>`.
 *
 * Runs every query class of the benchmark through `IndexQueryExecution` over
 * range reads of the stored objects (the test host loop of RFC 0003 Phase
 * 4a, the read path Phase 4b switches to), without a tail. Cold: an empty
 * footer cache and no block cache. Warm: the cold run's footer cache, and a
 * block cache that already holds every range the cold run read, so nothing
 * reaches the store; requests and bytes count what the executor asks for.
 * Prints the index's runs and files and one table row per class.
 */

import { readFileSync } from "node:fs";
import path from "node:path";
import { type WireQueryResult, toWireQuerySpec } from "../../../packages/client/src/index.ts";
import { FileSystemObjectStore } from "../../../packages/node/src/index.ts";
import {
  type BlockRequest,
  IndexQueryExecution,
  ObjectManifestStore,
  type SyncbaseIndexWasm,
  type WasmFooterCacheLike,
  executorManifestJson,
  fetchRanges,
  hasSearchIndex,
  indexFilesOf,
  resolveAllSegments,
  resolveIndexLevels,
  syncFilterJson,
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
  /** Wall time inside the loop (warm: CPU only, every range comes from the block cache). */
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
  const manifestJson = executorManifestJson(wasm, {
    segments: segments.all,
    index: loaded.manifest.index,
    levels,
    flushedSeq: loaded.manifest.flushedSeq,
    schemaVersion: loaded.manifest.schemaVersion,
  });
  console.log(
    `${meta.rows} rows: ${segments.all.length} segments, ${loaded.manifest.index.runs.length} index runs, ${files.length} index files, ` +
      `${(files.reduce((n, f) => n + f.byteSize, 0) / 1e6).toFixed(1)} MB of index; runs (tier, files, MB): ` +
      loaded.manifest.index.runs
        .map((r) => `(${r.tier}, ${r.files?.length || levels?.runs[r.id]?.length || 0}, ${(r.byteSize / 1e6).toFixed(1)})`)
        .join(" "),
  );
  const blockCache = new Map<string, Uint8Array>();
  const run = async (spec: unknown, groups: string[], footers: WasmFooterCacheLike, warm: boolean): Promise<Run> => {
    const exec = new IndexQueryExecution(wasm, {
      kind: "query",
      schemaJson: JSON.stringify(SCHEMA),
      manifestJson,
      specJson: JSON.stringify(toWireQuerySpec(spec as Parameters<typeof toWireQuerySpec>[0])),
      syncFilterJson: syncFilterJson(groups),
      tail: [],
      footerCache: footers,
    });
    const out: Run = { rounds: 0, requests: 0, bytes: 0, ms: 0, hits: 0, total: null };
    const t = performance.now();
    let blobs: Uint8Array[] = [];
    try {
      for (;;) {
        const step = exec.step(blobs);
        if ("done" in step) {
          exec.keepFooters(footers);
          const res = JSON.parse(step.done) as WireQueryResult;
          out.hits = res.hits.length;
          out.total = res.total ?? null;
          break;
        }
        out.rounds++;
        out.requests += step.need.length;
        out.bytes += step.need.reduce((n: number, r: BlockRequest) => n + r.len, 0);
        if (warm) {
          blobs = step.need.map((r) => {
            const hit = blockCache.get(`${r.key}#${r.offset}+${r.len}`);
            if (!hit) throw new Error(`warm run missed ${r.key}@${r.offset}`);
            return hit;
          });
        } else {
          blobs = await fetchRanges(store, prefix, step.need);
          step.need.forEach((r, i) => blockCache.set(`${r.key}#${r.offset}+${r.len}`, blobs[i]!));
        }
      }
    } finally {
      exec.free();
    }
    out.ms = performance.now() - t;
    return out;
  };
  const kb = (n: number) => (n >= 1e6 ? `${(n / 1e6).toFixed(2)} MB` : `${Math.round(n / 1e3)} KB`);
  console.log("| class | hits | cold rounds | cold requests | cold bytes | warm rounds | warm requests | warm bytes | warm ms |");
  console.log("| --- | --- | --- | --- | --- | --- | --- | --- | --- |");
  for (const c of buildQueryClasses(meta)) {
    const footers = new wasm.WasmFooterCache();
    const cold = await run(c.spec, c.syncGroups, footers, false);
    const warms: Run[] = [];
    for (let i = 0; i < 5; i++) warms.push(await run(c.spec, c.syncGroups, footers, true));
    const warm = warms.sort((a, b) => a.ms - b.ms)[2]!;
    console.log(
      `| ${c.id} | ${cold.total ?? cold.hits} | ${cold.rounds} | ${cold.requests} | ${kb(cold.bytes)} | ${warm.rounds} | ${warm.requests} | ${kb(warm.bytes)} | ${warm.ms.toFixed(1)} |`,
    );
    footers.free?.();
  }
}

await main();
