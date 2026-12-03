/**
 * Write cost of the server write path: `bun benchmarks/search/src/write-cost.ts [rows]`
 * (default 30000).
 *
 * Loads `rows` generated issues exactly like `load.ts` (WorkspaceSequencer,
 * default consolidation thresholds, delta packs, automatic leveled
 * compaction) into a temporary `FileSystemObjectStore`, and counts every PUT
 * by object class. Consolidation writes `segments/seg-l0-*`, `packs/`,
 * `index/idx-c*` (RFC 0003) and one `manifest.json` swap; compaction writes
 * every other `segments/`, `index/` and `manifests/` object. Prints a JSON
 * summary: bytes and objects per consolidation and per compaction step,
 * consolidation wall time (from the `flush_l0` metric), the load time and
 * the index's runs after the load (RFC 0003 section 6.3).
 * Nothing in `.cache` is touched. With `SB_WRITE_COST_KEEP=<dir>` the store
 * is written to `<dir>/store` and kept, with a `<dir>/meta.json` that
 * `index-read-cost.ts` reads. `SB_WASM_FILE=<path>` loads another build of
 * the bundle (for example one optimized with `wasm-opt -g`, to profile with
 * function names).
 */

import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { Database } from "bun:sqlite";
import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import { type MutationOp, type RustWasmModule, type ScalarValue } from "../../../packages/client/src/index.ts";
import { RustEngine } from "../../../packages/runtime/src/rust-engine.ts";
import {
  type ObjectStoreBytes,
  type ObjectStorePutOptions,
  type SqlStorageLike,
  WorkspaceSequencer,
  createWasmSegmentCodec,
} from "../../../packages/cf/src/index.ts";
import { FileSystemObjectStore } from "../../../packages/node/src/index.ts";
import {
  ALL_TEAM_GROUPS,
  DEFAULT_SEED,
  IssueGenerator,
  MODEL,
  SCHEMA,
  TEAM_COUNT,
  teamId,
} from "./generator.ts";
import {
  ObjectManifestStore,
  indexFilesOf,
  resolveIndexLevels,
  workspaceStoragePrefix,
} from "../../../packages/runtime/src/index.ts";
import { WORKSPACE_ID } from "./paths.ts";

const COMMIT_SIZE = 100;

function memorySql(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
}

type Phase = "consolidation" | "compaction";

function phaseOf(key: string): { phase: Phase; cls: string } | null {
  if (key.endsWith("/manifest.json")) return null;
  const m = /\/(segments|manifests|packs|index)\/(.*)$/.exec(key);
  if (!m) return null;
  const [, cls, name] = m as unknown as [string, string, string];
  if (cls === "packs") return { phase: "consolidation", cls };
  if (cls === "segments") return { phase: name.startsWith("seg-l0-") ? "consolidation" : "compaction", cls };
  if (cls === "index") return { phase: name.startsWith("idx-c") ? "consolidation" : "compaction", cls };
  return { phase: "compaction", cls };
}

async function main() {
  const rows = Number(process.argv[2] ?? 30000);
  const keep = process.env.SB_WRITE_COST_KEEP;
  const dir = keep ? path.resolve(keep) : mkdtempSync(path.join(tmpdir(), "sb-write-cost-"));
  if (keep) {
    rmSync(dir, { recursive: true, force: true });
    mkdirSync(dir, { recursive: true });
  }
  const inner = new FileSystemObjectStore(path.join(dir, "store"));
  const written: Record<string, { bytes: number; objects: number }> = {};
  let manifestSwaps = 0;
  let manifestBytes = 0;
  const store = Object.create(inner) as FileSystemObjectStore;
  store.put = (key: string, value: ObjectStoreBytes, opts?: ObjectStorePutOptions) => {
    const size =
      typeof value === "string"
        ? new TextEncoder().encode(value).byteLength
        : value instanceof ArrayBuffer
          ? value.byteLength
          : (value as Uint8Array).byteLength;
    const p = phaseOf(key);
    if (p) {
      const slot = (written[`${p.phase}:${p.cls}`] ??= { bytes: 0, objects: 0 });
      slot.bytes += size;
      slot.objects += 1;
    } else if (key.endsWith("/manifest.json")) {
      manifestSwaps++;
      manifestBytes += size;
    }
    return inner.put(key, value, opts);
  };

  const wasm = await loadSyncbaseWasm(process.env.SB_WASM_FILE ? readFileSync(process.env.SB_WASM_FILE) : undefined);
  const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
  const flushMs: number[] = [];
  let compactions = 0;
  const engine = new RustEngine(wasm as unknown as RustWasmModule, SCHEMA);
  const seq = new WorkspaceSequencer({
    workspaceId: WORKSPACE_ID,
    schema: SCHEMA,
    sql: memorySql(),
    objectStore: store,
    r2: store,
    wasm,
    engine,
    segmentCodec: codec,
    autoCompaction: true,
    onMetric: (e) => {
      if (e.type === "flush_l0") flushMs.push(e.durationMs);
      else if (e.type === "compact") compactions++;
    },
  });

  const gen = new IssueGenerator(DEFAULT_SEED);
  let localSeq = 0;
  const started = performance.now();
  for (let i = 0; i < rows; i += COMMIT_SIZE) {
    const ops: MutationOp[] = [];
    for (let j = i; j < Math.min(rows, i + COMMIT_SIZE); j++) {
      const r = gen.row(j);
      const fields: Record<string, ScalarValue> = {
        title: r.title,
        description: r.description,
        teamId: r.teamId,
        status: r.status,
      };
      ops.push({ op: "put", model: MODEL, id: r.id, fields, syncGroups: r.syncGroups });
    }
    await seq.commitBatch({
      userId: "loader",
      syncGroups: ALL_TEAM_GROUPS,
      mutations: ops.map((op) => ({ localSeq: ++localSeq, clientEventId: `load-${localSeq}`, op })),
    });
  }
  await seq.flushL0ToR2();
  await seq.waitForBackgroundWork();
  const loadMs = performance.now() - started;
  // Linear memory of the WASM instance (the hot engine and the codec): it
  // only grows, so this is the load's high-water mark.
  const wasmMemoryBytes = (wasm as unknown as { initSync(m: object): { memory: WebAssembly.Memory } }).initSync({})
    .memory.buffer.byteLength;

  const sorted = [...flushMs].sort((a, b) => a - b);
  const pct = (p: number) => sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))] ?? 0;
  const sum = (phase: Phase) =>
    Object.entries(written)
      .filter(([k]) => k.startsWith(`${phase}:`))
      .reduce((n, [, v]) => ({ bytes: n.bytes + v.bytes, objects: n.objects + v.objects }), { bytes: 0, objects: 0 });
  const consolidation = sum("consolidation");
  const compaction = sum("compaction");
  const flushes = flushMs.length;
  const root = (await new ObjectManifestStore(store, workspaceStoragePrefix(WORKSPACE_ID)).load())?.manifest;
  const runs = root?.index.runs ?? [];
  const indexFiles = root ? indexFilesOf(root.index, await resolveIndexLevels(store, root.index)) : [];
  const l0Index = written["consolidation:index"]?.bytes ?? 0;
  const indexCompaction = written["compaction:index"]?.bytes ?? 0;
  console.log(
    JSON.stringify(
      {
        rows,
        loadMs: Math.round(loadMs),
        wasmMemoryBytes,
        flushes,
        compactionSteps: compactions,
        manifestSwaps,
        manifestBytesPerSwap: Math.round(manifestBytes / Math.max(1, manifestSwaps)),
        perConsolidation: {
          bytes: Math.round(consolidation.bytes / Math.max(1, flushes)),
          objects: +(consolidation.objects / Math.max(1, flushes)).toFixed(2),
          wallMsMean: +(flushMs.reduce((a, b) => a + b, 0) / Math.max(1, flushes)).toFixed(1),
          wallMsP50: pct(0.5),
          wallMsP95: pct(0.95),
        },
        perCompactionStep: {
          bytes: Math.round(compaction.bytes / Math.max(1, compactions)),
          objects: +(compaction.objects / Math.max(1, compactions)).toFixed(2),
        },
        totalBytesWritten: consolidation.bytes + compaction.bytes + manifestBytes,
        indexCompactionPerL0IndexByte: +(indexCompaction / Math.max(1, l0Index)).toFixed(2),
        index: {
          runs: runs.length,
          files: indexFiles.length,
          bytes: runs.reduce((n, r) => n + r.byteSize, 0),
          deletes: runs.reduce((n, r) => n + r.deletes, 0),
          /** [tier, docs, dead, deletes, MB] per run, oldest first. */
          byRun: runs.map((r) => [r.tier, r.docs, r.dead, r.deletes, +(r.byteSize / 1e6).toFixed(2)]),
        },
        byClass: written,
      },
      null,
      2,
    ),
  );
  if (keep) {
    writeFileSync(
      path.join(dir, "meta.json"),
      JSON.stringify({
        rows,
        workspaceId: WORKSPACE_ID,
        teams: Array.from({ length: TEAM_COUNT }, (_, t) => ({ teamId: teamId(t), rows: gen.teamRows[t]! })),
        words: gen.words,
        descriptionDf: Array.from(gen.descriptionDf),
        descriptionDfByTeam: gen.descriptionDfByTeam.map((a) => Array.from(a)),
      }),
    );
  } else {
    rmSync(dir, { recursive: true, force: true });
  }
}

await main();
