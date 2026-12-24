/**
 * Cloudflare 128 MB Scale & Memory-Ceiling Soak Test (Wave 3C)
 *
 * Exercises sustained multi-flush + leveled compaction + tiered search-index
 * merge + delta-pack generation across `SYNCBASE_SOAK_ROWS` rows (default 1,500
 * in PR CI; 15,000+ in nightly soak) and asserts:
 * - Peak heap delta stays well below Cloudflare's 128 MB isolate memory limit
 * - Every compacted segment, delta pack, and search index passes full
 *   `verifyWorkspace` (`checkIndexInvariants`) parity
 */

import { describe, expect, test } from "bun:test";
import type { MutationOp } from "@syncbase/client";
import {
  MemoryObjectStore,
  WorkspaceSequencer,
  runGc,
  verifyWorkspace,
  workspaceStoragePrefix,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { issueSchema, loadIndexWasm } from "./search-index-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const TOTAL_ROWS = Number(process.env.SYNCBASE_SOAK_ROWS ?? "1500");
const BATCH_SIZE = 100;
const FLUSH_EVERY_BATCHES = 3;
// Cloudflare Workers / Durable Objects hard isolate limit is 128 MB
const HEAP_DELTA_BUDGET_BYTES = 110 * 1024 * 1024;

describe("Cloudflare 128 MB scale & memory-ceiling soak", () => {
  test(
    `sustains ${TOTAL_ROWS} rows across flushes, leveled compaction, index merges, and GC within memory budget`,
    async () => {
      const { wasm, codec } = await loadIndexWasm();
      const store = new MemoryObjectStore();
      const schema = issueSchema();
      const workspaceId = "ws-scale-soak";
      const prefix = workspaceStoragePrefix(workspaceId);

      Bun.gc(true);
      const baselineHeap = process.memoryUsage().heapUsed;
      let peakHeapDelta = 0;

      const seq = new WorkspaceSequencer({
        workspaceId,
        schema,
        sql: bunSqlite(),
        objectStore: store,
        segmentCodec: codec,
        flushThresholdEvents: 1_000_000,
        flushThresholdBytes: 0,
      });

      const words = ["cloudflare", "durable", "object", "sqlite", "index", "segment", "compaction", "linearizable"];
      let batches = 0;
      for (let start = 0; start < TOTAL_ROWS; start += BATCH_SIZE) {
        const ops: MutationOp[] = [];
        const end = Math.min(TOTAL_ROWS, start + BATCH_SIZE);
        for (let i = start; i < end; i++) {
          const w1 = words[i % words.length]!;
          const w2 = words[(i * 7 + 3) % words.length]!;
          const group = i % 2 === 0 ? "team:a" : "team:b";
          ops.push({
            op: "put",
            model: "Issue",
            id: rid(`row-${String(i).padStart(6, "0")}`),
            fields: {
              title: `${w1} ${w2} item ${i}`,
              votes: i % 100,
              teamId: group.slice(5),
            },
            syncGroups: [group],
          });
        }
        await seq.commitBatch({
          ...entry(uniqueTag(`soak-${batches}`), ops),
          syncGroups: ["team:a", "team:b"],
        });
        batches++;

        if (batches % FLUSH_EVERY_BATCHES === 0) {
          await seq.flushL0ToR2();
          if (batches % (FLUSH_EVERY_BATCHES * 2) === 0) {
            await seq.compactLeveled({ force: true });
            await runGc(store, {
              workspaceKeys: [prefix],
              nowMs: Date.now() + 24 * 60 * 60_000,
              minAgeMs: 0,
            });
          }
          const delta = process.memoryUsage().heapUsed - baselineHeap;
          if (delta > peakHeapDelta) peakHeapDelta = delta;
        }
      }

      await seq.flushL0ToR2();
      await seq.compactLeveled({ force: true });

      const finalDelta = process.memoryUsage().heapUsed - baselineHeap;
      if (finalDelta > peakHeapDelta) peakHeapDelta = finalDelta;

      expect(peakHeapDelta).toBeLessThan(HEAP_DELTA_BUDGET_BYTES);
      expect(seq.manifest.flushedSeq).toBe(TOTAL_ROWS);

      // Full integrity & row-vs-index parity scrub across all compacted data
      const report = await verifyWorkspace(store, prefix, {
        schema,
        schemaVersion: 1,
        wasm,
      });
      expect(report.issues).toEqual([]);
      expect(report.ok).toBe(true);
      expect(report.rowsChecked).toBeGreaterThanOrEqual(TOTAL_ROWS);
      expect(report.indexParityChecked).toBe(true);
    },
    120_000,
  );
});
