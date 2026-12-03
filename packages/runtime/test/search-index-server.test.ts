/**
 * RFC 0003 Phase 4a: the server write path of the search index.
 *
 * A randomized checker drives `WorkspaceSequencer` and the partitioned
 * sequencer through commits, consolidations, row and index compactions,
 * schema changes (reindex), migrations, restarts, a takeover that fences the
 * old owner in the middle of a consolidation, and a crash between upload and
 * manifest swap. After every step Rust (`checkIndexInvariants`, through
 * WASM) checks the index against the flushed rows: ids unique and stable,
 * delete lists, levels, statistics, and every posting list equal to a
 * recomputation.
 */

import { describe, expect, test } from "bun:test";
import type { MutationOp, SchemaMigration } from "@syncbase/client";
import {
  FaultInjectingObjectStore,
  DEFAULT_CHECKPOINT_LIFETIME_MS,
  MemoryObjectStore,
  ObjectEpochWalStore,
  ObjectManifestStore,
  PartitionedWorkspaceSequencer,
  WorkspaceSequencer,
  checkpointObjectKey,
  checkpointPinnedKeys,
  compactIndexOnce,
  indexFilesOf,
  indexObjectKey,
  resolveIndexLevels,
  sweepOrphans,
  syncGroupPartitionResolver,
  workspaceStoragePrefix,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { checkRoot, issueSchema, loadIndexWasm, randomOp, rng, upperTitles } from "./search-index-helpers.ts";

/** Every object under `index/` that the manifest does not name (orphans). */
async function unreferencedIndexObjects(store: MemoryObjectStore, prefix: string): Promise<string[]> {
  const loaded = (await new ObjectManifestStore(store, prefix).load())!;
  const levels = await resolveIndexLevels(store, loaded.manifest.index);
  const named = new Set(indexFilesOf(loaded.manifest.index, levels).map((f) => indexObjectKey(prefix, f.id)));
  return store.keys().filter((k) => k.startsWith(`${prefix}/index/`) && !named.has(k));
}

describe("RFC 0003 Phase 4a: server index write path", () => {
  test("consolidation writes one run of tier 0 in the manifest swap, and ids survive row compaction", async () => {
    const { wasm, codec } = await loadIndexWasm();
    const store = new MemoryObjectStore();
    const schema = issueSchema();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws",
      schema,
      sql: bunSqlite(),
      objectStore: store,
      segmentCodec: codec,
      flushThresholdEvents: 1_000_000,
      flushThresholdBytes: 0,
    });
    const prefix = workspaceStoragePrefix("ws");
    await seq.commitBatch(
      entry(uniqueTag("a"), [
        { op: "put", model: "Issue", id: "a", fields: { title: "rust range", votes: 1, teamId: "a" }, syncGroups: ["team:a"] },
        { op: "put", model: "Issue", id: "b", fields: { title: "merge index", votes: 2, teamId: "a" }, syncGroups: ["team:a"] },
      ]),
    );
    await seq.flushL0ToR2();
    let { manifest } = await checkRoot(wasm, store, prefix, schema, 1);
    expect(manifest.formatVersion).toBe(3);
    expect(manifest.index.runs.map((r) => [r.tier, r.files?.length])).toEqual([[0, 1]]);
    expect(manifest.index.nextDocId.Issue).toBe(2);
    expect(manifest.index.stats.Issue?.title).toEqual({ docs: 2, tokens: 4 });
    const firstIds = manifest.index.nextDocId.Issue!;

    // A change to a non-indexed part keeps the id; a delete records it in `__del`.
    await seq.commitBatch(entry(uniqueTag("b"), [{ op: "patch", model: "Issue", id: "a", fields: { title: "rust fence" } }, { op: "delete", model: "Issue", id: "b" }]));
    await seq.flushL0ToR2();
    ({ manifest } = await checkRoot(wasm, store, prefix, schema, 1));
    expect(manifest.index.runs).toHaveLength(2);
    // Two ids superseded, both in the first run.
    expect(manifest.index.runs.map((r) => r.dead)).toEqual([2, 0]);
    // The patched row got a new id (its postings changed); the deleted one none.
    expect(manifest.index.nextDocId.Issue).toBe(firstIds + 1);
    expect(manifest.index.stats.Issue?.title).toEqual({ docs: 1, tokens: 2 });

    // Row compaction (forced: one level) keeps the stored ids, index compaction
    // merges every run into one and drops the delete list.
    await seq.compactLeveled({ force: true });
    const r = await checkRoot(wasm, store, prefix, schema, 1);
    expect(r.manifest.index.runs).toHaveLength(1);
    expect(r.manifest.index.runs[0]!.files).toBeUndefined();
    expect(r.manifest.index.runs[0]!.dead).toBe(0);
    expect(r.manifest.index.levels).not.toBeNull();
    expect(r.report.deletedIds).toBe(0);
    expect(r.manifest.index.nextDocId.Issue).toBe(firstIds + 1);
  });

  test("an index step rebases over a consolidation that lands before its swap", async () => {
    const { wasm, codec } = await loadIndexWasm();
    const store = new MemoryObjectStore();
    const schema = issueSchema();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-rebase",
      schema,
      sql: bunSqlite(),
      objectStore: store,
      segmentCodec: codec,
      flushThresholdEvents: 1_000_000,
      flushThresholdBytes: 0,
    });
    const prefix = workspaceStoragePrefix("ws-rebase");
    const put = (id: string, title: string) =>
      ({ op: "put", model: "Issue", id, fields: { title, votes: 1, teamId: "a" }, syncGroups: ["team:a"] }) as MutationOp;
    // Four documents in three runs of tier 0.
    await seq.commitBatch(entry(uniqueTag("r"), [put("a", "rust"), put("b", "range")]));
    await seq.flushL0ToR2();
    await seq.commitBatch(entry(uniqueTag("r"), [put("c", "index")]));
    await seq.flushL0ToR2();
    await seq.commitBatch(entry(uniqueTag("r"), [put("d", "merge")]));
    await seq.flushL0ToR2();
    const result = await compactIndexOnce({
      store,
      prefix,
      schema,
      codec,
      options: { fanIn: 3 },
      beforeSwap: async (attempt) => {
        if (attempt !== 1) return;
        // Supersedes a document the merge is copying.
        await seq.commitBatch(entry(uniqueTag("r"), [put("a", "query")]));
        await seq.flushL0ToR2();
      },
    });
    expect(result?.status).toBe("compacted");
    expect(result?.kind).toBe("merge");
    expect(result?.swapAttempts).toBe(2);
    const { manifest } = await checkRoot(wasm, store, prefix, schema, 1);
    // The output run counts the document superseded during the merge; the
    // consolidation's run keeps its delete entry.
    expect(manifest.index.runs.map((r) => [r.tier, r.docs, r.dead, r.deletes])).toEqual([
      [1, 4, 1, 0],
      [0, 1, 0, 1],
    ]);
  });

  /** Actions the randomized runs took, and how many checks were exact. */
  const coverage = new Map<string, number>();
  const SEEDS = [1, 7, 42, 2026, 31337, 4242];
  test("the sweeper removes the files and the levels object of an index merge that died before its swap, and nothing the manifest names", async () => {
    const { wasm, codec } = await loadIndexWasm();
    const inner = new MemoryObjectStore();
    const faults = new FaultInjectingObjectStore(inner);
    const schema = issueSchema();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-sweep",
      schema,
      sql: bunSqlite(),
      objectStore: faults,
      segmentCodec: codec,
      flushThresholdEvents: 1_000_000,
      flushThresholdBytes: 0,
    });
    const prefix = workspaceStoragePrefix("ws-sweep");
    const flush = async (id: string, title: string) => {
      const op: MutationOp = { op: "put", model: "Issue", id, fields: { title, votes: 1, teamId: "a" }, syncGroups: ["team:a"] };
      await seq.commitBatch(entry(uniqueTag("s"), [op]));
      await seq.flushL0ToR2();
    };
    await flush("a", "rust range");
    await flush("b", "merge index");
    // One merged run, its files listed by an index levels object under `manifests/`.
    await seq.compactLeveled({ force: true });
    await flush("c", "query level");
    await flush("d", "fence token");
    const before = await checkRoot(wasm, inner, prefix, schema, 1);
    const namedLevels = before.manifest.index.levels!;
    expect(namedLevels.startsWith(`${prefix}/manifests/idx-`)).toBe(true);
    // What the compaction replaced is kept by its checkpoint: debris is what neither the manifest nor a checkpoint names.
    const pinned = async () =>
      checkpointPinnedKeys(inner, prefix, (await new ObjectManifestStore(inner, prefix).load())!.manifest.checkpoints);
    const debrisFiles = async () => {
      const kept = await pinned();
      return (await unreferencedIndexObjects(inner, prefix)).filter((k) => !kept.has(k));
    };
    const debrisLevels = async () => {
      const kept = await pinned();
      const named = (await new ObjectManifestStore(inner, prefix).load())!.manifest.index.levels;
      return inner.keys().filter((k) => k.startsWith(`${prefix}/manifests/idx-`) && k !== named && !kept.has(k));
    };
    expect((await pinned()).size).toBeGreaterThan(0);
    expect(await debrisFiles()).toEqual([]);
    expect(await debrisLevels()).toEqual([]);

    // A merge of every run uploads its output and a new levels object, then dies at the manifest swap.
    faults.inject({ op: "put", kind: "timeout", key: /\/manifest\.json$/, times: 1 });
    await expect(compactIndexOnce({ store: faults, prefix, schema, codec, options: { force: true } })).rejects.toThrow();
    const orphanFiles = await debrisFiles();
    const orphanLevels = await debrisLevels();
    expect(orphanFiles.length).toBeGreaterThan(0);
    expect(orphanLevels).toHaveLength(1);
    const orphans = [...orphanFiles, ...orphanLevels].sort();
    // The dead merge also wrote the checkpoint object for what it was about to replace.
    const listed = new Set(before.manifest.checkpoints!.map((cp) => checkpointObjectKey(prefix, cp.id)));
    const orphanCheckpoint = inner.keys().filter((k) => k.startsWith(`${prefix}/manifests/ckpt-`) && !listed.has(k));
    expect(orphanCheckpoint).toHaveLength(1);
    const allKeys = inner.keys().sort();

    // Reported under `index`, the levels object included; a sweep of `manifests` takes the checkpoint object only.
    const dry = await sweepOrphans(inner, prefix, { graceMs: 0, dryRun: true });
    expect(dry.byKind.index.wouldDelete.slice().sort()).toEqual(orphans);
    expect(dry.byKind.segments.wouldDelete).toEqual([]);
    expect(dry.byKind.manifests.wouldDelete).toEqual(orphanCheckpoint);
    expect(inner.keys().sort()).toEqual(allKeys);
    expect((await sweepOrphans(inner, prefix, { graceMs: 0, kinds: { index: false } })).deleted).toEqual(orphanCheckpoint);
    const keysBefore = allKeys.filter((k) => !orphanCheckpoint.includes(k));
    expect(inner.keys().sort()).toEqual(keysBefore);
    // Younger than the grace, they may belong to a swap in flight.
    expect((await sweepOrphans(inner, prefix, { kinds: { segments: false, manifests: false } })).deleted).toEqual([]);

    const swept = await sweepOrphans(inner, prefix, { graceMs: 0, kinds: { segments: false, manifests: false } });
    expect(swept.deleted.slice().sort()).toEqual(orphans);
    expect(inner.keys().sort()).toEqual(keysBefore.filter((k) => !orphans.includes(k)));
    // Every file the manifest names is still there, and the index still matches the rows exactly.
    const after = await checkRoot(wasm, inner, prefix, schema, 1);
    expect(after.report.exact).toBe(true);
    expect(after.manifest.index).toEqual(before.manifest.index);
    expect(after.manifest.index.levels).toBe(namedLevels);
    expect(await debrisLevels()).toEqual([]);
    // The merge runs again and replaces the levels object; nothing is left over but what its checkpoint keeps.
    expect((await compactIndexOnce({ store: inner, prefix, schema, codec, options: { force: true } }))?.status).toBe("compacted");
    expect(await debrisFiles()).toEqual([]);
    expect(await debrisLevels()).toEqual([]);
    expect((await sweepOrphans(inner, prefix, { graceMs: 0, dryRun: true })).wouldDelete).toEqual([]);
  });

  for (const seed of SEEDS) {
    test(`randomized: WorkspaceSequencer with restarts, schema change, migration, fencing and crashes (seed ${seed})`, async () => {
      const { wasm, codec } = await loadIndexWasm();
      const r = rng(seed);
      const inner = new MemoryObjectStore();
      const ws = `ws-rand-${seed}`;
      const prefix = workspaceStoragePrefix(ws);
      let schema = issueSchema();
      let schemaVersion = 1;
      let migrations: SchemaMigration[] = [];
      let epoch = 0;
      // The live owner's store; a fault store lets a step crash it between upload and swap.
      let faults = new FaultInjectingObjectStore(inner);
      // Every process that opens the workspace is a new owner with a higher epoch.
      const open = () =>
        new WorkspaceSequencer({
          workspaceId: ws,
          schema,
          schemaVersion,
          migrations,
          objectStore: faults,
          segmentCodec: codec,
          walStore: new ObjectEpochWalStore(faults, prefix, { retryBaseDelayMs: 1 }),
          ownerEpoch: ++epoch,
          flushThresholdEvents: 1_000_000,
          flushThresholdBytes: 0,
          autoCompaction: { l0FanIn: 3, maxSegmentBytes: 4 * 1024, levelSizeMultiplier: 2 },
          indexCompaction: { fanIn: 3, maxFileBytes: 2 * 1024 },
        });
      let seq = open();
      const log: string[] = [];
      let lastNext = 0;
      for (let step = 0; step < 80; step++) {
        const roll = r.next();
        let action = "?";
        try {
          if (roll < 0.45) {
            action = "commit";
            const ops = Array.from({ length: 1 + r.int(8) }, () => randomOp(r, 40, ["team:a", "team:b"]));
            await seq.commitBatch(entry(uniqueTag(`s${seed}`), ops, ["team:a", "team:b"]));
          } else if (roll < 0.7) {
            action = "flush";
            await seq.flushL0ToR2();
            await seq.waitForBackgroundWork();
          } else if (roll < 0.76) {
            action = "compact-force";
            await seq.compactLeveled({ force: true });
          } else if (roll < 0.8) {
            action = "compact-index";
            await seq.compactIndex();
          } else if (roll < 0.86) {
            action = "restart";
            await seq.flushL0ToR2().catch(() => {});
            seq = open();
          } else if (roll < 0.9) {
            // The new owner takes over while the old one is between upload and
            // manifest swap: the old swap is fenced, its files become orphans.
            action = "takeover-mid-flush";
            await seq.commitBatch(entry(uniqueTag(`t${seed}`), [randomOp(r, 40, ["team:a"])], ["team:a", "team:b"]));
            let release!: () => void;
            const held = new Promise<void>((res) => {
              release = res;
            });
            let reached!: () => void;
            const atSwap = new Promise<void>((res) => {
              reached = res;
            });
            let armed = false;
            const oldStore = new FaultInjectingObjectStore(inner, {
              delayMs: (op, key) => (armed && op === "put" && key.endsWith("/manifest.json") ? 1 : 0),
              sleep: async () => {
                reached();
                await held;
              },
            });
            // Swap the old owner's store under it: rebuild it on the held store.
            faults = oldStore;
            const old = open();
            await old.ensureInitialized();
            await old.commitBatch(entry(uniqueTag(`o${seed}`), [randomOp(r, 40, ["team:b"])], ["team:a", "team:b"]));
            armed = true;
            const oldFlush = old.flushL0ToR2().then(
              () => "swapped",
              (err: Error) => err.message,
            );
            await atSwap;
            faults = new FaultInjectingObjectStore(inner);
            seq = open();
            await seq.ensureInitialized();
            await seq.flushL0ToR2();
            release();
            const outcome = await oldFlush;
            expect(outcome).toMatch(/fenced|conflict|epoch/i);
          } else if (roll < 0.94) {
            action = "crash-before-swap";
            await seq.commitBatch(entry(uniqueTag(`c${seed}`), [randomOp(r, 40, ["team:a"])], ["team:a", "team:b"]));
            faults.inject({ op: "put", kind: "timeout", key: /\/manifest\.json$/, times: 1 });
            // Fails when the swap is attempted (nothing to flush, or an
            // earlier step's swap, also count as a crash point).
            await seq.flushL0ToR2().catch(() => {});
            // The process dies: a new one recovers the WAL.
            faults.clearFaults();
            faults = new FaultInjectingObjectStore(inner);
            seq = open();
            await seq.ensureInitialized();
          } else if (roll < 0.97 && !schema.models.Issue!.fields[1]!.fullText) {
            action = "schema-change";
            await seq.flushL0ToR2();
            schema = issueSchema(true);
            seq = open();
            await seq.compactIndex();
          } else if (schemaVersion === 1) {
            action = "migrate";
            await seq.flushL0ToR2();
            schemaVersion = 2;
            migrations = [upperTitles];
            seq = open();
            await seq.compactLeveled({ force: true });
          } else {
            action = "sweep";
            // Half the sweeps run after every checkpoint expired: what compactions replaced goes.
            const late = r.next() < 0.5;
            const swept = await sweepOrphans(inner, prefix, { graceMs: 0, ...(late ? { nowMs: Date.now() + DEFAULT_CHECKPOINT_LIFETIME_MS + 1 } : {}) });
            if (swept.expiredCheckpoints.length > 0) coverage.set("checkpoint-expired", (coverage.get("checkpoint-expired") ?? 0) + 1);
          }
        } catch (err) {
          throw new Error(`seed ${seed} step ${step} during ${action} after ${log.slice(-4).join(", ")}: ${(err as Error)?.stack ?? String(err)}`);
        }
        log.push(action);
        coverage.set(action, (coverage.get(action) ?? 0) + 1);
        for (const job of seq.lastIndexCompaction) {
          if (job.status === "compacted") coverage.set(`index-${job.kind}`, (coverage.get(`index-${job.kind}`) ?? 0) + 1);
        }
        const at = `seed ${seed} step ${step} (${log.slice(-4).join(", ")})`;
        let checked: Awaited<ReturnType<typeof checkRoot>> | null = null;
        if (await new ObjectManifestStore(inner, prefix).load()) {
          try {
            checked = await checkRoot(wasm, inner, prefix, schema, schemaVersion);
          } catch (err) {
            throw new Error(`${at}: ${(err as Error)?.message ?? String(err)}`);
          }
          // Whatever a checkpoint pins is still in the store.
          for (const key of await checkpointPinnedKeys(inner, prefix, checked.manifest.checkpoints)) {
            expect(await inner.head(key), `${at}: pinned ${key}`).not.toBeNull();
          }
          if (checked.manifest.checkpoints?.length) coverage.set("checkpoint-pinned", (coverage.get("checkpoint-pinned") ?? 0) + 1);
          // Ids are never reused: nextDocId only grows.
          const next = checked.manifest.index.nextDocId.Issue ?? 0;
          expect(next, at).toBeGreaterThanOrEqual(lastNext);
          lastNext = next;
          if (checked.report.exact) coverage.set("exact-check", (coverage.get("exact-check") ?? 0) + 1);
        }
      }
      // Finally: everything consolidated, one whole merge, an exact check, and
      // once the checkpoints expired the sweeper leaves exactly the named index files.
      await seq.flushL0ToR2();
      await seq.compactLeveled({ force: true });
      const final = await checkRoot(wasm, inner, prefix, schema, schemaVersion);
      expect(final.report.exact).toBe(true);
      await sweepOrphans(inner, prefix, { graceMs: 0 });
      expect((await unreferencedIndexObjects(inner, prefix)).length).toBeGreaterThan(0);
      await sweepOrphans(inner, prefix, { graceMs: 0, nowMs: Date.now() + DEFAULT_CHECKPOINT_LIFETIME_MS + 1 });
      expect(await unreferencedIndexObjects(inner, prefix)).toEqual([]);
      expect((await new ObjectManifestStore(inner, prefix).load())!.manifest.checkpoints).toBeUndefined();
      expect(inner.keys().filter((k) => k.includes("/manifests/ckpt-"))).toEqual([]);
    });
  }

  test("randomized runs covered every action", () => {
    for (const action of [
      "commit",
      "flush",
      "compact-force",
      "compact-index",
      "restart",
      "takeover-mid-flush",
      "crash-before-swap",
      "schema-change",
      "migrate",
      "exact-check",
      "index-merge",
      "index-reclaim",
      "index-force",
      "index-reindex",
      "checkpoint-pinned",
      "checkpoint-expired",
    ]) {
      expect(coverage.get(action) ?? 0, action).toBeGreaterThan(0);
    }
  });

  test("randomized: partitioned sequencer keeps one index (and statistics) per partition", async () => {
    const { wasm, codec } = await loadIndexWasm();
    const store = new MemoryObjectStore();
    const schema = issueSchema();
    const ws = "ws-part";
    const partitions = new Map<string, WorkspaceSequencer>();
    const sqls = new Map<string, ReturnType<typeof bunSqlite>>();
    const make = (pid: string) =>
      new WorkspaceSequencer({
        workspaceId: ws,
        partitionId: pid,
        schema,
        sql: sqls.get(pid)!,
        objectStore: store,
        segmentCodec: codec,
        flushThresholdEvents: 1_000_000,
        flushThresholdBytes: 0,
        autoCompaction: { l0FanIn: 3, maxSegmentBytes: 4 * 1024 },
        indexCompaction: { fanIn: 3, maxFileBytes: 2 * 1024 },
      });
    const sharded = new PartitionedWorkspaceSequencer({
      workspaceId: ws,
      resolver: syncGroupPartitionResolver({}),
      getPartition: (pid) => {
        let s = partitions.get(pid);
        if (!s) {
          sqls.set(pid, sqls.get(pid) ?? bunSqlite());
          s = make(pid);
          partitions.set(pid, s);
        }
        return s;
      },
    });
    const r = rng(99);
    const groups = ["team:a", "team:b", "team:c"];
    for (let step = 0; step < 40; step++) {
      const roll = r.next();
      if (roll < 0.55) {
        const group = r.pick(groups);
        const ops = Array.from({ length: 1 + r.int(6) }, () => {
          const op = randomOp(r, 30, [group]);
          // Rows stay in their partition: ids are per group.
          return { ...op, id: `${group}-${op.id}` } as MutationOp;
        });
        await sharded.commitMultiUserBatch([entry(uniqueTag("p"), ops, groups)]);
      } else if (roll < 0.85) {
        for (const s of partitions.values()) {
          await s.flushL0ToR2();
          await s.waitForBackgroundWork();
        }
      } else if (roll < 0.93) {
        for (const s of partitions.values()) await s.compactLeveled({ force: r.next() < 0.5 });
      } else {
        // Restart one partition from its SQLite WAL.
        const pid = r.pick(Array.from(partitions.keys()));
        if (pid) {
          await partitions.get(pid)!.flushL0ToR2();
          partitions.set(pid, make(pid));
        }
      }
      for (const pid of partitions.keys()) {
        const prefix = workspaceStoragePrefix(ws, pid);
        if (!(await new ObjectManifestStore(store, prefix).load())) continue;
        try {
          await checkRoot(wasm, store, prefix, schema, 1);
        } catch (err) {
          throw new Error(`partition ${pid} step ${step}: ${(err as Error)?.message ?? String(err)}`);
        }
      }
    }
    // Document frequency is per partition: each partition's statistics count only its rows.
    let totalTitles = 0;
    let totalLive = 0;
    for (const pid of partitions.keys()) {
      const s = partitions.get(pid)!;
      await s.flushL0ToR2();
      await s.compactLeveled({ force: true });
      const prefix = workspaceStoragePrefix(ws, pid);
      const { manifest, report } = await checkRoot(wasm, store, prefix, schema, 1);
      expect(report.exact).toBe(true);
      const live = Number(report.liveDocs);
      const titles = manifest.index.stats.Issue?.title?.docs ?? 0;
      expect(titles).toBeLessThanOrEqual(live);
      totalTitles += titles;
      totalLive += live;
    }
    expect(totalTitles).toBeGreaterThan(0);
    expect(totalTitles).toBeLessThanOrEqual(totalLive);
  });
});
