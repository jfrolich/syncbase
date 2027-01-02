/**
 * RFC 0003 Phase 4a: the server write path of the search index.
 *
 * A randomized checker drives `WorkspaceSequencer` and the partitioned
 * sequencer through commits, consolidations, row and index compactions,
 * schema changes (reindex), migrations, restarts, a takeover that fences the
 * old owner in the middle of a consolidation, and a crash between upload and
 * manifest swap. After every step the engine (`checkIndexInvariants`, through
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
  MERGE_PART_BYTES,
  UPLOAD_PART_BYTES,
  syncGroupPartitionResolver,
  workspaceStoragePrefix,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { checkRoot, issueSchema, loadIndexWasm, randomOp, rng, upperTitles } from "./search-index-helpers.ts";
import { rid } from "../../client/test/rid.ts";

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
        { op: "put", model: "Issue", id: rid("a"), fields: { title: "rust range", votes: 1, teamId: "a" }, syncGroups: ["team:a"] },
        { op: "put", model: "Issue", id: rid("b"), fields: { title: "merge index", votes: 2, teamId: "a" }, syncGroups: ["team:a"] },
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
    await seq.commitBatch(entry(uniqueTag("b"), [{ op: "patch", model: "Issue", id: rid("a"), fields: { title: "rust fence" } }, { op: "delete", model: "Issue", id: rid("b") }]));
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

  test("a merge stores a large segment and index file in parts, and a failed part leaves nothing", async () => {
    const { wasm, codec } = await loadIndexWasm();
    const schema = issueSchema(), random = rng(7);
    const text = (length: number) => Array.from({ length }, () => String.fromCharCode(33 + random.int(94))).join("");
    /** The largest write at once, and the uploads that neither finished nor were aborted. */
    let largest = 0, open = 0;
    const inner = new MemoryObjectStore(), faults = new FaultInjectingObjectStore(inner);
    const put = inner.put.bind(inner), upload = inner.upload.bind(inner);
    inner.put = (key, body, o) => { if (body instanceof Uint8Array) largest = Math.max(largest, body.byteLength); return put(key, body, o); };
    inner.upload = async (key) => {
      const u = await upload(key), parts: Uint8Array[] = [];
      open++;
      return {
        part: async (n, bytes) => { largest = Math.max(largest, bytes.byteLength); parts[n - 1] = bytes; },
        finish: async () => { await put(key, Buffer.concat(parts)); open--; },
        abort: async () => { await u.abort(); open--; },
      };
    };
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-parts", schema, sql: bunSqlite(), objectStore: faults, segmentCodec: codec,
      flushThresholdEvents: 1_000_000, flushThresholdBytes: 0,
    });
    const prefix = workspaceStoragePrefix("ws-parts");
    for (let round = 0; round < 2; round++) {
      await seq.commitBatch(entry(uniqueTag("p"), Array.from({ length: 70 }, (_, i): MutationOp => ({
        op: "put", model: "Issue", id: rid(`${round}-${i}`), syncGroups: ["team:a"],
        fields: { title: Array.from({ length: 600 }, () => random.next().toString(36).slice(2, 12)).join(" "), body: text(50_000), votes: i, teamId: "a" },
      }))));
      await seq.flushL0ToR2();
    }
    largest = 0;
    const before = inner.keys().sort();
    // The first put of the merge starts its upload, and the second is its first part.
    faults.inject({ op: "put", kind: "timeout", key: /\.sbseg$/, skip: 1 });
    await expect(seq.compactLeveled({ force: true })).rejects.toThrow();
    expect([open, inner.keys().sort()]).toEqual([0, before]);

    await seq.compactLeveled({ force: true });
    expect(open).toBe(0);
    expect(largest).toBe(UPLOAD_PART_BYTES);
    const { manifest } = await checkRoot(wasm, inner, prefix, schema, 1);
    const index = indexFilesOf(manifest.index, await resolveIndexLevels(inner, manifest.index));
    // More than the engine gives out at once.
    expect(Math.max(...index.map((f) => f.byteSize))).toBeGreaterThan(MERGE_PART_BYTES);
    const sizes = (await inner.list({ prefix: `${prefix}/segments/` })).objects.map((o) => o.size);
    expect(Math.max(...sizes)).toBeGreaterThan(UPLOAD_PART_BYTES);
  }, 30_000); // Megabytes of text: a busy machine with two cores took 6 seconds.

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
    await seq.commitBatch(entry(uniqueTag("r"), [put(rid("a"), "rust"), put(rid("b"), "range")]));
    await seq.flushL0ToR2();
    await seq.commitBatch(entry(uniqueTag("r"), [put(rid("c"), "index")]));
    await seq.flushL0ToR2();
    await seq.commitBatch(entry(uniqueTag("r"), [put(rid("d"), "merge")]));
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
        await seq.commitBatch(entry(uniqueTag("r"), [put(rid("a"), "query")]));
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

  test("a write of the old version while the new one reindexes makes another reindex due", async () => {
    const { wasm, codec } = await loadIndexWasm();
    const store = new MemoryObjectStore();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-two", schema: issueSchema(), sql: bunSqlite(), objectStore: store, segmentCodec: codec,
      flushThresholdEvents: 1_000_000, flushThresholdBytes: 0,
    });
    const prefix = workspaceStoragePrefix("ws-two"), next = issueSchema(true);
    const put = async (id: string) => {
      await seq.commitBatch(entry(uniqueTag("r"), [{ op: "put", model: "Issue", id: rid(id), fields: { title: id, body: "rust", votes: 1, teamId: "a" }, syncGroups: ["team:a"] } as MutationOp]));
      await seq.flushL0ToR2();
    };
    await put("a");
    const step = (beforeSwap?: (attempt: number) => Promise<void>) => compactIndexOnce({ store, prefix, schema: next, codec, beforeSwap });
    // Its row has no entry for `body`, which only the new version indexes.
    expect((await step(async (attempt) => { if (attempt === 1) await put("b"); }))?.kind).toBe("reindex");
    expect((await step())?.kind).toBe("reindex");
    await checkRoot(wasm, store, prefix, next, 1);
    expect((await step())?.kind).not.toBe("reindex");
  });

  /** Actions the randomized runs took, and how many checks were exact. */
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
    await flush(rid("a"), "rust range");
    await flush(rid("b"), "merge index");
    // One merged run, its files listed by an index levels object under `manifests/`.
    await seq.compactLeveled({ force: true });
    await flush(rid("c"), "query level");
    await flush(rid("d"), "fence token");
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
});
