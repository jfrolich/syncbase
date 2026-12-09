/**
 * `WorkspaceCompactor`: compaction fenced by `manifest.compactorEpoch`,
 * outside the `WorkspaceSequencer`.
 *
 * - Two compactors: the one that claimed last runs, the other is fenced
 *   before a step and at its swap.
 * - A compactor against the writer: consolidations and owner takeovers land
 *   in the middle of its row and index steps (randomized, checked against a
 *   reference workspace and Rust's index invariants); every step still lands.
 * - Crashes: before the swap, after it, and a swap whose answer was lost.
 * - The sequencer's own compactor, schema versions, and the orphan sweeper.
 */

import { describe, expect, test } from "bun:test";
import { type RowKey, type RowState, isRowDeleted } from "@syncbase/client";
import {
  CompactionCheckpoint,
  CompactorFencedError,
  DEFAULT_CHECKPOINT_LIFETIME_MS,
  EdgeSegmentReader,
  FaultInjectingObjectStore,
  MemoryObjectStore,
  ObjectEpochWalStore,
  ObjectManifestStore,
  ObjectStoreError,
  type ObjectStoreLike,
  type CompactionSliceCheckpoint,
  type SyncbaseMetricEvent,
  WorkspaceCompactor,
  type WorkspaceCompactorOptions,
  WorkspaceSequencer,
  checkpointObjectKey,
  checkpointPinnedKeys,
  compactWorkspaceR2,
  compactorEpochOfKey,
  manifestObjectKey,
  manifestObjectKeys,
  parseManifestV2,
  sweepOrphans,
  workspaceStoragePrefix,
} from "../src/index.ts";
import { bunSqlite, entry, sortRows, uniqueTag } from "./phase3-helpers.ts";
import { checkRoot, issueSchema, loadIndexWasm, randomOp, rng, upperTitles } from "./search-index-helpers.ts";

const GROUPS = ["team:a", "team:b"];
const schema = issueSchema();
const { wasm, codec } = await loadIndexWasm();

// The tests of fencing and crash recovery assert the exact objects a step
// leaves, so their compactors delete what a step replaced at once
// (`checkpointLifetimeMs: 0`). "checkpoints under compactor epochs" at the end
// of this file runs with the default lifetime.
const EAGER = { checkpointLifetimeMs: 0 };

let workspaceNum = 0;

/** A fresh workspace on a fresh store. */
function workspace() {
  const ws = `ws-compactor-${++workspaceNum}`;
  const prefix = workspaceStoragePrefix(ws);
  const store = new MemoryObjectStore();
  return { ws, prefix, store, manifestKey: manifestObjectKey(prefix) };
}

type Workspace = ReturnType<typeof workspace>;

const put = (id: string, title: string, group = "team:a") =>
  ({
    op: "put" as const,
    model: "Issue",
    id,
    fields: { title, body: "body", votes: 1, teamId: group.slice(5) },
    syncGroups: [group],
  });

/** A single-node writer (DO SQLite WAL) that never compacts on its own unless `options` say so. */
function sqlWriter(w: Workspace, options: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {}) {
  return new WorkspaceSequencer({
    workspaceId: w.ws,
    schema,
    sql: bunSqlite(),
    objectStore: w.store,
    segmentCodec: codec,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
    ...EAGER,
    ...options,
  });
}

/** A multi-node owner of `epoch` (epoch WAL in the object store). Opening one with a higher epoch is a takeover. */
function owner(w: Workspace, epoch: number, options: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {}) {
  return new WorkspaceSequencer({
    workspaceId: w.ws,
    schema,
    objectStore: w.store,
    segmentCodec: codec,
    walStore: new ObjectEpochWalStore(w.store, w.prefix, { retryBaseDelayMs: 1 }),
    ownerEpoch: epoch,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
    autoCompaction: false,
    ...EAGER,
    ...options,
  });
}

function compactorOn(w: Workspace, store: ObjectStoreLike = w.store, options: Partial<WorkspaceCompactorOptions> = {}) {
  return new WorkspaceCompactor({ store, prefix: w.prefix, schema, codec, ...EAGER, ...options });
}

/** `count` consolidations of one new row each, plus an update of the first row from the second on. */
async function flushRounds(seq: WorkspaceSequencer, tag: string, count: number): Promise<void> {
  for (let i = 0; i < count; i++) {
    await seq.commitBatch(
      entry(uniqueTag(tag), [put(`${tag}-${i}`, `rust range ${i}`), ...(i > 0 ? [put(`${tag}-0`, `merge index ${i}`)] : [])], GROUPS),
    );
    await seq.flushL0ToR2();
  }
}

async function manifestOf(w: Workspace) {
  return (await new ObjectManifestStore(w.store, w.prefix).load())!.manifest;
}

/** Live rows a client of every group bootstraps, as `[id, title]`. */
async function liveTitles(store: MemoryObjectStore, ws: string): Promise<Array<[string, unknown]>> {
  const boot = await new EdgeSegmentReader(store, codec).readBootstrap(ws, GROUPS);
  return sortRows(boot.rows as Array<{ key: RowKey; row: RowState }>)
    .filter((r) => !isRowDeleted(r.row))
    .map((r) => [r.key.id, r.row.fields.title?.kind === "scalar" ? r.row.fields.title.value : null]);
}

/** `segments/`, `index/` and `manifests/` objects the manifest does not name. */
async function unreferenced(w: Workspace): Promise<string[]> {
  const named = await manifestObjectKeys(w.store, w.prefix, await manifestOf(w));
  return w.store
    .keys()
    .filter((k) => [`${w.prefix}/segments/`, `${w.prefix}/index/`, `${w.prefix}/manifests/`].some((p) => k.startsWith(p)))
    .filter((k) => !named.has(k) && !k.endsWith(".sbwal"))
    .sort();
}

/** A view of the store on which `beforeSwap` (when set) runs ahead of every `manifest.json` PUT. */
function hookedStore(w: Workspace) {
  const hook: { beforeSwap: (() => Promise<void>) | null } = { beforeSwap: null };
  const store = new FaultInjectingObjectStore(w.store, {
    delayMs: (op, key) => (hook.beforeSwap && op === "put" && key === w.manifestKey ? 1 : 0),
    sleep: async () => {
      await hook.beforeSwap?.();
    },
  });
  return { store, hook };
}

/** Hold the next `manifest.json` PUT on a hooked store until `release()`. */
function pauseAtSwap(hooked: ReturnType<typeof hookedStore>) {
  let release!: () => void;
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  let arrive!: () => void;
  const reached = new Promise<void>((resolve) => {
    arrive = resolve;
  });
  hooked.hook.beforeSwap = async () => {
    hooked.hook.beforeSwap = null;
    arrive();
    await held;
  };
  return { reached, release };
}

describe("manifest.compactorEpoch", () => {
  test("defaults to 0, and consolidations, an owner takeover and the legacy compactor carry it over", async () => {
    const w = workspace();
    expect(parseManifestV2({ formatVersion: 3, epoch: 4, flushedSeq: 9 }).compactorEpoch).toBe(0);

    const first = owner(w, 1);
    await flushRounds(first, "a", 2);
    expect(await manifestOf(w)).toMatchObject({ epoch: 1, compactorEpoch: 0 });

    const compactor = compactorOn(w);
    expect(compactor.compactorEpoch).toBeNull();
    expect(await compactor.claim()).toBe(1);
    // Claiming again is a no-op.
    expect(await compactor.claim()).toBe(1);
    expect(await manifestOf(w)).toMatchObject({ epoch: 1, compactorEpoch: 1, flushedSeq: 3 });

    // The owner's next swap starts from a stale etag and is rebased onto the claim.
    await flushRounds(first, "b", 1);
    expect(await manifestOf(w)).toMatchObject({ epoch: 1, compactorEpoch: 1, flushedSeq: 4 });

    // A new owner recovers the hot WAL of the old one and raises `epoch` only.
    await first.commitBatch(entry(uniqueTag("hot"), [put("hot", "only in the wal")], GROUPS));
    const second = owner(w, 2);
    await second.ensureInitialized();
    await flushRounds(second, "c", 1);
    expect(await manifestOf(w)).toMatchObject({ epoch: 2, compactorEpoch: 1, flushedSeq: 6 });

    // The whole-workspace compactor swaps through the owner.
    await compactWorkspaceR2({ workspaceId: w.ws, schema, r2: w.store, sequencer: second, codec });
    const after = await manifestOf(w);
    expect(after).toMatchObject({ epoch: 2, compactorEpoch: 1, l0: [] });

    // Before the first manifest there is nothing to claim.
    const empty = workspace();
    const early = compactorOn(empty);
    expect(await early.claim()).toBeNull();
    expect(await early.compact()).toEqual({ rows: [], index: [] });
    expect(empty.store.keys()).toEqual([]);
  });
});

describe("two compactors racing on compactorEpoch", () => {
  for (const kind of ["rows", "index"] as const) {
    test(`a ${kind} step of the compactor that claimed first is fenced at its swap, then before it starts`, async () => {
      const w = workspace();
      const seq = sqlWriter(w);
      await flushRounds(seq, "r", 4);
      const before = await manifestOf(w);

      const hooked = hookedStore(w);
      const fencedErrors: CompactorFencedError[] = [];
      const stale = compactorOn(w, hooked.store, { onFenced: (err) => fencedErrors.push(err) });
      expect(await stale.claim()).toBe(1);

      // The stale compactor has uploaded its outputs and is about to swap.
      const paused = pauseAtSwap(hooked);
      const run = kind === "rows" ? stale.compactLeveled({ force: true }) : stale.compactIndex({ force: true });
      const outcome = run.then(
        () => null,
        (err: unknown) => err,
      );
      await paused.reached;
      const uploaded = w.store.keys().filter((k) => compactorEpochOfKey(k) === 1);
      expect(uploaded.length).toBeGreaterThan(0);

      // Another compactor claims and does nothing else: levels, `l0` and the index are as the step read them.
      const current = compactorOn(w);
      expect(await current.claim()).toBe(2);
      paused.release();

      const err = await outcome;
      expect(err).toBeInstanceOf(CompactorFencedError);
      expect(err).toMatchObject({ compactorEpoch: 1, manifestCompactorEpoch: 2 });
      expect(stale.fenced).toBe(true);
      expect(fencedErrors).toEqual([err as CompactorFencedError]);
      // Nothing of the step is left, and the manifest only lost the claim race.
      expect(w.store.keys().filter((k) => compactorEpochOfKey(k) === 1)).toEqual([]);
      expect(await manifestOf(w)).toEqual({ ...before, compactorEpoch: 2 });

      // From now on it fails without touching the store.
      hooked.store.resetCounters();
      for (const call of [() => stale.compact(), () => stale.compactLeveled(), () => stale.compactIndex(), () => stale.claim(), () => stale.sweepOrphans()]) {
        await expect(call()).rejects.toBeInstanceOf(CompactorFencedError);
      }
      expect(hooked.store.counters).toMatchObject({ get: 0, put: 0, delete: 0, list: 0 });
      expect(fencedErrors).toHaveLength(1);

      // The compactor that claimed last compacts everything.
      const done = await current.compact({ force: true });
      expect(done.rows.map((r) => r.status)).toEqual(["compacted"]);
      expect(done.index.map((r) => r.status)).toEqual(["compacted"]);
      const after = await manifestOf(w);
      expect(after).toMatchObject({ compactorEpoch: 2, l0: [] });
      expect(after.index.runs).toHaveLength(1);
      expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
      expect(await liveTitles(w.store, w.ws)).toEqual([
        ["r-0", "merge index 3"],
        ["r-1", "rust range 1"],
        ["r-2", "rust range 2"],
        ["r-3", "rust range 3"],
      ]);
      expect(await unreferenced(w)).toEqual([]);
    });
  }

  test("a compactor that learns of the newer claim only when it loads the manifest uploads nothing", async () => {
    const w = workspace();
    await flushRounds(sqlWriter(w), "r", 4);
    const counting = new FaultInjectingObjectStore(w.store);
    const stale = compactorOn(w, counting);
    await stale.claim();
    await compactorOn(w).claim();
    counting.resetCounters();
    await expect(stale.compact({ force: true })).rejects.toMatchObject({ compactorEpoch: 1, manifestCompactorEpoch: 2 });
    expect(counting.counters).toMatchObject({ get: 1, put: 0, delete: 0 });
  });

  test("claims made at the same time get distinct epochs, and only the highest one compacts", async () => {
    const w = workspace();
    const seq = sqlWriter(w);
    await flushRounds(seq, "r", 4);
    const compactors = [compactorOn(w), compactorOn(w), compactorOn(w)];
    const epochs = await Promise.all(compactors.map((c) => c.claim()));
    expect([...epochs].sort()).toEqual([1, 2, 3]);
    expect((await manifestOf(w)).compactorEpoch).toBe(3);

    const outcomes = await Promise.all(
      compactors.map((c) =>
        c.compact({ force: true }).then(
          (res) => res.rows.length + res.index.length,
          (err: unknown) => (err instanceof CompactorFencedError ? "fenced" : err),
        ),
      ),
    );
    expect(outcomes.map((o, i) => [epochs[i], o]).sort()).toEqual([
      [1, "fenced"],
      [2, "fenced"],
      [3, 2],
    ]);
    expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
    expect((await liveTitles(w.store, w.ws)).length).toBe(4);
    expect(await unreferenced(w)).toEqual([]);
  });
});

describe("a compactor racing the writer", () => {
  const coverage = new Map<string, number>();
  const count = (what: string) => coverage.set(what, (coverage.get(what) ?? 0) + 1);

  for (const seed of [3, 11, 77, 2027, 9001]) {
    test(`randomized: consolidations and owner takeovers land inside row and index steps (seed ${seed})`, async () => {
      const r = rng(seed);
      const w = workspace();
      // The same commits on one owner that never compacts: what the rows must be.
      // (Tombstones stay for the default 30 days in both, so both judge every write alike.)
      const reference = workspace();
      const referenceSeq = sqlWriter({ ...reference, ws: w.ws });

      let ownerEpoch = 0;
      const open = () => owner(w, ++ownerEpoch);
      let seq = open();
      const hooked = hookedStore(w);
      const compactor = compactorOn(w, hooked.store, {
        compaction: { l0FanIn: 3, maxSegmentBytes: 4 * 1024, levelSizeMultiplier: 2 },
        indexCompaction: { fanIn: 3, maxFileBytes: 2 * 1024 },
      });

      const commit = async () => {
        const ops = Array.from({ length: 1 + r.int(6) }, () => randomOp(r, 40, GROUPS));
        const batch = entry(uniqueTag(`s${seed}`), ops, GROUPS);
        await seq.commitBatch(batch);
        await referenceSeq.commitBatch(batch);
      };
      /** What the writer does between (and inside) compaction steps. `consolidate`: change the manifest for sure. */
      const writerStep = async (consolidate: boolean): Promise<string> => {
        await commit();
        if (r.next() < 0.25) {
          // The owner dies with acknowledged writes in its WAL; the next one recovers and consolidates them.
          seq = open();
          await seq.ensureInitialized();
          return "takeover";
        }
        if (consolidate || r.next() < 0.7) {
          await seq.flushL0ToR2();
          return "consolidation";
        }
        return "commit";
      };

      for (let step = 0; step < 30; step++) {
        const at = `seed ${seed} step ${step}`;
        for (let i = 1 + r.int(3); i > 0; i--) await writerStep(false);

        // The writer moves the manifest while the compactor is between upload and swap, at most twice in a row.
        let inARow = 0;
        const during: string[] = [];
        hooked.hook.beforeSwap = async () => {
          if (inARow >= 2 || r.next() < 0.3) {
            inARow = 0;
            return;
          }
          inARow++;
          during.push(await writerStep(true));
        };
        const force = r.next() < 0.3;
        const ran = await compactor.compact({ force });
        hooked.hook.beforeSwap = null;

        for (const [name, results] of [["row", ran.rows], ["index", ran.index]] as const) {
          for (const res of results) {
            expect(res.status, `${at}: ${name} step after ${during.join(", ")}`).toBe("compacted");
            if (res.swapAttempts > 1) count(`${name}-step-rebased`);
            count(`${name}-${"kind" in res ? res.kind : res.migration ? "migration" : `l${res.sourceLevel}`}`);
          }
        }
        for (const what of during) count(`${what}-during-step`);

        const manifest = await manifestOf(w);
        // One claim for the whole run, whatever the owners did.
        expect(manifest.compactorEpoch, at).toBe(1);
        expect(manifest.epoch, at).toBeLessThanOrEqual(ownerEpoch);
        try {
          await checkRoot(wasm, w.store, w.prefix, schema, 1);
        } catch (err) {
          throw new Error(`${at} after ${during.join(", ")}: ${(err as Error).message}`);
        }
      }

      await seq.flushL0ToR2();
      await referenceSeq.flushL0ToR2();
      const last = await compactor.compact({ force: true });
      expect([...last.rows, ...last.index].every((res) => res.status === "compacted")).toBe(true);
      expect(compactor.fenced).toBe(false);
      expect(compactor.compactorEpoch).toBe(1);
      const end = await manifestOf(w);
      expect(end).toMatchObject({ compactorEpoch: 1, epoch: ownerEpoch, l0: [] });
      expect(end.flushedSeq).toBe(referenceSeq.manifestV2!.flushedSeq);
      expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
      expect(await liveTitles(w.store, w.ws)).toEqual(await liveTitles(reference.store, w.ws));
      // The owner accepts and rejects writes over the layout it never wrote exactly as the reference does.
      await commit();
      expect(seq.manifest.headSeq).toBe(referenceSeq.manifest.headSeq);
      await compactor.sweepOrphans({ graceMs: 0 });
      expect(await unreferenced(w)).toEqual([]);
    });
  }

  test("the randomized runs rebased row and index steps over consolidations and takeovers", () => {
    for (const what of [
      "row-step-rebased",
      "index-step-rebased",
      "consolidation-during-step",
      "takeover-during-step",
      "row-l0",
      "row-l1",
      "index-merge",
      "index-force",
    ]) {
      expect(coverage.get(what) ?? 0, what).toBeGreaterThan(0);
    }
  });

  test("a reindex is rebased over the takeover and consolidation of an owner on the new schema", async () => {
    const w = workspace();
    const first = owner(w, 1);
    await flushRounds(first, "r", 3);

    // The deploy that adds a full-text field: a compactor and, a moment later, an owner on the new schema.
    const next = issueSchema(true);
    const hooked = hookedStore(w);
    const compactor = compactorOn(w, hooked.store, { schema: next });
    await compactor.claim();
    const paused = pauseAtSwap(hooked);
    const run = compactor.compactIndex();
    await paused.reached;

    const second = owner(w, 2, { schema: next });
    await second.ensureInitialized();
    await second.commitBatch(entry(uniqueTag("n"), [put("n-0", "query level"), put("r-1", "fence token")], GROUPS));
    await second.flushL0ToR2();
    paused.release();

    const results = await run;
    // (A reclaim of the rebuilt run follows: the consolidation superseded one of its four documents.)
    expect(results.map((res) => [res.kind, res.status, res.swapAttempts])).toEqual([
      ["reindex", "compacted", 2],
      ["reclaim", "compacted", 1],
    ]);
    expect(await manifestOf(w)).toMatchObject({ epoch: 2, compactorEpoch: 1, flushedSeq: 7 });
    const checked = await checkRoot(wasm, w.store, w.prefix, next, 1);
    expect(checked.report.exact).toBe(true);
    expect(checked.manifest.index.stats.Issue?.body?.docs).toBe(4);
  });
});

describe("compactor crash recovery", () => {
  test("a compactor that dies before its swap leaves debris only the next compactor epoch makes sweepable", async () => {
    const w = workspace();
    const seq = sqlWriter(w);
    await flushRounds(seq, "r", 4);
    const before = await manifestOf(w);

    const faulty = new FaultInjectingObjectStore(w.store);
    const crashed = compactorOn(w, faulty);
    await crashed.claim();
    // The process dies when it sends the swap: the request never reaches the store.
    faulty.inject({ op: "put", kind: "timeout", key: w.manifestKey });
    await expect(crashed.compactLeveled({ force: true })).rejects.toBeInstanceOf(ObjectStoreError);
    expect(crashed.fenced).toBe(false);
    expect(await manifestOf(w)).toEqual({ ...before, compactorEpoch: 1 });
    const debris = await unreferenced(w);
    expect(debris.length).toBeGreaterThan(0);
    expect(debris.every((k) => compactorEpochOfKey(k) === 1)).toBe(true);

    // To anyone else the step may still be in flight, however old its objects are.
    expect((await sweepOrphans(w.store, w.prefix, { graceMs: 0 })).deleted).toEqual([]);
    expect((await seq.sweepOrphans({ graceMs: 0 })).deleted).toEqual([]);

    // The writer goes on, and a new compactor starts from the manifest.
    await flushRounds(seq, "s", 1);
    const next = compactorOn(w);
    const ran = await next.compact({ force: true });
    expect(next.compactorEpoch).toBe(2);
    expect(ran.rows.map((res) => res.status)).toEqual(["compacted"]);
    expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
    expect((await liveTitles(w.store, w.ws)).map(([id]) => id)).toEqual(["r-0", "r-1", "r-2", "r-3", "s-0"]);

    // Epoch 1 is fenced for good: its debris goes with anyone's sweep, after the grace period.
    expect(await unreferenced(w)).toEqual(debris);
    expect((await seq.sweepOrphans()).deleted).toEqual([]);
    expect((await seq.sweepOrphans({ graceMs: 0 })).deleted.sort()).toEqual(debris);
    expect(await unreferenced(w)).toEqual([]);
  });

  test("a compactor that keeps running sweeps what its own failed step left", async () => {
    const w = workspace();
    await flushRounds(sqlWriter(w), "r", 4);
    const faulty = new FaultInjectingObjectStore(w.store);
    const compactor = compactorOn(w, faulty);
    await compactor.claim();
    faulty.inject({ op: "put", kind: "timeout", key: w.manifestKey });
    await expect(compactor.compactIndex({ force: true })).rejects.toBeInstanceOf(ObjectStoreError);
    const debris = await unreferenced(w);
    expect(debris.length).toBeGreaterThan(0);
    expect((await compactor.sweepOrphans()).deleted).toEqual([]);
    expect((await compactor.sweepOrphans({ graceMs: 0 })).deleted.sort()).toEqual(debris);
    // And it compacts on, under the epoch it holds.
    const ran = await compactor.compact({ force: true });
    expect([...ran.rows, ...ran.index].map((res) => res.status)).toEqual(["compacted", "compacted"]);
    expect((await manifestOf(w)).compactorEpoch).toBe(1);
    expect(await unreferenced(w)).toEqual([]);
  });

  test("a compactor that dies right after its swap leaves its inputs to the sweeper, and nothing is lost", async () => {
    const w = workspace();
    const seq = sqlWriter(w);
    await flushRounds(seq, "r", 4);
    const inputs = (await manifestOf(w)).l0.map((s) => `${w.prefix}/segments/${s.id}.sbseg`).sort();

    const faulty = new FaultInjectingObjectStore(w.store);
    const crashed = compactorOn(w, faulty);
    await crashed.claim();
    // The swap is applied; the process dies before it reads the answer.
    faulty.inject({ op: "put", kind: "dropped-after-write", key: w.manifestKey });
    await expect(crashed.compactLeveled({ force: true })).rejects.toBeInstanceOf(ObjectStoreError);

    const swapped = await manifestOf(w);
    expect(swapped.l0).toEqual([]);
    expect(swapped.levels).not.toBeNull();
    expect(await unreferenced(w)).toEqual(inputs);
    expect((await liveTitles(w.store, w.ws)).length).toBe(4);

    // The writer adopts the layout, and the next compactor goes on from it.
    await flushRounds(seq, "s", 1);
    const next = compactorOn(w);
    const ran = await next.compact({ force: true });
    expect([...ran.rows, ...ran.index].map((res) => res.status)).toEqual(["compacted", "compacted"]);
    expect((await next.sweepOrphans({ graceMs: 0 })).deleted.sort()).toEqual(inputs);
    expect(await unreferenced(w)).toEqual([]);
    expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
    expect((await liveTitles(w.store, w.ws)).length).toBe(5);
  });

  for (const kind of ["rows", "index"] as const) {
    test(`a ${kind} swap the store applied and then answered with a conflict keeps its outputs`, async () => {
      const w = workspace();
      const seq = sqlWriter(w);
      await flushRounds(seq, "r", 4);
      // A store client that retries a PUT whose first answer was lost: the retry fails its `If-Match`.
      let lose = false;
      const retrying = new FaultInjectingObjectStore(w.store);
      const innerPut = retrying.put.bind(retrying);
      retrying.put = async (key, value, options) => {
        const res = await innerPut(key, value, options);
        if (lose && key === w.manifestKey && res !== "conflict") {
          lose = false;
          return "conflict";
        }
        return res;
      };
      const compactor = compactorOn(w, retrying);
      await compactor.claim();
      lose = true;
      const results =
        kind === "rows" ? await compactor.compactLeveled({ force: true }) : await compactor.compactIndex({ force: true });
      expect(lose).toBe(false);
      expect(results.map((res) => res.status)).toEqual(["compacted"]);
      expect(results[0]!.outputs.length).toBeGreaterThan(0);
      // Everything the manifest names is there, and the inputs are gone.
      expect(await unreferenced(w)).toEqual([]);
      expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
      expect((await liveTitles(w.store, w.ws)).length).toBe(4);
    });
  }
});

describe("the sequencer's own compactor", () => {
  test("claims an epoch for its automatic compaction, and stands down when another compactor claims", async () => {
    const w = workspace();
    const metrics: SyncbaseMetricEvent[] = [];
    const seq = sqlWriter(w, { autoCompaction: { l0FanIn: 3 }, indexCompaction: { fanIn: 3 }, onMetric: (ev) => metrics.push(ev) });
    const compactionErrors = () => metrics.filter((m) => m.type === "reject" && m.reason?.startsWith("compaction_error"));
    expect(seq.compactorEpoch).toBeNull();
    await flushRounds(seq, "a", 2);
    expect((await manifestOf(w)).compactorEpoch).toBe(0);
    await flushRounds(seq, "b", 1);
    // The third consolidation made a compaction due: the sequencer claimed for it.
    expect(seq.compactorEpoch).toBe(1);
    const first = await manifestOf(w);
    expect(first).toMatchObject({ compactorEpoch: 1, l0: [] });
    expect(compactorEpochOfKey(first.levels as string)).toBe(1);
    expect(metrics.filter((m) => m.type === "compact")).toHaveLength(2);
    // Its manifest is current: the next consolidation swaps at once.
    expect(seq.manifestV2).toEqual(first);

    // A compactor elsewhere takes the workspace over.
    const external = compactorOn(w, w.store, { compaction: { l0FanIn: 3 }, indexCompaction: { fanIn: 3 } });
    expect(await external.claim()).toBe(2);
    await flushRounds(seq, "c", 3);
    // The sequencer found out when its compaction was due, and consolidation went on regardless.
    expect(compactionErrors().map((m) => m.reason)).toEqual([
      "compaction_error: Compactor fenced: manifest compactorEpoch is 2, this compactor runs under 1",
    ]);
    expect(seq.compactorEpoch).toBeNull();
    await flushRounds(seq, "d", 3);
    expect(compactionErrors()).toHaveLength(1);
    expect(await manifestOf(w)).toMatchObject({ compactorEpoch: 2, flushedSeq: 14 });
    expect((await manifestOf(w)).l0).toHaveLength(6);

    // The other compactor does the work, and the sequencer reads and writes over its layout.
    const ran = await external.compact();
    expect(ran.rows.map((res) => res.status)).toEqual(["compacted"]);
    expect(ran.index.length).toBeGreaterThan(0);
    await seq.commitBatch(entry(uniqueTag("e"), [{ op: "patch", model: "Issue", id: "a-1", fields: { title: "patched over the compacted row" } }], GROUPS));
    await seq.flushL0ToR2();
    expect(new Map(await liveTitles(w.store, w.ws)).get("a-1")).toBe("patched over the compacted row");
    expect((await liveTitles(w.store, w.ws)).length).toBe(9);
    expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);

    // Asking the sequencer to compact is a takeover in the other direction.
    const forced = await seq.compactLeveled({ force: true });
    expect(forced.map((res) => res.status)).toEqual(["compacted"]);
    expect(seq.compactorEpoch).toBe(3);
    await expect(external.compact()).rejects.toBeInstanceOf(CompactorFencedError);
    expect((await manifestOf(w)).compactorEpoch).toBe(3);
    expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
  });
});

describe("a compactor and the owners' schema version", () => {
  test("it migrates and reindexes to the owners' version, and refuses to run behind it", async () => {
    const w = workspace();
    await flushRounds(sqlWriter(w), "r", 3);
    // The owners move to version 2 (titles upper-cased); what was flushed before is still at version 1.
    const v2 = sqlWriter(w, { schemaVersion: 2, migrations: [upperTitles] });
    await v2.commitBatch(entry(uniqueTag("n"), [put("n-0", "written at v2")], GROUPS));
    await v2.flushL0ToR2();
    const before = await manifestOf(w);
    expect(before.schemaVersion).toBe(2);
    expect(before.l0.map((s) => s.schemaVersion)).toEqual([1, 1, 1, 2]);

    // A compactor of the old deploy would write version 2 rows as version 1.
    const behind = compactorOn(w, w.store, { schemaVersion: 1 });
    await expect(behind.compact({ force: true })).rejects.toThrow(/schema version 2, ahead of this compactor's 1/);
    expect(behind.fenced).toBe(false);
    expect(await manifestOf(w)).toEqual({ ...before, compactorEpoch: 1 });
    expect(await unreferenced(w)).toEqual([]);

    const compactor = compactorOn(w, w.store, { schemaVersion: 2, migrations: [upperTitles] });
    const ran = await compactor.compact();
    expect(ran.rows.map((res) => [res.status, res.migration, res.inputs.length])).toEqual([["compacted", true, 3]]);
    expect(ran.index.map((res) => [res.status, res.kind])).toEqual([["compacted", "reindex"]]);
    const after = await manifestOf(w);
    // Rewritten in place, in `l0` (user rows and `__sb_dedup` rows in segments of their own).
    expect(after.l0.length).toBeGreaterThanOrEqual(4);
    expect(after.l0.every((s) => s.schemaVersion === 2)).toBe(true);
    expect(await liveTitles(w.store, w.ws)).toEqual([
      ["n-0", "written at v2"],
      ["r-0", "MERGE INDEX 2"],
      ["r-1", "RUST RANGE 1"],
      ["r-2", "RUST RANGE 2"],
    ]);
    expect((await checkRoot(wasm, w.store, w.prefix, schema, 2)).report.exact).toBe(true);
    // The owner writes on over the migrated segments.
    await v2.commitBatch(entry(uniqueTag("n"), [{ op: "patch", model: "Issue", id: "r-1", fields: { title: "patched at v2" } }], GROUPS));
    await v2.flushL0ToR2();
    expect(new Map(await liveTitles(w.store, w.ws)).get("r-1")).toBe("patched at v2");
    expect((await checkRoot(wasm, w.store, w.prefix, schema, 2)).report.exact).toBe(true);
  });
});

describe("orphan sweeper and compactor epochs", () => {
  test("every object a claimed compactor writes carries its epoch, and consolidation's carry none", async () => {
    const w = workspace();
    const seq = sqlWriter(w);
    await flushRounds(seq, "r", 4);
    const consolidated = w.store.keys();
    expect(consolidated.filter((k) => compactorEpochOfKey(k) !== null)).toEqual([]);

    const compactor = compactorOn(w, w.store, { compactorEpoch: 7 });
    // A host that kept its epoch resumes under it without a swap; the manifest decides whether it still holds.
    await expect(compactor.compact({ force: true })).rejects.toMatchObject({ compactorEpoch: 7, manifestCompactorEpoch: 0 });
    for (let i = 0; i < 7; i++) await compactorOn(w).claim();
    const resumed = compactorOn(w, w.store, { compactorEpoch: 7 });
    await resumed.compact({ force: true });
    expect((await manifestOf(w)).compactorEpoch).toBe(7);
    const written = w.store.keys().filter((k) => !consolidated.includes(k));
    // Row segments (user rows, and `__sb_dedup` rows apart), their levels object, an index file and its levels object.
    expect(written.map((k) => [k.slice(w.prefix.length + 1).split("/")[0], compactorEpochOfKey(k)]).sort()).toEqual([
      ["index", 7],
      ["manifests", 7],
      ["manifests", 7],
      ["segments", 7],
      ["segments", 7],
    ]);
    expect(await unreferenced(w)).toEqual([]);

    expect(compactorEpochOfKey("workspaces/ws/segments/seg-l0-000004-s12-0mabc1234-0123456789ab.sbseg")).toBeNull();
    expect(compactorEpochOfKey("workspaces/ws_c9/segments/seg-l1-crashed-0000.sbseg")).toBeNull();
    expect(compactorEpochOfKey("workspaces/ws/manifests/0mabc1234-0123456789ab_c12-l2.json")).toBe(12);
  });

  test("the grace period still protects a fenced compactor's objects, and unstamped orphans go as before", async () => {
    const w = workspace();
    await flushRounds(sqlWriter(w), "r", 2);
    const compactor = compactorOn(w);
    await compactor.claim();
    const stamped = `${w.prefix}/segments/seg-l1-0mabc1234-0123456789ab_c1-0000.sbseg`;
    const older = `${w.prefix}/index/idx-t1-0mabc1234-0123456789ab_c0-0.sbidx`;
    const plain = `${w.prefix}/segments/seg-l1-crashed-0000.sbseg`;
    for (const key of [stamped, plain]) await w.store.put(key, "debris");

    expect((await sweepOrphans(w.store, w.prefix)).deleted).toEqual([]);
    expect((await sweepOrphans(w.store, w.prefix, { graceMs: 0 })).deleted).toEqual([plain]);
    // A compactor that does not hold the manifest's epoch is no better placed than anyone.
    expect((await sweepOrphans(w.store, w.prefix, { graceMs: 0, compactorEpoch: 0 })).deleted).toEqual([]);
    expect((await sweepOrphans(w.store, w.prefix, { graceMs: 0, compactorEpoch: 2 })).deleted).toEqual([]);

    await compactorOn(w).claim();
    await w.store.put(older, "debris");
    expect((await sweepOrphans(w.store, w.prefix)).deleted).toEqual([]);
    expect((await sweepOrphans(w.store, w.prefix, { graceMs: 60_000, nowMs: Date.now() + 120_000 })).deleted.sort()).toEqual([older, stamped].sort());
  });
});

describe("checkpoints under compactor epochs", () => {
  const KEPT = { checkpointLifetimeMs: DEFAULT_CHECKPOINT_LIFETIME_MS };
  const afterExpiry = () => Date.now() + DEFAULT_CHECKPOINT_LIFETIME_MS + 60_000;

  /** The manifest's checkpoint entries with the key of their object and the keys they pin. */
  async function checkpointsOf(w: Workspace) {
    const manifest = await manifestOf(w);
    const entries = manifest.checkpoints ?? [];
    return {
      manifest,
      entries,
      objects: entries.map((cp) => checkpointObjectKey(w.prefix, cp.id)),
      pinned: [...(await checkpointPinnedKeys(w.store, w.prefix, entries))].sort(),
    };
  }

  test("a claimed compactor pins what its steps replace under its epoch, and its sweep reclaims without touching compactorEpoch", async () => {
    const w = workspace();
    await flushRounds(sqlWriter(w), "r", 4);
    const before = await manifestOf(w);
    const namedBefore = await manifestObjectKeys(w.store, w.prefix, before);

    const compactor = compactorOn(w, w.store, KEPT);
    const ran = await compactor.compact({ force: true });
    expect([...ran.rows, ...ran.index].map((res) => res.status)).toEqual(["compacted", "compacted"]);

    // The row and the index step landed within one bucket: they share one entry, written under the epoch.
    const kept = await checkpointsOf(w);
    expect(kept.manifest.compactorEpoch).toBe(1);
    expect(kept.entries).toHaveLength(1);
    expect(kept.objects.map(compactorEpochOfKey)).toEqual([1]);
    const namedAfter = await manifestObjectKeys(w.store, w.prefix, kept.manifest);
    const replaced = [...namedBefore].filter((k) => !namedAfter.has(k)).sort();
    expect(replaced.length).toBeGreaterThan(0);
    expect(kept.pinned).toEqual(replaced);
    expect([...ran.rows, ...ran.index].flatMap((res) => res.pinnedKeys).sort()).toEqual(replaced);
    expect(await unreferenced(w)).toEqual([...kept.objects, ...replaced].sort());

    // Before the expiry neither the compactor nor anyone else removes a thing.
    for (const sweep of [() => compactor.sweepOrphans({ graceMs: 0 }), () => sweepOrphans(w.store, w.prefix, { graceMs: 0 })]) {
      expect(await sweep()).toMatchObject({ deleted: [], expiredCheckpoints: [] });
    }
    const swept = await compactor.sweepOrphans({ graceMs: 0, nowMs: afterExpiry() });
    expect(swept.expiredCheckpoints).toEqual(kept.entries.map((cp) => cp.id));
    expect(swept.deleted.sort()).toEqual([...kept.objects, ...replaced].sort());
    // The swap that dropped the entry changed nothing else.
    const { checkpoints: _dropped, ...rest } = kept.manifest;
    expect(await manifestOf(w)).toEqual(rest);
    expect(await unreferenced(w)).toEqual([]);
    expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
    expect((await liveTitles(w.store, w.ws)).length).toBe(4);
    // The compactor still holds its epoch.
    expect((await compactor.compact()).rows).toEqual([]);
  });

  for (const kind of ["rows", "index"] as const) {
    test(`a ${kind} step fenced at its swap removes its own checkpoint object and leaves the new compactor's checkpoint alone`, async () => {
      const w = workspace();
      await flushRounds(sqlWriter(w), "r", 4);

      const hooked = hookedStore(w);
      const stale = compactorOn(w, hooked.store, KEPT);
      expect(await stale.claim()).toBe(1);
      const paused = pauseAtSwap(hooked);
      const run = kind === "rows" ? stale.compactLeveled({ force: true }) : stale.compactIndex({ force: true });
      const outcome = run.then(
        () => null,
        (err: unknown) => err,
      );
      await paused.reached;
      // The step wrote its checkpoint object ahead of the swap; to anyone else it is in flight.
      const uploaded = w.store.keys().filter((k) => compactorEpochOfKey(k) === 1);
      expect(uploaded.filter((k) => k.includes("/manifests/ckpt-"))).toHaveLength(1);
      expect((await sweepOrphans(w.store, w.prefix, { graceMs: 0, nowMs: afterExpiry() })).deleted).toEqual([]);

      // Another compactor claims and compacts: its checkpoint is live.
      const current = compactorOn(w, w.store, KEPT);
      const done = await current.compact({ force: true });
      expect([...done.rows, ...done.index].map((res) => res.status)).toEqual(["compacted", "compacted"]);
      const live = await checkpointsOf(w);
      expect(live.entries).toHaveLength(1);
      expect(live.objects.map(compactorEpochOfKey)).toEqual([2]);
      expect(live.pinned.length).toBeGreaterThan(0);

      paused.release();
      expect(await outcome).toMatchObject({ compactorEpoch: 1, manifestCompactorEpoch: 2 });
      expect(await outcome).toBeInstanceOf(CompactorFencedError);
      // Nothing of the fenced step is left, and nothing of the live checkpoint is gone.
      expect(w.store.keys().filter((k) => compactorEpochOfKey(k) === 1)).toEqual([]);
      expect(await checkpointsOf(w)).toEqual(live);
      expect(w.store.keys()).toEqual(expect.arrayContaining([...live.objects, ...live.pinned]));

      // Past the expiry the fenced compactor still removes no checkpoint, under its class or its epoch.
      await expect(stale.sweepOrphans({ graceMs: 0, nowMs: afterExpiry() })).rejects.toBeInstanceOf(CompactorFencedError);
      expect(
        await sweepOrphans(w.store, w.prefix, { graceMs: 0, nowMs: afterExpiry(), compactorEpoch: 1 }),
      ).toMatchObject({ deleted: [], expiredCheckpoints: [] });
      expect(await checkpointsOf(w)).toEqual(live);
      expect(w.store.keys()).toEqual(expect.arrayContaining([...live.objects, ...live.pinned]));

      // The compactor the manifest names does.
      const swept = await current.sweepOrphans({ graceMs: 0, nowMs: afterExpiry() });
      expect(swept.expiredCheckpoints).toEqual(live.entries.map((cp) => cp.id));
      expect(swept.deleted.sort()).toEqual([...live.objects, ...live.pinned].sort());
      expect(await unreferenced(w)).toEqual([]);
      expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
      expect((await liveTitles(w.store, w.ws)).length).toBe(4);
    });
  }

  // "migration" and "emptied index" are the steps that write no levels object to recognise their swap by.
  for (const kind of ["rows", "index", "migration", "emptied index"] as const) {
    test(`a ${kind} swap the store applied and then answered with a conflict keeps its checkpoint and what it pins`, async () => {
      const w = workspace();
      const seq = sqlWriter(w);
      await flushRounds(seq, "r", 4);
      const migrating = kind === "migration";
      const indexStep = kind === "index" || kind === "emptied index";
      if (kind === "emptied index") {
        // Every document is deleted: the merge of the runs writes no file.
        await seq.commitBatch(
          entry(uniqueTag("d"), [0, 1, 2, 3].map((i) => ({ op: "delete" as const, model: "Issue", id: `r-${i}` })), GROUPS),
        );
        await seq.flushL0ToR2();
      }
      if (migrating) {
        // The owners moved to version 2; the segments flushed so far are rewritten in place, without a levels object.
        const v2 = sqlWriter(w, { schemaVersion: 2, migrations: [upperTitles] });
        await v2.commitBatch(entry(uniqueTag("n"), [put("n-0", "written at v2")], GROUPS));
        await v2.flushL0ToR2();
      }
      const namedBefore = await manifestObjectKeys(w.store, w.prefix, await manifestOf(w));

      // A store client that retries a PUT whose first answer was lost: the retry fails its `If-Match`.
      let lose = false;
      const retrying = new FaultInjectingObjectStore(w.store);
      const innerPut = retrying.put.bind(retrying);
      retrying.put = async (key, value, options) => {
        const res = await innerPut(key, value, options);
        if (lose && key === w.manifestKey && res !== "conflict") {
          lose = false;
          return "conflict";
        }
        return res;
      };
      const compactor = compactorOn(w, retrying, { ...KEPT, ...(migrating ? { schemaVersion: 2, migrations: [upperTitles] } : {}) });
      await compactor.claim();
      lose = true;
      // One step: the l0 compaction that would follow a migration replaces the migration's outputs in turn.
      const results = indexStep
        ? await compactor.compactIndex({ force: true, maxRounds: 1 })
        : await compactor.compactLeveled({ force: !migrating, maxRounds: 1 });
      expect(lose).toBe(false);
      expect(results).toHaveLength(1);
      expect(results[0]).toMatchObject({ status: "compacted", ...(indexStep ? {} : { migration: migrating }) });
      if (kind === "emptied index") expect(results[0]!.outputs).toEqual([]);

      const kept = await checkpointsOf(w);
      expect(kept.entries).toHaveLength(1);
      const namedAfter = await manifestObjectKeys(w.store, w.prefix, kept.manifest);
      const replaced = [...namedBefore].filter((k) => !namedAfter.has(k)).sort();
      expect(replaced.length).toBeGreaterThan(0);
      expect(kept.pinned).toEqual(replaced);
      expect(results[0]!.pinnedKeys.sort()).toEqual(replaced);
      // The checkpoint object, everything it pins and everything the manifest names are there.
      expect(await unreferenced(w)).toEqual([...kept.objects, ...replaced].sort());
      expect(w.store.keys()).toEqual(expect.arrayContaining([...kept.objects, ...replaced, ...namedAfter]));
      expect((await liveTitles(w.store, w.ws)).length).toBe(migrating ? 5 : kind === "emptied index" ? 0 : 4);
      // (After a migration the index is exact again once the reindex that follows it ran.)
      if (!migrating) expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
    });
  }

  test("a step that gives its swap up deletes its checkpoint object unless the latest manifest lists the entry", async () => {
    const w = workspace();
    const replaced = [`${w.prefix}/segments/seg-l0-replaced.sbseg`];
    const objectsOf = () => w.store.keys().filter((k) => k.includes("/manifests/ckpt-"));

    const lost = new CompactionCheckpoint(w.store, w.prefix, replaced, { compactorEpoch: 3 });
    const [entry1] = await lost.apply([]);
    expect(objectsOf()).toEqual([checkpointObjectKey(w.prefix, entry1!.id)]);
    expect(compactorEpochOfKey(objectsOf()[0]!)).toBe(3);
    expect(lost.appliedIn([])).toBe(false);
    await lost.aborted([]);
    expect(objectsOf()).toEqual([]);

    // The manifest the step lost to lists the entry: the swap was applied, and the object is what readers resolve.
    const applied = new CompactionCheckpoint(w.store, w.prefix, replaced, { compactorEpoch: 3 });
    const [entry2] = await applied.apply([]);
    expect(applied.appliedIn([entry2!])).toBe(true);
    await applied.aborted([entry2!]);
    expect(objectsOf()).toEqual([checkpointObjectKey(w.prefix, entry2!.id)]);
    expect([...(await checkpointPinnedKeys(w.store, w.prefix, [entry2!]))]).toEqual(replaced);
  });
});

describe("resumable streaming compaction slices", () => {
  test("row compaction pauses across slices, survives host restarts, and rebases concurrent writes", async () => {
    const w = workspace();
    const seq = sqlWriter(w);
    const pad = "x".repeat(300);

    // Build L1 + L0 segments large enough to split into >= 4 output segments under a small cap.
    const batch1 = [];
    for (let i = 0; i < 60; i++) {
      batch1.push(put(`i-${String(i).padStart(3, "0")}`, `v1-${i}-${pad}`, "team:a"));
    }
    await seq.commitBatch(entry("b1", batch1, GROUPS));
    await seq.flushL0ToR2();

    const batch2 = [];
    for (let i = 0; i < 60; i += 2) {
      batch2.push(put(`i-${String(i).padStart(3, "0")}`, `v2-${i}-${pad}`, "team:a"));
    }
    await seq.commitBatch(entry("b2", batch2, GROUPS));
    await seq.flushL0ToR2();

    const maxSegmentBytes = 8 * 1024;
    let checkpoint: CompactionSliceCheckpoint | null = null;
    let slices = 0;
    let concurrentWrites = 0;

    for (let guard = 0; guard < 20; guard++) {
      // Fresh compactor instance on every slice, simulating a Durable Object eviction between alarms.
      const compactor = compactorOn(w, w.store, {
        compaction: { maxSegmentBytes, l0FanIn: 2, tombstoneRetentionMs: 0 },
      });
      const res = await compactor.compactStep({
        force: !checkpoint,
        slice: { maxOutputs: 1 },
        ...(checkpoint ? { resume: JSON.parse(JSON.stringify(checkpoint)) as CompactionSliceCheckpoint } : {}),
      });
      slices++;
      if (res.status === "in_progress") {
        expect(res.kind).toBe("rows");
        expect(res.checkpoint?.kind).toBe("rows");
        checkpoint = res.checkpoint;
        // Land a concurrent live write + flush between slices to verify rebasing across slices.
        concurrentWrites++;
        await seq.commitBatch(entry(`live-${concurrentWrites}`, [put(`live-${concurrentWrites}`, `live-title-${concurrentWrites}`, "team:a")], GROUPS));
        await seq.flushL0ToR2();
        continue;
      }
      expect(res.status).toBe("compacted");
      expect(res.kind).toBe("rows");
      expect(res.checkpoint).toBeNull();
      expect(res.rows!.outputs.length).toBeGreaterThanOrEqual(3);
      for (const seg of res.rows!.outputs) {
        if (seg.rowCount > 1) expect(seg.byteSize).toBeLessThanOrEqual(maxSegmentBytes);
      }
      checkpoint = null;
      break;
    }

    expect(checkpoint).toBeNull();
    expect(slices).toBeGreaterThanOrEqual(3);
    expect(concurrentWrites).toBeGreaterThanOrEqual(2);

    // Every original row (merged) plus every concurrent live write is present, with zero leaked objects.
    const titles = new Map(await liveTitles(w.store, w.ws));
    expect(titles.size).toBe(60 + concurrentWrites);
    expect(titles.get("i-000")).toBe(`v2-0-${pad}`);
    expect(titles.get("i-001")).toBe(`v1-1-${pad}`);
    for (let k = 1; k <= concurrentWrites; k++) {
      expect(titles.get(`live-${k}`)).toBe(`live-title-${k}`);
    }
    expect(await unreferenced(w)).toEqual([]);
  });

  test("index compaction pauses across slices, survives host restarts, and keeps index invariants under live writes", async () => {
    const w = workspace();
    const seq = sqlWriter(w);

    // Write 4 flushes with distinct terms so an index merge produces multiple files under a small file cap.
    for (let flush = 0; flush < 4; flush++) {
      const muts = [];
      for (let i = 0; i < 30; i++) {
        const id = `doc-${flush}-${String(i).padStart(2, "0")}`;
        muts.push({
          op: "put" as const,
          model: "Issue",
          id,
          fields: {
            title: `alpha${flush} beta${i} gamma${flush * 30 + i} term${i % 7}`,
            body: `bodyword${flush}_${i} commonterm delta${i % 11}`,
            votes: i,
            teamId: i % 2 === 0 ? "a" : "b",
          },
          syncGroups: [i % 2 === 0 ? "team:a" : "team:b"],
        });
      }
      await seq.commitBatch(entry(`idx-${flush}`, muts, GROUPS));
      await seq.flushL0ToR2();
    }

    // Compact rows first so `compactStep` runs the index merge.
    await compactorOn(w, w.store).compactLeveled({ force: true });

    const maxFileBytes = 2048;
    let checkpoint: CompactionSliceCheckpoint | null = null;
    let slices = 0;
    let liveUpdates = 0;

    for (let guard = 0; guard < 30; guard++) {
      const compactor = compactorOn(w, w.store, {
        indexCompaction: { fanIn: 4, maxFileBytes },
      });
      const res = await compactor.compactStep({
        slice: { maxOutputs: 1 },
        ...(checkpoint ? { resume: JSON.parse(JSON.stringify(checkpoint)) as CompactionSliceCheckpoint } : {}),
      });
      slices++;
      if (res.status === "in_progress") {
        expect(res.kind).toBe("index");
        expect(res.checkpoint?.kind).toBe("index");
        checkpoint = res.checkpoint;
        // Supersede an existing document between index slices to verify dead-count rebasing.
        liveUpdates++;
        await seq.commitBatch(
          entry(
            `idx-live-${liveUpdates}`,
            [put(`doc-0-${String(liveUpdates).padStart(2, "0")}`, `updated-live-${liveUpdates}`, "team:a")],
            GROUPS,
          ),
        );
        await seq.flushL0ToR2();
        continue;
      }
      expect(res.status).toBe("compacted");
      expect(res.kind).toBe("index");
      expect(res.checkpoint).toBeNull();
      expect(res.index!.outputs.length).toBeGreaterThanOrEqual(2);
      checkpoint = null;
      break;
    }

    expect(checkpoint).toBeNull();
    expect(slices).toBeGreaterThanOrEqual(2);
    expect(liveUpdates).toBeGreaterThanOrEqual(1);
    expect(await unreferenced(w)).toEqual([]);
    expect((await checkRoot(wasm, w.store, w.prefix, schema, 1)).report.exact).toBe(true);
  });

  test("a paused slice checkpoint is fenced and its uploaded outputs are deleted when another compactor claims", async () => {
    const w = workspace();
    const seq = sqlWriter(w);
    const pad = "y".repeat(300);
    const muts = [];
    for (let i = 0; i < 40; i++) {
      muts.push(put(`f-${String(i).padStart(3, "0")}`, `t-${i}-${pad}`, "team:a"));
    }
    await seq.commitBatch(entry("fence", muts, GROUPS));
    await seq.flushL0ToR2();

    const first = compactorOn(w, w.store, { compaction: { maxSegmentBytes: 4 * 1024 } });
    const paused = await first.compactStep({ force: true, slice: { maxOutputs: 1 } });
    expect(paused.status).toBe("in_progress");
    const cp = paused.checkpoint!;
    expect(cp.uploadedKeys.length).toBe(1);
    expect(w.store.keys()).toContain(cp.uploadedKeys[0]!);

    // Another compactor claims a higher epoch while the first is paused.
    const rival = compactorOn(w, w.store);
    await rival.claim();

    // Resuming the stale checkpoint on a fresh host detects fencing and deletes the uploaded slice output.
    const resumed = compactorOn(w, w.store, { compaction: { maxSegmentBytes: 4 * 1024 } });
    await expect(resumed.compactStep({ resume: cp, slice: { maxOutputs: 1 } })).rejects.toBeInstanceOf(CompactorFencedError);
    expect(w.store.keys()).not.toContain(cp.uploadedKeys[0]!);
    expect(await unreferenced(w)).toEqual([]);
  });
});
