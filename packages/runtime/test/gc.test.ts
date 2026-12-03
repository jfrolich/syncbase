/**
 * Per-resource garbage collection policies and the standalone runner
 * (`runGc`) over one object store. The sweeps themselves are tested next to
 * their modules.
 */

import { describe, expect, test } from "bun:test";
import { ObjectEpochWalStore, epochWalKey } from "../src/epoch-wal.ts";
import {
  DEFAULT_GC_POLICIES,
  DEFAULT_WAL_SEAL_MIN_AGE_MS,
  GC_RESOURCES,
  type GcReport,
  type GcResource,
  gcSchedule,
  listWorkspaceKeys,
  resolveGcPolicies,
  runGc,
} from "../src/gc.ts";
import { nodeLeaseKey } from "../src/host-adapters.ts";
import { ObjectManifestStore } from "../src/manifest-v2.ts";
import { FaultInjectingObjectStore, MemoryObjectStore, type ObjectStoreLike } from "../src/object-store.ts";
import { emptyManifestIndex } from "../src/search-index.ts";
import { mkBatch } from "./wal-test-helpers.ts";

const DAY = 24 * 60 * 60_000;
const WS_A = "workspaces/a";
const WS_B = "workspaces/b";

/** A manifest that names nothing, so every object under `segments/`, `index/` and `manifests/` is an orphan. */
async function emptyManifest(store: ObjectStoreLike, prefix: string, epoch: number): Promise<void> {
  await new ObjectManifestStore(store, prefix).swap(null, {
    formatVersion: 3,
    index: emptyManifestIndex(),
    epoch,
    compactorEpoch: 0,
    flushedSeq: 0,
    l0: [],
    levels: null,
    tombstoneWatermark: 0,
    schemaVersion: 1,
  });
}

const orphans = (prefix: string) => ({
  segment: `${prefix}/segments/seg-crashed.sbseg`,
  levels: `${prefix}/manifests/0crashed00-abc.json`,
  indexFile: `${prefix}/index/idx-t1-crashed-0000.sbidx`,
  indexLevels: `${prefix}/manifests/idx-0crashed00-abc.json`,
});

/**
 * Two workspaces with one orphan of every kind, workspace `a` with an epoch
 * WAL at manifest epoch 2 (epoch 1 sealed and consolidated), and under
 * `nodes/` a live lease and one that expired at t=1.
 */
async function scenario() {
  const store = new MemoryObjectStore();
  await emptyManifest(store, WS_A, 2);
  await emptyManifest(store, WS_B, 1);
  for (const prefix of [WS_A, WS_B]) {
    for (const key of Object.values(orphans(prefix))) await store.put(key, "debris");
  }
  const first = new ObjectEpochWalStore(store, WS_A, { now: () => 1_000 });
  await first.append(1, 1, mkBatch("a-1", 1));
  await new ObjectEpochWalStore(store, WS_A).recover(2, 1, 0); // seals epoch 1 at slot 2
  await store.put(nodeLeaseKey("live"), JSON.stringify({ nodeId: "live", ownerUrl: "http://live", expiresAt: 9e15 }));
  await store.put(nodeLeaseKey("gone"), JSON.stringify({ nodeId: "gone", ownerUrl: "http://gone", expiresAt: 1 }));
  return store;
}

const walData = epochWalKey(WS_A, 1, 1);
const walSeal = epochWalKey(WS_A, 1, 2);

function expectReport(report: GcReport, expected: Partial<Record<GcResource, Partial<GcReport["resources"][GcResource]>>>) {
  const sorted = (keys: string[]) => keys.slice().sort();
  for (const resource of GC_RESOURCES) {
    expect(sorted(report.resources[resource].deleted), `${resource}.deleted`).toEqual(sorted(expected[resource]?.deleted ?? []));
    expect(sorted(report.resources[resource].wouldDelete), `${resource}.wouldDelete`).toEqual(
      sorted(expected[resource]?.wouldDelete ?? []),
    );
  }
}

describe("resolveGcPolicies", () => {
  test("defaults: every resource is swept for real after 10 minutes, WAL seals are a dry run after 7 days", () => {
    const policies = resolveGcPolicies();
    expect(policies).toEqual(DEFAULT_GC_POLICIES);
    for (const resource of GC_RESOURCES.filter((r) => r !== "walSeals")) {
      expect(policies[resource]).toEqual({ enabled: true, minAgeMs: 600_000, intervalMs: 60_000, dryRun: false });
    }
    expect(policies.walSeals).toEqual({ enabled: true, minAgeMs: 7 * DAY, intervalMs: 60_000, dryRun: true });
    expect(DEFAULT_WAL_SEAL_MIN_AGE_MS).toBe(7 * DAY);
  });

  test("a resource's own setting wins over the blanket one, and neither blanket minAgeMs nor dryRun: false reaches walSeals", () => {
    const policies = resolveGcPolicies(
      { index: { minAgeMs: 5, enabled: false }, wal: { intervalMs: 0, dryRun: true } },
      { intervalMs: 30_000, minAgeMs: 0, dryRun: false },
    );
    expect(policies.segments).toEqual({ enabled: true, minAgeMs: 0, intervalMs: 30_000, dryRun: false });
    expect(policies.index).toEqual({ enabled: false, minAgeMs: 5, intervalMs: 30_000, dryRun: false });
    expect(policies.wal).toEqual({ enabled: true, minAgeMs: 0, intervalMs: 0, dryRun: true });
    expect(policies.walSeals).toEqual({ enabled: true, minAgeMs: 7 * DAY, intervalMs: 30_000, dryRun: true });

    // Only its own policy turns seal deletion on, or shortens its age.
    expect(resolveGcPolicies({ walSeals: { dryRun: false, minAgeMs: DAY } }).walSeals).toMatchObject({ dryRun: false, minAgeMs: DAY });
    // A blanket dry run covers everything, a seal policy that deletes included.
    const opted = resolveGcPolicies({ walSeals: { dryRun: false } });
    expect(Object.values(resolveGcPolicies({}, { dryRun: true }, opted)).every((p) => p.dryRun)).toBe(true);
    // Settings for one pass go on top of resolved policies: its blanket ones replace what each
    // resource was configured with (`runGc({ graceMs: 0 })` on a server), except for the seals.
    const pass = resolveGcPolicies({ segments: { dryRun: true } }, { minAgeMs: 7 }, policies);
    expect(pass.index).toEqual({ enabled: false, minAgeMs: 7, intervalMs: 30_000, dryRun: false });
    expect(pass.segments).toMatchObject({ minAgeMs: 7, dryRun: true });
    expect(pass.walSeals).toEqual(policies.walSeals);
  });

  test("a misspelled resource or field is an error, not a silently ignored override", () => {
    expect(() => resolveGcPolicies({ walSeal: { dryRun: false } } as never)).toThrow('unknown resource "walSeal"');
    expect(() => resolveGcPolicies({ walSeals: { dryrun: false } } as never)).toThrow('unknown field "walSeals.dryrun"');
    expect(() => resolveGcPolicies({ wal: { minAgeMs: Number.NaN } })).toThrow("wal.minAgeMs must be a number");
    expect(resolveGcPolicies({ wal: { minAgeMs: -5 } }).wal.minAgeMs).toBe(0);
  });

  test("gcSchedule: one timer per interval, for the enabled resources swept on a timer", () => {
    expect(gcSchedule(resolveGcPolicies())).toEqual([{ intervalMs: 60_000, resources: [...GC_RESOURCES] }]);
    expect(gcSchedule(resolveGcPolicies({}, { intervalMs: 0 }))).toEqual([]);
    expect(
      gcSchedule(
        resolveGcPolicies({
          walSeals: { intervalMs: 3_600_000 },
          index: { intervalMs: 5_000 },
          manifests: { intervalMs: 5_000 },
          wal: { enabled: false },
          expiredLeases: { intervalMs: 0 },
        }),
      ),
    ).toEqual([
      { intervalMs: 5_000, resources: ["manifests", "index"] },
      { intervalMs: 60_000, resources: ["segments", "deadNodeBundles"] },
      { intervalMs: 3_600_000, resources: ["walSeals"] },
    ]);
  });
});

describe("runGc", () => {
  test("finds every workspace by its manifest", async () => {
    const store = await scenario();
    await emptyManifest(store, "7f/workspaces/hashed/partitions/p1", 0);
    expect(await listWorkspaceKeys(store)).toEqual(["7f/workspaces/hashed/partitions/p1", WS_A, WS_B]);
    expect(await listWorkspaceKeys(store, "workspaces/")).toEqual([WS_A, WS_B]);
  });

  test("a dry run reports the keys of every resource and leaves the store as it was", async () => {
    const store = await scenario();
    const before = store.keys().sort();
    const a = orphans(WS_A);
    const b = orphans(WS_B);
    const report = await runGc(store, { walMode: "epoch", dryRun: true, minAgeMs: 0, gc: { walSeals: { minAgeMs: 0 } } });
    expect(report.errors).toEqual([]);
    expectReport(report, {
      segments: { wouldDelete: [a.segment, b.segment] },
      manifests: { wouldDelete: [a.levels, b.levels] },
      // The index owns its files and its levels objects under `manifests/`.
      index: { wouldDelete: [a.indexFile, a.indexLevels, b.indexFile, b.indexLevels] },
      wal: { wouldDelete: [walData] },
      walSeals: { wouldDelete: [walSeal] },
      expiredLeases: { wouldDelete: [nodeLeaseKey("gone")] },
    });
    expect(store.keys().sort()).toEqual(before);
  });

  test("each resource goes by its own minAgeMs, enabled and dryRun; seals stay until their own policy deletes them", async () => {
    const store = await scenario();
    const a = orphans(WS_A);
    const b = orphans(WS_B);
    // Everything was written just now. One hour later:
    const nowMs = Date.now() + 3_600_000;
    const report = await runGc(store, {
      walMode: "epoch",
      nowMs,
      minAgeMs: 60_000,
      gc: {
        manifests: { minAgeMs: 2 * 3_600_000 }, // too young
        index: { enabled: false },
        wal: { dryRun: true },
      },
    });
    expect(report.errors).toEqual([]);
    expectReport(report, {
      segments: { deleted: [a.segment, b.segment] },
      wal: { wouldDelete: [walData] },
      expiredLeases: { deleted: [nodeLeaseKey("gone")] },
    });
    for (const key of [a.levels, a.indexFile, a.indexLevels, b.indexLevels, walData, walSeal, nodeLeaseKey("live")]) {
      expect(await store.head(key), key).not.toBeNull();
    }
    expect(await store.head(a.segment)).toBeNull();

    // A real sweep of everything: the seal is only 1 hour old, and a dry run by default.
    const swept = await runGc(store, { walMode: "epoch", nowMs, minAgeMs: 0 });
    expectReport(swept, {
      manifests: { deleted: [a.levels, b.levels] },
      index: { deleted: [a.indexFile, a.indexLevels, b.indexFile, b.indexLevels] },
      wal: { deleted: [walData] },
    });
    expect(await store.head(walSeal)).not.toBeNull();
    // Eight days on it is old enough to be reported, and still there.
    const later = { walMode: "epoch" as const, nowMs: nowMs + 8 * DAY };
    expectReport(await runGc(store, later), { walSeals: { wouldDelete: [walSeal] } });
    expect(await store.head(walSeal)).not.toBeNull();
    // `dryRun: false` for everything does not reach the seals.
    expectReport(await runGc(store, { ...later, dryRun: false }), { walSeals: { wouldDelete: [walSeal] } });
    // Its own policy does.
    expectReport(await runGc(store, { ...later, gc: { walSeals: { dryRun: false } } }), { walSeals: { deleted: [walSeal] } });
    expect(store.keys().sort()).toEqual([nodeLeaseKey("live"), `${WS_A}/manifest.json`, `${WS_B}/manifest.json`].sort());
  });

  test("`resources` and `workspaceKeys` narrow the sweep; without a WAL mode only the manifest's objects are judged", async () => {
    const store = await scenario();
    const a = orphans(WS_A);
    const b = orphans(WS_B);
    const noWal = await runGc(store, { minAgeMs: 0, dryRun: true, gc: { walSeals: { minAgeMs: 0 } } });
    expectReport(noWal, {
      segments: { wouldDelete: [a.segment, b.segment] },
      manifests: { wouldDelete: [a.levels, b.levels] },
      index: { wouldDelete: [a.indexFile, a.indexLevels, b.indexFile, b.indexLevels] },
    });

    const narrow = await runGc(store, { walMode: "epoch", minAgeMs: 0, resources: ["index", "expiredLeases"], workspaceKeys: [WS_B] });
    expectReport(narrow, {
      index: { deleted: [b.indexFile, b.indexLevels] },
      expiredLeases: { deleted: [nodeLeaseKey("gone")] },
    });
    expect(await store.head(a.indexFile)).not.toBeNull();
    expect(await store.head(b.segment)).not.toBeNull();
  });

  test("a sweep that fails is reported with its scope, and the others still run", async () => {
    const inner = await scenario();
    const store = new FaultInjectingObjectStore(inner);
    store.inject({ op: "get", kind: "timeout", key: new RegExp(`^${WS_A}/manifest\\.json$`), times: 1 });
    const report = await runGc(store, { walMode: "epoch", minAgeMs: 0 });
    expect(report.errors.map((e) => e.scope)).toEqual([WS_A]);
    expect(report.resources.segments.deleted).toEqual([orphans(WS_B).segment]);
    expect(report.resources.expiredLeases.deleted).toEqual([nodeLeaseKey("gone")]);
    expect(await inner.head(orphans(WS_A).segment)).not.toBeNull();
  });
});
