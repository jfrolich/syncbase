/**
 * RFC 0002 Phase 5: 3-replica cluster tests for `walMode: "follower"`,
 * NodeFollowerFileSystem, GC policies, and default single-replica behavior.
 */

import { describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { SyncedStore, WebSocketSyncTransport } from "@syncbase/client";
import { transportStore } from "../../client/test/transport-store.ts";
import {
  type ManifestV2,
  type OwnershipRecord,
  type SyncbaseMetricEvent,
  emptyGcReport,
  workspaceStoragePrefix,
} from "@syncbase/runtime";
import {
  type ClusterGcResult,
  type ClusterServerOptions,
  type ClusterSyncbaseServer,
  DiskSegmentBlockCache,
  FileSystemObjectStore,
  NodeFollowerFileSystem,
  createClusterSyncbaseServer,
} from "../src/index.ts";
import {
  GROUPS,
  Memo,
  authenticate,
  defineClusterModeSuite,
  registerClusterCleanup,
  settled,
  texts,
  until,
  write,
} from "./cluster-suite.ts";
import { rid } from "../../client/test/rid.ts";

registerClusterCleanup();

describe("NodeFollowerFileSystem", () => {
  test("appends with fsync, lists, reads back and removes", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-followerfs-"));
    try {
      const fs = new NodeFollowerFileSystem();
      const file = path.join(dir, "node-a", "0000000001.log");
      expect(await fs.read(file)).toBeNull();
      expect(await fs.list(path.join(dir, "node-a"))).toEqual([]);
      await fs.append(file, "one\n");
      await fs.append(file, "two\n");
      expect(fs.fsyncCount).toBe(2);
      expect(await fs.read(file)).toBe("one\ntwo\n");
      expect(await fs.list(path.join(dir, "node-a"))).toEqual(["0000000001.log"]);
      await fs.writeAtomic(path.join(dir, "node-a", "state.json"), "{}");
      expect((await fs.list(path.join(dir, "node-a"))).sort()).toEqual(["0000000001.log", "state.json"]);
      await fs.remove(file);
      await fs.remove(file); // idempotent
      expect(await fs.read(file)).toBeNull();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

defineClusterModeSuite("follower");

describe("garbage collection policies", () => {
  test("gcIntervalMs and gcGraceMs stay the defaults of every resource, gc overrides them one by one, and each interval has its timer", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-cluster-gc-"));
    const store = new FileSystemObjectStore(path.join(dir, "bucket"));
    const servers: ClusterSyncbaseServer[] = [];
    const clients: SyncedStore[] = [];
    const start = async (overrides: Partial<ClusterServerOptions>) => {
      const server = await createClusterSyncbaseServer({
        models: [Memo],
        objectStore: store,
        dataDir: path.join(dir, `data-${servers.length}`),
        authenticate,
        port: 0,
        idleEvictMs: 0,
        ...overrides,
      });
      servers.push(server);
      return server;
    };
    const week = 7 * 24 * 3_600_000;
    try {
      // Nothing given: as before, plus the seals as a dry run.
      const plain = await start({});
      for (const resource of ["segments", "manifests", "index", "wal", "deadNodeBundles", "expiredLeases"] as const) {
        expect(plain.gcPolicies[resource]).toEqual({ enabled: true, minAgeMs: 600_000, intervalMs: 60_000, dryRun: false });
      }
      expect(plain.gcPolicies.walSeals).toEqual({ enabled: true, minAgeMs: week, intervalMs: 60_000, dryRun: true });
      await plain.stop({ release: true });

      // The two old options still set every resource (but never the age of a seal).
      const legacy = await start({ gcIntervalMs: 0, gcGraceMs: 1_234 });
      expect(legacy.gcPolicies.index).toEqual({ enabled: true, minAgeMs: 1_234, intervalMs: 0, dryRun: false });
      expect(legacy.gcPolicies.walSeals).toEqual({ enabled: true, minAgeMs: week, intervalMs: 0, dryRun: true });
      await legacy.stop({ release: true });
      await expect(start({ gc: { walSeal: { dryRun: false } } as never })).rejects.toThrow('unknown resource "walSeal"');

      // No timer but for segments, every 40 ms and without a grace; the index is never swept.
      const passes: ClusterGcResult[] = [];
      const server = await start({
        gcIntervalMs: 0,
        gcGraceMs: 0,
        flushThresholdEvents: 1,
        gc: { segments: { intervalMs: 40 }, index: { enabled: false }, walSeals: { dryRun: false, minAgeMs: 3_600_000 } },
        onGc: (result) => passes.push(result),
      });
      expect(server.gcPolicies.segments).toEqual({ enabled: true, minAgeMs: 0, intervalMs: 40, dryRun: false });
      expect(server.gcPolicies.manifests).toEqual({ enabled: true, minAgeMs: 0, intervalMs: 0, dryRun: false });
      expect(server.gcPolicies.walSeals).toEqual({ enabled: true, minAgeMs: 3_600_000, intervalMs: 0, dryRun: false });

      const writer = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: server.url, token: "gc-policies|alice", userId: "alice" }),
        userId: "alice",
        syncGroups: GROUPS,
      });
      clients.push(writer);
      await writer.connect();
      await write(writer, rid("m-1"), "one");
      await until(() => settled(writer), "the write to be acknowledged");
      const prefix = workspaceStoragePrefix("gc-policies");
      await until(async () => (await store.get(`${prefix}/manifest.json`)) !== null, "the first consolidation");
      await server.sequencer("gc-policies")!.waitForBackgroundWork();

      const orphanSegment = `${prefix}/segments/seg-crashed.sbseg`;
      const orphanManifest = `${prefix}/manifests/crashed.json`;
      const orphanIndexFile = `${prefix}/index/idx-crashed.sbidx`;
      for (const key of [orphanSegment, orphanManifest, orphanIndexFile]) await store.put(key, "debris");
      const seen = passes.length;
      await until(() => passes.slice(seen).some((p) => p.segmentsDeleted.includes(orphanSegment)), "the segments timer to sweep the orphan");
      // The timer swept segments and nothing else.
      expect(await store.get(orphanSegment)).toBeNull();
      expect(await store.get(orphanManifest)).not.toBeNull();
      expect(await store.get(orphanIndexFile)).not.toBeNull();
      expect(passes.every((p) => p.errors.length === 0 && p.resources.manifests.deleted.length === 0)).toBe(true);

      // An explicit pass sweeps every enabled resource, whatever its interval. The index stays off.
      const swept = await server.runGc();
      expect(swept.errors).toEqual([]);
      expect(swept.resources.manifests.deleted).toEqual([orphanManifest]);
      expect(swept.resources.index).toEqual({ deleted: [], wouldDelete: [] });
      expect(await store.get(orphanIndexFile)).not.toBeNull();
      // Unless the pass says otherwise.
      expect((await server.runGc({ gc: { index: { enabled: true } } })).resources.index.deleted).toEqual([orphanIndexFile]);
      expect(texts(writer)).toEqual(["one"]);
    } finally {
      for (const s of clients) s.dispose();
      await Promise.allSettled(servers.map((s) => s.stop({ release: false })));
      rmSync(dir, { recursive: true, force: true });
    }
  }, 30_000);
});

describe("single replica with default options", () => {
  test("defaults to the follower WAL on a local WAL, a disk block cache and automatic compaction in a worker, and survives a crash", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-cluster-single-"));
    const store = new FileSystemObjectStore(path.join(dir, "bucket"));
    const dataDir = path.join(dir, "data");
    const metrics: SyncbaseMetricEvent[] = [];
    const servers: ClusterSyncbaseServer[] = [];
    const clients: SyncedStore[] = [];
    // No walMode, autoCompaction or blockCache: only what a deployment has to give, and a low flush threshold.
    const start = async () => {
      const server = await createClusterSyncbaseServer({
        models: [Memo],
        objectStore: store,
        dataDir,
        authenticate,
        port: 0,
        flushThresholdEvents: 2,
        onMetric: (ev) => metrics.push(ev),
      });
      servers.push(server);
      return server;
    };
    const connect = async (server: ClusterSyncbaseServer, userId: string) => {
      const s = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: server.url, token: `solo|${userId}`, userId }),
        userId,
        syncGroups: GROUPS,
      });
      clients.push(s);
      await s.connect();
      return s;
    };
    try {
      const first = await start();
      expect(first.walMode).toBe("follower");
      expect(first.bundler).not.toBeNull();
      expect(first.blockCache).toBeInstanceOf(DiskSegmentBlockCache);
      expect((first.blockCache as DiskSegmentBlockCache).cacheDir).toBe(path.resolve(dataDir, "block-cache"));
      expect(existsSync(path.join(dataDir, "block-cache"))).toBe(true);

      const writer = await connect(first, "alice");
      const expected: string[] = [];
      for (let i = 0; i < 16; i++) {
        await write(writer, rid(`w-${i}`), `write ${i}`);
        expected.push(`write ${i}`);
        await until(() => settled(writer), `write ${i} to be acknowledged`);
        await first.sequencer("solo")!.waitForBackgroundWork();
      }
      // Automatic compaction ran in the worker thread once enough L0 segments piled up
      // (`waitForBackgroundWork` above waited for its jobs).
      expect(first.compactionWorker).not.toBeNull();
      expect(metrics.filter((m) => m.type === "flush_l0").length).toBeGreaterThanOrEqual(8);
      expect(metrics.some((m) => m.type === "compact")).toBe(true);
      expect(first.sequencer("solo")!.manifestV2!.levels).not.toBeNull();
      // No other replica to fsync on: every commit was fsynced in the local WAL next to the bucket,
      // and the bundles followed on the timer.
      expect(first.followerFileSystem.fsyncCount).toBe(0);
      expect(first.localWal!.dir).toBe(store.localWalDir);
      expect(first.localWal!.stats.appends).toBeGreaterThanOrEqual(16);
      await until(() => first.bundler!.stats.bundlesUploaded > 0, "a bundle upload");

      // One more write that is acknowledged but not consolidated, then a crash.
      await first.sequencer("solo")!.waitForBackgroundWork();
      await write(writer, rid("tail"), "acknowledged just before the crash");
      expected.push("acknowledged just before the crash");
      await until(() => settled(writer), "the last write to be acknowledged");
      const prefix = workspaceStoragePrefix("solo");
      const rootBefore = JSON.parse(await (await store.get(`${prefix}/manifest.json`))!.text()) as ManifestV2;
      expect(rootBefore.flushedSeq).toBeLessThan(17);
      await first.stop({ release: false });

      // A new process on the same data directory: the old node's lease is still
      // valid, so it is probed, found dead, and its bundle log is recovered.
      const second = await start();
      expect(second.nodeId).not.toBe(first.nodeId);
      const reader = await connect(second, "bob");
      await until(() => texts(reader).length === expected.length, "every acknowledged write after the restart", 15_000);
      expect(texts(reader)).toEqual([...expected].sort());
      expect(second.ownedWorkspaceIds()).toEqual(["solo"]);
      const own = JSON.parse(await (await store.get(`${prefix}/own.json`))!.text()) as OwnershipRecord;
      expect(own).toMatchObject({ nodeId: second.nodeId, epoch: 2 });
      expect(second.sequencer("solo")!.manifest.headSeq).toBe(17);

      // Rewriting a consolidated row reads it through the disk block cache.
      const row = reader.get(Memo, rid("w-0"))!;
      row.text = "rewritten after the restart";
      await row.save();
      await until(() => settled(reader), "the rewrite to be acknowledged");
      const cache = second.blockCache as DiskSegmentBlockCache;
      expect(cache.size).toBeGreaterThan(0);
      expect(readdirSync(path.join(dataDir, "block-cache")).some((f) => f.endsWith(".blk"))).toBe(true);
    } finally {
      for (const s of clients) s.dispose();
      await Promise.allSettled(servers.map((s) => s.stop({ release: false })));
      rmSync(dir, { recursive: true, force: true });
    }
  }, 60_000);
});
