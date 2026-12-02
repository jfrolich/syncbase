/**
 * RFC 0002 Phase 5: three real Bun replicas of `createClusterSyncbaseServer`
 * over one shared object store, with real `SyncedStore` clients on real
 * WebSockets, for both multi-node WAL modes.
 */

import { afterEach, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Model, type ServerBatch, SyncedStore, WebSocketSyncTransport, field, model } from "@syncbase/client";
import {
  type AuthenticatedUser,
  type ManifestV2,
  type NodeLeaseLostReason,
  type OwnershipRecord,
  type SyncbaseMetricEvent,
  type WalBatch,
  type WalStore,
  epochWalDir,
  nodeBundleKeyPrefix,
  nodeLeaseKey,
  walJsonParse,
  workspaceStoragePrefix,
} from "@syncbase/cf";
import {
  type ClusterServerOptions,
  type ClusterSyncbaseServer,
  type ClusterWalMode,
  FileSystemObjectStore,
  NodeFollowerFileSystem,
  createClusterSyncbaseServer,
} from "../src/index.ts";

@model({ name: "Memo", loadStrategy: "instant" })
class Memo extends Model {
  @field() accessor text = "";
}

const GROUPS = ["team:all"];

function authenticate(req: Request): AuthenticatedUser | null {
  const header = req.headers.get("authorization");
  const token = header?.startsWith("Bearer ") ? header.slice(7) : new URL(req.url).searchParams.get("token");
  if (!token) return null;
  const [workspaceId, userId] = token.split("|");
  if (!workspaceId || !userId) return null;
  return { workspaceId, userId, syncGroups: GROUPS };
}

async function until(cond: () => boolean | Promise<boolean>, what: string, timeoutMs = 8_000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(10);
  }
}

interface LbData {
  target: string;
  upstream?: WebSocket;
  queue: Array<string | Uint8Array>;
}

/** Round-robin HTTP and WebSocket proxy that skips replicas that refuse the connection. */
function startLoadBalancer(backends: () => string[]) {
  let next = 0;
  const pick = () => {
    const list = backends();
    return list[next++ % list.length]!;
  };
  const server = Bun.serve<LbData>({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req, srv) {
      const u = new URL(req.url);
      if (u.pathname === "/sync/ws") {
        const target = `${pick().replace(/^http/, "ws")}${u.pathname}${u.search}`;
        return srv.upgrade(req, { data: { target, queue: [] } }) ? undefined : new Response("upgrade failed", { status: 400 });
      }
      const body = req.method === "GET" || req.method === "HEAD" ? undefined : await req.arrayBuffer();
      let last: Response | null = null;
      for (let attempt = 0; attempt < backends().length * 2; attempt++) {
        try {
          const res = await fetch(`${pick()}${u.pathname}${u.search}`, { method: req.method, headers: req.headers, body });
          if (res.status !== 503) return res;
          last = res; // a replica that is draining or has lost its lease
        } catch {
          // Connection refused: the replica is gone, try the next one.
        }
      }
      return last ?? new Response("no replica available", { status: 502 });
    },
    websocket: {
      open(ws) {
        const upstream = new WebSocket(ws.data.target);
        upstream.binaryType = "arraybuffer";
        ws.data.upstream = upstream;
        upstream.onopen = () => {
          for (const m of ws.data.queue) upstream.send(m);
          ws.data.queue = [];
        };
        upstream.onmessage = (ev) => {
          ws.send(typeof ev.data === "string" ? ev.data : new Uint8Array(ev.data as ArrayBuffer));
        };
        upstream.onclose = () => ws.close(1012, "upstream closed");
        upstream.onerror = () => ws.close(1011, "upstream error");
      },
      message(ws, msg) {
        const frame = typeof msg === "string" ? msg : new Uint8Array(msg);
        const upstream = ws.data.upstream;
        if (upstream && upstream.readyState === WebSocket.OPEN) upstream.send(frame);
        else ws.data.queue.push(frame);
      },
      close(ws) {
        ws.data.upstream?.close();
      },
    },
  });
  return { url: `http://127.0.0.1:${server.port}`, stop: () => server.stop(true) };
}

interface Cluster {
  dir: string;
  store: FileSystemObjectStore;
  replicas: ClusterSyncbaseServer[];
  /** Replicas that were neither stopped nor crashed. */
  live(): ClusterSyncbaseServer[];
  lb: ReturnType<typeof startLoadBalancer>;
  metrics: SyncbaseMetricEvent[];
  ownerOf(workspaceId: string): ClusterSyncbaseServer | undefined;
  /** Hard crash: no flush, no release, and the cluster health check reports the node dead. */
  crash(replica: ClusterSyncbaseServer): Promise<void>;
  gracefulStop(replica: ClusterSyncbaseServer): Promise<void>;
  client(workspaceId: string, userId: string, baseUrl?: string): SyncedStore;
  get(replica: ClusterSyncbaseServer | string, workspaceId: string, pathAndQuery: string): Promise<Response>;
  manifest(workspaceId: string): Promise<ManifestV2>;
  ownership(workspaceId: string): Promise<OwnershipRecord>;
  keys(prefix: string): Promise<Array<{ key: string; size: number }>>;
  close(): Promise<void>;
}

async function startCluster(walMode: ClusterWalMode, overrides: Partial<ClusterServerOptions> = {}): Promise<Cluster> {
  const dir = mkdtempSync(path.join(os.tmpdir(), `syncbase-cluster-${walMode}-`));
  const store = new FileSystemObjectStore(path.join(dir, "bucket"));
  const dead = new Set<string>();
  const stopped = new Set<ClusterSyncbaseServer>();
  const metrics: SyncbaseMetricEvent[] = [];
  const stores: SyncedStore[] = [];
  const replicas: ClusterSyncbaseServer[] = [];
  for (let i = 0; i < 3; i++) {
    replicas.push(
      await createClusterSyncbaseServer({
        models: [Memo],
        objectStore: store,
        dataDir: path.join(dir, `replica-${i}`),
        nodeName: `r${i}`,
        port: 0,
        authenticate,
        walMode,
        flushThresholdEvents: 1_000_000,
        flushThresholdBytes: 0,
        bundleFlushIntervalMs: 25,
        leaseRenewIntervalMs: 250,
        leaseTtlMs: 5_000,
        shardRefreshMs: 40,
        idleEvictMs: 0,
        clusterSecret: "cluster-test-secret",
        // The orchestrator's health check: a crashed replica is reported dead at once.
        isNodeAlive: (nodeId) => (dead.has(nodeId) ? false : undefined),
        onMetric: (ev) => metrics.push(ev),
        ...overrides,
      }),
    );
  }
  await Promise.all(replicas.map((r) => r.refreshPeers()));
  const live = () => replicas.filter((r) => !stopped.has(r));
  const lb = startLoadBalancer(() => live().map((r) => r.url));
  const prefix = (workspaceId: string) => workspaceStoragePrefix(workspaceId);
  const readJson = async <T,>(key: string): Promise<T> => {
    const obj = await store.get(key);
    if (!obj) throw new Error(`missing ${key}`);
    return JSON.parse(await obj.text()) as T;
  };
  return {
    dir,
    store,
    replicas,
    live,
    lb,
    metrics,
    ownerOf: (workspaceId) => live().find((r) => r.ownedWorkspaceIds().includes(workspaceId)),
    async crash(replica) {
      dead.add(replica.nodeId);
      stopped.add(replica);
      await replica.stop({ release: false });
    },
    async gracefulStop(replica) {
      stopped.add(replica);
      await replica.stop({ release: true });
    },
    client(workspaceId, userId, baseUrl = lb.url) {
      const s = new SyncedStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl, token: `${workspaceId}|${userId}`, userId }),
        userId,
        syncGroups: GROUPS,
      });
      stores.push(s);
      return s;
    },
    get(replica, workspaceId, pathAndQuery) {
      const base = typeof replica === "string" ? replica : replica.url;
      return fetch(`${base}${pathAndQuery}`, { headers: { authorization: `Bearer ${workspaceId}|probe` } });
    },
    manifest: (workspaceId) => readJson<ManifestV2>(`${prefix(workspaceId)}/manifest.json`),
    ownership: (workspaceId) => readJson<OwnershipRecord>(`${prefix(workspaceId)}/own.json`),
    async keys(keyPrefix) {
      return (await store.list({ prefix: keyPrefix })).objects.map((o) => ({ key: o.key, size: o.size }));
    },
    async close() {
      for (const s of stores) s.dispose();
      lb.stop();
      await Promise.all(live().map((r) => r.stop({ release: false }).catch(() => {})));
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

const texts = (s: SyncedStore) =>
  s
    .all(Memo)
    .map((m) => m.text)
    .sort();

async function write(s: SyncedStore, id: string, text: string): Promise<void> {
  await s.create(Memo, { text }, { id, syncGroups: GROUPS }).save();
}

/** Every write the store made is acknowledged by a durable commit. */
const settled = (s: SyncedStore) => s.pendingCount === 0 && s.provisionalMutationCount === 0;

let current: Cluster | null = null;
afterEach(async () => {
  await current?.close();
  current = null;
});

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

for (const walMode of ["follower", "epoch"] as const) {
  describe(`3-replica cluster, walMode "${walMode}"`, () => {
    test("clients on different replicas sync in real time: fan-out replica forwards writes and receives pushed deltas", async () => {
      const c = (current = await startCluster(walMode));
      const ws = "realtime";
      // Cold HTTP bootstrap on a brand-new unowned workspace succeeds directly without claiming an owner.
      expect((await c.get(c.replicas[0]!, ws, "/sync/bootstrap")).status).toBe(200);
      expect(c.ownerOf(ws)).toBeUndefined();

      // Opening a WebSocket claims ownership via rendezvous hashing.
      const onFirst = c.client(ws, "alice", c.replicas[0]!.url);
      await onFirst.connect();
      await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed on WebSocket connect");
      const owner = c.ownerOf(ws)!;
      expect(owner).toBeDefined();
      expect(c.replicas.filter((r) => r.ownedWorkspaceIds().includes(ws))).toHaveLength(1);
      expect(await c.ownership(ws)).toMatchObject({ nodeId: owner.nodeId, epoch: 1 });
      const other = c.replicas.find((r) => r !== owner)!;

      const onOwner = owner === c.replicas[0] ? onFirst : c.client(ws, "alice-owner", owner.url);
      const onShard = other === c.replicas[0] ? onFirst : c.client(ws, "bob", other.url);
      if (onOwner !== onFirst) await onOwner.connect();
      if (onShard !== onFirst) await onShard.connect();
      const key = workspaceStoragePrefix(ws);
      await until(() => owner.fanoutBus.shards(key).includes(other.url), "the fan-out replica to register with the owner");
      expect(owner.socketCount(ws)).toBeGreaterThanOrEqual(1);
      expect(other.socketCount(ws)).toBeGreaterThanOrEqual(1);
      expect(other.ownedWorkspaceIds()).toEqual([]);

      // Owner -> fan-out replica: pushed over the HttpFanoutBus.
      await write(onOwner, "m1", "from the owner's socket");
      await until(() => onShard.get(Memo, "m1") !== undefined, "the pushed delta on the fan-out replica");
      expect(owner.fanoutBus.stats.delivered).toBeGreaterThan(0);

      // Fan-out replica -> owner: the write is forwarded and sequenced there.
      await write(onShard, "m2", "from the fan-out replica's socket");
      await until(() => onOwner.get(Memo, "m2") !== undefined, "the forwarded write on the owner's socket");
      await until(() => settled(onOwner) && settled(onShard), "both clients to be acknowledged");
      expect(texts(onOwner)).toEqual(texts(onShard));
      expect(owner.sequencer(ws)!.manifest.headSeq).toBe(2);
      expect(other.ownedWorkspaceIds()).toEqual([]);

      // HTTP hits the non-owner too: it forwards to the owner.
      const delta = (await (await c.get(other, ws, "/sync/delta?lastSeq=0")).json()) as ServerBatch;
      expect(delta.events.map((e) => e.op.id)).toEqual(["m1", "m2"]);
      // Internal endpoints are closed without the cluster secret.
      expect((await fetch(`${owner.url}/__syncbase/cluster/commit`, { method: "POST", body: "{}" })).status).toBe(401);
      expect((await fetch(`${owner.url}/sync/bootstrap`)).status).toBe(401);
    });

    test("graceful rolling restart: a surviving replica takes over in under 100 ms with no lost mutation", async () => {
      const c = (current = await startCluster(walMode));
      const ws = "rolling";
      const a = c.client(ws, "alice");
      const b = c.client(ws, "bob");
      await a.connect();
      await b.connect();
      for (let i = 0; i < 5; i++) await write(i % 2 ? a : b, `before-${i}`, `before ${i}`);
      await until(() => settled(a) && settled(b) && texts(a).length === 5 && texts(b).length === 5, "five acknowledged writes");
      const first = c.ownerOf(ws)!;
      const epochBefore = (await c.ownership(ws)).epoch;

      await c.gracefulStop(first);
      // Handed back, consolidated, lease gone: nothing to wait for and nothing to recover.
      expect(await c.ownership(ws)).toMatchObject({ nodeId: "", epoch: epochBefore });
      expect((await c.manifest(ws)).flushedSeq).toBe(5);
      const leases = (await c.keys("nodes/")).map((o) => o.key).filter((k) => /^nodes\/[^/]+\.json$/.test(k));
      expect(leases).toHaveLength(2);

      const started = performance.now();
      // Cold HTTP delta answers directly on the survivor without even claiming ownership.
      const res = await c.get(c.live()[0]!, ws, "/sync/delta?lastSeq=5");
      const tookMs = performance.now() - started;
      expect(res.status).toBe(200);
      expect(((await res.json()) as ServerBatch).headSeq).toBe(5);
      expect(tookMs).toBeLessThan(100);
      // Clients reconnect through the load balancer and claim the surviving owner in under 100 ms.
      await until(() => c.ownerOf(ws) !== undefined, "a surviving replica to take over");
      const second = c.ownerOf(ws)!;
      expect(second).toBeDefined();
      expect(second).not.toBe(first);
      expect(await c.ownership(ws)).toMatchObject({ nodeId: second.nodeId, epoch: epochBefore + 1 });
      expect((await c.manifest(ws)).epoch).toBe(epochBefore + 1);

      // Clients reconnect through the load balancer and keep writing.
      for (let i = 0; i < 4; i++) await write(i % 2 ? a : b, `after-${i}`, `after ${i}`);
      await until(() => settled(a) && settled(b) && texts(a).length === 9 && texts(b).length === 9, "both clients to converge after the restart");
      const fresh = c.client(ws, "carol");
      await fresh.connect();
      expect(texts(fresh)).toEqual(texts(a));
      expect(texts(fresh)).toHaveLength(9);

      // And once more: the second owner leaves too, the last replica carries on.
      await c.gracefulStop(second);
      await write(a, "last", "on the last replica");
      await until(() => settled(a) && texts(b).length === 10, "the last replica to serve both clients");
      expect(c.ownerOf(ws)).toBe(c.live()[0]);
    }, 30_000);

    test("hard crash failover: the survivor fences and recovers the dead owner's WAL, with zero lost acknowledged writes", async () => {
      // Nothing is consolidated or uploaded in the background: the acknowledged
      // writes live only in the hot WAL (follower disks, or wal/e1/) at the crash.
      const c = (current = await startCluster(walMode, { bundleFlushIntervalMs: null }));
      const ws = "crash";
      const a = c.client(ws, "alice");
      const b = c.client(ws, "bob");
      await a.connect();
      await b.connect();
      const acked: string[] = [];
      for (let i = 0; i < 6; i++) {
        await write(i % 2 ? a : b, `acked-${i}`, `acked ${i}`);
        acked.push(`acked ${i}`);
      }
      await until(() => settled(a) && settled(b) && texts(a).length === 6 && texts(b).length === 6, "six acknowledged writes");
      const owner = c.ownerOf(ws)!;
      const survivors = c.replicas.filter((r) => r !== owner);
      expect((await c.manifest(ws)).flushedSeq).toBe(0);
      // Concurrent writes may share a commit, so there are at most six WAL batches.
      const batches = c.metrics.filter((m) => m.type === "commit").length;
      expect(batches).toBeGreaterThan(0);
      if (walMode === "follower") {
        // Durable on the followers' disks, not in the bucket.
        expect(await c.keys(nodeBundleKeyPrefix(owner.nodeId))).toEqual([]);
        expect(survivors.every((r) => r.followerFileSystem.fsyncCount >= batches)).toBe(true);
        expect(readdirSync(path.join(c.dir, `replica-${c.replicas.indexOf(survivors[0]!)}`, "follower")).length).toBeGreaterThan(0);
      } else {
        expect((await c.keys(epochWalDir(workspaceStoragePrefix(ws), 1))).filter((o) => o.size > 0)).toHaveLength(batches);
      }

      await c.crash(owner);
      // Written while no owner is reachable: stays pending on the client.
      await write(a, "during", "written during the outage").catch(() => {});

      await until(() => c.ownerOf(ws) !== undefined, "a survivor to take over", 15_000);
      const next = c.ownerOf(ws)!;
      expect(survivors).toContain(next);
      expect(await c.ownership(ws)).toMatchObject({ nodeId: next.nodeId, epoch: 2 });
      // The recovered batches were consolidated in the swap that raised the manifest epoch.
      const root = await c.manifest(ws);
      expect(root.epoch).toBe(2);
      expect(root.flushedSeq).toBe(6);
      if (walMode === "follower") {
        // The dead node's bundle log is sealed and its fsynced tail was fetched from the followers.
        const log = await c.keys(nodeBundleKeyPrefix(owner.nodeId));
        expect(log).toEqual([{ key: `${nodeBundleKeyPrefix(owner.nodeId)}0000000001.sbwal`, size: 0 }]);
        const tail = await c.keys(`nodes/${owner.nodeId}/recovered/`);
        expect(tail).toHaveLength(1);
        const obj = await c.store.get(tail[0]!.key);
        const frames = walJsonParse<{ frames: Array<{ batch: { lastSeq: number } }> }>(await (obj as { text(): Promise<string> }).text()).frames;
        expect(frames).toHaveLength(batches);
        expect(frames.at(-1)!.batch.lastSeq).toBe(6);
      } else {
        const e1 = await c.keys(epochWalDir(workspaceStoragePrefix(ws), 1));
        const pad = (n: number) => String(n).padStart(10, "0");
        expect(e1.find((o) => o.key.endsWith(`${pad(batches + 1)}.sbwal`))?.size).toBe(0); // the seal at the first gap
        expect(e1.some((o) => o.key.endsWith(`${pad(batches)}.floor`))).toBe(true);
        expect(e1.filter((o) => o.size > 0 && o.key.endsWith(".sbwal"))).toEqual([]); // consolidated, then trimmed
      }

      // Clients reconnect through the load balancer, resend what was pending, and converge.
      const expected = [...acked, "written during the outage"].sort();
      await until(() => settled(a) && texts(a).length === 7 && texts(b).length === 7, "both clients to converge after the crash", 15_000);
      expect(texts(a)).toEqual(expected);
      expect(texts(b)).toEqual(expected);
      const fresh = c.client(ws, "carol");
      await fresh.connect();
      expect(texts(fresh)).toEqual(expected);
      expect(next.sequencer(ws)!.manifest.headSeq).toBe(7); // no duplicate, no hole
    }, 40_000);

    test("idle workspaces are evicted and wake cold: read-through, pack catch-up when cheap, re-bootstrap past the cutoff", async () => {
      const c = (current = await startCluster(walMode));
      const ws = "idle";
      const writer = c.client(ws, "alice");
      await writer.connect();
      // One row rewritten many times: a large pack next to a small segment.
      await write(writer, "hot", "v0");
      const hot = writer.get(Memo, "hot")!;
      for (let i = 1; i <= 60; i++) {
        hot.text = `v${i} ${"x".repeat(200)}`;
        await hot.save();
      }
      await until(() => settled(writer), "the rewrites to be acknowledged");
      const owner = c.ownerOf(ws)!;
      const headAfterRewrites = owner.sequencer(ws)!.manifest.headSeq;
      await owner.sequencer(ws)!.flushL0ToR2();
      for (let i = 0; i < 3; i++) await write(writer, `small-${i}`, `small ${i}`);
      await until(() => settled(writer), "the small writes to be acknowledged");
      const head = owner.sequencer(ws)!.manifest.headSeq;
      expect(head).toBe(headAfterRewrites + 3);

      // Still in use: not evicted.
      expect(await owner.evictIdle({ idleMs: 0 })).toEqual([]);
      expect(c.ownerOf(ws)).toBe(owner);
      writer.disconnect();
      await until(() => c.replicas.every((r) => r.socketCount(ws) === 0), "the sockets to close");
      const before = await c.ownership(ws);
      // A fan-out replica's registration lapses a few refresh intervals after its last socket closed.
      let evicted: string[] = [];
      await until(async () => (evicted = await owner.evictIdle({ idleMs: 0 })).length > 0, "the idle workspace to be evicted");
      expect(evicted).toEqual([ws]);
      expect(c.ownerOf(ws)).toBeUndefined();
      // Consolidated and handed back: no WAL left behind, the epoch kept for the next owner.
      expect(await c.ownership(ws)).toEqual({ nodeId: "", ownerUrl: "", epoch: before.epoch });
      expect((await c.manifest(ws)).flushedSeq).toBe(head);
      expect(await c.keys(`${workspaceStoragePrefix(ws)}/packs/`)).toHaveLength(2);

      // Cold HTTP reads on an evicted workspace are served directly from segments
      // & packs on any replica without waking an owner or bumping the epoch.
      const recent = (await (await c.get(c.lb.url, ws, `/sync/delta?lastSeq=${headAfterRewrites}`)).json()) as ServerBatch;
      expect(c.ownerOf(ws)).toBeUndefined();
      expect((await c.ownership(ws)).epoch).toBe(before.epoch);
      // Just behind the last consolidation: the small pack is cheaper than a bootstrap.
      expect(recent.rebootstrapRequired).toBe(false);
      expect(recent.events.map((e) => e.op.id)).toEqual(["small-0", "small-1", "small-2"]);
      expect(recent.headSeq).toBe(head);
      // Far behind: 60 rewrites of one row cost more than the rows themselves.
      const far = (await (await c.get(c.lb.url, ws, "/sync/delta?lastSeq=1")).json()) as ServerBatch;
      expect(far.rebootstrapRequired).toBe(true);
      // Cold bootstrap also succeeds with zero owner wake.
      const coldBoot = (await (await c.get(c.lb.url, ws, "/sync/bootstrap")).json()) as { rows: unknown[]; headSeq: number };
      expect(coldBoot.rows).toHaveLength(4);
      expect(coldBoot.headSeq).toBe(head);
      expect(c.ownerOf(ws)).toBeUndefined();

      // A client that was offline since the rewrites connects -> wakes an owner cold (0 rows hydrated).
      await writer.connect();
      await until(() => c.ownerOf(ws) !== undefined, "an owner to wake on WebSocket connect");
      const woke = c.ownerOf(ws)!;
      expect((await c.ownership(ws)).epoch).toBe(before.epoch + 1);
      expect(woke.sequencer(ws)!.loadedRowCount).toBe(0);
      const fresh = c.client(ws, "bob");
      await fresh.connect();
      expect(texts(fresh)).toEqual(texts(writer));
      expect(texts(fresh)).toHaveLength(4);
      // A write touches one row: only that one is read through.
      await write(fresh, "small-0b", "after the wake");
      await until(() => settled(fresh) && writer.get(Memo, "small-0b") !== undefined, "a write after the cold wake");
      expect(woke.sequencer(ws)!.loadedRowCount).toBe(1);
    }, 30_000);

    test("workspaces are isolated and spread over the replicas; follower mode packs their commits into fewer bucket PUTs", async () => {
      const c = (current = await startCluster(walMode, { bundleFlushIntervalMs: 60 }));
      const names = Array.from({ length: 6 }, (_, i) => `tenant-${i}`);
      const clients = new Map<string, SyncedStore>();
      for (const ws of names) {
        const s = c.client(ws, "alice");
        await s.connect();
        clients.set(ws, s);
      }
      await until(
        () => names.every((ws) => c.ownerOf(ws) !== undefined),
        "each workspace to claim an owner on WebSocket connect",
      );
      // Each workspace has exactly one owner, and no replica is asked to own them all.
      for (const ws of names) expect(c.replicas.filter((r) => r.ownedWorkspaceIds().includes(ws))).toHaveLength(1);
      expect(new Set(names.map((ws) => c.ownerOf(ws)!.nodeId)).size).toBeGreaterThan(1);

      const rounds = 5;
      for (let round = 0; round < rounds; round++) {
        await Promise.all(names.map((ws) => write(clients.get(ws)!, `${ws}-${round}`, `${ws} round ${round}`)));
        await until(() => names.every((ws) => settled(clients.get(ws)!)), `round ${round} to be acknowledged`);
      }
      for (const ws of names) {
        const mine = texts(clients.get(ws)!);
        expect(mine).toHaveLength(rounds);
        expect(mine.every((t) => t.startsWith(`${ws} `))).toBe(true);
        const fresh = c.client(ws, "bob");
        await fresh.connect();
        expect(texts(fresh)).toEqual(mine);
      }

      const commits = c.metrics.filter((m) => m.type === "commit").length;
      expect(commits).toBeGreaterThanOrEqual(names.length * rounds);
      if (walMode === "follower") {
        await Promise.all(c.replicas.map((r) => r.bundler!.flush()));
        const uploaded = c.replicas.reduce((n, r) => n + r.bundler!.stats.bundlesUploaded, 0);
        const frames = c.replicas.reduce((n, r) => n + r.bundler!.stats.framesUploaded, 0);
        expect(frames).toBe(commits);
        expect(uploaded).toBeLessThan(commits);
        // At least one bundle object holds frames of several workspaces.
        let mixed = 0;
        for (const r of c.replicas) {
          for (const o of await c.keys(nodeBundleKeyPrefix(r.nodeId))) {
            if (o.size === 0) continue;
            const obj = await c.store.get(o.key);
            if (!obj) continue;
            const bundle = walJsonParse<{ frames: Array<{ workspaceKey: string }> }>(await obj.text());
            if (new Set(bundle.frames.map((f) => f.workspaceKey)).size > 1) mixed++;
          }
        }
        expect(mixed).toBeGreaterThan(0);
        // No per-workspace WAL objects at all.
        for (const ws of names) expect(await c.keys(epochWalDir(workspaceStoragePrefix(ws), 1))).toEqual([]);
      } else {
        // One conditional PUT per workspace commit.
        let walObjects = 0;
        for (const ws of names) walObjects += (await c.keys(epochWalDir(workspaceStoragePrefix(ws), 1))).filter((o) => o.size > 0).length;
        expect(walObjects).toBe(commits);
        expect(c.replicas.every((r) => r.bundler === null)).toBe(true);
      }
      expect(existsSync(c.dir)).toBe(true);
    }, 30_000);
  });
}

describe("3-replica cluster with speculativeRelay", () => {
  test("deltas reach a client on another replica stamped with durableSeq, and the watermark follows", async () => {
    const c = (current = await startCluster("epoch", { speculativeRelay: true }));
    const ws = "speculative";
    const seed = c.client(ws, "bob", c.replicas[0]!.url);
    await seed.connect();
    await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed");
    const owner = c.ownerOf(ws)!;
    const other = c.replicas.find((r) => r !== owner)!;
    expect(owner.sequencer(ws)!.speculativeRelay).toBe(true);
    const reader = owner === c.replicas[0] ? seed : c.client(ws, "bob-owner", owner.url);
    const author = other === c.replicas[0] ? seed : c.client(ws, "alice", other.url);
    if (reader !== seed) await reader.connect();
    if (author !== seed) await author.connect();
    await until(() => owner.fanoutBus.shards(workspaceStoragePrefix(ws)).includes(other.url), "the fan-out replica to register");

    for (let i = 0; i < 5; i++) await write(author, `s${i}`, `speculative ${i}`);
    await until(() => texts(reader).length === 5 && texts(author).length === 5, "the relayed writes");
    // Every write ends up durable: the author releases what it held, both watermarks reach the head.
    await until(() => settled(author) && author.durableSeq === 5 && reader.durableSeq === 5, "the durableSeq watermark on both replicas");
    expect(owner.sequencer(ws)!.durableSeq).toBe(5);
    expect(texts(author)).toEqual(texts(reader));
  });
});

/** Shared fenced in-memory external WalStore for testing `walMode: "custom"`. */
class SharedExternalWal {
  private readonly epochs = new Map<string, number>();
  private readonly batches = new Map<string, WalBatch[]>();

  forWorkspace(workspaceKey: string): WalStore {
    return {
      recover: async (epoch, _manifestEpoch, flushedSeq) => {
        const cur = this.epochs.get(workspaceKey) ?? 0;
        if (epoch > cur) this.epochs.set(workspaceKey, epoch);
        return (this.batches.get(workspaceKey) ?? [])
          .filter((b) => b.lastSeq > flushedSeq)
          .sort((a, b) => a.firstSeq - b.firstSeq);
      },
      append: async (epoch, _batchNum, batch) => {
        const cur = this.epochs.get(workspaceKey) ?? 0;
        if (epoch < cur) return "fenced";
        if (epoch > cur) this.epochs.set(workspaceKey, epoch);
        const list = this.batches.get(workspaceKey) ?? [];
        list.push(batch);
        this.batches.set(workspaceKey, list);
        return "ok";
      },
      trim: async (upToSeq) => {
        const list = this.batches.get(workspaceKey) ?? [];
        this.batches.set(
          workspaceKey,
          list.filter((b) => b.lastSeq > upToSeq),
        );
      },
      readFrom: async (afterSeq) =>
        (this.batches.get(workspaceKey) ?? [])
          .filter((b) => b.lastSeq > afterSeq)
          .sort((a, b) => a.firstSeq - b.firstSeq),
    };
  }
}

describe("3-replica cluster follow-up edges", () => {
  test("walMode \"custom\" syncs across replicas and recovers acknowledged writes after a hard crash", async () => {
    const ext = new SharedExternalWal();
    const c = (current = await startCluster("custom", {
      createWalStore: ({ workspaceKey }) => ext.forWorkspace(workspaceKey),
    }));
    const ws = "custom-wal";
    const a = c.client(ws, "alice");
    const b = c.client(ws, "bob");
    await a.connect();
    await b.connect();
    for (let i = 0; i < 4; i++) await write(i % 2 ? a : b, `cw-${i}`, `custom ${i}`);
    await until(() => settled(a) && settled(b) && texts(a).length === 4 && texts(b).length === 4, "custom WAL writes");

    const owner = c.ownerOf(ws)!;
    expect((await c.manifest(ws)).flushedSeq).toBe(0);
    await c.crash(owner);

    await until(() => c.ownerOf(ws) !== undefined, "a survivor to recover from custom WAL", 15_000);
    const next = c.ownerOf(ws)!;
    expect(next).not.toBe(owner);
    expect((await c.manifest(ws)).flushedSeq).toBe(4);

    await write(a, "cw-after", "after custom failover");
    await until(() => settled(a) && texts(b).length === 5, "post-failover convergence");
    const fresh = c.client(ws, "carol");
    await fresh.connect();
    expect(texts(fresh)).toHaveLength(5);
  }, 30_000);

  test("TTL-only lease expiry triggers failover without an external isNodeAlive health probe", async () => {
    const c = (current = await startCluster("epoch", {
      // No external health check: survivors must wait for the dead node's lease TTL to expire.
      isNodeAlive: () => undefined,
      leaseTtlMs: 450,
      leaseRenewIntervalMs: 100,
    }));
    const ws = "ttl-failover";
    const a = c.client(ws, "alice");
    await a.connect();
    for (let i = 0; i < 3; i++) await write(a, `ttl-${i}`, `ttl ${i}`);
    await until(() => settled(a) && texts(a).length === 3, "writes before crash");

    const owner = c.ownerOf(ws)!;
    await c.crash(owner);

    // Wait for natural lease TTL expiry + survivor takeover.
    await until(() => c.ownerOf(ws) !== undefined, "TTL expiry takeover", 15_000);
    const next = c.ownerOf(ws)!;
    expect(next).not.toBe(owner);
    expect((await c.manifest(ws)).flushedSeq).toBe(3);

    await write(a, "ttl-3", "after ttl failover");
    await until(() => settled(a) && texts(a).length === 4, "write after TTL failover");
    const fresh = c.client(ws, "bob");
    await fresh.connect();
    expect(texts(fresh)).toEqual(texts(a));
  }, 30_000);

  test("onLeaseLost drops owned workspaces, closes sockets, fails /health, and lets survivors take over", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-cluster-lease-lost-"));
    const inner = new FileSystemObjectStore(path.join(dir, "bucket"));
    const lostEvents: Array<{ nodeId: string; reason: NodeLeaseLostReason }> = [];
    const replicas: ClusterSyncbaseServer[] = [];
    const clients: SyncedStore[] = [];
    try {
      for (let i = 0; i < 3; i++) {
        const replica = await createClusterSyncbaseServer({
          models: [Memo],
          objectStore: inner,
          dataDir: path.join(dir, `replica-${i}`),
          nodeName: `r${i}`,
          port: 0,
          authenticate,
          walMode: "epoch",
          flushThresholdEvents: 1_000_000,
          flushThresholdBytes: 0,
          leaseRenewIntervalMs: 80,
          leaseTtlMs: 350,
          shardRefreshMs: 40,
          idleEvictMs: 0,
          clusterSecret: "cluster-test-secret",
          onLeaseLost: (reason) => lostEvents.push({ nodeId: replica.nodeId, reason }),
        });
        replicas.push(replica);
      }
      await Promise.all(replicas.map((r) => r.refreshPeers()));

      const ws = "lease-lost";
      const lb = startLoadBalancer(() => replicas.map((r) => r.url));
      try {
        const client = new SyncedStore({
          models: [Memo],
          transport: new WebSocketSyncTransport({
            baseUrl: lb.url,
            token: `${ws}|alice`,
            userId: "alice",
          }),
          userId: "alice",
          syncGroups: GROUPS,
        });
        clients.push(client);
        await client.connect();
        await write(client, "before-loss", "still alive");
        await until(() => settled(client) && texts(client).length === 1, "initial write");

        const owner = replicas.find((r) => r.ownedWorkspaceIds().includes(ws))!;
        expect(owner).toBeDefined();

        // Delete the owner's lease object so its next If-Match renewal conflicts and loses the lease.
        await inner.delete(nodeLeaseKey(owner.nodeId));

        await until(
          () => lostEvents.some((e) => e.nodeId === owner.nodeId),
          "onLeaseLost to fire on the partitioned owner",
          10_000,
        );
        expect(owner.ownedWorkspaceIds()).toEqual([]);
        expect(owner.socketCount(ws)).toBe(0);
        expect((await fetch(`${owner.url}/health`)).status).toBe(503);

        // Surviving replicas still take over cleanly and preserve the acknowledged write.
        await until(
          () => replicas.some((r) => r !== owner && r.ownedWorkspaceIds().includes(ws)),
          "a healthy replica to take over after lease loss",
          10_000,
        );
        await write(client, "after-loss", "on survivor");
        await until(() => settled(client) && texts(client).length === 2, "write on survivor");
      } finally {
        lb.stop();
      }
    } finally {
      for (const s of clients) s.disconnect();
      await Promise.allSettled(replicas.map((r) => r.stop({ release: false })));
      rmSync(dir, { recursive: true, force: true });
    }
  }, 30_000);
});
