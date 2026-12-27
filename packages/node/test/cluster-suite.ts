/**
 * RFC 0002 Phase 5: three real Bun replicas of `createClusterSyncbaseServer`
 * over one shared object store, with real `SyncedStore` clients on real
 * WebSockets, for both multi-node WAL modes.
 */

import { afterEach, describe, expect, onTestFinished, test } from "bun:test";
import { existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  Model,
  type ServerBatch,
  SyncedStore,
  WebSocketSyncTransport,
  buildSchemaDescriptor,
  field,
  model,
  subscriptionHash,
} from "@syncbase/client";
import { transportStore } from "../../client/test/transport-store.ts";
import {
  type AuthenticatedUser,
  FaultInjectingObjectStore,
  type ManifestV2,
  type NodeLeaseLostReason,
  type OwnershipRecord,
  type SyncbaseMetricEvent,
  WorkspaceCompactor,
  emptyGcReport,
  epochWalDir,
  epochWalKey,
  manifestObjectKeys,
  nodeBundleKeyPrefix,
  nodeLeaseKey,
  parseManifestV2,
  rendezvousPickOwner,
  walJsonParse,
  workspaceStoragePrefix,
} from "@syncbase/runtime";
import {
  type ClusterGcResult,
  type ClusterServerOptions,
  type ClusterSyncbaseServer,
  type ClusterWalMode,
  DiskSegmentBlockCache,
  FileSystemObjectStore,
  NodeFollowerFileSystem,
  createClusterSyncbaseServer,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

@model({ name: "Memo", loadStrategy: "instant" })
export class Memo extends Model {
  @field() accessor text = "";
}

export const GROUPS = ["team:all"];

/** Set by `cluster-epoch.fuzz.ts`: tests the critical path runs in one WAL mode run in both. */
export const bothWalModes = () => process.env.SYNCBASE_BOTH_WAL_MODES === "1";

export function authenticate(req: Request): AuthenticatedUser | null {
  const header = req.headers.get("authorization");
  const token = header?.startsWith("Bearer ") ? header.slice(7) : new URL(req.url).searchParams.get("token");
  if (!token) return null;
  const [workspaceId, userId] = token.split("|");
  if (!workspaceId || !userId) return null;
  return { workspaceId, userId, syncGroups: GROUPS };
}

export async function until(cond: () => boolean | Promise<boolean>, what: string, timeoutMs = 8_000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(1);
  }
}

interface LbData {
  target: string;
  upstream?: WebSocket;
  queue: Array<string | Uint8Array<ArrayBuffer>>;
}

/** Round-robin HTTP and WebSocket proxy that skips replicas that refuse the connection. */
export function startLoadBalancer(backends: () => string[]) {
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

export async function startCluster(walMode: ClusterWalMode, overrides: Partial<ClusterServerOptions> = {}): Promise<Cluster> {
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
        peerRefreshMs: 25,
        shardRefreshMs: 20,
        compactionWorker: false,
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
      const s = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl, token: `${workspaceId}|${userId}`, userId, reconnectBaseDelayMs: 8 }),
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

export const texts = (s: SyncedStore) =>
  s
    .all(Memo)
    .map((m) => m.text)
    .sort();

export async function write(s: SyncedStore, id: string, text: string): Promise<void> {
  await s.create(Memo, { text }, { id, syncGroups: GROUPS }).save();
}

/** What a replica's hello says of the data it has. */
async function dataIdsOf(replica: ClusterSyncbaseServer, workspaceId: string) {
  const transport = new WebSocketSyncTransport({ baseUrl: replica.url, token: `${workspaceId}|probe`, userId: "probe" });
  let dataIds: Record<string, string> | undefined;
  await transport.connect({ clientId: "probe", userId: "probe", syncGroups: GROUPS, lastSeq: 0, subscriptions: [], repair: async (_, target) => void (dataIds = target?.dataIds) });
  transport.disconnect();
  return dataIds;
}

/** Every write the store made is acknowledged by a durable commit. */
export const settled = (s: SyncedStore) => s.pendingCount === 0 && s.provisionalMutationCount === 0;

/** Record every `store.get` (all replicas share the one store object). */
function countGets(store: FileSystemObjectStore) {
  const keys: string[] = [];
  const original = store.get.bind(store);
  store.get = ((key: string, opts?: Parameters<FileSystemObjectStore["get"]>[1]) => {
    keys.push(key);
    return original(key, opts);
  }) as FileSystemObjectStore["get"];
  return {
    keys,
    /** Reads of `own.json` and of anything under `nodes/` (leases, bundles). */
    ownership: () => keys.filter((k) => k.endsWith("/own.json") || k.startsWith("nodes/")),
    reset: () => {
      keys.length = 0;
    },
  };
}

/** Every ownership record written for a workspace from now on, in order. */
function recordOwnership(store: FileSystemObjectStore, workspaceId: string) {
  const records: OwnershipRecord[] = [];
  const original = store.put.bind(store);
  store.put = (async (key, body, opts) => {
    const res = await original(key, body, opts);
    if (res !== "conflict" && key === `${workspaceStoragePrefix(workspaceId)}/own.json`) records.push(JSON.parse(String(body)));
    return res;
  }) as FileSystemObjectStore["put"];
  return records;
}

let httpMutationSeq = 0;

/** One `put` through `POST /sync/mutate` on `base`. */
function httpMutate(base: string, workspaceId: string, id: string, text: string): Promise<Response> {
  const n = ++httpMutationSeq;
  return fetch(`${base}/sync/mutate`, {
    method: "POST",
    headers: { authorization: `Bearer ${workspaceId}|probe`, "content-type": "application/json" },
    body: JSON.stringify({
      mutations: [
        {
          localSeq: n,
          clientEventId: `http-${n}-${id}`,
          op: { op: "put", model: "Memo", id, fields: { text }, syncGroups: GROUPS },
        },
      ],
    }),
  });
}

const openClusters = new Set<Cluster>();
export function registerClusterCleanup(): void {
  afterEach(async () => {
    await Promise.all([...openClusters].map((c) => c.close()));
    openClusters.clear();
  });
}
export const trackCluster = (c: Cluster) => {
  openClusters.add(c);
  return c;
};

export function defineClusterModeSuite(walMode: ClusterWalMode): void {
  describe(`3-replica cluster, walMode "${walMode}"`, () => {
    if (walMode === "follower") {
      test("clients on different replicas sync in real time: fan-out replica forwards writes and receives pushed deltas", async () => {
      const c = trackCluster(await startCluster(walMode));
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
      await write(onOwner, rid("m1"), "from the owner's socket");
      await until(() => onShard.get(Memo, rid("m1")) !== undefined, "the pushed delta on the fan-out replica");
      await until(() => owner.fanoutBus.stats.delivered > 0, "the fan-out bus push to record delivery");

      // Fan-out replica -> owner: the write is forwarded and sequenced there.
      await write(onShard, rid("m2"), "from the fan-out replica's socket");
      await until(() => onOwner.get(Memo, rid("m2")) !== undefined, "the forwarded write on the owner's socket");
      await until(() => settled(onOwner) && settled(onShard), "both clients to be acknowledged");
      expect(texts(onOwner)).toEqual(texts(onShard));
      expect(owner.sequencer(ws)!.manifest.headSeq).toBe(2);
      expect(other.ownedWorkspaceIds()).toEqual([]);

      // HTTP hits the non-owner too: it forwards to the owner.
      const delta = (await (await c.get(other, ws, "/sync/delta?lastSeq=0")).json()) as ServerBatch;
      expect(delta.events.map((e) => e.op.id)).toEqual([rid("m1"), rid("m2")]);

      // A connection there that follows only `m4`: its writes are confirmed by the event, or acknowledged.
      const narrow = new WebSocketSyncTransport({ baseUrl: other.url, token: `${ws}|carol`, userId: "carol" });
      const heard: Array<Pick<ServerBatch, "ackedClientEventIds"> & { events: string[] }> = [];
      narrow.onServerBatch((b) => heard.push({ events: b.events.map((e) => e.op.id), ackedClientEventIds: b.ackedClientEventIds }));
      const subscriptions = [subscriptionHash("Memo", "id", rid("m4")), ...Array.from({ length: 2_000 }, (_, i) => 4_000_000_000 + i)];
      await narrow.connect({ clientId: "carol", userId: "carol", syncGroups: GROUPS, lastSeq: 2, subscriptions });
      await narrow.sendMutations(["m3", "m4"].map((id, i) => ({ localSeq: i + 1, clientEventId: `carol-${id}`, op: { op: "put", model: "Memo", id: rid(id), fields: { text: id }, syncGroups: GROUPS } })));
      await until(() => heard.some((b) => b.events.length > 0) && heard.some((b) => b.ackedClientEventIds), "both answers");
      expect(heard.flatMap((b) => b.events)).toEqual([rid("m4")]);
      expect(heard.flatMap((b) => b.ackedClientEventIds ?? [])).toEqual(["carol-m3"]);
      expect((await narrow.fetchDelta(0, GROUPS, { subscriptions })).events.map((e) => e.op.id)).toEqual([rid("m4")]);
      narrow.disconnect();
      // Internal endpoints are closed without the cluster secret.
      expect((await fetch(`${owner.url}/__syncbase/cluster/commit`, { method: "POST", body: "{}" })).status).toBe(401);
      expect((await fetch(`${owner.url}/sync/bootstrap`)).status).toBe(401);
    });
    }

    // The epoch mode's own part of a graceful stop is in `cluster-s3.test.ts` and in "runGc after a graceful stop".
    if (walMode === "follower" || bothWalModes()) {
    test("graceful rolling restart: a surviving replica takes over a handed-back workspace with no lost mutation", async () => {
      const c = trackCluster(await startCluster(walMode));
      const ws = "rolling";
      const a = c.client(ws, "alice");
      const b = c.client(ws, "bob");
      await a.connect();
      await b.connect();
      for (let i = 0; i < 5; i++) await write(i % 2 ? a : b, rid(`before-${i}`), `before ${i}`);
      await until(() => settled(a) && settled(b) && texts(a).length === 5 && texts(b).length === 5, "five acknowledged writes");
      const first = c.ownerOf(ws)!;
      const epochBefore = (await c.ownership(ws)).epoch;
      const dataIds = await dataIdsOf(first, ws);
      expect(dataIds).toEqual({ "": expect.any(String) });

      const records = recordOwnership(c.store, ws);
      await c.gracefulStop(first);
      // Handed back, consolidated, lease gone: nothing to wait for and nothing to recover. A client
      // that reconnected already may have made a survivor the owner since.
      expect(records[0]).toMatchObject({ nodeId: "", epoch: epochBefore });
      expect((await c.manifest(ws)).flushedSeq).toBe(5);
      const leases = (await c.keys("nodes/")).map((o) => o.key).filter((k) => /^nodes\/[^/]+\.json$/.test(k));
      expect(leases).toHaveLength(2);

      // A survivor answers a cold HTTP delta, owned or not.
      const res = await c.get(c.live()[0]!, ws, "/sync/delta?lastSeq=5");
      expect(res.status).toBe(200);
      expect(((await res.json()) as ServerBatch).headSeq).toBe(5);
      // Clients reconnect through the load balancer and make one of them the owner.
      await until(() => c.ownerOf(ws) !== undefined, "a surviving replica to take over");
      const second = c.ownerOf(ws)!;
      expect(second).not.toBe(first);
      expect(records[1]).toMatchObject({ nodeId: second.nodeId, epoch: epochBefore + 1 });
      await until(async () => (await c.manifest(ws)).epoch === epochBefore + 1, "the new owner's manifest");

      // Clients reconnect through the load balancer and keep writing.
      for (let i = 0; i < 4; i++) await write(i % 2 ? a : b, rid(`after-${i}`), `after ${i}`);
      await until(() => settled(a) && settled(b) && texts(a).length === 9 && texts(b).length === 9, "both clients to converge after the restart");
      const fresh = c.client(ws, "carol");
      await fresh.connect();
      expect(texts(fresh)).toEqual(texts(a));
      expect(texts(fresh)).toHaveLength(9);

      // Every replica names the same data as the first owner did, so no client loads it again.
      for (const replica of c.live()) expect(await dataIdsOf(replica, ws)).toEqual(dataIds);

      // And once more: the second owner leaves too, the last replica carries on.
      await c.gracefulStop(second);
      await write(a, rid("last"), "on the last replica");
      await until(() => settled(a) && texts(b).length === 10, "the last replica to serve both clients");
      expect(c.ownerOf(ws)).toBe(c.live()[0]);
    }, 30_000);
    }

    test("hard crash failover: the survivor fences and recovers the dead owner's WAL, with zero lost acknowledged writes", async () => {
      // Nothing is consolidated or uploaded in the background: the acknowledged
      // writes live only in the hot WAL (follower disks, or wal/e1/) at the crash.
      const c = trackCluster(await startCluster(walMode, { bundleFlushIntervalMs: null }));
      const ws = "crash";
      const a = c.client(ws, "alice");
      const b = c.client(ws, "bob");
      await a.connect();
      await b.connect();
      const acked: string[] = [];
      for (let i = 0; i < 6; i++) {
        await write(i % 2 ? a : b, rid(`acked-${i}`), `acked ${i}`);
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
      await write(a, rid("during"), "written during the outage").catch(() => {});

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

    if (walMode === "follower") {
      test("idle workspaces are evicted and wake cold: read-through, pack catch-up when cheap, re-bootstrap past the cutoff", async () => {
      const c = trackCluster(await startCluster(walMode));
      const ws = "idle";
      const writer = c.client(ws, "alice");
      await writer.connect();
      // One row rewritten many times: a large pack next to a small segment.
      await write(writer, rid("hot"), "v0");
      const hot = writer.get(Memo, rid("hot"))!;
      for (let i = 1; i <= 25; i++) {
        hot.text = `v${i} ${"x".repeat(450)}`;
        await hot.save();
      }
      await until(() => settled(writer), "the rewrites to be acknowledged");
      const owner = c.ownerOf(ws)!;
      const headAfterRewrites = owner.sequencer(ws)!.manifest.headSeq;
      await owner.sequencer(ws)!.flushL0ToR2();
      for (let i = 0; i < 3; i++) await write(writer, rid(`small-${i}`), `small ${i}`);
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
      expect(recent.events.map((e) => e.op.id)).toEqual([rid("small-0"), rid("small-1"), rid("small-2")]);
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
      await write(fresh, rid("small-0b"), "after the wake");
      await until(() => settled(fresh) && writer.get(Memo, rid("small-0b")) !== undefined, "a write after the cold wake");
      expect(woke.sequencer(ws)!.loadedRowCount).toBe(1);
    }, 30_000);
    }

    test("workspaces are isolated and spread over the replicas; follower mode packs their commits into fewer bucket PUTs", async () => {
      const c = trackCluster(await startCluster(walMode, { bundleFlushIntervalMs: 30 }));
      // Node IDs change on every boot. Choose two tenants on one replica for the mixed
      // bundle and one on each other replica, rather than relying on a random split.
      const nodes = c.replicas.map(r => ({ nodeId: r.nodeId, ownerUrl: r.url }));
      const tenants = new Map(nodes.map(n => [n.nodeId, [] as string[]]));
      for (let i = 0; i < 100 && [...tenants.values()].some(group => group.length < 2); i++) {
        const name = rid(`tenant-${i}`);
        const owner = rendezvousPickOwner(workspaceStoragePrefix(name), nodes)!;
        tenants.get(owner.nodeId)!.push(name);
      }
      const names = [...tenants.values()].flatMap((group, i) => group.slice(0, i === 0 ? 2 : 1));
      expect(names).toHaveLength(4);
      const clients = new Map<string, SyncedStore>();
      await Promise.all(names.map(async (ws) => {
        const s = c.client(ws, "alice");
        await s.connect();
        clients.set(ws, s);
      }));
      await until(
        () => names.every((ws) => c.ownerOf(ws) !== undefined),
        "each workspace to claim an owner on WebSocket connect",
      );
      // Each workspace has exactly one owner, and no replica is asked to own them all.
      for (const ws of names) expect(c.replicas.filter((r) => r.ownedWorkspaceIds().includes(ws))).toHaveLength(1);
      expect(new Set(names.map((ws) => c.ownerOf(ws)!.nodeId)).size).toBe(3);

      const rounds = 3;
      for (let round = 0; round < rounds; round++) {
        await Promise.all(names.map((ws) => write(clients.get(ws)!, rid(`${ws}-${round}`), `${ws} round ${round}`)));
        await until(() => names.every((ws) => settled(clients.get(ws)!)), `round ${round} to be acknowledged`);
      }
      await Promise.all(names.map(async (ws) => {
        const mine = texts(clients.get(ws)!);
        expect(mine).toHaveLength(rounds);
        expect(mine.every((t) => t.startsWith(`${ws} `))).toBe(true);
        const fresh = c.client(ws, "bob");
        await fresh.connect();
        expect(texts(fresh)).toEqual(mine);
      }));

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

    if (walMode === "follower") {
      test("steady state: non-owner replicas route reads, writes and socket batches without one object-store read", async () => {
      // No background reload of the node leases and no GC while the reads are counted.
      const c = trackCluster(await startCluster(walMode, { peerRefreshMs: 60_000, gcIntervalMs: 0 }));
      const ws = "steady";
      const key = workspaceStoragePrefix(ws);
      const seed = c.client(ws, "alice", c.replicas[0]!.url);
      await seed.connect();
      await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed");
      const owner = c.ownerOf(ws)!;
      const others = c.replicas.filter((r) => r !== owner);
      const onShard = c.client(ws, "bob", others[0]!.url);
      await onShard.connect();
      await until(() => owner.fanoutBus.shards(key).includes(others[0]!.url), "the fan-out replica to register");

      // Warm up: every non-owner routes each kind of request once.
      await write(onShard, rid("warm-ws"), "warm over the socket");
      await until(() => settled(onShard), "the warm-up write");
      for (const [i, other] of others.entries()) {
        expect((await c.get(other, ws, "/sync/delta?lastSeq=0")).status).toBe(200);
        expect((await httpMutate(other.url, ws, rid(`warm-http-${i}`), "warm over HTTP")).status).toBe(200);
      }
      for (const other of others) expect(other.coordinator.peekCachedRemote(key)?.ownerUrl).toBe(owner.url);

      const gets = countGets(c.store);
      const rounds = 2;
      for (let i = 0; i < rounds; i++) {
        for (const [j, other] of others.entries()) {
          const res = await c.get(other, ws, "/sync/delta?lastSeq=0");
          expect(res.status).toBe(200);
          expect(((await res.json()) as ServerBatch).events.length).toBeGreaterThanOrEqual(3);
          expect((await httpMutate(other.url, ws, rid(`http-${i}-${j}`), `http ${i} ${j}`)).status).toBe(200);
        }
        await write(onShard, rid(`ws-${i}`), `socket ${i}`);
      }
      const total = 3 + rounds * 3;
      await until(() => settled(onShard) && texts(onShard).length === total && texts(seed).length === total, "every write on both sockets");
      // Include a shard re-registration in the steady state too.
      await Bun.sleep(30);

      expect(gets.ownership()).toEqual([]);
      expect(gets.keys).toEqual([]);
      expect(owner.sequencer(ws)!.manifest.headSeq).toBe(total);
      expect(c.replicas.filter((r) => r.ownedWorkspaceIds().includes(ws))).toEqual([owner]);
      expect((await c.ownership(ws)).epoch).toBe(1);
    });

    test("a stale cached owner answers 409 with the real owner, and the hint is followed without an object-store read", async () => {
      // Shards re-register only when a socket opens, so nothing repairs the cache behind the test's back.
      const c = trackCluster(await startCluster(walMode, { peerRefreshMs: 60_000, gcIntervalMs: 0, shardRefreshMs: 60_000 }));
      const ws = "stale-hint";
      const key = workspaceStoragePrefix(ws);
      const seed = c.client(ws, "alice", c.replicas[0]!.url);
      await seed.connect();
      await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed");
      const owner = c.ownerOf(ws)!;
      const [a, b] = c.replicas.filter((r) => r !== owner) as [ClusterSyncbaseServer, ClusterSyncbaseServer];
      await write(seed, rid("m1"), "before");
      await until(() => settled(seed), "the first write");
      // `b` knows the real owner; `a` is made to believe `b` owns the workspace.
      expect((await c.get(b, ws, "/sync/delta?lastSeq=0")).status).toBe(200);
      expect(b.coordinator.peekCachedRemote(key)?.ownerUrl).toBe(owner.url);
      const makeStale = () => {
        a.coordinator.invalidate(key);
        a.coordinator.hintRemote(key, b.url, b.nodeId);
        expect(a.coordinator.peekCachedRemote(key)?.ownerUrl).toBe(b.url);
      };
      const gets = countGets(c.store);

      // HTTP read.
      makeStale();
      const delta = await c.get(a, ws, "/sync/delta?lastSeq=0");
      expect(delta.status).toBe(200);
      expect(((await delta.json()) as ServerBatch).events.map((e) => e.op.id)).toEqual([rid("m1")]);
      expect(a.coordinator.peekCachedRemote(key)?.ownerUrl).toBe(owner.url);
      expect(gets.keys).toEqual([]);

      // HTTP write.
      makeStale();
      expect((await httpMutate(a.url, ws, rid("m2"), "over HTTP through a stale cache")).status).toBe(200);
      expect(a.coordinator.peekCachedRemote(key)?.ownerUrl).toBe(owner.url);
      expect(gets.keys).toEqual([]);

      // A socket opening on `a`: the shard registration follows the hint. (Its bootstrap reads segments, not ownership.)
      makeStale();
      const onA = c.client(ws, "bob", a.url);
      await onA.connect();
      await until(() => owner.fanoutBus.shards(key).includes(a.url), "the shard on a to register with the real owner");
      expect(a.coordinator.peekCachedRemote(key)?.ownerUrl).toBe(owner.url);
      expect(gets.ownership()).toEqual([]);

      // A batch from that socket: the commit follows the hint.
      makeStale();
      gets.reset();
      await write(onA, rid("m3"), "over a socket through a stale cache");
      await until(() => settled(onA) && texts(seed).length === 3, "the socket write to be sequenced by the real owner");
      expect(a.coordinator.peekCachedRemote(key)?.ownerUrl).toBe(owner.url);
      expect(gets.keys).toEqual([]);

      // Nobody claimed anything on the way.
      expect(c.replicas.filter((r) => r.ownedWorkspaceIds().includes(ws))).toEqual([owner]);
      expect(await c.ownership(ws)).toMatchObject({ nodeId: owner.nodeId, epoch: 1 });
      expect(owner.sequencer(ws)!.manifest.headSeq).toBe(3);
    });
    }

    test("runGc removes a dead node's logs, old WAL files and orphan segments, and every write stays readable", async () => {
      const c = trackCluster(await startCluster(walMode, { gcIntervalMs: 0 }));
      const ws = "gc";
      const key = workspaceStoragePrefix(ws);
      const a = c.client(ws, "alice");
      const b = c.client(ws, "bob");
      await a.connect();
      await b.connect();
      const expected: string[] = [];
      for (let i = 0; i < 6; i++) {
        await write(i % 2 ? a : b, rid(`first-${i}`), `first owner ${i}`);
        expected.push(`first owner ${i}`);
      }
      await until(() => settled(a) && settled(b) && texts(a).length === 6 && texts(b).length === 6, "six acknowledged writes");
      const dead = c.ownerOf(ws)!;
      if (walMode === "follower") {
        await dead.bundler!.flush();
        expect((await c.keys(nodeBundleKeyPrefix(dead.nodeId))).some((o) => o.size > 0)).toBe(true);
      }
      const deadLease = JSON.parse(await (await c.store.get(nodeLeaseKey(dead.nodeId)))!.text()) as { expiresAt: number };

      await c.crash(dead);
      await until(() => c.ownerOf(ws) !== undefined, "a survivor to take over", 15_000);
      const next = c.ownerOf(ws)!;
      await until(
        () =>
          a.connectionState === "connected" &&
          b.connectionState === "connected" &&
          settled(a) &&
          settled(b) &&
          c.live().every((r) => r === next || r.socketCount(ws) === 0 || next.fanoutBus.shards(key).includes(r.url)),
        "the clients to reconnect and surviving shards to register",
      );
      expect((await c.manifest(ws)).epoch).toBe(2);

      // The dead node's lease has not run out: its logs are not touched, whatever the grace.
      if (Date.now() < deadLease.expiresAt - 50) {
        const early = await next.runGc({ graceMs: 0 });
        expect(early.prunedDeadNodes).toEqual([]);
        expect(early.deadNodeBundlesDeleted).toEqual([]);
        expect(early.expiredLeasesDeleted).toEqual([]);
        // Epoch 1 is below the manifest epoch: its trim marker goes, its seal stays.
        if (walMode === "epoch") expect(early.walOrphansDeleted.every((k) => k.endsWith(".floor"))).toBe(true);
        expect(early.errors).toEqual([]);
      }

      // Consolidations, a compaction, and a write that only lives in the new owner's WAL.
      for (let i = 0; i < 3; i++) {
        await write(a, rid(`second-${i}`), `second owner ${i}`);
        expected.push(`second owner ${i}`);
        await until(() => settled(a), "a write on the new owner");
        await next.sequencer(ws)!.flushL0ToR2();
      }
      await next.sequencer(ws)!.compactLeveled({ force: true });
      await write(a, rid("hot"), "only in the WAL");
      expected.push("only in the WAL");
      await until(() => settled(a) && texts(b).length === expected.length, "the hot write");
      expect((await c.manifest(ws)).flushedSeq).toBe(9);

      // Debris: what a compaction leaves when it crashes before its manifest swap.
      const orphanSegment = `${key}/segments/seg-crashed-compaction.sbseg`;
      const orphanManifest = `${key}/manifests/crashed.json`;
      const orphanIndexFile = `${key}/index/idx-t1-crashed-0000.sbidx`;
      const orphanIndexLevels = `${key}/manifests/idx-crashed.json`;
      for (const debris of [orphanSegment, orphanManifest, orphanIndexFile, orphanIndexLevels]) await c.store.put(debris, "garbage");
      let pipelinedOrphan: string | null = null;
      if (walMode === "epoch") {
        // And a batch the dead owner had in flight past the slot its epoch was sealed at.
        const e1 = await c.keys(epochWalDir(key, 1));
        const seal = e1.find((o) => o.size === 0 && o.key.endsWith(".sbwal"))!;
        const sealNum = Number(/(\d{10})\.sbwal$/.exec(seal.key)![1]);
        const live = (await c.keys(epochWalDir(key, 2))).find((o) => o.size > 0 && o.key.endsWith(".sbwal"))!;
        pipelinedOrphan = epochWalKey(key, 1, sealNum + 2);
        await c.store.put(pipelinedOrphan, await (await c.store.get(live.key))!.text());
      }

      // Advance the crashed node's lease past expiry (live replicas keep their 5 s TTL).
      await c.store.put(nodeLeaseKey(dead.nodeId), JSON.stringify({ ...deadLease, expiresAt: Date.now() - 1 }));

      // The default grace protects everything that young.
      const guarded = await next.runGc();
      expect(guarded.segmentsDeleted).toEqual([]);
      expect(guarded.deadNodeBundlesDeleted).toEqual([]);
      expect(guarded.walOrphansDeleted.filter((k) => k.endsWith(".sbwal"))).toEqual([]);
      expect(guarded.errors).toEqual([]);
      // The lease of a node the health check reports dead is all an epoch-mode node leaves under `nodes/`: it
      // goes as soon as it has run out. In follower mode it stays until the node's bundle log is pruned.
      expect(guarded.expiredLeasesDeleted).toEqual(walMode === "epoch" ? [nodeLeaseKey(dead.nodeId)] : []);
      // Flush the new owner's pending bundle so `liveWalBefore` below is a stable snapshot.
      if (walMode === "follower") await next.bundler!.flush();
      const liveWalBefore = walMode === "epoch" ? await c.keys(epochWalDir(key, 2)) : await c.keys(nodeBundleKeyPrefix(next.nodeId));
      const leasesBefore = (await c.keys("nodes/")).map((o) => o.key).filter((k) => /^nodes\/[^/]+\.json$/.test(k));
      expect(leasesBefore).toHaveLength(walMode === "epoch" ? 2 : 3);

      // A dry run names what a real pass would delete and leaves the bucket as it is.
      const allKeys = async () => (await c.keys("")).map((o) => o.key).filter((k) => !k.startsWith(nodeBundleKeyPrefix(next.nodeId)));
      const bucketBefore = await allKeys();
      const dry = await next.runGc({ graceMs: 0, dryRun: true });
      expect(dry.errors).toEqual([]);
      expect([dry.segmentsDeleted, dry.walOrphansDeleted, dry.deadNodeBundlesDeleted, dry.prunedDeadNodes, dry.expiredLeasesDeleted]).toEqual([[], [], [], [], []]);
      expect(dry.resources.segments.wouldDelete).toEqual([orphanSegment]);
      expect(dry.resources.manifests.wouldDelete).toEqual([orphanManifest]);
      expect(dry.resources.index.wouldDelete.sort()).toEqual([orphanIndexFile, orphanIndexLevels].sort());
      if (walMode === "epoch") expect(dry.resources.wal.wouldDelete).toContain(pipelinedOrphan!);
      else expect(dry.resources.deadNodeBundles.wouldDelete).toContain(nodeLeaseKey(dead.nodeId));
      expect(await allKeys()).toEqual(bucketBefore);
      // One resource at a time, each by its own policy: the index is off, levels manifests need an hour.
      const picky = await next.runGc({
        graceMs: 0,
        resources: ["manifests", "index"],
        gc: { index: { enabled: false }, manifests: { minAgeMs: 3_600_000 } },
      });
      expect(picky.resources).toEqual(emptyGcReport().resources);
      expect(await allKeys()).toEqual(bucketBefore);

      // Two calls at once run one after the other: the second finds nothing left.
      const [swept, again] = await Promise.all([next.runGc({ graceMs: 0 }), next.runGc({ graceMs: 0 })]);
      expect(swept.errors).toEqual([]);
      expect(swept.segmentsDeleted).toContain(orphanSegment);
      expect(swept.segmentsDeleted).toContain(orphanManifest);
      expect(again).toEqual({
        segmentsDeleted: [],
        walOrphansDeleted: [],
        deadNodeBundlesDeleted: [],
        prunedDeadNodes: [],
        expiredLeasesDeleted: [],
        // Nothing left to report either: the seals are too young to be named by the dry run they get.
        resources: emptyGcReport().resources,
        errors: [],
      });
      // The same keys per resource: debris of the search index is its own resource, like levels manifests.
      expect(swept.resources.segments.deleted).toEqual([orphanSegment]);
      expect(swept.resources.manifests.deleted).toEqual([orphanManifest]);
      expect(swept.resources.index.deleted.sort()).toEqual([orphanIndexFile, orphanIndexLevels].sort());
      expect(await c.store.get(orphanIndexLevels)).toBeNull();
      expect(await c.store.get(orphanSegment)).toBeNull();

      if (walMode === "follower") {
        expect(swept.prunedDeadNodes).toEqual([dead.nodeId]);
        expect(swept.deadNodeBundlesDeleted).toContain(nodeLeaseKey(dead.nodeId));
        expect(swept.deadNodeBundlesDeleted.some((k) => k.startsWith(`nodes/${dead.nodeId}/recovered/`))).toBe(true);
        expect(swept.deadNodeBundlesDeleted.some((k) => k.startsWith(nodeBundleKeyPrefix(dead.nodeId)))).toBe(true);
        // Only the seal is left, so the dead node stays fenced should it ever wake up.
        const left = await c.keys(`nodes/${dead.nodeId}/`);
        expect(left).toHaveLength(1);
        expect(left[0]!.size).toBe(0);
        expect(left[0]!.key.startsWith(nodeBundleKeyPrefix(dead.nodeId))).toBe(true);
        expect(swept.walOrphansDeleted).toEqual([]);
        expect(swept.expiredLeasesDeleted).toEqual([]);
      } else {
        expect(swept.walOrphansDeleted).toContain(pipelinedOrphan!);
        expect(swept.prunedDeadNodes).toEqual([]);
        // Epoch 1 keeps its seals and nothing else.
        const e1 = await c.keys(epochWalDir(key, 1));
        expect(e1.length).toBeGreaterThan(0);
        expect(e1.every((o) => o.size === 0 && o.key.endsWith(".sbwal"))).toBe(true);
      }
      // The live replicas' leases and the new owner's WAL are untouched.
      const leasesAfter = (await c.keys("nodes/")).map((o) => o.key).filter((k) => /^nodes\/[^/]+\.json$/.test(k));
      expect(leasesAfter).toEqual(leasesBefore.filter((k) => k !== nodeLeaseKey(dead.nodeId)));
      expect(leasesAfter).toHaveLength(2);
      expect(walMode === "epoch" ? await c.keys(epochWalDir(key, 2)) : await c.keys(nodeBundleKeyPrefix(next.nodeId))).toEqual(liveWalBefore);
      // A replica that owns nothing sweeps without harm.
      const bystander = c.live().find((r) => r !== next)!;
      expect((await bystander.runGc({ graceMs: 0 })).errors).toEqual([]);

      // The seals left behind are a dry run of their own: named once they are old enough, never deleted...
      const sealsOf = async () =>
        (walMode === "epoch" ? await c.keys(epochWalDir(key, 1)) : await c.keys(`nodes/${dead.nodeId}/`)).map((o) => o.key);
      const seals = await sealsOf();
      expect(seals.length).toBeGreaterThan(0);
      expect(next.gcPolicies.walSeals).toEqual({ enabled: true, minAgeMs: 7 * 24 * 3_600_000, intervalMs: 0, dryRun: true });
      const named = await next.runGc({ gc: { walSeals: { minAgeMs: 0 } } });
      expect(named.errors).toEqual([]);
      expect(named.resources.walSeals).toEqual({ deleted: [], wouldDelete: seals });
      // ...not by a real pass of everything else either.
      expect((await next.runGc({ graceMs: 0, dryRun: false })).resources.walSeals).toEqual({ deleted: [], wouldDelete: [] });
      expect(await sealsOf()).toEqual(seals);
      // Only the policy of the seals themselves deletes them. Seals an epoch still read needs are not touched.
      const unsealed = await next.runGc({ gc: { walSeals: { minAgeMs: 0, dryRun: false } } });
      expect(unsealed.errors).toEqual([]);
      expect(unsealed.resources.walSeals).toEqual({ deleted: seals, wouldDelete: [] });
      expect(await sealsOf()).toEqual([]);
      expect(walMode === "epoch" ? await c.keys(epochWalDir(key, 2)) : await c.keys(nodeBundleKeyPrefix(next.nodeId))).toEqual(liveWalBefore);

      // Everything is still there for an owner that starts from the bucket: the
      // new owner crashes too, and the last replica recovers its WAL and reads
      // the segments with a cold cache.
      await c.crash(next);
      await until(() => c.ownerOf(ws) !== undefined, "the last replica to take over", 15_000);
      expect(c.ownerOf(ws)).toBe(bystander);
      const fresh = c.client(ws, "carol", bystander.url);
      await fresh.connect();
      await until(() => texts(fresh).length === expected.length, "every write on the last replica", 15_000);
      expect(texts(fresh)).toEqual([...expected].sort());
      expect(bystander.sequencer(ws)!.manifest.headSeq).toBe(expected.length);
    }, 60_000);

    test("runGc after a graceful stop: the stopped node's sealed bundle log is pruned, and nothing of it is left to expire", async () => {
      const c = trackCluster(await startCluster(walMode, { gcIntervalMs: 0 }));
      const ws = "gc-graceful";
      const a = c.client(ws, "alice");
      await a.connect();
      for (let i = 0; i < 4; i++) await write(a, rid(`m-${i}`), `memo ${i}`);
      await until(() => settled(a) && texts(a).length === 4, "four acknowledged writes");
      const first = c.ownerOf(ws)!;
      if (walMode === "follower") await first.bundler!.flush();

      a.disconnect();
      await until(() => c.replicas.every((r) => r.socketCount(ws) === 0), "the sockets to close");
      await c.gracefulStop(first);
      expect((await c.manifest(ws)).flushedSeq).toBe(4);
      // The node deleted its own lease.
      expect(await c.store.get(nodeLeaseKey(first.nodeId))).toBeNull();
      const logBefore = await c.keys(nodeBundleKeyPrefix(first.nodeId));
      if (walMode === "follower") {
        // Its bundle log ends in a seal it wrote itself.
        expect(logBefore.length).toBeGreaterThanOrEqual(2);
        expect(logBefore.at(-1)!.size).toBe(0);
        expect(logBefore.slice(0, -1).every((o) => o.size > 0)).toBe(true);
        expect(first.bundler!.fenced).toBe(true);
      } else {
        expect(logBefore).toEqual([]);
      }

      const survivor = c.live()[0]!;
      // Young bundles are kept by the default grace.
      const guarded = await survivor.runGc();
      expect(guarded.deadNodeBundlesDeleted).toEqual([]);
      expect(guarded.expiredLeasesDeleted).toEqual([]);
      const swept = await survivor.runGc({ graceMs: 0 });
      expect(swept.errors).toEqual([]);
      expect(swept.expiredLeasesDeleted).toEqual([]);
      if (walMode === "follower") {
        expect(swept.prunedDeadNodes).toEqual([first.nodeId]);
        expect(swept.deadNodeBundlesDeleted.sort()).toEqual(logBefore.slice(0, -1).map((o) => o.key));
        expect(await c.keys(`nodes/${first.nodeId}/`)).toEqual([logBefore.at(-1)!]);
      } else {
        expect(swept.prunedDeadNodes).toEqual([]);
      }
      // The live replicas are untouched.
      const leases = (await c.keys("nodes/")).map((o) => o.key).filter((k) => /^nodes\/[^/]+\.json$/.test(k));
      expect(leases.sort()).toEqual(c.live().map((r) => nodeLeaseKey(r.nodeId)).sort());

      // Every write is still readable, and the workspace keeps taking writes.
      await a.connect();
      await write(a, rid("after"), "after the sweep");
      await until(() => settled(a) && texts(a).length === 5, "a write on the next owner");
      const fresh = c.client(ws, "bob", survivor.url);
      await fresh.connect();
      await until(() => texts(fresh).length === 5, "every write on a fresh client");
      expect(texts(fresh)).toEqual(texts(a));
    }, 30_000);

    if (walMode === "follower") {
      test("with autoCompaction off, a WorkspaceCompactor outside the replicas lands its step across the owner's crash and takeover", async () => {
      const c = trackCluster(await startCluster(walMode, { autoCompaction: false, gcIntervalMs: 0 }));
      const ws = "external-compactor";
      const key = workspaceStoragePrefix(ws);
      const a = c.client(ws, "alice");
      await a.connect();
      const expected: string[] = [];
      const first = async () => c.ownerOf(ws)!;
      for (let i = 0; i < 4; i++) {
        await write(a, rid(`first-${i}`), `first owner ${i}`);
        expected.push(`first owner ${i}`);
        await until(() => settled(a), "a write on the first owner");
        await (await first()).sequencer(ws)!.flushL0ToR2();
      }
      await write(a, rid("hot"), "only in the first owner's WAL");
      expected.push("only in the first owner's WAL");
      await until(() => settled(a), "the hot write");
      const dead = await first();
      await dead.sequencer(ws)!.waitForBackgroundWork();
      // Four consolidations and nobody compacted.
      const before = await c.manifest(ws);
      expect(before).toMatchObject({ epoch: 1, compactorEpoch: 0, flushedSeq: 4, levels: null });
      expect(before.l0).toHaveLength(4);
      expect(c.metrics.some((m) => m.type === "compact")).toBe(false);

      // The compactor of another process: the bucket and the schema are all it has.
      let beforeSwap: (() => Promise<void>) | null = null;
      const bucket = new FaultInjectingObjectStore(c.store, {
        delayMs: (op, k) => (beforeSwap && op === "put" && k === `${key}/manifest.json` ? 1 : 0),
        sleep: async () => {
          const run = beforeSwap;
          beforeSwap = null;
          await run?.();
        },
      });
      const compactor = new WorkspaceCompactor({ store: bucket, prefix: key, schema: buildSchemaDescriptor([Memo]) });
      expect(await compactor.claim()).toBe(1);

      // Its outputs are uploaded; before it swaps, the owner crashes and a survivor takes over and consolidates.
      let next: ClusterSyncbaseServer | undefined;
      beforeSwap = async () => {
        await c.crash(dead);
        await until(() => c.ownerOf(ws) !== undefined, "a survivor to take over", 15_000);
        next = c.ownerOf(ws)!;
        await until(() => settled(a), "the client to reconnect");
        await write(a, rid("second"), "second owner");
        expected.push("second owner");
        await until(() => settled(a), "a write on the second owner");
        await next.sequencer(ws)!.flushL0ToR2();
      };
      const ran = await compactor.compact({ force: true });
      expect(ran.rows.map((r) => [r.status, r.swapAttempts, r.inputs.length])).toEqual([["compacted", 2, 4]]);
      expect(ran.index.every((r) => r.status === "compacted")).toBe(true);
      expect(next).toBeDefined();
      expect(next).not.toBe(dead);

      // The new owner's epoch and segments, the compactor's levels, and the compactor epoch nobody else touched.
      const after = await c.manifest(ws);
      expect(after).toMatchObject({ epoch: 2, compactorEpoch: 1, flushedSeq: 6 });
      expect(after.levels).not.toBeNull();
      expect(after.l0.map((s) => s.id).filter((id) => before.l0.some((s) => s.id === id))).toEqual([]);
      expect(after.l0.length).toBeGreaterThan(0);
      expect(c.metrics.some((m) => m.type === "compact")).toBe(false);

      // The owner writes over the layout it did not make, its GC keeps all of it, and a cold client reads every write.
      await write(a, rid("third"), "after the compaction");
      expected.push("after the compaction");
      await until(() => settled(a), "a write after the compaction");
      await next!.sequencer(ws)!.flushL0ToR2();
      const swept = await next!.runGc({ graceMs: 0 });
      expect(swept.errors).toEqual([]);
      const reader = c.client(ws, "bob", c.live().find((r) => r !== next)!.url);
      await reader.connect();
      await until(() => texts(reader).length === expected.length, "every write on a fresh client");
      expect(texts(reader)).toEqual([...expected].sort());
      expect(texts(a)).toEqual([...expected].sort());

      // The compactor is still the one in charge.
      expect((await compactor.compact({ force: true })).rows.map((r) => r.status)).toEqual(["compacted"]);
      expect(await c.manifest(ws)).toMatchObject({ epoch: 2, compactorEpoch: 1, flushedSeq: 7, l0: [] });
    }, 30_000);

    test("runGc keeps what a compaction replaced while its checkpoint lives, deletes it once expired, and the owner writes on", async () => {
      const lifetime = 2_000;
      const c = trackCluster(await startCluster(walMode, { gcIntervalMs: 0, checkpointLifetimeMs: lifetime }));
      const ws = "gc-checkpoints";
      const key = workspaceStoragePrefix(ws);
      const a = c.client(ws, "alice");
      await a.connect();
      await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed");
      const owner = c.ownerOf(ws)!;
      const seq = owner.sequencer(ws)!;
      for (let i = 0; i < 3; i++) {
        await write(a, rid(`m-${i}`), `memo ${i}`);
        await until(() => settled(a), "an acknowledged write");
        await seq.flushL0ToR2();
      }
      const objects = async () =>
        (await c.keys(`${key}/`)).map((o) => o.key).filter((k) => /\/(segments|index|manifests)\//.test(k)).sort();
      const before = await objects();
      expect(before.filter((k) => k.includes("/segments/"))).toHaveLength(3);

      // Rows and index are merged: everything the previous manifest named is replaced, and kept.
      const compactedAt = Date.now();
      await seq.compactLeveled({ force: true });
      const pinned = (await c.manifest(ws)).checkpoints!;
      expect(pinned.length).toBeGreaterThan(0);
      expect(pinned.every((cp) => cp.expiresAtMs! >= compactedAt + lifetime)).toBe(true);
      const named = await manifestObjectKeys(c.store, key, parseManifestV2(await c.manifest(ws)));
      expect(before.filter((k) => named.has(k))).toEqual([]);

      // Without grace, but before the checkpoints expire: nothing goes.
      const early = await owner.runGc({ graceMs: 0 });
      expect(early.errors).toEqual([]);
      expect(early.segmentsDeleted).toEqual([]);
      expect((await objects()).filter((k) => before.includes(k))).toEqual(before);

      // Expired: the collector removes the checkpoints from the manifest and deletes what they kept.
      // The clock moves past them; the node leases (5 s) still hold.
      const now = Date.now;
      const ahead = Math.max(...pinned.map((cp) => cp.expiresAtMs!)) + 1 - now();
      Date.now = () => now() + ahead;
      onTestFinished(() => {
        Date.now = now;
      });
      // A dry run reports them and leaves the manifest and every object alone.
      const dry = await owner.runGc({ graceMs: 0, dryRun: true });
      expect(dry.errors).toEqual([]);
      expect(dry.segmentsDeleted).toEqual([]);
      const wouldGo = [...dry.resources.segments.wouldDelete, ...dry.resources.manifests.wouldDelete, ...dry.resources.index.wouldDelete];
      for (const k of before) expect(wouldGo).toContain(k);
      expect((await c.manifest(ws)).checkpoints).toEqual(pinned);
      expect((await objects()).filter((k) => before.includes(k))).toEqual(before);

      const swept = await owner.runGc({ graceMs: 0 });
      expect(swept.errors).toEqual([]);
      for (const k of before) expect(swept.segmentsDeleted).toContain(k);
      expect((await c.manifest(ws)).checkpoints).toBeUndefined();
      expect(await objects()).toEqual([...named].sort());
      expect(seq.manifestV2!.checkpoints).toBeUndefined();

      // The owner consolidates onto the manifest the collector wrote, and a cold client reads everything.
      await write(a, rid("after"), "after the sweep");
      await until(() => settled(a), "a write after the sweep");
      await seq.flushL0ToR2();
      expect((await c.manifest(ws)).flushedSeq).toBe(4);
      const fresh = c.client(ws, "bob", c.live().find((r) => r !== owner)!.url);
      await fresh.connect();
      await until(() => texts(fresh).length === 4, "every write on a fresh client");
      expect(texts(fresh)).toEqual(texts(a));
    }, 30_000);
    }
  });
}
