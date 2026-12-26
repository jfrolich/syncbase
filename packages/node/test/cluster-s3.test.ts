/**
 * RFC 0002: three real Bun replicas of `createClusterSyncbaseServer`, each
 * with its own `S3ObjectStore` talking HTTP + AWS SigV4 to one S3 endpoint
 * (the in-process mock of `mock-s3.ts`), for both multi-node WAL modes.
 * Every object-store call here is a signed HTTP request the mock records.
 */

import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Model, type ServerBatch, SyncedStore, WebSocketSyncTransport, field, model } from "@syncbase/client";
import { transportStore } from "../../client/test/transport-store.ts";
import {
  type AuthenticatedUser,
  type ManifestV2,
  type OwnershipRecord,
  epochWalDir,
  nodeBundleKeyPrefix,
  nodeLeaseKey,
  workspaceStoragePrefix,
} from "@syncbase/runtime";
import {
  type ClusterServerOptions,
  type ClusterSyncbaseServer,
  type ClusterWalMode,
  S3ObjectStore,
  createClusterSyncbaseServer,
} from "../src/index.ts";
import { bothWalModes } from "./cluster-suite.ts";
import { type MockS3, startMockS3 } from "./mock-s3.ts";
import { rid } from "../../client/test/rid.ts";

@model({ name: "Memo", loadStrategy: "instant" })
class Memo extends Model {
  @field() accessor text = "";
}

const GROUPS = ["team:all"];
const BUCKET = "syncbase-cluster";
const KEY_PREFIX = "prod/syncbase";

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
    await Bun.sleep(1);
  }
}

interface S3Cluster {
  mock: MockS3;
  /** The bucket as the test reads it, through its own signed client. */
  store: S3ObjectStore;
  replicas: ClusterSyncbaseServer[];
  live(): ClusterSyncbaseServer[];
  ownerOf(workspaceId: string): ClusterSyncbaseServer | undefined;
  /** Hard crash: no flush, no release, and the cluster health check reports the node dead. */
  crash(replica: ClusterSyncbaseServer): Promise<void>;
  gracefulStop(replica: ClusterSyncbaseServer): Promise<void>;
  client(workspaceId: string, userId: string, replica: ClusterSyncbaseServer): SyncedStore;
  get(replica: ClusterSyncbaseServer, workspaceId: string, pathAndQuery: string): Promise<Response>;
  manifest(workspaceId: string): Promise<ManifestV2>;
  ownership(workspaceId: string): Promise<OwnershipRecord>;
  keys(prefix: string): Promise<Array<{ key: string; size: number }>>;
  /** Requests the S3 endpoint got since `mark`, as `[method, object key or "?list"]`. */
  requestsSince(mark: number): Array<{ method: string; key: string }>;
  close(): Promise<void>;
}

async function startS3Cluster(walMode: ClusterWalMode, overrides: Partial<ClusterServerOptions> = {}): Promise<S3Cluster> {
  const dir = mkdtempSync(path.join(os.tmpdir(), `syncbase-cluster-s3-${walMode}-`));
  const mock = startMockS3(BUCKET);
  const newStore = () =>
    new S3ObjectStore({
      endpoint: `http://127.0.0.1:${mock.server.port}`,
      bucket: BUCKET,
      region: "auto",
      accessKeyId: "test-access-key",
      secretAccessKey: "test-secret-key",
      keyPrefix: KEY_PREFIX,
      retryBaseDelayMs: 5,
    });
  const store = newStore();
  const dead = new Set<string>();
  const stopped = new Set<ClusterSyncbaseServer>();
  const stores: SyncedStore[] = [];
  const replicas: ClusterSyncbaseServer[] = [];
  for (let i = 0; i < 3; i++) {
    replicas.push(
      await createClusterSyncbaseServer({
        models: [Memo],
        // One client per replica, as separate processes would have.
        objectStore: newStore(),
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
        peerRefreshMs: 50,
        shardRefreshMs: 40,
        idleEvictMs: 0,
        gcIntervalMs: 0,
        clusterSecret: "cluster-s3-secret",
        isNodeAlive: (nodeId) => (dead.has(nodeId) ? false : undefined),
        ...overrides,
      }),
    );
  }
  await Promise.all(replicas.map((r) => r.refreshPeers()));
  const live = () => replicas.filter((r) => !stopped.has(r));
  const readJson = async <T,>(key: string): Promise<T> => {
    const obj = await store.get(key);
    if (!obj) throw new Error(`missing ${key}`);
    return JSON.parse(await obj.text()) as T;
  };
  const bucketPath = `/${BUCKET}/${KEY_PREFIX}/`;
  return {
    mock,
    store,
    replicas,
    live,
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
    client(workspaceId, userId, replica) {
      const s = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: replica.url, token: `${workspaceId}|${userId}`, userId, reconnectBaseDelayMs: 8 }),
        userId,
        syncGroups: GROUPS,
      });
      stores.push(s);
      return s;
    },
    get: (replica, workspaceId, pathAndQuery) =>
      fetch(`${replica.url}${pathAndQuery}`, { headers: { authorization: `Bearer ${workspaceId}|probe` } }),
    manifest: (workspaceId) => readJson<ManifestV2>(`${workspaceStoragePrefix(workspaceId)}/manifest.json`),
    ownership: (workspaceId) => readJson<OwnershipRecord>(`${workspaceStoragePrefix(workspaceId)}/own.json`),
    async keys(prefix) {
      const out: Array<{ key: string; size: number }> = [];
      let startAfter: string | undefined;
      for (;;) {
        const page = await store.list({ prefix, ...(startAfter !== undefined ? { startAfter } : {}) });
        for (const o of page.objects) out.push({ key: o.key, size: o.size });
        if (!page.truncated || page.objects.length === 0) return out;
        startAfter = page.nextCursor ?? page.objects.at(-1)!.key;
      }
    },
    requestsSince(mark) {
      return mock.requests.slice(mark).map((r) => {
        const pathname = decodeURIComponent(r.path.split("?")[0]!);
        return {
          method: r.method,
          key: r.path.includes("list-type=2") ? "?list" : pathname.startsWith(bucketPath) ? pathname.slice(bucketPath.length) : pathname,
        };
      });
    },
    async close() {
      for (const s of stores) s.dispose();
      await Promise.all(live().map((r) => r.stop({ release: false }).catch(() => {})));
      mock.server.stop(true);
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

const settled = (s: SyncedStore) => s.pendingCount === 0 && s.provisionalMutationCount === 0;

let httpMutationSeq = 0;

function httpMutate(replica: ClusterSyncbaseServer, workspaceId: string, id: string, text: string): Promise<Response> {
  const n = ++httpMutationSeq;
  return fetch(`${replica.url}/sync/mutate`, {
    method: "POST",
    headers: { authorization: `Bearer ${workspaceId}|probe`, "content-type": "application/json" },
    body: JSON.stringify({
      mutations: [
        {
          localSeq: n,
          clientEventId: `s3-http-${n}-${id}`,
          op: { op: "put", model: "Memo", id, fields: { text }, syncGroups: GROUPS },
        },
      ],
    }),
  });
}

const isLease = (key: string) => /^nodes\/[^/]+\.json$/.test(key);

const openClusters = new Set<S3Cluster>();
afterEach(async () => {
  await Promise.all([...openClusters].map((c) => c.close()));
  openClusters.clear();
});

async function startManagedS3Cluster(
  walMode: ClusterWalMode,
  overrides: Partial<ClusterServerOptions> = {},
): Promise<S3Cluster> {
  const c = await startS3Cluster(walMode, overrides);
  openClusters.add(c);
  return c;
}

for (const walMode of ["follower", "epoch"] as const) {
  describe(`3-replica cluster on S3ObjectStore over HTTP SigV4, walMode "${walMode}"`, () => {
    if (walMode === "follower") {
      test("live WebSocket sync across replicas: a write on a non-owner replica reaches a client on another one", async () => {
      const c = await startManagedS3Cluster(walMode);
      const ws = "s3-live";
      const seed = c.client(ws, "alice", c.replicas[0]!);
      await seed.connect();
      await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed");
      const owner = c.ownerOf(ws)!;
      const [first, second] = c.replicas.filter((r) => r !== owner) as [ClusterSyncbaseServer, ClusterSyncbaseServer];
      expect(await c.ownership(ws)).toMatchObject({ nodeId: owner.nodeId, epoch: 1 });

      const writer = c.client(ws, "bob", first);
      const reader = c.client(ws, "carol", second);
      await writer.connect();
      await reader.connect();
      await until(
        () => [first, second].every((r) => owner.fanoutBus.shards(workspaceStoragePrefix(ws)).includes(r.url)),
        "both fan-out replicas to register with the owner",
      );

      const delivered: number[] = [];
      for (let i = 0; i < 5; i++) {
        const started = performance.now();
        await write(writer, rid(`live-${i}`), `live ${i}`);
        await until(() => reader.get(Memo, rid(`live-${i}`)) !== undefined, `delta ${i} on the other replica`);
        delivered.push(performance.now() - started);
      }
      await until(() => settled(writer) && texts(seed).length === 5, "the owner's client to see every write");
      expect(texts(reader)).toEqual(texts(writer));
      expect(texts(reader)).toHaveLength(5);
      expect(owner.sequencer(ws)!.manifest.headSeq).toBe(5);
      // Only the owner ever held the workspace.
      expect(c.replicas.filter((r) => r.ownedWorkspaceIds().includes(ws))).toEqual([owner]);

      // Everything the replicas did went to S3 as signed requests under the key prefix.
      if (walMode === "follower") await owner.bundler!.flush();
      expect(c.mock.requests.length).toBeGreaterThan(0);
      expect(c.mock.requests.every((r) => r.headers["authorization"]?.startsWith("AWS4-HMAC-SHA256"))).toBe(true);
      expect(c.mock.mem.keys().every((k) => k.startsWith(`${KEY_PREFIX}/`))).toBe(true);
      const walPuts = c
        .requestsSince(0)
        .filter((r) => r.method === "PUT" && (walMode === "follower" ? r.key.startsWith("nodes/") && !isLease(r.key) : r.key.includes("/wal/")));
      expect(walPuts.length).toBeGreaterThan(0);
    }, 30_000);

    test("steady state: once warm, requests on non-owner replicas cause 0 S3 GETs", async () => {
      // No background reload of the node leases and no GC while the requests are counted.
      const c = await startManagedS3Cluster(walMode, { peerRefreshMs: 60_000, leaseRenewIntervalMs: 60 });
      const ws = "s3-steady";
      const key = workspaceStoragePrefix(ws);
      const seed = c.client(ws, "alice", c.replicas[0]!);
      await seed.connect();
      await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed");
      const owner = c.ownerOf(ws)!;
      const others = c.replicas.filter((r) => r !== owner);
      const onShard = c.client(ws, "bob", others[0]!);
      await onShard.connect();
      await until(() => owner.fanoutBus.shards(key).includes(others[0]!.url), "the fan-out replica to register");

      // Warm up: every non-owner routes each kind of request once.
      await write(onShard, rid("warm-ws"), "warm over the socket");
      await until(() => settled(onShard), "the warm-up write");
      for (const [i, other] of others.entries()) {
        expect((await c.get(other, ws, "/sync/delta?lastSeq=0")).status).toBe(200);
        expect((await httpMutate(other, ws, rid(`warm-http-${i}`), "warm over HTTP")).status).toBe(200);
      }
      for (const other of others) expect(other.coordinator.peekCachedRemote(key)?.ownerUrl).toBe(owner.url);

      const mark = c.mock.requests.length;
      const rounds = 2;
      for (let i = 0; i < rounds; i++) {
        for (const [j, other] of others.entries()) {
          const res = await c.get(other, ws, "/sync/delta?lastSeq=0");
          expect(res.status).toBe(200);
          expect(((await res.json()) as ServerBatch).events.length).toBeGreaterThanOrEqual(3);
          expect((await httpMutate(other, ws, rid(`http-${i}-${j}`), `http ${i} ${j}`)).status).toBe(200);
        }
        await write(onShard, rid(`ws-${i}`), `socket ${i}`);
      }
      const total = 3 + rounds * 3;
      await until(() => settled(onShard) && texts(onShard).length === total && texts(seed).length === total, "every write on both sockets");
      // A few shard re-registrations and lease renewals are part of the steady state too.
      await until(() => c.requestsSince(mark).some((r) => isLease(r.key)), "a lease renewal PUT");

      const seen = c.requestsSince(mark);
      // Counted at the S3 endpoint: not one GET (object read or listing) and not one HEAD from any replica.
      expect(seen.filter((r) => r.method === "GET" || r.method === "HEAD")).toEqual([]);
      // What S3 does see: the WAL of the acknowledged writes and the node lease renewals, all PUTs.
      expect(seen.length).toBeGreaterThan(0);
      expect(seen.every((r) => r.method === "PUT")).toBe(true);
      expect(seen.some((r) => isLease(r.key))).toBe(true);
      expect(owner.sequencer(ws)!.manifest.headSeq).toBe(total);
      expect(c.replicas.filter((r) => r.ownedWorkspaceIds().includes(ws))).toEqual([owner]);
    }, 30_000);
    }

    // In epoch mode the next test covers this: its second owner crashes with writes only in its WAL.
    if (walMode === "follower" || bothWalModes()) {
    test("hard crash failover: a survivor recovers the dead owner's WAL through S3 with zero lost acknowledged writes", async () => {
      // Nothing is consolidated or uploaded in the background: at the crash the
      // acknowledged writes live only in the hot WAL (follower disks, or wal/e1/ in the bucket).
      const c = await startManagedS3Cluster(walMode, { bundleFlushIntervalMs: null });
      const ws = "s3-crash";
      const seed = c.client(ws, "alice", c.replicas[0]!);
      await seed.connect();
      await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed");
      const owner = c.ownerOf(ws)!;
      const survivors = c.replicas.filter((r) => r !== owner);
      const a = c.client(ws, "bob", survivors[0]!);
      const b = c.client(ws, "carol", survivors[1]!);
      await a.connect();
      await b.connect();
      const acked: string[] = [];
      for (let i = 0; i < 6; i++) {
        await write(i % 2 ? a : b, rid(`acked-${i}`), `acked ${i}`);
        acked.push(`acked ${i}`);
      }
      await until(() => settled(a) && settled(b) && texts(a).length === 6 && texts(b).length === 6, "six acknowledged writes");
      expect((await c.store.get(`${workspaceStoragePrefix(ws)}/manifest.json`)) === null || (await c.manifest(ws)).flushedSeq === 0).toBe(true);
      if (walMode === "follower") expect(await c.keys(nodeBundleKeyPrefix(owner.nodeId))).toEqual([]);

      await c.crash(owner);
      await until(() => c.ownerOf(ws) !== undefined, "a survivor to take over", 15_000);
      const next = c.ownerOf(ws)!;
      expect(survivors).toContain(next);
      expect(await c.ownership(ws)).toMatchObject({ nodeId: next.nodeId, epoch: 2 });
      // The recovered batches were consolidated in the swap that raised the manifest epoch.
      const root = await c.manifest(ws);
      expect(root.epoch).toBe(2);
      expect(root.flushedSeq).toBe(6);
      if (walMode === "follower") {
        // Sealed with `If-None-Match: *` at slot 1, and the tail from the followers stored once.
        expect(await c.keys(nodeBundleKeyPrefix(owner.nodeId))).toEqual([
          { key: `${nodeBundleKeyPrefix(owner.nodeId)}0000000001.sbwal`, size: 0 },
        ]);
        expect(await c.keys(`nodes/${owner.nodeId}/recovered/`)).toHaveLength(1);
      }
      const conditionalCreates = c.mock.requests.filter((r) => r.method === "PUT" && r.headers["if-none-match"] === "*");
      const conditionalSwaps = c.mock.requests.filter((r) => r.method === "PUT" && r.headers["if-match"]);
      expect(conditionalCreates.length).toBeGreaterThan(0);
      expect(conditionalSwaps.length).toBeGreaterThan(0);

      // The clients on the survivors reconnect and keep writing; nothing acknowledged is gone.
      await until(() => settled(a) && settled(b), "the clients to reconnect", 15_000);
      await write(a, rid("after"), "written after the failover");
      const expected = [...acked, "written after the failover"].sort();
      await until(() => settled(a) && texts(a).length === 7 && texts(b).length === 7, "both clients to converge after the crash", 15_000);
      expect(texts(a)).toEqual(expected);
      expect(texts(b)).toEqual(expected);
      const fresh = c.client(ws, "dave", survivors.find((r) => r !== next)!);
      await fresh.connect();
      await until(() => texts(fresh).length === 7, "a fresh client on the other survivor");
      expect(texts(fresh)).toEqual(expected);
      expect(next.sequencer(ws)!.manifest.headSeq).toBe(7); // no duplicate, no hole
    }, 40_000);
    }

    test("graceful rolling restart, a crash, then runGc: bundles and expired leases go by HTTP DELETE, seals stay, state stays readable", async () => {
      const c = await startManagedS3Cluster(walMode);
      const ws = "s3-gc";
      const seed = c.client(ws, "alice", c.replicas[0]!);
      await seed.connect();
      await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed");
      const first = c.ownerOf(ws)!;
      seed.dispose();
      const rest = c.replicas.filter((r) => r !== first);
      const early = c.client(ws, "bob", rest[0]!);
      await early.connect();
      const expected: string[] = [];
      for (let i = 0; i < 4; i++) {
        await write(early, rid(`first-${i}`), `first owner ${i}`);
        expected.push(`first owner ${i}`);
      }
      await until(() => settled(early) && texts(early).length === 4, "four acknowledged writes");
      if (walMode === "follower") await first.bundler!.flush();

      // 1. Graceful stop of the owner: consolidated, handed back, lease deleted, bundle log sealed by the node itself.
      const beforeStop = c.mock.requests.length;
      await c.gracefulStop(first);
      // Handed back at epoch 1; a remaining replica with a connected client may already have claimed epoch 2.
      const handedBack = await c.ownership(ws);
      expect(handedBack.nodeId).not.toBe(first.nodeId);
      expect(handedBack.nodeId === "" ? handedBack.epoch === 1 : handedBack.epoch === 2).toBe(true);
      expect((await c.manifest(ws)).flushedSeq).toBe(4);
      expect(c.requestsSince(beforeStop)).toContainEqual({ method: "DELETE", key: nodeLeaseKey(first.nodeId) });
      const firstLog = await c.keys(nodeBundleKeyPrefix(first.nodeId));
      if (walMode === "follower") {
        expect(firstLog.length).toBeGreaterThanOrEqual(2);
        expect(firstLog.at(-1)!.size).toBe(0);
        expect(firstLog.slice(0, -1).every((o) => o.size > 0)).toBe(true);
      } else {
        expect(firstLog).toEqual([]);
      }

      // 2. The workspace moves on; its next owner then crashes with writes only in its WAL.
      await until(() => c.ownerOf(ws) !== undefined, "a remaining replica to take the workspace");
      const second = c.ownerOf(ws)!;
      const last = rest.find((r) => r !== second)!;
      expect(await c.ownership(ws)).toMatchObject({ nodeId: second.nodeId, epoch: 2 });
      early.dispose();
      // The client that stays through the crash is on the replica that is never stopped.
      const a = c.client(ws, "carol", last);
      await a.connect();
      await until(() => texts(a).length === 4, "the first owner's writes on the last replica");
      for (let i = 0; i < 3; i++) {
        await write(a, rid(`second-${i}`), `second owner ${i}`);
        expected.push(`second owner ${i}`);
      }
      await until(() => settled(a) && texts(a).length === 7, "three writes on the second owner");
      if (walMode === "follower") await second.bundler!.flush();
      await c.crash(second);
      // Read after the crash: a renewal just before it would have moved the expiry.
      const secondLease = JSON.parse(await (await c.store.get(nodeLeaseKey(second.nodeId)))!.text()) as { expiresAt: number };
      await until(() => c.ownerOf(ws) === last, "the last replica to take over", 15_000);
      await until(() => a.connectionState === "connected" && settled(a), "the client to reconnect", 15_000);
      expect((await c.manifest(ws)).flushedSeq).toBe(7);
      await write(a, rid("hot"), "only in the last owner's WAL");
      expected.push("only in the last owner's WAL");
      await until(() => settled(a) && texts(a).length === 8, "a write on the last owner");
      // Expire the crashed node's lease in S3 (live replicas keep their 5 s TTL).
      await c.store.put(nodeLeaseKey(second.nodeId), JSON.stringify({ ...secondLease, expiresAt: Date.now() - 1 }));

      // 3. Garbage collection on the survivor, against S3.
      const guarded = await last.runGc(); // default grace: 10 minutes
      expect(guarded.errors).toEqual([]);
      expect(guarded.segmentsDeleted).toEqual([]);
      expect(guarded.deadNodeBundlesDeleted).toEqual([]);

      const beforeGc = c.mock.requests.length;
      const swept = await last.runGc({ graceMs: 0 });
      expect(swept.errors).toEqual([]);
      const deletes = c
        .requestsSince(beforeGc)
        .filter((r) => r.method === "DELETE")
        .map((r) => r.key);
      const secondLog = await c.keys(nodeBundleKeyPrefix(second.nodeId));
      if (walMode === "follower") {
        expect(swept.prunedDeadNodes.sort()).toEqual([first.nodeId, second.nodeId].sort());
        // The gracefully stopped node: every data bundle deleted, its own seal kept.
        for (const bundle of firstLog.slice(0, -1)) expect(deletes).toContain(bundle.key);
        expect(await c.keys(`nodes/${first.nodeId}/`)).toEqual([firstLog.at(-1)!]);
        // The crashed node: bundles, recovered tail and expired lease deleted, the recovery's seal kept.
        expect(deletes).toContain(nodeLeaseKey(second.nodeId));
        expect(deletes.some((k) => k.startsWith(nodeBundleKeyPrefix(second.nodeId)))).toBe(true);
        expect(deletes.some((k) => k.startsWith(`nodes/${second.nodeId}/recovered/`))).toBe(true);
        expect(secondLog).toHaveLength(1);
        expect(secondLog[0]!.size).toBe(0);
        expect(await c.keys(`nodes/${second.nodeId}/recovered/`)).toEqual([]);
        expect(swept.deadNodeBundlesDeleted.sort()).toEqual(
          deletes.filter((k) => k.startsWith("nodes/") && !k.startsWith(`nodes/${last.nodeId}/`)).sort(),
        );
        expect(swept.expiredLeasesDeleted).toEqual([]);
      } else {
        // Epoch mode keeps nothing under `nodes/` but the leases: the crashed node's expired one is deleted.
        const leaseSweeps = [...guarded.expiredLeasesDeleted, ...swept.expiredLeasesDeleted];
        expect(leaseSweeps).toEqual([nodeLeaseKey(second.nodeId)]);
        expect(c.requestsSince(beforeStop)).toContainEqual({ method: "DELETE", key: nodeLeaseKey(second.nodeId) });
        expect(swept.prunedDeadNodes).toEqual([]);
        // Old epochs' WAL files are deleted; their seals stay.
        expect(swept.walOrphansDeleted.every((k) => deletes.includes(k))).toBe(true);
        const key = workspaceStoragePrefix(ws);
        expect(await c.ownership(ws)).toMatchObject({ nodeId: last.nodeId, epoch: 3 });
        for (const epoch of [1, 2]) {
          const left = await c.keys(epochWalDir(key, epoch));
          expect(left.every((o) => o.size === 0 && o.key.endsWith(".sbwal"))).toBe(true);
        }
        expect((await c.keys(epochWalDir(key, 3))).some((o) => o.size > 0)).toBe(true);
      }
      // Only the live replica's lease is left, and nothing was deleted that was not asked for.
      expect((await c.keys("nodes/")).map((o) => o.key).filter(isLease)).toEqual([nodeLeaseKey(last.nodeId)]);
      expect((await c.manifest(ws)).flushedSeq).toBe(7);

      // 4. The state is still readable: live on the owner, and cold from S3 by a fresh client.
      const fresh = c.client(ws, "dave", last);
      await fresh.connect();
      await until(() => texts(fresh).length === expected.length, "every write on a fresh client", 15_000);
      expect(texts(fresh)).toEqual([...expected].sort());
      expect(last.sequencer(ws)!.manifest.headSeq).toBe(expected.length);
      const boot = await c.get(last, ws, "/sync/bootstrap");
      expect(boot.status).toBe(200);
      expect(((await boot.json()) as { rows: unknown[] }).rows).toHaveLength(expected.length);
    }, 60_000);
  });
}
