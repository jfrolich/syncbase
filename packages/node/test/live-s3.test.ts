/**
 * RFC 0002 against a real S3 endpoint (RustFS in CI, or any S3-compatible
 * server): the startup capability probe, the `ObjectStoreLike` conformance
 * suite, three Bun replicas of `createClusterSyncbaseServer` in both WAL
 * modes, and a `packs/` list latency measurement.
 *
 * Skipped unless `SYNCBASE_LIVE_S3_ENDPOINT` is set:
 *
 *   SYNCBASE_LIVE_S3_ENDPOINT=http://127.0.0.1:9000 bun run scripts/create-s3-bucket.ts
 *   SYNCBASE_LIVE_S3_ENDPOINT=http://127.0.0.1:9000 bun test packages/node/test/live-s3.test.ts
 *
 * `SYNCBASE_LIVE_S3_BUCKET` (syncbase-ci), `SYNCBASE_LIVE_S3_ACCESS_KEY` and
 * `SYNCBASE_LIVE_S3_SECRET_KEY` (rustfsadmin), `SYNCBASE_LIVE_S3_REGION`
 * (us-east-1). Every run writes under its own `ci-<uuid>/` prefix and deletes
 * it afterwards, so runs on one bucket never collide.
 */

import { afterAll, afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  type CommittedEvent,
  Model,
  type ServerBatch,
  SyncedStore,
  WebSocketSyncTransport,
  field,
  model,
} from "@syncbase/client";
import { rid } from "../../client/test/rid.ts";
import { transportStore } from "../../client/test/transport-store.ts";
import {
  type AuthenticatedUser,
  type ManifestV2,
  type OwnershipRecord,
  encodeDeltaPack,
  epochWalDir,
  listPacksAfter,
  nodeBundleKeyPrefix,
  nodeLeaseKey,
  packObjectKey,
  probeObjectStoreCapabilities,
  readPackEventsRange,
  workspaceStoragePrefix,
} from "@syncbase/runtime";
import { runObjectStoreConformance } from "../../runtime/test/store-conformance.ts";
import {
  type ClusterServerOptions,
  type ClusterSyncbaseServer,
  type ClusterWalMode,
  S3ObjectStore,
  createClusterSyncbaseServer,
} from "../src/index.ts";

const ENDPOINT = process.env.SYNCBASE_LIVE_S3_ENDPOINT?.replace(/\/+$/, "") || undefined;
const BUCKET = process.env.SYNCBASE_LIVE_S3_BUCKET || "syncbase-ci";
const ACCESS_KEY = process.env.SYNCBASE_LIVE_S3_ACCESS_KEY || "rustfsadmin";
const SECRET_KEY = process.env.SYNCBASE_LIVE_S3_SECRET_KEY || "rustfsadmin";
const REGION = process.env.SYNCBASE_LIVE_S3_REGION || "us-east-1";
const RUN_PREFIX = `ci-${crypto.randomUUID()}`;

/** One HTTP request an `S3ObjectStore` sent: `key` is relative to the store's prefix, or `"?list"`. */
interface S3Request {
  method: string;
  key: string;
  headers: Record<string, string>;
}

let scope = 0;
/** A fresh key prefix inside this run's prefix. */
const freshPrefix = (name: string) => `${RUN_PREFIX}/${name}-${++scope}`;

/**
 * An `S3ObjectStore` on the live endpoint. With `log`, every request it sends
 * is recorded there by a counting `fetch`, so a test sees what really went
 * over HTTP (retries included), not what the store was asked to do.
 */
function liveStore(keyPrefix: string, log?: S3Request[]): S3ObjectStore {
  const bucketPath = `/${BUCKET}/${keyPrefix}/`;
  const counting: typeof globalThis.fetch = Object.assign(
    (input: Parameters<typeof globalThis.fetch>[0], init?: RequestInit) => {
      const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url);
      const pathname = decodeURIComponent(url.pathname);
      log!.push({
        method: (init?.method ?? "GET").toUpperCase(),
        key: url.searchParams.get("list-type") === "2" ? "?list" : pathname.startsWith(bucketPath) ? pathname.slice(bucketPath.length) : pathname,
        headers: Object.fromEntries(Object.entries((init?.headers ?? {}) as Record<string, string>).map(([k, v]) => [k.toLowerCase(), v])),
      });
      return globalThis.fetch(input, init);
    },
    { preconnect: globalThis.fetch.preconnect },
  );
  return new S3ObjectStore({
    endpoint: ENDPOINT!,
    bucket: BUCKET,
    region: REGION,
    accessKeyId: ACCESS_KEY,
    secretAccessKey: SECRET_KEY,
    keyPrefix,
    ...(log ? { fetch: counting } : {}),
  });
}

async function allKeys(store: S3ObjectStore, prefix: string): Promise<Array<{ key: string; size: number }>> {
  const out: Array<{ key: string; size: number }> = [];
  let startAfter: string | undefined;
  for (;;) {
    const page = await store.list({ prefix, ...(startAfter !== undefined ? { startAfter } : {}) });
    for (const o of page.objects) out.push({ key: o.key, size: o.size });
    if (!page.truncated || page.objects.length === 0) return out;
    startAfter = page.nextCursor ?? page.objects.at(-1)!.key;
  }
}

function percentile(sorted: number[], p: number): number {
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))]!;
}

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

async function until(cond: () => boolean | Promise<boolean>, what: string, timeoutMs = 15_000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(10);
  }
}

interface LiveCluster {
  /** The bucket as the test reads it, through its own client (not recorded). */
  store: S3ObjectStore;
  /** Every request any replica sent to the endpoint. */
  requests: S3Request[];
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
  close(): Promise<void>;
}

async function startLiveCluster(walMode: ClusterWalMode, overrides: Partial<ClusterServerOptions> = {}): Promise<LiveCluster> {
  const dir = mkdtempSync(path.join(os.tmpdir(), `syncbase-live-s3-${walMode}-`));
  // Its own prefix: the node leases a crashed replica leaves behind must not show up as peers of the next test.
  const keyPrefix = freshPrefix(`cluster-${walMode}`);
  const requests: S3Request[] = [];
  const store = liveStore(keyPrefix);
  const dead = new Set<string>();
  const stopped = new Set<ClusterSyncbaseServer>();
  const stores: SyncedStore[] = [];
  const replicas: ClusterSyncbaseServer[] = [];
  for (let i = 0; i < 3; i++) {
    replicas.push(
      await createClusterSyncbaseServer({
        models: [Memo],
        // One client per replica, as separate processes would have.
        objectStore: liveStore(keyPrefix, requests),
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
        gcIntervalMs: 0,
        clusterSecret: "live-s3-secret",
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
  return {
    store,
    requests,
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
        transport: new WebSocketSyncTransport({ baseUrl: replica.url, token: `${workspaceId}|${userId}`, userId }),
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
    keys: (prefix) => allKeys(store, prefix),
    async close() {
      for (const s of stores) s.dispose();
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

/** `name` names the row: its ID is `rid(name)`. */
async function write(s: SyncedStore, name: string, text: string): Promise<void> {
  await s.create(Memo, { text }, { id: rid(name), syncGroups: GROUPS }).save();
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
          clientEventId: `live-http-${n}-${id}`,
          op: { op: "put", model: "Memo", id: rid(id), fields: { text }, syncGroups: GROUPS },
        },
      ],
    }),
  });
}

const isLease = (key: string) => /^nodes\/[^/]+\.json$/.test(key);

describe.skipIf(!ENDPOINT)(`live S3 at ${ENDPOINT ?? "(SYNCBASE_LIVE_S3_ENDPOINT not set)"}`, () => {
  afterAll(async () => {
    if (!ENDPOINT) return;
    // Leave nothing of this run in the bucket.
    const root = new S3ObjectStore({ endpoint: ENDPOINT, bucket: BUCKET, region: REGION, accessKeyId: ACCESS_KEY, secretAccessKey: SECRET_KEY });
    for (const { key } of await allKeys(root, `${RUN_PREFIX}/`)) await root.delete(key);
  }, 120_000);

  describe("capability probe", () => {
    test("probeObjectStoreCapabilities passes and leaves no object behind", async () => {
      const prefix = freshPrefix("probe");
      const requests: S3Request[] = [];
      const store = liveStore(prefix, requests);
      const result = await probeObjectStoreCapabilities(store);
      expect(result.checked).toEqual(["conditional-create", "conditional-update", "range-read"]);
      // The server, not the client, decided each answer: these went out as real conditional and range requests.
      expect(requests.map((r) => r.method)).toEqual(["PUT", "PUT", "PUT", "PUT", "GET", "DELETE"]);
      expect(requests[0]!.headers["if-none-match"]).toBe("*");
      expect(requests[1]!.headers["if-none-match"]).toBe("*");
      expect(requests[2]!.headers["if-match"]).toBeDefined();
      expect(requests[3]!.headers["if-match"]).toBeDefined();
      expect(requests[4]!.headers["range"]).toBe("bytes=8-23");
      expect(await allKeys(liveStore(prefix), "")).toEqual([]);
      console.log(`[live-s3] capability probe: ${result.durationMs} ms`);
    }, 30_000);
  });

  describe("ObjectStoreLike conformance: S3ObjectStore", () => {
    runObjectStoreConformance(() => liveStore(freshPrefix("conformance")));

    test("list reports lastModifiedMs close to the time of the write", async () => {
      const store = liveStore(freshPrefix("modified"));
      const before = Date.now();
      await store.put("gc/a", "1");
      const listed = (await store.list({ prefix: "gc/" })).objects;
      expect(listed.map((o) => o.key)).toEqual(["gc/a"]);
      // Garbage collection's grace period depends on this timestamp (S3 reports whole seconds).
      expect(listed[0]!.lastModifiedMs).toBeDefined();
      expect(Math.abs(listed[0]!.lastModifiedMs! - before)).toBeLessThan(120_000);
    }, 30_000);
  });

  let current: LiveCluster | null = null;
  afterEach(async () => {
    await current?.close();
    current = null;
  });

  test("a binary upload survives the uploading replica stopping and can be deleted from another", async () => {
    const bytes = new Uint8Array(256 * 1024 + 1);
    bytes.set([0, 255, 128], 65535);
    bytes[bytes.length - 1] = 42;
    const c = (current = await startLiveCluster("follower", {
      maxFileBytes: bytes.length, keyPrefixMode: "hashed", fileSigningSecret: crypto.randomUUID(),
    }));
    const [first, second] = c.replicas;
    const uploader = c.client("files", "alice", first!).files;
    const file = await uploader.upload(bytes);
    const link = await uploader.signedUrl(file.id);
    await c.crash(first!);
    const prefix = `${workspaceStoragePrefix("files", undefined, "hashed")}/files/`;
    expect(await c.keys(prefix)).toContainEqual({ key: prefix + file.id, size: bytes.length });
    const shared = await fetch(link.replace(first!.url, second!.url));
    expect(new Uint8Array(await shared.arrayBuffer())).toEqual(bytes);
    const files = c.client("files", "alice", second!).files;
    expect(new Uint8Array(await (await files.download(file.id)).arrayBuffer())).toEqual(bytes);
    await files.delete(file.id);
    expect(await c.keys(prefix)).toEqual([]);
  }, 30_000);

  for (const walMode of ["follower", "epoch"] as const) {
    describe(`3-replica cluster, walMode "${walMode}"`, () => {
      test("live WebSocket sync across replicas: a write on a non-owner replica reaches a client on another one", async () => {
        const c = (current = await startLiveCluster(walMode));
        const ws = "live-sync";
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
          await write(writer, `live-${i}`, `live ${i}`);
          await until(() => reader.get(Memo, rid(`live-${i}`)) !== undefined, `delta ${i} on the other replica`);
          delivered.push(performance.now() - started);
        }
        await until(() => settled(writer) && texts(seed).length === 5, "the owner's client to see every write");
        expect(texts(reader)).toEqual(texts(writer));
        expect(texts(reader)).toHaveLength(5);
        expect(owner.sequencer(ws)!.manifest.headSeq).toBe(5);
        expect(c.replicas.filter((r) => r.ownedWorkspaceIds().includes(ws))).toEqual([owner]);

        const walPuts = c.requests.filter(
          (r) => r.method === "PUT" && (walMode === "follower" ? r.key.startsWith("nodes/") && !isLease(r.key) : r.key.includes("/wal/")),
        );
        expect(walPuts.length).toBeGreaterThan(0);
        delivered.sort((a, b) => a - b);
        console.log(`[live-s3] ${walMode}: write on one replica to delivery on another, median ${percentile(delivered, 50).toFixed(1)} ms`);
      }, 60_000);

      test("steady state: once warm, requests on non-owner replicas cause 0 S3 GETs", async () => {
        // No background reload of the node leases and no GC while the requests are counted.
        const c = (current = await startLiveCluster(walMode, { peerRefreshMs: 60_000 }));
        const ws = "live-steady";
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
        await write(onShard, "warm-ws", "warm over the socket");
        await until(() => settled(onShard), "the warm-up write");
        for (const [i, other] of others.entries()) {
          expect((await c.get(other, ws, "/sync/delta?lastSeq=0")).status).toBe(200);
          expect((await httpMutate(other, ws, `warm-http-${i}`, "warm over HTTP")).status).toBe(200);
        }
        for (const other of others) expect(other.coordinator.peekCachedRemote(key)?.ownerUrl).toBe(owner.url);

        const mark = c.requests.length;
        const rounds = 5;
        for (let i = 0; i < rounds; i++) {
          for (const [j, other] of others.entries()) {
            const res = await c.get(other, ws, "/sync/delta?lastSeq=0");
            expect(res.status).toBe(200);
            expect(((await res.json()) as ServerBatch).events.length).toBeGreaterThanOrEqual(3);
            expect((await httpMutate(other, ws, `http-${i}-${j}`, `http ${i} ${j}`)).status).toBe(200);
          }
          await write(onShard, `ws-${i}`, `socket ${i}`);
        }
        const total = 3 + rounds * 3;
        await until(() => settled(onShard) && texts(onShard).length === total && texts(seed).length === total, "every write on both sockets");
        // A few shard re-registrations and lease renewals are part of the steady state too.
        await Bun.sleep(300);

        const seen = c.requests.slice(mark);
        // Counted at the HTTP client of every replica: not one GET (object read or listing) and not one HEAD.
        expect(seen.filter((r) => r.method === "GET" || r.method === "HEAD")).toEqual([]);
        // What S3 does see: the WAL of the acknowledged writes and the node lease renewals, all PUTs.
        expect(seen.length).toBeGreaterThan(0);
        expect(seen.every((r) => r.method === "PUT")).toBe(true);
        expect(seen.some((r) => isLease(r.key))).toBe(true);
        expect(owner.sequencer(ws)!.manifest.headSeq).toBe(total);
        expect(c.replicas.filter((r) => r.ownedWorkspaceIds().includes(ws))).toEqual([owner]);
      }, 60_000);

      test("hard crash failover: a survivor recovers the dead owner's WAL through S3 with zero lost acknowledged writes", async () => {
        // Nothing is consolidated or uploaded in the background: at the crash the
        // acknowledged writes live only in the hot WAL (follower disks, or wal/e1/ in the bucket).
        const c = (current = await startLiveCluster(walMode, { bundleFlushIntervalMs: null }));
        const ws = "live-crash";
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
          await write(i % 2 ? a : b, `acked-${i}`, `acked ${i}`);
          acked.push(`acked ${i}`);
        }
        await until(() => settled(a) && settled(b) && texts(a).length === 6 && texts(b).length === 6, "six acknowledged writes");
        expect((await c.store.get(`${workspaceStoragePrefix(ws)}/manifest.json`)) === null || (await c.manifest(ws)).flushedSeq === 0).toBe(true);
        if (walMode === "follower") expect(await c.keys(nodeBundleKeyPrefix(owner.nodeId))).toEqual([]);

        await c.crash(owner);
        await until(() => c.ownerOf(ws) !== undefined, "a survivor to take over", 30_000);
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
        expect(c.requests.filter((r) => r.method === "PUT" && r.headers["if-none-match"] === "*").length).toBeGreaterThan(0);
        expect(c.requests.filter((r) => r.method === "PUT" && r.headers["if-match"]).length).toBeGreaterThan(0);

        // The clients on the survivors reconnect and keep writing; nothing acknowledged is gone.
        await until(() => settled(a) && settled(b), "the clients to reconnect", 30_000);
        await write(a, "after", "written after the failover");
        const expected = [...acked, "written after the failover"].sort();
        await until(() => settled(a) && texts(a).length === 7 && texts(b).length === 7, "both clients to converge after the crash", 30_000);
        expect(texts(a)).toEqual(expected);
        expect(texts(b)).toEqual(expected);
        const fresh = c.client(ws, "dave", survivors.find((r) => r !== next)!);
        await fresh.connect();
        await until(() => texts(fresh).length === 7, "a fresh client on the other survivor");
        expect(texts(fresh)).toEqual(expected);
        expect(next.sequencer(ws)!.manifest.headSeq).toBe(7); // no duplicate, no hole
      }, 90_000);

      test("graceful rolling restart, a crash, then runGc({ graceMs: 0 }): bundles and expired leases are deleted, seals stay, state stays readable", async () => {
        const c = (current = await startLiveCluster(walMode, { leaseTtlMs: 2_000, leaseRenewIntervalMs: 150 }));
        const ws = "live-gc";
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
          await write(early, `first-${i}`, `first owner ${i}`);
          expected.push(`first owner ${i}`);
        }
        await until(() => settled(early) && texts(early).length === 4, "four acknowledged writes");
        if (walMode === "follower") await first.bundler!.flush();

        // 1. Graceful stop of the owner: consolidated, handed back, lease deleted, bundle log sealed by the node itself.
        const beforeStop = c.requests.length;
        await c.gracefulStop(first);
        // Handed back at epoch 1; a remaining replica with a connected client may already have claimed epoch 2.
        const handedBack = await c.ownership(ws);
        expect(handedBack.nodeId).not.toBe(first.nodeId);
        expect(handedBack.nodeId === "" ? handedBack.epoch === 1 : handedBack.epoch === 2).toBe(true);
        expect((await c.manifest(ws)).flushedSeq).toBe(4);
        expect(c.requests.slice(beforeStop).some((r) => r.method === "DELETE" && r.key === nodeLeaseKey(first.nodeId))).toBe(true);
        expect(await c.store.get(nodeLeaseKey(first.nodeId))).toBeNull();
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
          await write(a, `second-${i}`, `second owner ${i}`);
          expected.push(`second owner ${i}`);
        }
        await until(() => settled(a) && texts(a).length === 7, "three writes on the second owner");
        if (walMode === "follower") await second.bundler!.flush();
        await c.crash(second);
        // Read after the crash: a renewal just before it would have moved the expiry.
        const secondLease = JSON.parse(await (await c.store.get(nodeLeaseKey(second.nodeId)))!.text()) as { expiresAt: number };
        await until(() => c.ownerOf(ws) === last, "the last replica to take over", 30_000);
        await until(() => settled(a), "the client to reconnect", 30_000);
        expect((await c.manifest(ws)).flushedSeq).toBe(7);
        await write(a, "hot", "only in the last owner's WAL");
        expected.push("only in the last owner's WAL");
        await until(() => settled(a) && texts(a).length === 8, "a write on the last owner");
        await until(() => Date.now() > secondLease.expiresAt, "the crashed node's lease to run out", 10_000);

        // 3. Garbage collection on the survivor. The default 10 minute grace relies on LastModified from the listing.
        const guarded = await last.runGc();
        expect(guarded.errors).toEqual([]);
        expect(guarded.segmentsDeleted).toEqual([]);
        expect(guarded.deadNodeBundlesDeleted).toEqual([]);

        const beforeGc = c.requests.length;
        const swept = await last.runGc({ graceMs: 0 });
        expect(swept.errors).toEqual([]);
        const deletes = c.requests
          .slice(beforeGc)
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
          expect(swept.expiredLeasesDeleted).toEqual([]);
        } else {
          // Epoch mode keeps nothing under `nodes/` but the leases: the crashed node's expired one is deleted.
          const leaseSweeps = [...guarded.expiredLeasesDeleted, ...swept.expiredLeasesDeleted];
          expect(leaseSweeps).toEqual([nodeLeaseKey(second.nodeId)]);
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
        // Only the live replica's lease is left.
        expect((await c.keys("nodes/")).map((o) => o.key).filter(isLease)).toEqual([nodeLeaseKey(last.nodeId)]);
        expect((await c.manifest(ws)).flushedSeq).toBe(7);

        // 4. The state is still readable: live on the owner, and cold from S3 by a fresh client.
        const fresh = c.client(ws, "dave", last);
        await fresh.connect();
        await until(() => texts(fresh).length === expected.length, "every write on a fresh client", 30_000);
        expect(texts(fresh)).toEqual([...expected].sort());
        expect(last.sequencer(ws)!.manifest.headSeq).toBe(expected.length);
        const boot = await c.get(last, ws, "/sync/bootstrap");
        expect(boot.status).toBe(200);
        expect(((await boot.json()) as { rows: unknown[] }).rows).toHaveLength(expected.length);
      }, 120_000);
    });
  }

  describe("packs/ listing", () => {
    test("list latency smoke: 20 packs, one `list` with startAfter per catch-up, p50/p95 logged", async () => {
      const store = liveStore(freshPrefix("packs"));
      const prefix = "workspaces/pack-smoke";
      const PACKS = 20;
      const PER_PACK = 25;
      const event = (seq: number): CommittedEvent => ({
        seq,
        clientEventId: `e-${seq}`,
        op: { op: "put", model: "Memo", id: rid(`memo-${seq}`), fields: { text: `pack smoke ${seq} ${"x".repeat(96)}` }, syncGroups: GROUPS },
        syncGroups: GROUPS,
        routes: [{ model: "Memo", id: rid(`memo-${seq}`), before: null, after: { groups: GROUPS, hashes: [] } }],
      });
      // Written newest first: the listing order must come from the keys, not from the order of the writes.
      for (let p = PACKS - 1; p >= 0; p--) {
        const firstSeq = p * PER_PACK + 1;
        const events = Array.from({ length: PER_PACK }, (_, i) => event(firstSeq + i));
        await store.put(packObjectKey(prefix, firstSeq, firstSeq + PER_PACK - 1), encodeDeltaPack(events));
      }
      await store.put(`${prefix}/packs-other/decoy`, "decoy");

      const all = await listPacksAfter(store, prefix, 0);
      expect(all.map((p) => p.firstSeq)).toEqual(Array.from({ length: PACKS }, (_, p) => p * PER_PACK + 1));
      expect(all.every((p) => p.size > 0)).toBe(true);

      const listMs: number[] = [];
      for (let round = 0; round < 40; round++) {
        // A client that has seen `seen` packs: the listing starts after them and returns only the rest.
        const seen = round % PACKS;
        const started = performance.now();
        const packs = await listPacksAfter(store, prefix, seen * PER_PACK);
        listMs.push(performance.now() - started);
        expect(packs).toHaveLength(PACKS - seen);
        expect(packs[0]!.firstSeq).toBe(seen * PER_PACK + 1);
      }
      // A cursor in the middle of a pack still gets that pack.
      const mid = await listPacksAfter(store, prefix, 5 * PER_PACK + 3);
      expect(mid[0]).toMatchObject({ firstSeq: 5 * PER_PACK + 1, lastSeq: 6 * PER_PACK });

      // And the packs are readable by range: the events after a cursor inside the last pack.
      const last = all.at(-1)!;
      const tail = await readPackEventsRange(store, last.key, last.lastSeq - 5, GROUPS);
      expect(tail.events.map((e) => e.seq)).toEqual([1, 2, 3, 4, 5].map((i) => last.lastSeq - 5 + i));
      expect(tail.lastSeq).toBe(PACKS * PER_PACK);

      listMs.sort((a, b) => a - b);
      console.log(
        `[live-s3] packs/ list with startAfter over ${PACKS} packs (${listMs.length} calls): ` +
          `p50 ${percentile(listMs, 50).toFixed(1)} ms, p95 ${percentile(listMs, 95).toFixed(1)} ms, max ${listMs.at(-1)!.toFixed(1)} ms`,
      );
    }, 60_000);
  });
});
