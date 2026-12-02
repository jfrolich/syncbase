/**
 * RFC 0002 Phase 5: multi-node `@syncbase/node` cluster server.
 *
 * N replicas share one object store. Each runs a `NodeLeaseCoordinator` (one
 * node lease, `own.json` per workspace), activates a `WorkspaceSequencer`
 * lazily for the workspaces it owns, forwards everything else to the owner,
 * and holds WebSockets for any workspace in a local `WorkspaceFanout`:
 *
 * - On the owner, the fan-out commits straight into the local sequencer.
 * - On any other replica, it batches writes to the owner over HTTP and
 *   registers itself on the owner's `HttpFanoutBus` to get deltas pushed.
 *
 * A replica's fan-out closes its sockets whenever the owner (node or epoch)
 * changes, so clients reconnect and resync against the new owner instead of
 * trusting a stream that may have skipped or lost events.
 */

import {
  closeSync,
  fsyncSync,
  mkdirSync,
  openSync,
  readFileSync,
  readdirSync,
  renameSync,
  unlinkSync,
  writeSync,
} from "node:fs";
import path from "node:path";
import {
  type CommandDefinition,
  type DeclarativeMigration,
  type MigrationRegistry,
  type ModelClass,
  SYNCBASE_BINARY_MIME,
  type SchemaMigration,
  type ServerBatch,
  buildSchemaDescriptor,
  encodeWire,
} from "@syncbase/client";
import {
  type AuthenticatedUser,
  type BeforeWriteHook,
  type ClusterNode,
  type CommitBatchEntry,
  type CrdtMergeFn,
  FANOUT_PUSH_PATH,
  FOLLOWER_PATH_PREFIX,
  FORWARDED_BY_HEADER,
  FileFollowerStorage,
  type FlushMode,
  type FollowerFileSystem,
  FollowerReplica,
  FollowerWalStore,
  type HibernatableWebSocket,
  HttpFanoutBus,
  HttpFollowerTransport,
  type KeyPrefixMode,
  type LeveledCompactionOptions,
  NodeLeaseCoordinator,
  type NodeLeaseLostReason,
  type NodeLeaseRecord,
  NodeWalBundler,
  ObjectManifestStore,
  ObjectEpochWalStore,
  type ObjectStoreLike,
  type OwnershipRecord,
  type SegmentBlockCache,
  type SegmentCodec,
  type SyncbaseMetricEvent,
  type TakeoverInfo,
  WalFencedError,
  type WalStore,
  WorkspaceFanout,
  WorkspaceSequencer,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  forwardHttpRequest,
  nodeLeaseKey,
  objectStoreAsR2Bucket,
  ownershipKey,
  rendezvousPickOwner,
  walJsonParse,
  walJsonStringify,
  workspaceStoragePrefix,
} from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";

// -----------------------------------------------------------------------------
// Follower file system
// -----------------------------------------------------------------------------

/**
 * `FollowerFileSystem` over `node:fs`, giving `FileFollowerStorage` real
 * fsync durability on Bun and Node. `append` fsyncs the file before it
 * resolves, and the directory too when the file is new, so an acknowledged
 * frame survives a power loss.
 */
export class NodeFollowerFileSystem implements FollowerFileSystem {
  /** Files fsynced so far. */
  public fsyncCount = 0;
  private readonly _knownDirs = new Set<string>();
  private readonly _knownFiles = new Set<string>();

  async append(filePath: string, data: string): Promise<void> {
    const dir = path.dirname(filePath);
    if (!this._knownDirs.has(dir)) {
      mkdirSync(dir, { recursive: true });
      this._knownDirs.add(dir);
    }
    const isNew = !this._knownFiles.has(filePath);
    let fd: number;
    try {
      fd = openSync(filePath, "a");
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
      // The directory was removed behind our back.
      mkdirSync(dir, { recursive: true });
      fd = openSync(filePath, "a");
    }
    try {
      writeSync(fd, data);
      fsyncSync(fd);
      this.fsyncCount++;
    } finally {
      closeSync(fd);
    }
    if (isNew) {
      this._knownFiles.add(filePath);
      this.syncDir(dir);
    }
  }

  async read(filePath: string): Promise<string | null> {
    try {
      return readFileSync(filePath, "utf8");
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
      throw err;
    }
  }

  async list(dir: string): Promise<string[]> {
    try {
      return readdirSync(dir);
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (code === "ENOENT" || code === "ENOTDIR") return [];
      throw err;
    }
  }

  async remove(filePath: string): Promise<void> {
    this._knownFiles.delete(filePath);
    try {
      unlinkSync(filePath);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
    }
  }

  /** Atomically replace `filePath` with `data` (temp file, fsync, rename, fsync of the directory). */
  async writeAtomic(filePath: string, data: string): Promise<void> {
    const dir = path.dirname(filePath);
    mkdirSync(dir, { recursive: true });
    const tmp = `${filePath}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
    const fd = openSync(tmp, "w");
    try {
      writeSync(fd, data);
      fsyncSync(fd);
      this.fsyncCount++;
    } finally {
      closeSync(fd);
    }
    renameSync(tmp, filePath);
    this.syncDir(dir);
  }

  private syncDir(dir: string): void {
    try {
      const fd = openSync(dir, "r");
      try {
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
    } catch {
      // Not every platform lets a directory be fsynced; the file itself is synced.
    }
  }
}

// -----------------------------------------------------------------------------
// Options
// -----------------------------------------------------------------------------

export const CLUSTER_PATH_PREFIX = "/__syncbase/cluster";
export const CLUSTER_COMMIT_PATH = `${CLUSTER_PATH_PREFIX}/commit`;
export const CLUSTER_REGISTER_SHARD_PATH = `${CLUSTER_PATH_PREFIX}/register-shard`;
export const CLUSTER_HEALTH_PATH = `${CLUSTER_PATH_PREFIX}/health`;
export const CLUSTER_SECRET_HEADER = "x-syncbase-cluster-secret";

export type ClusterWalMode = "follower" | "epoch" | "custom";

/** What a `createWalStore` factory gets for one workspace activation. */
export interface ClusterWalStoreContext {
  workspaceId: string;
  /** Storage prefix of the workspace: the key WAL stores and `own.json` use. */
  workspaceKey: string;
  epoch: number;
  nodeId: string;
  store: ObjectStoreLike;
  takeover: TakeoverInfo | undefined;
}

export interface ClusterServerOptions {
  models: ModelClass[];
  commands?: CommandDefinition<any>[];
  /** Shared by every replica: needs conditional writes and read-after-write consistency. */
  objectStore: ObjectStoreLike;
  /** Local scratch space of this replica (follower frames). */
  dataDir: string;
  authenticate(req: Request): Promise<AuthenticatedUser | null> | AuthenticatedUser | null;
  port?: number;
  hostname?: string;
  /** Address other replicas reach this one at (default `http://<hostname>:<port>`). */
  advertiseUrl?: string;
  /** Prefix of the node id. Every process start gets a new id: a sealed id is never reused. */
  nodeName?: string;
  /**
   * Addresses of the other replicas, when they are known up front. Replicas
   * also discover each other through the node leases in the object store.
   */
  clusterPeers?: readonly string[];
  /** Sent on (and required for) every replica-to-replica request when set. */
  clusterSecret?: string;

  /** `"epoch"` (default): `ObjectEpochWalStore`. `"follower"`: `FollowerWalStore` + bundled uploads. `"custom"`: `createWalStore`. */
  walMode?: ClusterWalMode;
  /** `walMode: "custom"`: e.g. a `PostgresWalStore` or `DynamoDbWalStore` per workspace. */
  createWalStore?(ctx: ClusterWalStoreContext): WalStore | Promise<WalStore>;
  /** `walMode: "follower"`: follower fsyncs needed per commit (default 1). */
  followerQuorum?: number;
  /** `walMode: "follower"`: flush window of the cross-workspace bundle upload (default 100 ms; `null`: only on demand). */
  bundleFlushIntervalMs?: number | null;

  blockCache?: SegmentBlockCache;
  autoCompaction?: LeveledCompactionOptions | boolean;
  keyPrefixMode?: KeyPrefixMode;
  speculativeRelay?: boolean;
  flushThresholdEvents?: number;
  flushThresholdBytes?: number;
  flushMode?: Exclude<FlushMode, "alarm">;
  catchUpFactor?: number;
  segmentCodec?: SegmentCodec;
  beforeWrite?: BeforeWriteHook;
  crdtCompactors?: Record<string, CrdtMergeFn>;
  rateLimitPerSec?: number;
  schemaVersion?: number;
  minClientSchemaVersion?: number;
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  onMetric?: (ev: SyncbaseMetricEvent) => void;

  /** Node lease renewal interval (default 5,000 ms) and TTL (default 15,000 ms). */
  leaseRenewIntervalMs?: number;
  leaseTtlMs?: number;
  /**
   * Cluster health hook: `false` means the node is known dead and its
   * workspaces are taken over at once. Default: a short probe of the node's
   * health endpoint after a request to it failed.
   */
  isNodeAlive?: (nodeId: string, ownerUrl: string) => boolean | undefined | Promise<boolean | undefined>;
  /** The node lease was lost: every workspace is dropped and the server answers 503. Restart the process. */
  onLeaseLost?: (reason: NodeLeaseLostReason) => void;
  /** Release a workspace nobody used for this long (default 60,000 ms; 0: never). */
  idleEvictMs?: number;
  /** How often a replica holding sockets for a remote workspace re-registers with the owner (default 1,000 ms). */
  shardRefreshMs?: number;
  fetch?: typeof fetch;
}

export interface ClusterWsData {
  workspaceId: string;
  workspaceKey: string;
  userId: string;
  syncGroups: string[];
  clientId: string;
  adapter?: HibernatableWebSocket;
}

interface OwnedWorkspace {
  epoch: number;
  sequencer: WorkspaceSequencer;
  walStore: WalStore;
  worker: { fetch(request: Request, env: undefined): Promise<Response> };
  /** Fan-out shards on other replicas: url -> last registration and how to remove it. */
  shards: Map<string, { at: number; remove: () => void }>;
  /** Requests running against the sequencer right now. A release waits for them. */
  active: number;
}

interface LocalWorkspace {
  workspaceId: string;
  workspaceKey: string;
  fanout: WorkspaceFanout;
  detachBus: () => void;
  /** `<nodeId>#<epoch>` of the owner this replica last talked to. */
  ownerIdentity: string | null;
  owned: OwnedWorkspace | null;
  activating: Promise<OwnedWorkspace> | null;
  releasing: Promise<void> | null;
  lastActiveMs: number;
  inFlight: number;
}

type Route = { local: true; epoch: number } | { local: false; ownerUrl: string };

class NotOwnerError extends Error {
  constructor() {
    super("this replica does not own the workspace");
    this.name = "NotOwnerError";
  }
}

const RETRYABLE_FORWARD_STATUS = new Set([409, 502, 503, 508]);

// -----------------------------------------------------------------------------
// Server
// -----------------------------------------------------------------------------

const COLD_READ_GET_PATHS = new Set([
  "/sync/bootstrap",
  "/sync/partial",
  "/sync/query",
  "/sync/delta",
]);
const COLD_READ_POST_PATHS = new Set([
  "/sync/partial-batch",
  "/sync/query",
  "/sync/aggregate",
  "/sync/explain",
]);

function isColdReadRequest(method: string, pathname: string): boolean {
  return (
    (method === "GET" && COLD_READ_GET_PATHS.has(pathname)) ||
    (method === "POST" && COLD_READ_POST_PATHS.has(pathname))
  );
}

/**
 * One replica of a multi-node Syncbase cluster. Start N of them against the
 * same object store, behind any load balancer.
 */
export async function createClusterSyncbaseServer(options: ClusterServerOptions) {
  const schema = buildSchemaDescriptor(options.models);
  const store = options.objectStore;
  const r2 = objectStoreAsR2Bucket(store);
  const fetchImpl = options.fetch ?? fetch;
  const keyPrefixMode = options.keyPrefixMode ?? "plain";
  const walMode: ClusterWalMode = options.walMode ?? "epoch";
  const speculativeRelay = options.speculativeRelay === true;
  const idleEvictMs = options.idleEvictMs ?? 60_000;
  const shardRefreshMs = Math.max(20, options.shardRefreshMs ?? 1_000);
  const codec =
    options.segmentCodec ?? createWasmSegmentCodec(await loadSyncbaseWasm(), { blockSize: 1024 });
  if (walMode === "custom" && !options.createWalStore) {
    throw new Error("createClusterSyncbaseServer: walMode \"custom\" needs `createWalStore`");
  }

  const nodeId = `${options.nodeName ?? "node"}-${Date.now().toString(36)}-${crypto.randomUUID().slice(0, 8)}`;
  const workspaces = new Map<string, LocalWorkspace>();
  const authByRequest = new WeakMap<Request, AuthenticatedUser>();

  // Stateless reader used when a read-only HTTP request hits a replica for an
  // unowned/evicted workspace (no active owner, no hot WAL): serves straight
  // from object-store segments and delta packs without claiming `own.json`.
  const coldReadWorker = createSyncbaseWorker<undefined>({
    schema,
    authenticate: async (request) => authByRequest.get(request) ?? null,
    getR2: () => r2,
    getObjectStore: () => store,
    getSequencer: (_env, wsId) => {
      const wsKey = workspaceStoragePrefix(wsId, undefined, keyPrefixMode);
      return {
        commitBatch: () => {
          throw new Error("cold read worker does not accept writes");
        },
        readHotRows: () => [],
        readDelta: async (afterSeq) => {
          const loaded = await new ObjectManifestStore(store, wsKey).load();
          const flushedSeq = loaded?.manifest.flushedSeq ?? 0;
          if (afterSeq >= flushedSeq) {
            return {
              events: [],
              rejected: [],
              headSeq: flushedSeq,
              rebootstrapRequired: false,
              hasMore: false,
            };
          }
          return {
            events: [],
            rejected: [],
            headSeq: flushedSeq,
            rebootstrapRequired: true,
            hasMore: false,
          };
        },
      };
    },
    upgradeToFanout: async () => new Response("Upgrade handled by the cluster server", { status: 400 }),
    segmentCodec: codec,
    keyPrefixMode,
    catchUpFactor: options.catchUpFactor,
    schemaVersion: options.schemaVersion,
    minClientSchemaVersion: options.minClientSchemaVersion,
    migrations: options.migrations,
  });
  /** Node ids proven dead. Ids are never reused, so this only grows by one per crashed process. */
  const deadNodes = new Set<string>();
  const knownNodeUrls = new Map<string, string>();
  /** Other replicas' addresses. Mutated in place: the WAL stores and the bundler read it on every use. */
  const peerUrls: string[] = [];
  let state: "running" | "draining" | "stopped" = "running";
  let leaseLost = false;

  const clusterHeaders = (): Record<string, string> =>
    options.clusterSecret ? { [CLUSTER_SECRET_HEADER]: options.clusterSecret } : {};

  // ---------------------------------------------------------------------------
  // HTTP server
  // ---------------------------------------------------------------------------

  const server = Bun.serve<ClusterWsData>({
    hostname: options.hostname ?? "127.0.0.1",
    port: options.port ?? 0,
    async fetch(req, srv): Promise<Response | undefined> {
      try {
        return await handle(req, srv);
      } catch (err) {
        if (err instanceof WalFencedError || err instanceof NotOwnerError) {
          return json({ error: "fenced", message: err.message }, 503);
        }
        return json({ error: "internal", message: err instanceof Error ? err.message : String(err) }, 500);
      }
    },
    websocket: {
      open(ws) {
        let att: unknown = null;
        const adapter: HibernatableWebSocket = {
          send: (m) => {
            ws.send(m);
          },
          close: (c, r) => ws.close(c, r),
          serializeAttachment: (a) => {
            att = JSON.parse(JSON.stringify(a));
          },
          deserializeAttachment: () => att,
        };
        ws.data.adapter = adapter;
        const local = localWorkspace(ws.data.workspaceId, ws.data.workspaceKey);
        local.lastActiveMs = Date.now();
        local.fanout.acceptClient(adapter, {
          clientId: ws.data.clientId,
          userId: ws.data.userId,
          syncGroups: ws.data.syncGroups,
          subscriptions: [],
        });
        // Become the owner, or get on the owner's fan-out bus, before deltas are missed.
        void attach(local).catch(() => {});
      },
      async message(ws, msg) {
        const adapter = ws.data.adapter;
        if (!adapter) return;
        const local = workspaces.get(ws.data.workspaceKey);
        if (!local) return;
        local.lastActiveMs = Date.now();
        try {
          await local.fanout.onWebSocketMessage(adapter, typeof msg === "string" ? msg : new Uint8Array(msg));
        } catch {
          // The write did not reach an owner. Its mutations are still pending
          // on the clients, which send them again once they reconnect.
          local.fanout.closeAllSockets(1012, "owner unavailable");
        }
      },
      close(ws) {
        const adapter = ws.data.adapter;
        if (adapter) workspaces.get(ws.data.workspaceKey)?.fanout.onWebSocketClose(adapter);
      },
    },
  });

  const url: string = (options.advertiseUrl ?? `http://${server.hostname}:${server.port}`).replace(/\/+$/, "");
  for (const peer of options.clusterPeers ?? []) {
    const clean = peer.replace(/\/+$/, "");
    if (clean !== url && !peerUrls.includes(clean)) peerUrls.push(clean);
  }

  // ---------------------------------------------------------------------------
  // Ownership
  // ---------------------------------------------------------------------------

  /** Probe results, so a burst of requests to one node costs one probe. */
  const probes = new Map<string, { at: number; alive: Promise<boolean> }>();

  async function probeAlive(ownerUrl: string): Promise<boolean> {
    const cached = probes.get(ownerUrl);
    if (cached && Date.now() - cached.at < 250) return cached.alive;
    const alive = (async () => {
      for (let attempt = 0; attempt < 2; attempt++) {
        try {
          const res = await fetchImpl(`${ownerUrl}${CLUSTER_HEALTH_PATH}`, {
            headers: clusterHeaders(),
            signal: AbortSignal.timeout(300),
          });
          if (res.ok) return true;
        } catch {
          // Refused or timed out: once more, then the node counts as dead.
        }
      }
      return false;
    })();
    probes.set(ownerUrl, { at: Date.now(), alive });
    return alive;
  }

  /** A request to `ownerUrl` failed at the connection level: find out whether the node is gone. */
  const suspects = new Set<string>();

  async function isNodeAlive(id: string, ownerUrl: string): Promise<boolean | undefined> {
    if (id === nodeId) return true;
    if (deadNodes.has(id)) return false;
    let alive: boolean | undefined;
    if (options.isNodeAlive) {
      alive = await options.isNodeAlive(id, ownerUrl);
    } else if (suspects.has(ownerUrl)) {
      alive = await probeAlive(ownerUrl);
      if (alive) suspects.delete(ownerUrl);
    }
    if (alive === false) deadNodes.add(id);
    return alive;
  }

  const coordinator = new NodeLeaseCoordinator({
    store,
    nodeId,
    ownerUrl: url,
    renewIntervalMs: options.leaseRenewIntervalMs,
    leaseTtlMs: options.leaseTtlMs,
    isNodeAlive,
    onLeaseLost: (reason) => {
      // Fail-stop: every ownership record is already dropped by the coordinator.
      leaseLost = true;
      for (const local of workspaces.values()) dropOwned(local);
      options.onLeaseLost?.(reason);
    },
  });
  await coordinator.start();

  let liveNodesCache: { at: number; nodes: Promise<ClusterNode[]> } | null = null;

  function liveNodes(): Promise<ClusterNode[]> {
    if (!liveNodesCache || Date.now() - liveNodesCache.at > 1_000) {
      const nodes = coordinator.liveNodes().then((list) => {
        for (const n of list) {
          knownNodeUrls.set(n.nodeId, n.ownerUrl);
          const clean = n.ownerUrl.replace(/\/+$/, "");
          if (n.nodeId !== nodeId && !peerUrls.includes(clean)) peerUrls.push(clean);
        }
        // A peer that left gracefully (or was proven dead) is no follower any more.
        const live = new Set(list.map((n) => n.ownerUrl.replace(/\/+$/, "")));
        const configured = new Set((options.clusterPeers ?? []).map((p) => p.replace(/\/+$/, "")));
        for (let i = peerUrls.length - 1; i >= 0; i--) {
          if (!live.has(peerUrls[i]!) && !configured.has(peerUrls[i]!)) peerUrls.splice(i, 1);
        }
        return list;
      });
      nodes.catch(() => {
        liveNodesCache = null;
      });
      liveNodesCache = { at: Date.now(), nodes };
    }
    return liveNodesCache.nodes;
  }

  /** Reload the peer list now (tests call it after starting every replica). */
  async function refreshPeers(): Promise<string[]> {
    liveNodesCache = null;
    await liveNodes();
    return [...peerUrls];
  }
  await refreshPeers();

  async function loadOwnership(workspaceKey: string): Promise<OwnershipRecord | null> {
    const obj = await store.get(ownershipKey(workspaceKey));
    if (!obj || obj === "not-modified") return null;
    return JSON.parse(await obj.text()) as OwnershipRecord;
  }

  /**
   * Where requests for a workspace go. An owned workspace is local. A
   * workspace with a live owner goes there. An unowned one goes to the
   * replica rendezvous hashing picks, so replicas agree without talking;
   * `claim` (a request that was already forwarded, or a failed forward) makes
   * this replica take it instead.
   */
  async function route(workspaceKey: string, claim: boolean): Promise<Route> {
    if (leaseLost || state === "stopped") throw new NotOwnerError();
    const owned = coordinator.takeoverInfo(workspaceKey);
    if (owned) return { local: true, epoch: owned.epoch };
    if (state === "draining") claim = false;
    if (!claim) {
      const record = await loadOwnership(workspaceKey);
      if (!record || record.nodeId === "") {
        const nodes = await liveNodes();
        const preferred = rendezvousPickOwner(workspaceKey, nodes);
        if (preferred && preferred.nodeId !== nodeId) return { local: false, ownerUrl: preferred.ownerUrl };
      }
      if (state === "draining") {
        if (record && record.nodeId !== "" && record.nodeId !== nodeId) {
          return { local: false, ownerUrl: knownNodeUrls.get(record.nodeId) ?? record.ownerUrl };
        }
        throw new NotOwnerError();
      }
    }
    return coordinator.resolve(workspaceKey);
  }

  // ---------------------------------------------------------------------------
  // Write-ahead log
  // ---------------------------------------------------------------------------

  const followerFs = new NodeFollowerFileSystem();
  const followerStorage = new FileFollowerStorage(followerFs, path.join(options.dataDir, "follower"));
  const follower = new FollowerReplica({ storage: followerStorage });
  const followerTransport = new HttpFollowerTransport({ fetch: fetchImpl, headers: clusterHeaders() });
  /** Bundle timers, kept so a simulated crash can cancel them without uploading. */
  const bundleTimers = new Set<ReturnType<typeof setTimeout>>();
  const bundler =
    walMode === "follower"
      ? new NodeWalBundler({
          store,
          nodeId,
          flushIntervalMs: options.bundleFlushIntervalMs,
          transport: followerTransport,
          followerUrls: peerUrls,
          setTimer: (fn, ms) => {
            const handle = setTimeout(() => {
              bundleTimers.delete(handle);
              if (state !== "stopped") fn();
            }, ms);
            handle.unref?.();
            bundleTimers.add(handle);
            return handle;
          },
          clearTimer: (handle) => {
            clearTimeout(handle as ReturnType<typeof setTimeout>);
            bundleTimers.delete(handle as ReturnType<typeof setTimeout>);
          },
          // Another node sealed this node's bundle log: it believes this node is dead.
          onFenced: () => {
            for (const local of workspaces.values()) dropOwned(local);
          },
        })
      : null;

  async function nodeUrl(id: string): Promise<string | undefined> {
    if (knownNodeUrls.has(id)) return knownNodeUrls.get(id);
    try {
      const obj = await store.get(nodeLeaseKey(id));
      if (obj && obj !== "not-modified") {
        const lease = JSON.parse(await obj.text()) as NodeLeaseRecord;
        knownNodeUrls.set(id, lease.ownerUrl);
        return lease.ownerUrl;
      }
    } catch {
      // Unknown address: the node is left out of the follower list below.
    }
    return undefined;
  }

  async function createWal(workspaceId: string, workspaceKey: string, epoch: number): Promise<WalStore> {
    const takeover = coordinator.takeoverInfo(workspaceKey);
    if (walMode === "custom") {
      return options.createWalStore!({ workspaceId, workspaceKey, epoch, nodeId, store, takeover });
    }
    if (walMode === "epoch") return new ObjectEpochWalStore(store, workspaceKey);

    if (takeover?.previousNodeId && takeover.previousOwnerUrl) {
      knownNodeUrls.set(takeover.previousNodeId, takeover.previousOwnerUrl);
    }
    return new FollowerWalStore({
      store,
      bundler: bundler!,
      workspaceKey,
      transport: followerTransport,
      followerUrls: peerUrls,
      quorum: options.followerQuorum,
      // Every replica follows every other one, this one included.
      followersOf: async (deadNodeId) => {
        const deadUrl = (await nodeUrl(deadNodeId))?.replace(/\/+$/, "");
        return [url, ...peerUrls].filter((u) => u !== deadUrl);
      },
      isNodeDead: async (id) => {
        if (id === nodeId) return false;
        // The coordinator only hands a workspace over from a node it judged dead.
        if (takeover?.previousNodeId === id) {
          deadNodes.add(id);
          return true;
        }
        if (deadNodes.has(id)) return true;
        const lease = await store.get(nodeLeaseKey(id));
        if (!lease || lease === "not-modified") return true;
        let record: NodeLeaseRecord;
        try {
          record = JSON.parse(await lease.text()) as NodeLeaseRecord;
        } catch {
          return true;
        }
        if (record.expiresAt <= Date.now()) return true;
        return (await isNodeAlive(id, record.ownerUrl)) === false;
      },
    });
  }

  // ---------------------------------------------------------------------------
  // Workspaces
  // ---------------------------------------------------------------------------

  /** Outgoing side of the fan-out bus on an owner, receiving side on every replica. */
  const bus = new HttpFanoutBus({ fetch: fetchImpl, headers: clusterHeaders(), maxRetries: 2, retryBaseDelayMs: 25 });

  function localWorkspace(workspaceId: string, workspaceKey: string): LocalWorkspace {
    let local = workspaces.get(workspaceKey);
    if (local) return local;
    const entry: LocalWorkspace = {
      workspaceId,
      workspaceKey,
      fanout: undefined as unknown as WorkspaceFanout,
      detachBus: () => {},
      ownerIdentity: null,
      owned: null,
      activating: null,
      releasing: null,
      lastActiveMs: Date.now(),
      inFlight: 0,
    };
    entry.fanout = new WorkspaceFanout(
      { storage: { sql: { exec: () => ({ toArray: () => [] }) } } },
      { commitBatch: (p) => commit(entry, [p]), commitMultiUserBatch: (entries) => commit(entry, entries) },
      {
        // The mirror would serve events the owner may still take back.
        hotTailMaxEvents: 0,
        schemaVersion: options.schemaVersion,
        minClientSchemaVersion: options.minClientSchemaVersion,
      },
    );
    entry.detachBus = entry.fanout.attachFanoutBus(bus, workspaceKey);
    workspaces.set(workspaceKey, entry);
    local = entry;
    return local;
  }

  /** The owner changed since this replica last looked: its sockets may have missed or lost events. */
  function noteOwner(local: LocalWorkspace, identity: string): void {
    if (local.ownerIdentity !== null && local.ownerIdentity !== identity) {
      local.fanout.closeAllSockets(1012, "owner changed");
    }
    local.ownerIdentity = identity;
  }

  function activate(local: LocalWorkspace, epoch: number): Promise<OwnedWorkspace> {
    if (local.owned && local.owned.epoch === epoch) return Promise.resolve(local.owned);
    local.activating ??= (async () => {
      if (local.releasing) await local.releasing.catch(() => {});
      const walStore = await createWal(local.workspaceId, local.workspaceKey, epoch);
      const sequencer = new WorkspaceSequencer({
        workspaceId: local.workspaceId,
        schema,
        objectStore: store,
        r2,
        keyPrefixMode,
        blockCache: options.blockCache,
        autoCompaction: options.autoCompaction,
        segmentCodec: codec,
        commands: options.commands,
        beforeWrite: options.beforeWrite,
        crdtCompactors: options.crdtCompactors,
        flushThresholdEvents: options.flushThresholdEvents ?? 200,
        ...(options.flushThresholdBytes !== undefined ? { flushThresholdBytes: options.flushThresholdBytes } : {}),
        flushMode: options.flushMode ?? "background",
        catchUpFactor: options.catchUpFactor,
        rateLimitPerSec: options.rateLimitPerSec,
        schemaVersion: options.schemaVersion,
        minClientSchemaVersion: options.minClientSchemaVersion,
        migrations: options.migrations,
        onMetric: options.onMetric,
        walStore,
        ownerEpoch: epoch,
        speculativeRelay,
        fanoutBus: bus,
        onFenced: () => dropOwned(local),
      });
      await sequencer.ensureInitialized();
      const worker = createSyncbaseWorker<undefined>({
        schema,
        authenticate: async (request) => authByRequest.get(request) ?? null,
        getR2: () => r2,
        getObjectStore: () => store,
        getSequencer: () => ({
          commitBatch: (p) => commit(local, [p]),
          commitMultiUserBatch: (entries) => commit(local, entries),
          readDelta: (afterSeq, syncGroups, opts) => sequencer.readDelta(afterSeq, syncGroups, opts),
          // Hot rows only ever show durable state: a bootstrap must not carry a write a crash can take back.
          readHotRows: (syncGroups, model) =>
            sequencer.withDurableSnapshot(() => sequencer.readHotRows(syncGroups, model)),
          getMigrationStatus: () => sequencer.getMigrationStatus(),
        }),
        // HTTP writes share the cross-user batcher with the WebSocket ones.
        getFanout: () => ({ submitMutations: (p) => local.fanout.submitMutations(p) }),
        upgradeToFanout: async () => new Response("Upgrade handled by the cluster server", { status: 400 }),
        segmentCodec: codec,
        keyPrefixMode,
        catchUpFactor: options.catchUpFactor,
        schemaVersion: options.schemaVersion,
        minClientSchemaVersion: options.minClientSchemaVersion,
        migrations: options.migrations,
      });
      const owned: OwnedWorkspace = { epoch, sequencer, walStore, worker, shards: new Map(), active: 0 };
      // Lost while waking up (lease lost, fenced, or the server stopped)?
      if (coordinator.takeoverInfo(local.workspaceKey)?.epoch !== epoch || state === "stopped") {
        throw new NotOwnerError();
      }
      local.owned = owned;
      noteOwner(local, `${nodeId}#${epoch}`);
      return owned;
    })().finally(() => {
      local.activating = null;
    });
    return local.activating;
  }

  /**
   * Run `fn` against the sequencer of `owned`, unless the workspace is being
   * released or was dropped since the caller looked. The check and the start
   * of `fn` are synchronous, so a release never misses a request it must wait for.
   */
  async function withOwned<T>(
    local: LocalWorkspace,
    owned: OwnedWorkspace,
    fn: () => Promise<T>,
  ): Promise<{ ran: true; value: T } | { ran: false }> {
    if (local.owned !== owned || local.releasing) return { ran: false };
    owned.active++;
    try {
      return { ran: true, value: await fn() };
    } finally {
      owned.active--;
    }
  }

  /**
   * Stop owning `local` here at once (fenced, WAL failure, lost lease). The
   * coordinator forgets it and clears `own.json` if that still names this
   * epoch; a record that already names the node that fenced this one is left alone.
   */
  function dropOwned(local: LocalWorkspace): void {
    const owned = local.owned;
    if (!owned) return;
    local.owned = null;
    for (const shard of owned.shards.values()) shard.remove();
    owned.shards.clear();
    void coordinator.release(local.workspaceKey, owned.epoch).catch(() => {});
    local.fanout.closeAllSockets(1012, "owner changed");
    local.ownerIdentity = null;
  }

  /** Flush, then hand the workspace back. Requests arriving meanwhile wait and are routed again. */
  function releaseOwned(local: LocalWorkspace): Promise<void> {
    if (local.releasing) return local.releasing;
    const owned = local.owned;
    if (!owned) return Promise.resolve();
    local.releasing = (async () => {
      try {
        // Requests that already reached the sequencer finish first; new ones wait for `releasing`.
        while (owned.active > 0) await new Promise<void>((r) => setTimeout(r, 1));
        await owned.sequencer.waitForBackgroundWork();
        // Consolidate, so the next owner starts from segments and has no WAL to recover.
        await owned.sequencer.flushL0ToR2();
        await owned.sequencer.waitForBackgroundWork();
        if (bundler && !bundler.fenced) await bundler.flush();
      } finally {
        local.owned = null;
        for (const shard of owned.shards.values()) shard.remove();
        owned.shards.clear();
        local.ownerIdentity = null;
        await coordinator.release(local.workspaceKey, owned.epoch).catch(() => {});
      }
    })().finally(() => {
      local.releasing = null;
    });
    return local.releasing;
  }

  /** Commit through whoever owns the workspace: the local sequencer, or the owner over HTTP. */
  async function commit(local: LocalWorkspace, entries: CommitBatchEntry[]): Promise<ServerBatch> {
    local.lastActiveMs = Date.now();
    local.inFlight++;
    try {
      let lastErr: unknown;
      for (let attempt = 0; attempt < 4; attempt++) {
        if (local.releasing) await local.releasing.catch(() => {});
        let target: Route;
        try {
          target = await route(local.workspaceKey, attempt > 0);
        } catch (err) {
          lastErr = err;
          continue;
        }
        if (target.local) {
          try {
            const owned = await activate(local, target.epoch);
            const res = await withOwned(local, owned, () => owned.sequencer.commitMultiUserBatch(entries));
            if (res.ran) return res.value;
            lastErr = new NotOwnerError();
          } catch (err) {
            lastErr = err;
            const owned = local.owned;
            if (owned && owned.sequencer.walBroken) dropOwned(local);
            else if (!(err instanceof WalFencedError) && !(err instanceof NotOwnerError)) throw err;
          }
          continue;
        }
        let res: Response | null = null;
        try {
          res = await fetchImpl(`${target.ownerUrl}${CLUSTER_COMMIT_PATH}`, {
            method: "POST",
            headers: { "content-type": "application/json", ...clusterHeaders() },
            body: walJsonStringify({ workspaceId: local.workspaceId, workspaceKey: local.workspaceKey, entries }),
          });
        } catch (err) {
          lastErr = err;
          suspects.add(target.ownerUrl);
        }
        if (res) {
          if (res.ok) {
            const body = walJsonParse<{ batch: ServerBatch; owner: string }>(await res.text());
            noteOwner(local, body.owner);
            return body.batch;
          }
          lastErr = new Error(`owner ${target.ownerUrl} answered ${res.status}: ${await res.text().catch(() => "")}`);
          if (!RETRYABLE_FORWARD_STATUS.has(res.status)) throw lastErr;
        }
        coordinator.invalidate(local.workspaceKey);
      }
      throw lastErr ?? new Error("no owner accepted the commit");
    } finally {
      local.inFlight--;
      local.lastActiveMs = Date.now();
    }
  }

  /** Make sure this replica either owns `local` or is on its owner's fan-out bus. */
  async function attach(local: LocalWorkspace): Promise<void> {
    for (let attempt = 0; attempt < 3; attempt++) {
      if (state === "stopped" || local.fanout.socketCount === 0) return;
      let target: Route;
      try {
        target = await route(local.workspaceKey, attempt > 0);
      } catch {
        continue;
      }
      if (target.local) {
        try {
          const owned = await activate(local, target.epoch);
          // Events committed between a client's bootstrap and its socket being accepted.
          local.fanout.announceHead(owned.sequencer.visibleHeadSeq);
          return;
        } catch {
          continue;
        }
      }
      try {
        const res = await fetchImpl(`${target.ownerUrl}${CLUSTER_REGISTER_SHARD_PATH}`, {
          method: "POST",
          headers: { "content-type": "application/json", ...clusterHeaders() },
          body: JSON.stringify({ workspaceId: local.workspaceId, workspaceKey: local.workspaceKey, shardUrl: url }),
        });
        if (res.ok) {
          const body = (await res.json()) as { owner: string; headSeq: number };
          noteOwner(local, body.owner);
          // Whatever the owner committed before this replica was on its bus was never pushed here.
          local.fanout.announceHead(body.headSeq);
          return;
        }
      } catch {
        suspects.add(target.ownerUrl);
      }
      coordinator.invalidate(local.workspaceKey);
    }
    // No owner reachable: clients reconnect (through the load balancer) and try again.
    local.fanout.closeAllSockets(1012, "owner unavailable");
  }

  // ---------------------------------------------------------------------------
  // Timers
  // ---------------------------------------------------------------------------

  const shardTimer = setInterval(() => {
    if (state !== "running") return;
    for (const local of workspaces.values()) {
      // Re-registers a shard with its owner; on the owner it only nudges sockets that fell behind.
      if (!local.activating && !local.releasing && local.fanout.socketCount > 0) void attach(local).catch(() => {});
    }
  }, shardRefreshMs);
  shardTimer.unref?.();

  async function evictIdle(opts: { idleMs?: number } = {}): Promise<string[]> {
    const now = Date.now();
    const idleMs = opts.idleMs ?? idleEvictMs;
    const evicted: string[] = [];
    for (const local of Array.from(workspaces.values())) {
      const owned = local.owned;
      if (owned) {
        // A shard that stopped registering has no sockets left (or is gone).
        for (const [shardUrl, shard] of owned.shards) {
          if (now - shard.at > shardRefreshMs * 4) {
            shard.remove();
            owned.shards.delete(shardUrl);
          }
        }
      }
      const idle =
        local.inFlight === 0 &&
        !local.activating &&
        !local.releasing &&
        local.fanout.socketCount === 0 &&
        (!owned || owned.shards.size === 0) &&
        now - local.lastActiveMs >= idleMs;
      if (!idle) continue;
      if (owned) {
        try {
          await releaseOwned(local);
        } catch {
          dropOwned(local);
        }
        evicted.push(local.workspaceId);
      }
      if (!local.owned && local.fanout.socketCount === 0 && local.inFlight === 0) {
        local.detachBus();
        local.fanout.dispose();
        workspaces.delete(local.workspaceKey);
      }
    }
    return evicted;
  }

  const evictTimer =
    idleEvictMs > 0
      ? setInterval(() => {
          if (state === "running") void evictIdle().catch(() => {});
        }, Math.max(20, Math.floor(idleEvictMs / 2)))
      : null;
  evictTimer?.unref?.();

  const peerTimer = setInterval(() => {
    if (state === "running") void liveNodes().catch(() => {});
  }, 1_000);
  peerTimer.unref?.();

  // ---------------------------------------------------------------------------
  // Requests
  // ---------------------------------------------------------------------------

  function json(payload: unknown, status = 200): Response {
    return new Response(JSON.stringify(payload), {
      status,
      headers: { "content-type": "application/json", "access-control-allow-origin": "*" },
    });
  }

  function withCors(res: Response): Response {
    if (res.headers.has("access-control-allow-origin")) return res;
    const headers = new Headers(res.headers);
    headers.set("access-control-allow-origin", "*");
    return new Response(res.body, { status: res.status, statusText: res.statusText, headers });
  }

  function clusterAuthorized(req: Request): boolean {
    return !options.clusterSecret || req.headers.get(CLUSTER_SECRET_HEADER) === options.clusterSecret;
  }

  async function handleCluster(req: Request, pathname: string): Promise<Response> {
    if (pathname === CLUSTER_HEALTH_PATH) {
      if (state !== "running" || leaseLost) return json({ ok: false, nodeId }, 503);
      return json({ ok: true, nodeId, workspaces: coordinator.ownedWorkspaces().length });
    }
    if (req.method !== "POST") return json({ error: "method-not-allowed" }, 405);

    if (pathname === CLUSTER_COMMIT_PATH) {
      const body = walJsonParse<{ workspaceId: string; workspaceKey: string; entries: CommitBatchEntry[] }>(
        await req.text(),
      );
      const local = localWorkspace(body.workspaceId, body.workspaceKey);
      local.lastActiveMs = Date.now();
      if (local.releasing) await local.releasing.catch(() => {});
      // Another replica sent this here: own the workspace or say so, never forward it on.
      const target = await route(body.workspaceKey, true);
      if (!target.local) return json({ error: "not-owner", ownerUrl: target.ownerUrl }, 409);
      const owned = await activate(local, target.epoch);
      local.inFlight++;
      try {
        const res = await withOwned(local, owned, () => owned.sequencer.commitMultiUserBatch(body.entries));
        if (!res.ran) throw new NotOwnerError();
        return new Response(walJsonStringify({ batch: res.value, owner: `${nodeId}#${owned.epoch}` }), {
          headers: { "content-type": "application/json" },
        });
      } catch (err) {
        const broken = owned.sequencer.walBroken;
        if (broken) dropOwned(local);
        throw err instanceof WalFencedError || broken ? new WalFencedError() : err;
      } finally {
        local.inFlight--;
        local.lastActiveMs = Date.now();
      }
    }

    if (pathname === CLUSTER_REGISTER_SHARD_PATH) {
      const body = (await req.json()) as { workspaceId: string; workspaceKey: string; shardUrl: string };
      const local = localWorkspace(body.workspaceId, body.workspaceKey);
      local.lastActiveMs = Date.now();
      if (local.releasing) await local.releasing.catch(() => {});
      const target = await route(body.workspaceKey, true);
      if (!target.local) return json({ error: "not-owner", ownerUrl: target.ownerUrl }, 409);
      const owned = await activate(local, target.epoch);
      const shardUrl = body.shardUrl.replace(/\/+$/, "");
      const existing = owned.shards.get(shardUrl);
      if (existing) existing.at = Date.now();
      else owned.shards.set(shardUrl, { at: Date.now(), remove: bus.registerShard(body.workspaceKey, shardUrl) });
      return json({ ok: true, owner: `${nodeId}#${owned.epoch}`, headSeq: owned.sequencer.visibleHeadSeq });
    }
    return json({ error: "not-found" }, 404);
  }

  async function handle(
    req: Request,
    srv: { upgrade(req: Request, opts: { data: ClusterWsData }): boolean },
  ): Promise<Response | undefined> {
    const { pathname, searchParams } = new URL(req.url);

    if (pathname.startsWith("/__syncbase/")) {
      if (!clusterAuthorized(req)) return json({ error: "unauthorized" }, 401);
      if (state === "stopped") return json({ error: "stopped" }, 503);
      if (pathname.startsWith(`${FOLLOWER_PATH_PREFIX}/`)) {
        return (await follower.handleRequest(req)) ?? json({ error: "not-found" }, 404);
      }
      if (pathname === FANOUT_PUSH_PATH) {
        return (await bus.handleRequest(req)) ?? json({ error: "not-found" }, 404);
      }
      if (pathname.startsWith(`${CLUSTER_PATH_PREFIX}/`)) return handleCluster(req, pathname);
      return json({ error: "not-found" }, 404);
    }

    if (req.method === "OPTIONS") {
      return new Response(null, {
        status: 204,
        headers: {
          "access-control-allow-origin": "*",
          "access-control-allow-methods": "GET, POST, OPTIONS",
          "access-control-allow-headers": "content-type, authorization, accept, x-user, x-syncbase-schema-version",
        },
      });
    }
    if (pathname === "/health") {
      return json({ ok: state === "running" && !leaseLost, nodeId, url, walMode }, state === "running" && !leaseLost ? 200 : 503);
    }
    if (!pathname.startsWith("/sync/")) return new Response("Not Found", { status: 404 });
    if (state !== "running" || leaseLost) return json({ error: "unavailable" }, 503);

    const auth = await options.authenticate(req);
    if (!auth) return new Response("Unauthorized", { status: 401 });
    const workspaceKey = workspaceStoragePrefix(auth.workspaceId, undefined, keyPrefixMode);

    if (pathname === "/sync/ws") {
      const clientId = searchParams.get("clientId") ?? crypto.randomUUID();
      const data: ClusterWsData = {
        workspaceId: auth.workspaceId,
        workspaceKey,
        userId: auth.userId,
        syncGroups: auth.syncGroups,
        clientId,
      };
      if (srv.upgrade(req, { data })) return undefined;
      return new Response("Upgrade failed", { status: 400 });
    }

    const forwarded = req.headers.get(FORWARDED_BY_HEADER) !== null;
    // Kept for a retry: a forward consumes the body.
    const body = req.method === "GET" || req.method === "HEAD" ? null : await req.arrayBuffer();
    const rebuild = () => new Request(req.url, { method: req.method, headers: req.headers, ...(body ? { body } : {}) });

    // Serve read-only HTTP endpoints directly from immutable segments & packs
    // when no replica currently owns the workspace (cleanly released or new),
    // avoiding an ownership CAS, sequencer wake, and cross-node forward.
    if (!forwarded && isColdReadRequest(req.method, pathname)) {
      const localExisting = workspaces.get(workspaceKey);
      if (!localExisting?.owned && !localExisting?.activating && !localExisting?.releasing) {
        const ownership = await coordinator.peekOwnership(workspaceKey);
        if (ownership === "unowned") {
          const request = rebuild();
          authByRequest.set(request, auth);
          return withCors(await coldReadWorker.fetch(request, undefined));
        }
      }
    }

    let last: Response | null = null;
    for (let attempt = 0; attempt < 3; attempt++) {
      const existing = workspaces.get(workspaceKey);
      if (existing?.releasing) await existing.releasing.catch(() => {});
      const target = await route(workspaceKey, forwarded || attempt > 0);
      if (target.local) {
        const local = localWorkspace(auth.workspaceId, workspaceKey);
        local.lastActiveMs = Date.now();
        let owned: OwnedWorkspace;
        try {
          owned = await activate(local, target.epoch);
        } catch (err) {
          if (!(err instanceof WalFencedError) && !(err instanceof NotOwnerError)) throw err;
          last = json({ error: "fenced" }, 503);
          continue;
        }
        const request = rebuild();
        authByRequest.set(request, auth);
        local.inFlight++;
        try {
          // Not through `withOwned`: reads need no handoff protection, and a
          // write goes through `commit`, which takes it itself.
          if (local.owned !== owned || local.releasing) {
            last = json({ error: "fenced" }, 503);
            continue;
          }
          return withCors(await owned.worker.fetch(request, undefined));
        } catch (err) {
          if (owned.sequencer.walBroken) dropOwned(local);
          else if (!(err instanceof WalFencedError) && !(err instanceof NotOwnerError)) throw err;
          last = json({ error: "fenced" }, 503);
          continue;
        } finally {
          local.inFlight--;
          local.lastActiveMs = Date.now();
        }
      }
      if (forwarded) return json({ error: "not-owner", ownerUrl: target.ownerUrl }, 409);
      const res = await forwardHttpRequest(target.ownerUrl, rebuild(), fetchImpl, { forwardedBy: nodeId });
      if (!RETRYABLE_FORWARD_STATUS.has(res.status)) return withCors(res);
      // The owner is gone, fenced, or no longer the owner: resolve once more.
      last = res;
      if (res.status === 502) suspects.add(target.ownerUrl);
      coordinator.invalidate(workspaceKey);
    }
    return last ? withCors(last) : json({ error: "unavailable" }, 503);
  }

  // ---------------------------------------------------------------------------
  // Lifecycle
  // ---------------------------------------------------------------------------

  /**
   * Stop this replica. `release: true` is a graceful handoff: finish what is
   * in flight, consolidate, upload the pending bundle, release every
   * `own.json` and delete the node lease, so another replica takes over
   * without waiting for anything. `release: false` simulates a crash: nothing
   * is flushed or released.
   */
  async function stop(opts: { release?: boolean } = {}): Promise<void> {
    if (state === "stopped") return;
    clearInterval(shardTimer);
    clearInterval(peerTimer);
    if (evictTimer) clearInterval(evictTimer);
    if (!opts.release) {
      state = "stopped";
      for (const handle of bundleTimers) clearTimeout(handle);
      bundleTimers.clear();
      server.stop(true);
      await coordinator.stop();
      return;
    }
    state = "draining";
    for (const local of workspaces.values()) {
      if (local.activating) await local.activating.catch(() => {});
      if (local.owned) {
        try {
          await releaseOwned(local);
        } catch {
          dropOwned(local);
        }
      }
      local.fanout.closeAllSockets(1001, "server stopping");
      local.detachBus();
      local.fanout.dispose();
    }
    if (bundler && !bundler.fenced) await bundler.close().catch(() => {});
    await bus.idle();
    await coordinator.stop({ release: true });
    state = "stopped";
    server.stop(true);
    workspaces.clear();
  }

  return {
    server,
    port: server.port,
    url,
    nodeId,
    walMode,
    coordinator,
    /** Fan-out bus of this replica (delivery stats). */
    fanoutBus: bus,
    /** `walMode: "follower"`: the cross-workspace bundler (`null` otherwise). */
    bundler,
    follower,
    followerFileSystem: followerFs,
    /** Workspace ids this replica owns right now. */
    ownedWorkspaceIds(): string[] {
      return Array.from(workspaces.values())
        .filter((w) => w.owned)
        .map((w) => w.workspaceId);
    },
    /** The sequencer of a workspace this replica owns. */
    sequencer(workspaceId: string): WorkspaceSequencer | undefined {
      return workspaces.get(workspaceStoragePrefix(workspaceId, undefined, keyPrefixMode))?.owned?.sequencer;
    },
    /** Sockets this replica holds for a workspace (as owner or as a fan-out shard). */
    socketCount(workspaceId: string): number {
      return workspaces.get(workspaceStoragePrefix(workspaceId, undefined, keyPrefixMode))?.fanout.socketCount ?? 0;
    },
    refreshPeers,
    /** Release idle workspaces now (the timer does this every `idleEvictMs / 2`). `idleMs` overrides the threshold. */
    evictIdle,
    /** Tell this replica a node is dead, e.g. from an orchestrator's health check. */
    markNodeDead(deadNodeId: string): void {
      deadNodes.add(deadNodeId);
    },
    stop,
    close: () => stop({ release: false }),
  };
}

export type ClusterSyncbaseServer = Awaited<ReturnType<typeof createClusterSyncbaseServer>>;

/** `SBW1` or JSON response body, matching what the request accepts (for hosts adding their own routes). */
export function clusterRespond(req: Request, payload: unknown, status = 200): Response {
  if ((req.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_MIME)) {
    return new Response(encodeWire(payload), { status, headers: { "content-type": SYNCBASE_BINARY_MIME } });
  }
  return new Response(
    JSON.stringify(payload, (_k, v) => (v instanceof Uint8Array ? { __u8: Array.from(v) } : v)),
    { status, headers: { "content-type": "application/json" } },
  );
}
