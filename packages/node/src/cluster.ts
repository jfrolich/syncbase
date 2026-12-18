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
import { WorkMarker, workPrefix, type WorkRecord } from "./work-marker.ts";
import {
  type CommandDefinition,
  type DeclarativeMigration,
  MigrationRegistry,
  type ModelClass,
  SYNCBASE_BINARY_MIME,
  type SchemaDescriptor,
  type SchemaMigration,
  type ServerBatch,
  buildSchemaDescriptor,
  encodeWire,
} from "@syncbase/client";
import {
  type AuthenticatedUser,
  type ScopeAcl, type ScopeAuthorization, type SearchProjectionOptions, type StreamCoalescingOptions,
  type WorkspaceSequencerOptions, type ProjectionTargets, type SearchProjectionEvent, type TailSnapshot,
  ScopedSyncRoom, scopeAclAllows, scopeStoragePrefix, scopeTombstoneKey, pendingScopeDeletionPrefix, sweepDeletedScopePrefix,
  SearchProjectionIngestor, ObjectProjectionStateStore,
  type BeforeWriteHook,
  type ClusterNode,
  type CommitBatchEntry,
  type CrdtMergeFn,
  DEFAULT_L0_FAN_IN,
  FANOUT_PUSH_PATH,
  FOLLOWER_PATH_PREFIX,
  FORWARDED_BY_HEADER,
  FileFollowerStorage,
  type FlushMode,
  type FollowerFileSystem,
  FollowerReplica,
  FollowerWalStore,
  type GcPolicyOverrides,
  type GcReport,
  type GcResource,
  type GcSweepOptions,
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
  type SyncbaseIndexWasm,
  type SyncbaseMetricEvent,
  WalFencedError,
  type WalStore,
  WorkspaceFanout,
  WorkspaceSequencer,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  emptyGcReport,
  forwardHttpRequest,
  gcSchedule,
  handleFileRequest,
  indexCompactionOptionsJson,
  indexNeedsReindex,
  isFileRequest,
  nodeLeaseKey,
  objectStoreAsR2Bucket,
  ownershipKey,
  rendezvousPickOwner,
  resolveGcPolicies,
  setDecodedCacheBytes,
  sweepNodesGc,
  sweepWorkspaceGc,
  sweepsWorkspaces,
  syncPreflight,
  walJsonParse,
  walJsonStringify,
  workspaceStoragePrefix,
} from "@syncbase/runtime";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { CompactionWorker, type CompactionWorkerConfig } from "./compaction-worker.ts";
import { DiskSegmentBlockCache } from "./disk-block-cache.ts";
import { FileSystemObjectStore } from "./index.ts";
import { LocalAppendWal } from "./local-wal.ts";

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

/** Default `ClusterServerOptions.queryCacheBytes`. */
export const DEFAULT_QUERY_CACHE_BYTES = 256 * 1024 * 1024;

export const CLUSTER_PATH_PREFIX = "/__syncbase/cluster";
export const CLUSTER_COMMIT_PATH = `${CLUSTER_PATH_PREFIX}/commit`;
export const CLUSTER_REGISTER_SHARD_PATH = `${CLUSTER_PATH_PREFIX}/register-shard`;
export const CLUSTER_HEALTH_PATH = `${CLUSTER_PATH_PREFIX}/health`;
export const CLUSTER_SECRET_HEADER = "x-syncbase-cluster-secret";
/** `<nodeId>#<epoch>` on the answer to a forwarded request that the owner itself served. */
export const CLUSTER_OWNER_HEADER = "x-syncbase-owner";

export type ClusterWalMode = "follower" | "epoch";

export interface ClusterServerOptions {
  outbox?: import("@syncbase/runtime").OutboxOptions;
  authorizeScope?(auth: AuthenticatedUser, key: string): ScopeAuthorization | Promise<ScopeAuthorization>;
  searchProjection?: SearchProjectionOptions;
  projectionTargets?: ProjectionTargets;
  streamCoalescing?: StreamCoalescingOptions;
  resolveQueryOnlyPartitions?(auth: AuthenticatedUser, model: string): string[] | Promise<string[]>;
  /** The `@model` classes of the app. Give this or `schema`. */
  models?: ModelClass[];
  /** A ready schema descriptor (e.g. `schemaIRToDescriptor` of a lockfile), for hosts without the model classes. */
  schema?: SchemaDescriptor;
  commands?: CommandDefinition<any>[];
  serverCommands?: import("@syncbase/runtime").ServerCommandDefinition<any>[];
  policies?: Record<string, import("@syncbase/runtime").ModelWritePolicy>;
  durableReceipts?: boolean;
  http?: import("@syncbase/runtime").SyncbaseApp["http"];
  /** Shared by every replica: needs conditional writes and read-after-write consistency. */
  objectStore: ObjectStoreLike;
  /** Enable `/sync/files` in the object store with a per-upload byte limit. Disabled by default. */
  maxFileBytes?: number;
  /** Enable expiring file links. Must match on every replica. */
  fileSigningSecret?: string;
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

  /**
   * `"follower"` (default): `FollowerWalStore` + bundled uploads; a commit is
   * durable on the other replicas' disks, or in the bucket when there is no
   * other replica. `"epoch"`: `ObjectEpochWalStore`, one conditional PUT per
   * commit.
   */
  walMode?: ClusterWalMode;
  /** `walMode: "follower"`: follower fsyncs needed per commit (default 1). */
  followerQuorum?: number;
  /** `walMode: "follower"`: flush window of the cross-workspace bundle upload (default 100 ms; `null`: only on demand). */
  bundleFlushIntervalMs?: number | null;
  /**
   * `walMode: "follower"`: directory of this node's local append-only WAL
   * (`LocalAppendWal`). While the replica has no other replica to replicate
   * to, a commit is acknowledged once it is fsynced there, and the bundle
   * upload follows within `bundleFlushIntervalMs`, instead of one upload per
   * commit. Every replica that may recover this one must see the same
   * directory. Default: `localWalDir` of a `FileSystemObjectStore` (a
   * directory next to its objects, so on the disk that holds them), none
   * for other stores; `null` turns it off.
   */
  localWalDir?: string | null;
  /**
   * `false`: acknowledge a commit once it is written to the local WAL, without
   * `fdatasync`, like the per-commit bundle of a filesystem store does: it
   * survives a process crash but not a power loss. Default `true`.
   */
  localWalFsync?: boolean;

  /** Default: a `DiskSegmentBlockCache` in `<dataDir>/block-cache`. `null`: no block cache. */
  blockCache?: SegmentBlockCache | null;
  /**
   * Memory for what queries decoded and keep across requests (posting lists, index blocks and
   * row blocks of immutable objects), for every workspace of this replica together. Default
   * 256 MiB; 0 keeps nothing, and every query then fetches and decodes what it reads. A query
   * whose lists and rows are kept reads nothing from the object store, so size it for the
   * rows queries touch often. It is memory of the engine's WASM instance, which grows up to
   * about twice this and does not shrink.
   */
  queryCacheBytes?: number;
  /**
   * Leveled compaction after flushes, in the owner's process (default `true`).
   * `false` turns it off: run a `WorkspaceCompactor` per workspace elsewhere
   * (another process or worker on the same object store) instead.
   */
  autoCompaction?: LeveledCompactionOptions | boolean;
  /**
   * Run `autoCompaction` in a worker thread (default `true`), so its WASM
   * merges never block requests and commits. Only a `FileSystemObjectStore`
   * with the default segment codec, no `crdtCompactors` and declarative
   * migrations can be handed to a worker; anything else compacts in the
   * owner's thread, as with `false`.
   */
  compactionWorker?: boolean;
  /** How long delete markers stay in segments before bottom-level compaction may drop them (default 30 days; `null`: forever). */
  tombstoneRetentionMs?: number | null;
  /**
   * How long the objects a compaction replaced stay readable (default 15
   * minutes; `WorkspaceSequencerOptions.checkpointLifetimeMs`). `runGc`
   * deletes them once their checkpoint expired.
   */
  checkpointLifetimeMs?: number;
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
  /**
   * How long a replica keeps routing to a remote owner it learned of without
   * reading `own.json` again (default 10,000 ms; 0: read it on every request).
   * Every answer from the owner renews it.
   */
  remoteCacheTtlMs?: number;
  /** How often the list of live replicas is reloaded from the node leases (default 1,000 ms). */
  peerRefreshMs?: number;
  /**
   * How often `runGc` runs on its own (default 60,000 ms; 0: never).
   * `gc.<resource>.intervalMs` sets it for one resource.
   */
  gcIntervalMs?: number;
  /**
   * Minimum age of an object before `runGc` deletes it (default 10 minutes, like
   * `sweepOrphans`): longer than any flush, compaction or takeover consolidation
   * may take between uploading an object and naming it in the manifest.
   * `gc.<resource>.minAgeMs` sets it for one resource. Never applies to
   * `walSeals`, which has its own 7 days.
   */
  gcGraceMs?: number;
  /**
   * Garbage collection per resource (`segments`, `manifests`, `index`, `wal`,
   * `walSeals`, `deadNodeBundles`, `expiredLeases`): `enabled`, `minAgeMs`,
   * `intervalMs` and `dryRun`, each defaulting to `gcIntervalMs`,
   * `gcGraceMs` and a real sweep.
   *
   * `walSeals` is the exception: by default it only reports the 0-byte WAL
   * seals older than 7 days (`dryRun: true`). A seal is what fences a replica
   * that was paused instead of killed, so `gc: { walSeals: { dryRun: false } }`
   * is for deployments where no process comes back after `minAgeMs`.
   */
  gc?: GcPolicyOverrides;
  /** Called with the result of every pass a timer ran (not with those of `runGc()` calls). */
  onGc?: (result: ClusterGcResult) => void;
  fetch?: typeof fetch;
}

/** What one `runGc` pass deleted, and what its dry runs found. */
export interface ClusterGcResult {
  /**
   * `segments/`, `index/` and `manifests/` objects of workspaces this replica owns that
   * neither the manifest nor a checkpoint references any more.
   */
  segmentsDeleted: string[];
  /** `walMode: "epoch"`: WAL objects of epochs below the manifest epoch, and files past a seal. */
  walOrphansDeleted: string[];
  /** `walMode: "follower"`: bundles, recovered tails and expired leases of dead nodes (their seals stay). */
  deadNodeBundlesDeleted: string[];
  /** Dead node ids whose logs were pruned. */
  prunedDeadNodes: string[];
  /** `walMode: "epoch"`: lease records of nodes whose lease expired and was never renewed. */
  expiredLeasesDeleted: string[];
  /**
   * The same keys per resource, next to the keys a `dryRun` resource found
   * and left in the store (`wouldDelete`). WAL seals are only reported here.
   */
  resources: GcReport["resources"];
  /** Sweeps that failed; the others still ran. */
  errors: Array<{ scope: string; message: string }>;
}

export interface ClusterGcRunOptions {
  /** `minAgeMs` of every resource but `walSeals` for this pass (default: the server's policies). */
  graceMs?: number;
  /** `true`: delete nothing in this pass. `false`: a real sweep of every resource but `walSeals`. */
  dryRun?: boolean;
  /** Sweep only these resources (default: every enabled one). */
  resources?: readonly GcResource[];
  /** Per-resource overrides for this pass; they win over `graceMs` and `dryRun`. */
  gc?: GcPolicyOverrides;
}

interface ScopeRoute { scopeKey: string; acl: ScopeAcl }
type SourceAction = { workspaceId: string } & (
  | { kind: "summary"; scopeKey: string; command: import("@syncbase/runtime").WorkspaceCommand }
  | { scope: ScopeRoute; kind: "acl" | "delete" | "flush"; grace?: number }
  | { partition: string; kind: "project"; events: SearchProjectionEvent[] }
  | { partition: string; kind: "tail"; model: string }
);

export interface ClusterWsData {
  scope?: ScopeRoute;
  readOnly?: boolean;
  workspaceId: string;
  workspaceKey: string;
  userId: string;
  syncGroups: string[];
  clientId: string;
  adapter?: HibernatableWebSocket;
}

interface OwnedWorkspace {
  marker?: WorkMarker;
  room?: ScopedSyncRoom;
  ingestor?: SearchProjectionIngestor;
  epoch: number;
  sequencer: WorkspaceSequencer;
  walStore: WalStore;
  worker: { fetch(request: Request, env: undefined): Promise<Response> };
  /** Fan-out shards on other replicas: url -> last registration and how to remove it. */
  shards: Map<string, { at: number; remove: () => void }>;
  /** Requests running against the sequencer right now. A release waits for them. */
  active: number;
  /** The compaction worker's job for this workspace, while one runs. */
  compaction: Promise<void> | null;
  /** Another consolidation landed while the job ran: look again when it ends. */
  compactAgain: boolean;
  /** A garbage collection sweep runs: no job may start (its uploads would look orphaned). */
  compactionPaused: boolean;
}

interface LocalWorkspace {
  scope?: ScopeRoute;
  partition?: string;
  workspaceId: string;
  workspaceKey: string;
  fanout: WorkspaceFanout;
  detachBus: () => void;
  /** `<nodeId>#<epoch>` of the owner this replica last talked to. */
  ownerIdentity: string | null;
  owned: OwnedWorkspace | null;
  activating: Promise<OwnedWorkspace> | null;
  releasing: Promise<void> | null;
  streamAdmission?: Promise<void>;
  lastActiveMs: number;
  inFlight: number;
}

type Route = { local: true; epoch: number } | { local: false; ownerUrl: string };

/**
 * The owner's sequencer. When the compaction worker runs `autoCompaction`,
 * `waitForBackgroundWork` waits for the worker's job too, as it waits for a
 * compaction in the owner's thread.
 */
class OwnerSequencer extends WorkspaceSequencer {
  backgroundCompaction: () => Promise<void> | null = () => null;

  override async waitForBackgroundWork(): Promise<void> {
    for (;;) {
      await super.waitForBackgroundWork();
      const job = this.backgroundCompaction();
      if (!job) return;
      await job;
    }
  }
}

class NotOwnerError extends Error {
  constructor() {
    super("this replica does not own the workspace");
    this.name = "NotOwnerError";
  }
}

const RETRYABLE_FORWARD_STATUS = new Set([409, 502, 503, 508]);

const trimUrl = (u: string): string => u.replace(/\/+$/, "");

/** The `ownerUrl` of a `409 { error: "not-owner", ownerUrl }` body, or `null`. */
function notOwnerHint(body: string): string | null {
  try {
    const parsed = JSON.parse(body) as { error?: unknown; ownerUrl?: unknown };
    if (parsed.error !== "not-owner" || typeof parsed.ownerUrl !== "string") return null;
    return trimUrl(parsed.ownerUrl) || null;
  } catch {
    return null;
  }
}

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
  if (!options.schema && !options.models) {
    throw new Error("createClusterSyncbaseServer: give `models` or `schema`");
  }
  const schema = options.schema ?? buildSchemaDescriptor(options.models!);
  const store = options.objectStore;
  const r2 = objectStoreAsR2Bucket(store);
  const fetchImpl = options.fetch ?? fetch;
  const keyPrefixMode = options.keyPrefixMode ?? "plain";
  const walMode: ClusterWalMode = options.walMode ?? "follower";
  const blockCache =
    options.blockCache === undefined
      ? new DiskSegmentBlockCache(path.join(options.dataDir, "block-cache"))
      : (options.blockCache ?? undefined);
  const autoCompaction = options.autoCompaction ?? true;
  const peerRefreshMs = Math.max(20, options.peerRefreshMs ?? 1_000);
  const gcPolicies = resolveGcPolicies(options.gc, { intervalMs: options.gcIntervalMs, minAgeMs: options.gcGraceMs });
  const speculativeRelay = options.speculativeRelay === true;
  const discoverWork = !!(options.outbox || options.serverCommands?.length);
  if (speculativeRelay && (discoverWork || options.durableReceipts)) {
    throw new Error("speculativeRelay is incompatible with durable commands");
  }
  const idleEvictMs = options.idleEvictMs ?? 60_000;
  const shardRefreshMs = Math.max(20, options.shardRefreshMs ?? 1_000);
  const codec =
    options.segmentCodec ?? createWasmSegmentCodec(await loadSyncbaseWasm(), { blockSize: 4096 });
  const indexWasm = (codec as { searchIndex?: SyncbaseIndexWasm }).searchIndex;
  if (indexWasm) setDecodedCacheBytes(indexWasm, options.queryCacheBytes ?? DEFAULT_QUERY_CACHE_BYTES);
  const compactionWorker =
    autoCompaction !== false && options.compactionWorker !== false ? createCompactionWorker() : null;

  /** The worker for `autoCompaction`, or `null` when the options cannot cross a thread boundary. */
  function createCompactionWorker(): CompactionWorker | null {
    if (!(store instanceof FileSystemObjectStore) || options.segmentCodec || options.crdtCompactors) return null;
    let migrations: DeclarativeMigration[] | undefined;
    if (options.migrations instanceof MigrationRegistry) {
      const ir = options.migrations.declarativeIR();
      if (!ir) return null;
      if (ir.length > 0) migrations = ir;
    } else if (options.migrations && options.migrations.length > 0) {
      if (!options.migrations.every((m): m is DeclarativeMigration => "steps" in m)) return null;
      migrations = [...options.migrations];
    }
    const config: CompactionWorkerConfig = {
      rootDir: store.rootDir,
      schema,
      schemaVersion: Math.max(1, options.schemaVersion ?? 1),
      ...(migrations ? { migrations } : {}),
      compaction: {
        ...(options.tombstoneRetentionMs !== undefined ? { tombstoneRetentionMs: options.tombstoneRetentionMs } : {}),
        ...(autoCompaction === true ? {} : autoCompaction),
      },
      ...(options.checkpointLifetimeMs !== undefined ? { checkpointLifetimeMs: options.checkpointLifetimeMs } : {}),
    };
    try {
      structuredClone(config);
    } catch {
      return null; // a schema with functions in it
    }
    return new CompactionWorker(config);
  }

  const l0FanIn = Math.max(1, (typeof autoCompaction === "object" ? autoCompaction.l0FanIn : undefined) ?? DEFAULT_L0_FAN_IN);
  let indexFingerprint: string | undefined;

  /** The sequencer's own trigger for `autoCompaction`: enough `l0` segments, or an index step or reindex due. */
  function compactionDue(sequencer: WorkspaceSequencer): boolean {
    const root = sequencer.manifestV2;
    if (!root) return false;
    if (root.l0.length >= l0FanIn) return true;
    if (!indexWasm) return false;
    if (indexWasm.indexJobDue(JSON.stringify(root.index), indexCompactionOptionsJson())) return true;
    indexFingerprint ??= indexWasm.indexSchemaFingerprint(JSON.stringify(schema), Math.max(1, options.schemaVersion ?? 1));
    return indexNeedsReindex(root.index, indexFingerprint, sequencer.manifest.segments.length > 0);
  }

  const nodeId = `${options.nodeName ?? "node"}-${Date.now().toString(36)}-${crypto.randomUUID().slice(0, 8)}`;
  const workspaces = new Map<string, LocalWorkspace>();
  const authByRequest = new WeakMap<Request, AuthenticatedUser>();

  // Stateless reader used when a read-only HTTP request hits a replica for an
  // unowned/evicted workspace (no active owner, no hot WAL): serves straight
  // from object-store segments and delta packs without claiming `own.json`.
  const coldReadWorker = createSyncbaseWorker<undefined>({
    authorizeScope: async (auth, key) => ({ allowed: false, ...await options.authorizeScope?.(auth, key), cold: true }),
    getScopeRoom: () => { throw new Error("cold scope cannot wake an owner"); },
    resolveQueryOnlyPartitions: options.resolveQueryOnlyPartitions,
    readQueryOnlyTail: searchTail,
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
        readTail: () => ({}),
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
        const local = localWorkspace(ws.data.workspaceId, ws.data.workspaceKey, ws.data.scope);
        local.lastActiveMs = Date.now();
        local.fanout.acceptClient(adapter, {
          scopeAuthorized: !!local.scope, readOnly: ws.data.readOnly,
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
        } catch (err) {
          if (local.scope && err instanceof Error && err.message === "scope_deleted") {
            local.fanout.kickAllSockets(4410, "scope_deleted", {
              type: "scope_revoked", scopeKey: local.scope.scopeKey, reason: "scope_deleted",
            });
            return;
          }
          // The write did not reach an owner. Its mutations are still pending
          // on the clients, which send them again once they reconnect.
          local.fanout.closeAllSockets(1012, "owner unavailable");
        }
      },
      async close(ws) {
        const adapter = ws.data.adapter;
        const local = workspaces.get(ws.data.workspaceKey);
        if (adapter) local?.fanout.onWebSocketClose(adapter);
        if (ws.data.scope && options.streamCoalescing && state === "running") {
          await local?.streamAdmission;
          void sourceAction({ workspaceId: ws.data.workspaceId, scope: ws.data.scope, kind: "flush" }).catch(() => {});
        }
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
    remoteCacheTtlMs: options.remoteCacheTtlMs ?? 10_000,
    onLeaseLost: (reason) => {
      // Fail-stop: every ownership record is already dropped by the coordinator.
      leaseLost = true;
      for (const local of workspaces.values()) dropOwned(local);
      options.onLeaseLost?.(reason);
    },
  });
  await coordinator.start();

  let liveNodesCache: { at: number; nodes: Promise<ClusterNode[]> } | null = null;
  /** The last list that loaded. Routing reads it, so a request never waits for the node leases. */
  let liveNodesSnapshot: ClusterNode[] | null = null;

  function liveNodes(): Promise<ClusterNode[]> {
    if (!liveNodesCache || Date.now() - liveNodesCache.at > peerRefreshMs) {
      const nodes = coordinator.liveNodes().then((list) => {
        liveNodesSnapshot = list;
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

  /** Whether a request to `ownerUrl` failed, or the node at that address is known dead. */
  function distrusted(ownerUrl: string, id = ""): boolean {
    const clean = trimUrl(ownerUrl);
    if (suspects.has(clean) || suspects.has(ownerUrl)) return true;
    if (id !== "") return deadNodes.has(id);
    for (const dead of deadNodes) {
      const deadUrl = knownNodeUrls.get(dead);
      if (deadUrl !== undefined && trimUrl(deadUrl) === clean) return true;
    }
    return false;
  }

  /**
   * Remember that `ownerUrl` owns `workspaceKey` (it answered as the owner, or
   * a replica named it in a `409`), so later requests go there without a read
   * of `own.json`.
   */
  function hintOwner(workspaceKey: string, ownerUrl: string): void {
    const clean = trimUrl(ownerUrl);
    let id = "";
    for (const [known, knownUrl] of knownNodeUrls) {
      if (trimUrl(knownUrl) === clean && !deadNodes.has(known)) id = known;
    }
    coordinator.hintRemote(workspaceKey, clean, id);
  }

  /**
   * A forward was answered `409 not-owner`. Returns the owner it names when
   * that is worth one direct attempt: a replica other than this one and the
   * one that just answered, and not one a request already failed against.
   */
  function usableHint(body: string, answeredBy: string): string | null {
    const hinted = notOwnerHint(body);
    if (!hinted || hinted === trimUrl(answeredBy) || hinted === trimUrl(url) || distrusted(hinted)) return null;
    return hinted;
  }

  /**
   * Where requests for a workspace go, without an object-store read in the
   * steady state:
   *
   * 1. A workspace this replica owns is local.
   * 2. One with a cached remote owner goes there.
   * 3. Otherwise it goes to the replica rendezvous hashing picks, so replicas
   *    agree without talking. If another replica owns it, the picked one says
   *    so in a `409` and the caller follows that hint.
   * 4. `claim` (a request that was already forwarded, or a failed forward), or
   *    rendezvous picking this replica, settles it through `own.json`: forward
   *    to the live owner there, or take the workspace.
   */
  async function route(workspaceKey: string, claim: boolean): Promise<Route> {
    if (leaseLost || state === "stopped") throw new NotOwnerError();
    const owned = coordinator.takeoverInfo(workspaceKey);
    if (owned) return { local: true, epoch: owned.epoch };
    if (state === "draining") claim = false;
    if (!claim) {
      const cached = coordinator.peekCachedRemote(workspaceKey);
      if (cached) {
        if (!distrusted(cached.ownerUrl, cached.nodeId)) return { local: false, ownerUrl: cached.ownerUrl };
        coordinator.invalidate(workspaceKey);
        // The cached owner looks dead: `own.json` and its lease decide below.
      } else if (state !== "draining") {
        const preferred = rendezvousPickOwner(workspaceKey, liveNodesSnapshot ?? (await liveNodes()));
        if (preferred && preferred.nodeId !== nodeId && !distrusted(preferred.ownerUrl, preferred.nodeId)) {
          return { local: false, ownerUrl: trimUrl(preferred.ownerUrl) };
        }
      }
      if (state === "draining") {
        // A draining replica never claims: an existing owner, else the replica that should take it.
        const record = await loadOwnership(workspaceKey);
        if (record && record.nodeId !== "" && record.nodeId !== nodeId) {
          return { local: false, ownerUrl: trimUrl(knownNodeUrls.get(record.nodeId) ?? record.ownerUrl) };
        }
        if (!record || record.nodeId === "") {
          const preferred = rendezvousPickOwner(workspaceKey, liveNodesSnapshot ?? (await liveNodes()));
          if (preferred && preferred.nodeId !== nodeId) return { local: false, ownerUrl: trimUrl(preferred.ownerUrl) };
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
  const localWalDir =
    options.localWalDir !== undefined ? options.localWalDir : ((store as { localWalDir?: string }).localWalDir ?? null);
  const localWal =
    walMode === "follower" && localWalDir
      ? new LocalAppendWal({ dir: localWalDir, fsync: options.localWalFsync !== false })
      : null;
  const bundler =
    walMode === "follower"
      ? new NodeWalBundler({
          store,
          nodeId,
          flushIntervalMs: options.bundleFlushIntervalMs,
          transport: followerTransport,
          followerUrls: peerUrls,
          // Every upload drops the frames it holds from the local WAL.
          ...(localWal ? { localStorage: localWal } : {}),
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

  async function createWal(_workspaceId: string, workspaceKey: string, _epoch: number): Promise<WalStore> {
    const takeover = coordinator.takeoverInfo(workspaceKey);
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
      ...(localWal ? { localWal } : {}),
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

  function localWorkspace(workspaceId: string, workspaceKey: string, scope?: ScopeRoute, partition?: string): LocalWorkspace {
    let local = workspaces.get(workspaceKey);
    if (local) return local;
    const entry: LocalWorkspace = {
      scope, partition,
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
      { getHeadSeq: async () => {
        const headSeq = await attach(entry);
        if (headSeq === undefined) throw new Error("owner unavailable");
        return { headSeq };
      }, commitBatch: (p) => commit(entry, [p]), commitMultiUserBatch: (entries) => commit(entry, entries) },
      {
        // The mirror would serve events the owner may still take back.
        hotTailMaxEvents: 0,
        scope: scope && {
          key: scope.scopeKey, acl: () => scope.acl, head: () => entry.owned?.sequencer.durableSeq ?? 0,
          forwardStream: options.streamCoalescing ? write => commit(entry, [write]) : undefined,
          updateAcl: acl => { if (acl.aclSeq > scope.acl.aclSeq) scope.acl = acl; },
        },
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
      const marker = discoverWork && !local.partition ? new WorkMarker(store, local.workspaceKey,
        { workspaceId: local.workspaceId, scopeKey: local.scope?.scopeKey, epoch }, () => {
          if (local.owned?.epoch === epoch) dropOwned(local);
        }) : undefined;
      const config: WorkspaceSequencerOptions = {
        workspaceId: local.workspaceId,
        partitionId: local.partition,
        schema,
        objectStore: store,
        r2,
        keyPrefixMode,
        blockCache,
        // With a worker the owner only consolidates; the worker compacts after each consolidation.
        autoCompaction: compactionWorker && !local.scope ? false : autoCompaction,
        ...(options.tombstoneRetentionMs !== undefined ? { tombstoneRetentionMs: options.tombstoneRetentionMs } : {}),
        ...(options.checkpointLifetimeMs !== undefined ? { checkpointLifetimeMs: options.checkpointLifetimeMs } : {}),
        segmentCodec: codec,
        commands: options.commands,
        serverCommands: options.serverCommands,
        outbox: options.outbox,
        outboxHost: marker && { manualStart: true, beforeAppend: marker.beforeAppend, admit: marker.admit,
          workspaceCommand: async (scopeKey, command) => (await sourceAction({ kind: "summary", workspaceId: local.workspaceId, scopeKey, command })).batch! },
        policies: options.policies,
        durableReceipts: options.durableReceipts,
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
        onMetric: compactionWorker
          ? (ev) => {
              options.onMetric?.(ev);
              if (ev.type === "flush_l0") requestCompaction(local);
            }
          : options.onMetric,
        walStore,
        ownerEpoch: epoch,
        speculativeRelay: !local.partition && speculativeRelay,
        fanoutBus: bus,
        onFenced: () => dropOwned(local),
      };
      const room: ScopedSyncRoom | undefined = local.scope && new ScopedSyncRoom({
        ...config, ...local.scope, deltaPacks: true,
        searchProjection: options.searchProjection, streamCoalescing: options.streamCoalescing,
        createSequencer: opts => new OwnerSequencer(opts),
        onAclChange: scopeAcl => void signalScope(local, epoch, { scopeAcl }),
        onStreamRelay: streamRelay => void signalScope(local, epoch, { streamRelay, scopeAcl: room!.acl }),
      });
      const sequencer = room?.sequencer ?? new OwnerSequencer(config);
      if (room) {
        await room.ensureInitialized();
        local.scope!.acl = room.acl;
      } else await sequencer.ensureInitialized();
      const ingestor = local.partition && options.projectionTargets ? new SearchProjectionIngestor({
        sequencer, targets: options.projectionTargets,
        stateStore: new ObjectProjectionStateStore(store, local.workspaceKey, epoch),
      }) : undefined;
      await ingestor?.resume();
      const worker = createSyncbaseWorker<undefined>({
        authorizeScope: options.authorizeScope,
        getScopeRoom: () => room!,
        resolveQueryOnlyPartitions: options.resolveQueryOnlyPartitions,
        readQueryOnlyTail: searchTail,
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
          // Durable rows without waiting for appends in flight. A speculative ack goes out before
          // its append lands, so with speculative relay a read waits for it instead.
          readTail: (model) =>
            speculativeRelay
              ? sequencer.withDurableSnapshot(() => sequencer.readTail(model))
              : sequencer.readDurableTail(model),
          currentResolvedManifest: () => sequencer.currentResolvedManifest(),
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
      const owned: OwnedWorkspace = {
        room, ingestor, marker,
        epoch,
        sequencer,
        walStore,
        worker,
        shards: new Map(),
        active: 0,
        compaction: null,
        compactAgain: false,
        compactionPaused: false,
      };
      if (sequencer instanceof OwnerSequencer) sequencer.backgroundCompaction = () => owned.compaction;
      await marker?.open(sequencer);
      // Lost while waking up (lease lost, fenced, or the server stopped)?
      if (coordinator.takeoverInfo(local.workspaceKey)?.epoch !== epoch || state === "stopped") {
        room?.dispose();
        throw new NotOwnerError();
      }
      local.owned = owned;
      if (marker) sequencer.outboxRunner.changed();
      noteOwner(local, `${nodeId}#${epoch}`);
      // A takeover may start with a backlog the previous owner never compacted.
      requestCompaction(local);
      return owned;
    })().finally(() => {
      local.activating = null;
    });
    return local.activating;
  }

  /**
   * Run the compaction worker on `local` once a step is due, one job at a
   * time; a request during a job runs another check when it ends. The worker
   * swaps the manifest itself; the sequencer reads it afterwards.
   */
  function requestCompaction(local: LocalWorkspace): void {
    const owned = local.owned;
    // Scoped publishers must share the room's deletion fence.
    if (!owned || !compactionWorker || local.scope) return;
    if (owned.compaction) {
      owned.compactAgain = true;
      return;
    }
    const run = (async () => {
      do {
        owned.compactAgain = false;
        if (state !== "running" || local.owned !== owned || local.releasing || owned.compactionPaused) return;
        if (owned.sequencer.walBroken || !compactionDue(owned.sequencer)) continue;
        const startMs = Date.now();
        const result = await compactionWorker.compact(local.workspaceKey);
        if (local.owned !== owned) return;
        await owned.sequencer.refreshManifest();
        if (result.rowSteps + result.indexSteps > 0) {
          options.onMetric?.({
            type: "compact",
            workspaceId: local.workspaceId,
            durationMs: Date.now() - startMs,
            count: result.outputs,
            bytes: result.bytes,
          });
        }
      } while (owned.compactAgain);
    })()
      .catch((err: unknown) => {
        if (state !== "running") return;
        options.onMetric?.({
          type: "reject",
          workspaceId: local.workspaceId,
          durationMs: 0,
          count: 0,
          reason: `compaction_error: ${err instanceof Error ? err.message : String(err)}`,
        });
      })
      .finally(() => {
        if (owned.compaction === run) owned.compaction = null;
      });
    owned.compaction = run;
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
   * coordinator forgets it without touching `own.json`: the next owner must recover the WAL.
   */
  function dropOwned(local: LocalWorkspace): void {
    const owned = local.owned;
    if (!owned) return;
    owned.marker?.stop();
    owned.sequencer.outboxRunner.stop();
    owned.room?.dispose();
    local.owned = null;
    for (const shard of owned.shards.values()) shard.remove();
    owned.shards.clear();
    // Not `release`: the WAL tail is unflushed, so the workspace must not read as cleanly released.
    coordinator.abandon(local.workspaceKey, owned.epoch);
    compactionWorker?.forget(local.workspaceKey);
    local.fanout.closeAllSockets(1012, "owner changed");
    local.ownerIdentity = null;
  }

  /** Flush, then hand the workspace back. Requests arriving meanwhile wait and are routed again. */
  function releaseOwned(local: LocalWorkspace): Promise<void> {
    if (local.releasing) return local.releasing;
    const owned = local.owned;
    if (!owned) return Promise.resolve();
    local.releasing = (async () => {
      // Requests that already reached the sequencer finish first; new ones wait for `releasing`.
      while (owned.active > 0) await new Promise<void>((r) => setTimeout(r, 1));
      await owned.sequencer.outboxRunner.drain();
      if (!owned.room || !(await owned.room.isDeleted())) {
        if (owned.room) {
          await owned.room.flushStreamBuffers();
          await owned.room.flushSearchProjection();
        }
        await owned.sequencer.waitForBackgroundWork();
        // Consolidate, so the next owner starts from segments and has no WAL to recover.
        await owned.sequencer.flushL0ToR2();
        // Compaction jobs included: `releasing` keeps new ones from starting.
        await owned.sequencer.waitForBackgroundWork();
        if (bundler && !bundler.fenced) await bundler.flush();
      }
      // Only a successful handoff may enable cold reads. On failure the caller abandons ownership.
      if (local.owned !== owned) return;
      owned.marker?.stop();
      owned.room?.dispose();
      compactionWorker?.forget(local.workspaceKey);
      local.owned = null;
      for (const shard of owned.shards.values()) shard.remove();
      owned.shards.clear();
      local.ownerIdentity = null;
      await coordinator.release(local.workspaceKey, owned.epoch).catch(() => {});
    })().finally(() => {
      local.releasing = null;
    });
    return local.releasing;
  }

  /** Commit through whoever owns the workspace: the local sequencer, or the owner over HTTP. */
  async function submit(owned: OwnedWorkspace, entries: CommitBatchEntry[]): Promise<ServerBatch> {
    const { room } = owned;
    if (!room) return owned.sequencer.commitMultiUserBatch(entries);
    if (!options.streamCoalescing) return room.commitMultiUserBatch(entries);
    const parts = await Promise.all(entries.map(e => room.submitMutations(e)));
    const replies = parts.flatMap((part, i) => entries[i]?.requestId ? [{ requestId: entries[i]!.requestId,
      seqs: part.events.map(e => e.seq), rejected: part.rejected, ackedClientEventIds: part.ackedClientEventIds ?? [] }] : []);
    return { ...parts.at(-1)!, events: parts.flatMap(p => p.events), rejected: parts.flatMap(p => p.rejected),
      ...(replies.length && { requestResults: replies }),
      ackedClientEventIds: parts.flatMap(p => p.ackedClientEventIds ?? []) };
  }

  async function commit(local: LocalWorkspace, entries: CommitBatchEntry[]): Promise<ServerBatch> {
    local.lastActiveMs = Date.now();
    local.inFlight++;
    // Serialize arrival at the owner, not completion: a later frame may flush the first one.
    const previous = local.streamAdmission;
    const admitted = local.scope && options.streamCoalescing ? Promise.withResolvers<void>() : undefined;
    if (admitted) local.streamAdmission = admitted.promise;
    try {
      if (previous) await previous;
      let lastErr: unknown;
      // One `409` hint per commit is followed straight to the owner it names; after that `own.json` decides.
      let followHint = false;
      let hintUsed = false;
      for (let attempt = 0; attempt < 4; attempt++) {
        if (local.releasing) await local.releasing.catch(() => {});
        const claim = attempt > 0 && !followHint;
        followHint = false;
        let target: Route;
        try {
          target = await route(local.workspaceKey, claim);
        } catch (err) {
          lastErr = err;
          continue;
        }
        if (target.local) {
          try {
            const owned = await activate(local, target.epoch);
            const res = await withOwned(local, owned, () => {
              const result = submit(owned, entries);
              admitted?.resolve();
              return result;
            });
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
            body: walJsonStringify({ workspaceId: local.workspaceId, workspaceKey: local.workspaceKey, scope: local.scope, entries,
              stream: admitted ? true : undefined }),
          });
        } catch (err) {
          lastErr = err;
          suspects.add(target.ownerUrl);
        }
        if (res) {
          if (res.ok) {
            admitted?.resolve();
            const body = walJsonParse<{ batch: ServerBatch; owner: string } | { error: string }>(await res.text());
            if ("error" in body) throw new Error(body.error);
            noteOwner(local, body.owner);
            hintOwner(local.workspaceKey, target.ownerUrl);
            return body.batch;
          }
          const text = await res.text().catch(() => "");
          lastErr = new Error(`owner ${target.ownerUrl} answered ${res.status}: ${text}`);
          if (!RETRYABLE_FORWARD_STATUS.has(res.status)) throw lastErr;
          const hinted = res.status === 409 && !hintUsed ? usableHint(text, target.ownerUrl) : null;
          if (hinted) {
            hintUsed = true;
            followHint = true;
            coordinator.invalidate(local.workspaceKey);
            hintOwner(local.workspaceKey, hinted);
            continue;
          }
        }
        coordinator.invalidate(local.workspaceKey);
      }
      throw lastErr ?? new Error("no owner accepted the commit");
    } finally {
      admitted?.resolve();
      local.inFlight--;
      local.lastActiveMs = Date.now();
    }
  }

  /** Make sure this replica either owns `local` or is on its owner's fan-out bus. */
  async function attach(local: LocalWorkspace): Promise<number | undefined> {
    let followHint = false;
    let hintUsed = false;
    for (let attempt = 0; attempt < 3; attempt++) {
      if (state === "stopped" || local.fanout.socketCount === 0) return;
      const claim = attempt > 0 && !followHint;
      followHint = false;
      let target: Route;
      try {
        target = await route(local.workspaceKey, claim);
      } catch {
        continue;
      }
      if (target.local) {
        try {
          const owned = await activate(local, target.epoch);
          // Events committed between a client's bootstrap and its socket being accepted.
          local.fanout.announceHead(owned.sequencer.durableSeq);
          return owned.sequencer.durableSeq;
        } catch {
          continue;
        }
      }
      try {
        const res = await fetchImpl(`${target.ownerUrl}${CLUSTER_REGISTER_SHARD_PATH}`, {
          method: "POST",
          headers: { "content-type": "application/json", ...clusterHeaders() },
          body: JSON.stringify({ workspaceId: local.workspaceId, workspaceKey: local.workspaceKey, scope: local.scope, shardUrl: url }),
        });
        if (res.ok) {
          const body = (await res.json()) as { owner: string; headSeq: number; acl?: ScopeAcl };
          if (local.scope && body.acl && body.acl.aclSeq >= local.scope.acl.aclSeq) {
            local.scope.acl = body.acl;
            local.fanout.kickUnauthorizedSockets(body.acl);
          }
          noteOwner(local, body.owner);
          hintOwner(local.workspaceKey, target.ownerUrl);
          // Whatever the owner committed before this replica was on its bus was never pushed here.
          local.fanout.announceHead(body.headSeq);
          return body.headSeq;
        }
        const hinted =
          res.status === 409 && !hintUsed ? usableHint(await res.text().catch(() => ""), target.ownerUrl) : null;
        if (hinted) {
          hintUsed = true;
          followHint = true;
          coordinator.invalidate(local.workspaceKey);
          hintOwner(local.workspaceKey, hinted);
          continue;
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
        (!owned?.marker || owned.marker.canEvict(now)) &&
        !owned?.room?.deletionPending &&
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
  }, peerRefreshMs);
  peerTimer.unref?.();

  // ---------------------------------------------------------------------------
  // Garbage collection
  // ---------------------------------------------------------------------------

  let gcRunning: Promise<unknown> = Promise.resolve();

  async function resumeDeletions(failed: (key: string, error: unknown) => void) {
    const prefix = pendingScopeDeletionPrefix(keyPrefixMode);
    let startAfter: string | undefined;
    for (;;) {
      const page = await store.list({ prefix, startAfter });
      for (const { key } of page.objects) {
        if (state !== "running" || leaseLost) return;
        try {
          const pending = await store.get(key);
          if (!pending || pending === "not-modified") continue;
          const { workspaceId, scopeKey, sweepAfterMs } = JSON.parse(await pending.text());
          await deleteScope(workspaceId, scopeKey, Math.max(0, sweepAfterMs - Date.now()));
        } catch (err) { failed(key, err); }
      }
      if (!page.truncated || !page.objects.length) break;
      startAfter = page.nextCursor ?? page.objects.at(-1)!.key;
    }
  }

  /**
   * Delete what nothing will read again: expired checkpoints and the
   * unreferenced segments, index files and levels manifests of the workspaces
   * this replica owns, their old epoch WAL files (`walMode: "epoch"`), the
   * bundle logs of dead and gracefully stopped nodes (`walMode: "follower"`),
   * and the expired leases of dead nodes. Old WAL seals are reported, and
   * deleted only when `gc.walSeals` says so.
   * Calls are serialized. A timer runs each resource every `intervalMs` of its policy.
   */
  function runGc(opts: ClusterGcRunOptions = {}): Promise<ClusterGcResult> {
    const run = gcRunning.then(() =>
      gcOnce({
        policies: resolveGcPolicies(opts.gc, { minAgeMs: opts.graceMs, dryRun: opts.dryRun }, gcPolicies),
        walMode,
        ...(opts.resources ? { resources: opts.resources } : {}),
      }),
    );
    gcRunning = run.catch(() => {});
    return run;
  }

  async function gcOnce(sweep: GcSweepOptions): Promise<ClusterGcResult> {
    const report = emptyGcReport();
    const failed = (scope: string, err: unknown) => {
      report.errors.push({ scope, message: err instanceof Error ? err.message : String(err) });
    };

    const manifests = sweep.policies.manifests;
    if (options.authorizeScope && manifests.enabled && !manifests.dryRun && (!sweep.resources || sweep.resources.includes("manifests"))) {
      await resumeDeletions(failed).catch(err => failed("scope-deletions", err));
    }
    for (const local of sweepsWorkspaces(sweep) ? Array.from(workspaces.values()) : []) {
      const owned = local.owned;
      if (state !== "running" || leaseLost) break;
      if (!owned || local.releasing || owned.sequencer.walBroken) continue;
      if (owned.room && await owned.room.isDeleted()) continue;
      // A flush or compaction in flight has uploaded objects its manifest swap does not name yet.
      owned.compactionPaused = true;
      try {
        await owned.sequencer.waitForBackgroundWork();
        if (local.owned !== owned || local.releasing) continue;
        await sweepWorkspaceGc(
          store,
          local.workspaceKey,
          {
            ...sweep,
            // Guarded by the owner epoch and queued behind this owner's own compactor, whose debris goes too
            // (an external compactor's step in flight is left alone). The sequencer reads the manifest again
            // when a checkpoint left it.
            sweepOrphans: (orphans) => owned.sequencer.sweepOrphans(orphans),
            // Recovery reads epochs from the manifest epoch on. Before the first manifest there is nothing below it.
            manifestEpoch: owned.sequencer.manifestV2?.epoch ?? 0,
          },
          report,
        );
      } catch (err) {
        failed(local.workspaceKey, err);
      } finally {
        owned.compactionPaused = false;
        // Consolidations during the sweep asked for nothing.
        requestCompaction(local);
      }
    }

    if (state === "running" && !leaseLost) {
      try {
        const now = Date.now();
        const graceMs = sweep.policies.deadNodeBundles.minAgeMs;
        await sweepNodesGc(
          store,
          {
            ...sweep,
            nowMs: now,
            isBundleNodeDead: async (id) => {
              if (id === nodeId) return false;
              const obj = await store.get(nodeLeaseKey(id));
              if (!obj || obj === "not-modified") return true;
              let lease: NodeLeaseRecord;
              try {
                lease = JSON.parse(await obj.text()) as NodeLeaseRecord;
              } catch {
                return true;
              }
              // A node that still renews its lease is never touched, whatever a health check said.
              if (lease.expiresAt > now) return false;
              // Expired: dead once the grace has passed too, or at once when the node is proven dead.
              return deadNodes.has(id) || (await isNodeAlive(id, lease.ownerUrl)) === false || now - lease.expiresAt >= graceMs;
            },
            // The other WAL modes keep nothing under `nodes/` but the leases, so an expired one can go on its own.
            isLeaseNodeDead: async (id, ownerUrl) =>
              id !== nodeId && (deadNodes.has(id) || (await isNodeAlive(id, ownerUrl)) === false),
          },
          report,
        );
      } catch (err) {
        failed("nodes/", err);
      }
    }

    const { resources } = report;
    return {
      segmentsDeleted: [...resources.segments.deleted, ...resources.index.deleted, ...resources.manifests.deleted],
      walOrphansDeleted: resources.wal.deleted,
      deadNodeBundlesDeleted: resources.deadNodeBundles.deleted,
      prunedDeadNodes: report.prunedDeadNodes,
      expiredLeasesDeleted: resources.expiredLeases.deleted,
      resources,
      errors: report.errors,
    };
  }

  // Resources with the same `intervalMs` share a timer, and so one listing of each prefix.
  const gcTimers = gcSchedule(gcPolicies).map(({ intervalMs, resources }) => {
    const timer = setInterval(() => {
      if (state !== "running" || leaseLost) return;
      // `runGc` reports failures in its result; anything else a store hiccup throws ends here too.
      void runGc({ resources })
        .then((result) => options.onGc?.(result))
        .catch(() => {});
    }, intervalMs);
    timer.unref?.();
    return timer;
  });

  // ---------------------------------------------------------------------------
  // Requests
  // ---------------------------------------------------------------------------

  function json(payload: unknown, status = 200): Response {
    return new Response(JSON.stringify(payload), {
      status,
      headers: { "content-type": "application/json", "access-control-allow-origin": "*" },
    });
  }

  /** `res` with the CORS header, and with `extra` headers set (or removed when `null`). */
  function withCors(res: Response, extra: Record<string, string | null> = {}): Response {
    const names = Object.keys(extra);
    if (names.length === 0 && res.headers.has("access-control-allow-origin")) return res;
    const headers = new Headers(res.headers);
    if (!headers.has("access-control-allow-origin")) headers.set("access-control-allow-origin", "*");
    for (const name of names) {
      const value = extra[name];
      if (value === null || value === undefined) headers.delete(name);
      else headers.set(name, value);
    }
    return new Response(res.body, { status: res.status, statusText: res.statusText, headers });
  }

  function clusterAuthorized(req: Request): boolean {
    return !options.clusterSecret || req.headers.get(CLUSTER_SECRET_HEADER) === options.clusterSecret;
  }

  function signalScope(local: LocalWorkspace, epoch: number, signal: {
    scopeAcl?: ScopeAcl; streamRelay?: import("@syncbase/client").StreamRelayFrame; scopeDeleted?: boolean;
  }) {
    const head = local.owned?.sequencer.durableSeq ?? 0;
    return bus.publish({ workspaceKey: local.workspaceKey, ...signal,
      batch: { batchId: crypto.randomUUID(), batchNum: 0, firstSeq: head, lastSeq: head, epoch, events: [] } });
  }

  async function searchTail(model: string, partitions: string[], _fresh: boolean | undefined, workspaceId: string) {
    const parts = await Promise.all(partitions.map(partition => sourceAction({ workspaceId, partition, model, kind: "tail" })));
    return Object.assign({}, ...parts.map(p => p.tail));
  }

  async function deleteScope(workspaceId: string, scopeKey: string, grace = options.checkpointLifetimeMs) {
    return sourceAction({ kind: "delete", workspaceId, scope: { scopeKey, acl: { aclSeq: -1, syncGroups: [] } }, grace });
  }

  async function sourceAction(action: SourceAction, forwarded = false): Promise<{
    acl?: ScopeAcl; tail?: Record<string, TailSnapshot>; finalSeq?: number; batch?: ServerBatch;
  }> {
    const { workspaceId } = action;
    const scope = "scope" in action ? action.scope : undefined;
    const partition = "partition" in action ? action.partition : undefined;
    if (action.kind === "summary" && forwarded && !options.clusterSecret) throw new Error("remote projection requires clusterSecret");
    if (!scope && !partition && action.kind !== "summary") throw new Error("missing search partition");
    const key = scope ? scopeStoragePrefix(workspaceId, scope.scopeKey, keyPrefixMode) : workspaceStoragePrefix(workspaceId, partition, keyPrefixMode);
    if (action.kind === "tail" && await coordinator.peekOwnership(key) === "unowned") return { tail: {} };
    if (scope) {
      const marker = await store.get(scopeTombstoneKey(workspaceId, scope.scopeKey, keyPrefixMode));
      if (marker && marker !== "not-modified") {
        if (action.kind !== "delete") return {};
        // Never recreate own.json on a late retry. A crash in the sweep may have removed
        // scope-meta.json before the last page of objects or the pending work item.
        if (!await store.get(`${key}/scope-meta.json`)) {
          const pending = pendingScopeDeletionPrefix(keyPrefixMode) + key;
          if (await store.get(pending)) {
            await sweepDeletedScopePrefix({ workspaceId, scopeKey: scope.scopeKey, objectStore: store, keyPrefixMode });
            await store.delete(pending);
          }
          return { finalSeq: JSON.parse(await marker.text()).finalSeq };
        }
      }
    }
    for (let attempt = 0; attempt < 3; attempt++) {
      const target = await route(key, forwarded || attempt > 0);
      if (!target.local) {
        if (forwarded) throw new NotOwnerError();
        const res = await fetchImpl(`${target.ownerUrl}${CLUSTER_PATH_PREFIX}/source`, {
          method: "POST", headers: clusterHeaders(), body: walJsonStringify(action),
        }).catch(() => {
          suspects.add(target.ownerUrl);
          return null;
        });
        if (res?.ok) return walJsonParse(await res.text());
        if (res && !RETRYABLE_FORWARD_STATUS.has(res.status)) throw new Error(`source owner returned ${res.status}`);
        coordinator.invalidate(key);
        continue;
      }
      const local = localWorkspace(workspaceId, key, scope, partition);
      local.lastActiveMs = Date.now();
      const owned = await activate(local, target.epoch);
      const result = await withOwned(local, owned, async () => {
        if (action.kind === "summary") return { batch: await owned.sequencer.commitProjection(action.scopeKey, action.command) };
        if (action.kind === "tail") return { tail: await owned.sequencer.readDurableTail(action.model) };
        if (action.kind === "project") {
          if (!owned.ingestor) throw new Error("projectionTargets required");
          await owned.ingestor.applyBatch(action.events);
          return {};
        }
        const room = owned.room!;
        if (action.kind === "delete") {
          const { finalSeq } = await room.destroyScope(action.grace);
          await owned.marker?.refresh();
          await signalScope(local, owned.epoch, { scopeDeleted: true });
          await room.finishDeletion();
          return { finalSeq };
        }
        if (await room.isDeleted()) return {};
        if (action.kind === "flush") await room.flushStreamBuffers();
        return { acl: await room.updateScopeAcl(action.scope.acl) };
      });
      if (result.ran) return result.value;
      await local.releasing;
    }
    throw new NotOwnerError();
  }

  async function handleCluster(req: Request, pathname: string): Promise<Response> {
    if (pathname === CLUSTER_HEALTH_PATH) {
      if (state !== "running" || leaseLost) return json({ ok: false, nodeId }, 503);
      return json({ ok: true, nodeId, workspaces: coordinator.ownedWorkspaces().length });
    }
    if (req.method !== "POST") return json({ error: "method-not-allowed" }, 405);

    if (pathname === `${CLUSTER_PATH_PREFIX}/source`) {
      const result = await sourceAction(walJsonParse<SourceAction>(await req.text()), true);
      return new Response(walJsonStringify(result));
    }
    if (pathname === CLUSTER_COMMIT_PATH) {
      const body = walJsonParse<{ workspaceId: string; workspaceKey: string; scope?: ScopeRoute; entries: CommitBatchEntry[]; stream?: boolean }>(
        await req.text(),
      );
      const local = localWorkspace(body.workspaceId, body.workspaceKey, body.scope);
      local.lastActiveMs = Date.now();
      if (local.releasing) await local.releasing.catch(() => {});
      // Another replica sent this here: own the workspace or say so, never forward it on.
      const target = await route(body.workspaceKey, true);
      if (!target.local) return json({ error: "not-owner", ownerUrl: target.ownerUrl }, 409);
      const owned = await activate(local, target.epoch);
      if (local.releasing || local.owned !== owned) throw new NotOwnerError();
      local.inFlight++;
      const result = withOwned(local, owned, () => submit(owned, body.entries))
        .then(res => {
          if (!res.ran) throw new NotOwnerError();
          return walJsonStringify({ batch: res.value, owner: `${nodeId}#${owned.epoch}` });
        }).catch(err => {
          const broken = owned.sequencer.walBroken;
          if (broken && local.owned === owned) dropOwned(local);
          throw err instanceof WalFencedError || broken ? new WalFencedError() : err;
        }).finally(() => {
          local.inFlight--;
          local.lastActiveMs = Date.now();
        });
      const headers = { "content-type": "application/json" };
      if (!body.stream || !owned.room || !options.streamCoalescing) return new Response(await result, { headers });
      // Flush headers on admission. Only the completed JSON body acknowledges a durable write.
      return new Response(new ReadableStream({
        async start(controller) {
          const encoder = new TextEncoder();
          controller.enqueue(encoder.encode(" "));
          const reply = await result.catch(err => walJsonStringify({ error: err instanceof Error ? err.message : String(err) }));
          controller.enqueue(encoder.encode(reply));
          controller.close();
        },
      }), { headers });
    }

    if (pathname === CLUSTER_REGISTER_SHARD_PATH) {
      const body = (await req.json()) as { workspaceId: string; workspaceKey: string; shardUrl: string; scope?: ScopeRoute };
      const local = localWorkspace(body.workspaceId, body.workspaceKey, body.scope);
      local.lastActiveMs = Date.now();
      if (local.releasing) await local.releasing.catch(() => {});
      const target = await route(body.workspaceKey, true);
      if (!target.local) return json({ error: "not-owner", ownerUrl: target.ownerUrl }, 409);
      const owned = await activate(local, target.epoch);
      const shardUrl = body.shardUrl.replace(/\/+$/, "");
      const existing = owned.shards.get(shardUrl);
      if (existing) existing.at = Date.now();
      else owned.shards.set(shardUrl, { at: Date.now(), remove: bus.registerShard(body.workspaceKey, shardUrl) });
      return json({ ok: true, owner: `${nodeId}#${owned.epoch}`, headSeq: owned.sequencer.durableSeq, acl: owned.room?.acl });
    }
    return json({ error: "not-found" }, 404);
  }

  async function handle(
    req: Request,
    srv: { upgrade(req: Request, opts: { data: ClusterWsData }): boolean },
  ): Promise<Response | undefined> {
    const requestUrl = new URL(req.url);
    const { pathname, searchParams } = requestUrl;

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

    if (req.method === "OPTIONS") return syncPreflight();
    if (pathname === "/health") {
      return json({ ok: state === "running" && !leaseLost, nodeId, url, walMode }, state === "running" && !leaseLost ? 200 : 503);
    }
    if (!pathname.startsWith("/sync/") && !options.http) return new Response("Not Found", { status: 404 });
    if (state !== "running" || leaseLost) return json({ error: "unavailable" }, 503);

    const auth = await options.authenticate(req);
    if (isFileRequest(pathname)) {
      return handleFileRequest(req, requestUrl, auth, r2, options);
    }
    if (!auth) return new Response("Unauthorized", { status: 401 });
    if (!pathname.startsWith("/sync/")) return options.http!(req, auth);
    const match = /^\/sync\/scopes\/([^/]+)\/(ws|bootstrap|delta|partial|partial-batch|mutate|query|aggregate|explain)$/.exec(pathname);
    let scope: ScopeRoute | undefined;
    let access: ScopeAuthorization | undefined;
    let workspaceKey = workspaceStoragePrefix(auth.workspaceId, undefined, keyPrefixMode);
    if (match) {
      if (!options.authorizeScope) return json({ error: "not-found" }, 404);
      let scopeKey: string;
      try {
        scopeKey = decodeURIComponent(match[1]!);
        workspaceKey = scopeStoragePrefix(auth.workspaceId, scopeKey, keyPrefixMode);
      } catch { return json({ error: "invalid scope" }, 400); }
      const version = req.headers.get("x-syncbase-schema-version") ?? searchParams.get("schemaVersion");
      if (version && Number(version) < (options.minClientSchemaVersion ?? 1)) return json({ error: "upgrade_required" }, 426);
      access = await options.authorizeScope(auth, scopeKey);
      if (access.allowed && !access.acl) return json({ error: "missing scope ACL" }, 500);
      if (!access.allowed || !access.acl || !scopeAclAllows(access.acl, auth.syncGroups)) return json({ error: "forbidden" }, 403);
      if (await store.get(scopeTombstoneKey(auth.workspaceId, scopeKey, keyPrefixMode))) {
        // Also recover pre-index tombstones on access. A failed sink must not change the 410.
        if (await store.get(`${workspaceKey}/scope-meta.json`)) await deleteScope(auth.workspaceId, scopeKey).catch(() => {});
        return json({ error: "scope_deleted" }, 410);
      }
      scope = { scopeKey, acl: access.acl };
    }
    const endpoint = match ? `/sync/${match[2]}` : pathname;
    if (endpoint === "/sync/ws") {
      if (scope) {
        const result = await sourceAction({ workspaceId: auth.workspaceId, scope, kind: "acl" });
        if (!result.acl) return json({ error: "scope_deleted" }, 410);
        if (!scopeAclAllows(result.acl, auth.syncGroups)) return json({ error: "forbidden" }, 403);
        scope.acl = result.acl;
      }
      const clientId = searchParams.get("clientId") ?? crypto.randomUUID();
      const data: ClusterWsData = {
        scope, readOnly: access?.readOnly,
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
    // avoiding an ownership CAS, sequencer wake, and cross-node forward. A
    // forwarded read gets the same treatment: the replica that sent it may
    // still remember this one as the owner of a workspace it has released.
    if (isColdReadRequest(req.method, endpoint) && !(scope && endpoint === "/sync/delta")) {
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
    // One `409` hint per request is followed straight to the owner it names; after that `own.json` decides.
    let followHint = false;
    let hintUsed = false;
    for (let attempt = 0; attempt < 3; attempt++) {
      const existing = workspaces.get(workspaceKey);
      if (existing?.releasing) await existing.releasing.catch(() => {});
      const claim = forwarded || (attempt > 0 && !followHint);
      followHint = false;
      const target = await route(workspaceKey, claim);
      if (target.local) {
        const local = localWorkspace(auth.workspaceId, workspaceKey, scope);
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
          const result = owned.room ? await withOwned(local, owned, () => owned.worker.fetch(request, undefined)) :
            { ran: true as const, value: await owned.worker.fetch(request, undefined) };
          if (!result.ran) continue;
          const served = result.value;
          // The header tells the replica that forwarded this that it reached the owner.
          return withCors(served, forwarded ? { [CLUSTER_OWNER_HEADER]: `${nodeId}#${owned.epoch}` } : {});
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
      if (!RETRYABLE_FORWARD_STATUS.has(res.status)) {
        // Answered by the owner itself, or cold by a replica that owns nothing (then `own.json` is read next time).
        if (res.headers.has(CLUSTER_OWNER_HEADER)) hintOwner(workspaceKey, target.ownerUrl);
        else coordinator.invalidate(workspaceKey);
        return withCors(res, { [CLUSTER_OWNER_HEADER]: null });
      }
      // The owner is gone, fenced, or no longer the owner: resolve once more.
      if (res.status === 502) suspects.add(target.ownerUrl);
      coordinator.invalidate(workspaceKey);
      if (res.status === 409 && !hintUsed) {
        const text = await res.text().catch(() => "");
        last = new Response(text, { status: 409, headers: { "content-type": "application/json" } });
        const hinted = usableHint(text, target.ownerUrl);
        if (hinted) {
          hintUsed = true;
          followHint = true;
          hintOwner(workspaceKey, hinted);
        }
        continue;
      }
      last = res;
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
    clearInterval(workTimer);
    clearInterval(shardTimer);
    clearInterval(peerTimer);
    if (evictTimer) clearInterval(evictTimer);
    for (const timer of gcTimers) clearInterval(timer);
    if (!opts.release) {
      state = "stopped";
      for (const local of workspaces.values()) {
        local.owned?.marker?.stop();
        local.owned?.sequencer.outboxRunner.stop();
        local.owned?.room?.dispose();
      }
      for (const handle of bundleTimers) clearTimeout(handle);
      bundleTimers.clear();
      server.stop(true);
      await compactionWorker?.terminate();
      await coordinator.stop();
      // Nothing more is appended; what is in the files stays for whoever recovers this node.
      await localWal?.close().catch(() => {});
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
    await compactionWorker?.terminate();
    if (bundler && !bundler.fenced) await bundler.close().catch(() => {});
    await localWal?.close().catch(() => {});
    await bus.idle();
    await coordinator.stop({ release: true });
    state = "stopped";
    server.stop(true);
    workspaces.clear();
  }

  async function scanWork() {
    let startAfter: string | undefined;
    do {
      const page = await store.list({ prefix: workPrefix, startAfter, limit: 256 });
      for (const { key } of page.objects) {
        if (state !== "running" || leaseLost) return;
        try {
          const obj = await store.get(key);
          if (!obj || obj === "not-modified") continue;
          const record: WorkRecord = JSON.parse(await obj.text());
          const { workspaceId, scopeKey } = record;
          const prefix = scopeKey ? scopeStoragePrefix(workspaceId, scopeKey, keyPrefixMode) : workspaceStoragePrefix(workspaceId, undefined, keyPrefixMode);
          if (key !== workPrefix + prefix) throw new Error("invalid work marker identity");
          if (record.idle) {
            if (Date.now() - record.updatedAt <= 60000) continue;
            const owner = await loadOwnership(prefix);
            if (!owner?.nodeId || !(await liveNodes()).some(n => n.nodeId === owner.nodeId)) {
              await store.deleteIfMatch?.(key, obj.etag);
            }
            continue;
          }
          if (record.nextWakeAt! > Date.now()) continue;
          if (scopeKey && await store.get(scopeTombstoneKey(workspaceId, scopeKey, keyPrefixMode))) {
            await store.deleteIfMatch?.(key, obj.etag);
            continue;
          }
          const target = await route(prefix, true);
          if (!target.local) continue;
          const scope = scopeKey ? { scopeKey, acl: { aclSeq: -1, syncGroups: [] } } : undefined;
          const local = localWorkspace(workspaceId, prefix, scope);
          const owned = await activate(local, target.epoch);
          await withOwned(local, owned, async () => {
            await owned.sequencer.outboxRunner.wake();
            await owned.marker?.refresh();
          });
        } catch (err) { options.outbox?.onReport?.(err); }
      }
      startAfter = page.truncated ? page.nextCursor ?? page.objects.at(-1)?.key : undefined;
    } while (startAfter);
  }
  let scanning: Promise<void> | undefined;
  function reconcileWork() { return scanning ??= scanWork().finally(() => { scanning = undefined; }); }
  const workTimer = discoverWork ? setInterval(() => void reconcileWork().catch(err => options.outbox?.onReport?.(err)), 30000) : undefined;
  workTimer?.unref?.();
  if (discoverWork) await reconcileWork();

  // Start without blocking service on a downstream search sink. Manifest GC retries failures.
  if (options.authorizeScope) gcRunning = resumeDeletions(() => {}).catch(() => {});

  return {
    server,
    port: server.port,
    url,
    nodeId,
    walMode,
    coordinator,
    async ingestSearchProjection(workspaceId: string, partition: string, events: SearchProjectionEvent[]) {
      await sourceAction({ kind: "project", workspaceId, partition, events });
    },
    async updateScopeAcl(workspaceId: string, scopeKey: string, acl: ScopeAcl) {
      return (await sourceAction({ kind: "acl", workspaceId, scope: { scopeKey, acl } })).acl;
    },
    deleteScope,
    scopeRoom(workspaceId: string, scopeKey: string) {
      return workspaces.get(scopeStoragePrefix(workspaceId, scopeKey, keyPrefixMode))?.owned?.room;
    },
    /** Fan-out bus of this replica (delivery stats). */
    fanoutBus: bus,
    /** `walMode: "follower"`: the cross-workspace bundler (`null` otherwise). */
    bundler,
    follower,
    followerFileSystem: followerFs,
    /** The worker `autoCompaction` runs in (`null`: it runs in the owner's thread, or is off). */
    compactionWorker,
    /** `walMode: "follower"`: the local WAL commits are made durable in while there is no other replica (`null` when off). */
    localWal,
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
    reconcileWork,
    /** Release idle workspaces now (the timer does this every `idleEvictMs / 2`). `idleMs` overrides the threshold. */
    evictIdle,
    /**
     * Garbage-collect now (timers do this per resource). `graceMs` overrides `gcGraceMs`,
     * `dryRun: true` only reports, `resources` and `gc` narrow and tune the pass.
     */
    runGc,
    /** The garbage collection policy of every resource, as resolved from `gc`, `gcIntervalMs` and `gcGraceMs`. */
    gcPolicies,
    /** The segment block cache of this replica (`undefined` when turned off). */
    blockCache,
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
