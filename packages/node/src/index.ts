import { Database } from "bun:sqlite";
import {
  type Dirent,
  closeSync,
  existsSync,
  linkSync,
  mkdirSync,
  openSync,
  readdirSync,
  renameSync,
  statSync,
  unlinkSync,
} from "node:fs";
import { appendFile, rm } from "node:fs/promises";
import path from "node:path";
import {
  type CommandDefinition,
  type ModelClass,
  SYNCBASE_BINARY_MIME,
  type SchemaDescriptor,
  buildSchemaDescriptor,
  encodeWire,
  validSyncGroups,
} from "@syncbase/client";
import {
  type AuthenticatedUser,
  type ScopeAuthorization, type ScopeAcl, type SearchProjectionOptions,
  type ProjectionTargets, type SearchProjectionEvent,
  SyncScope, createSyncbaseWorker, SearchProjectionIngestor, DoSqliteProjectionStateStore,
  type BeforeWriteHook,
  type CrdtMergeFn,
  type DurableObjectStateLike,
  EdgeSegmentReader,
  instantModelNames,
  readInstantBootstrap,
  deltaOptions,
  requestedSyncGroups,
  resolveEffectiveGroups,
  asNamed,
  withGroups,
  type HibernatableWebSocket,
  OBJECT_STORE_BRAND,
  type ObjectStoreBody,
  type ObjectStoreValue,
  type ObjectStoreGetOptions,
  type ObjectStoreHead,
  type ObjectStoreLike,
  type ObjectStoreListOptions,
  type ObjectStoreListResult,
  type ObjectStorePutOptions,
  type ObjectUpload,
  type R2BucketLike,
  type ReceiptRetention,
  type R2GetOptionsLike,
  type SqlStorageLike,
  type SyncbaseMetricEvent,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
  handleFileRequest,
  isFileRequest,
  syncPreflight,
} from "@syncbase/runtime";
import { loadSyncbaseWasm } from "@syncbase/wasm";

export * from "./s3-r2.ts";
export * from "./cluster.ts";
export * from "./disk-block-cache.ts";
export * from "./local-wal.ts";
export { defineOutboxHandler, defineServerCommand, defineSyncbaseApp, LeaseLostError, type OutboxHandler, type OutboxContext, type OutboxJob,
  type OutboxEmit, type OutboxOptions, type OutboxRunOutcome, type FailureDisposition } from "@syncbase/runtime";

export function openDiskSqlite(dbPath: string, sqliteSynchronous: "FULL" | "NORMAL" = "FULL"): { sql: SqlStorageLike; close(): void } {
  mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new Database(dbPath);
  db.exec(`PRAGMA journal_mode = WAL; PRAGMA synchronous = ${sqliteSynchronous === "NORMAL" ? "NORMAL" : "FULL"};`);
  const sql: SqlStorageLike = {
    transactionSync: fn => db.transaction(fn).immediate(),
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*(SELECT|PRAGMA)/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
  };
  return { sql, close: () => db.close() };
}

const TMP_DIR = ".sb-tmp";
/** Not an object: the local WAL of the cluster replicas that share this store (`ClusterServerOptions.localWalDir`). */
const LOCAL_WAL_DIR = ".sb-local-wal";

/**
 * Filesystem-backed `ObjectStoreLike` + `R2BucketLike` for self-hosted
 * Node/Bun deployments, with true byte-offset Range slicing for immutable
 * `SBSEG001` segments.
 *
 * - Every write lands in a temp file first and becomes visible atomically:
 *   create-if-absent by `link()` (fails with `EEXIST`, the `O_CREAT | O_EXCL`
 *   guarantee without exposing a half-written file), everything else by
 *   `rename()`.
 * - The etag is `<inode>-<mtime ns>-<size>` of the visible file. Each write is
 *   a new inode, so the etag changes on every write, and reading it never
 *   reads the object (a content hash would cost a full read per range read).
 * - `If-Match` swaps compare and rename in one synchronous section under a
 *   per-key lock file, so they are atomic inside the process and across
 *   processes sharing the directory (local disk; not safe on NFS).
 * - `<root>/.sb-local-wal` is no object: cluster replicas on this store keep
 *   their local WAL there (`localWalDir`), where any of them can recover it.
 */
export class FileSystemObjectStore implements ObjectStoreLike, R2BucketLike {
  readonly [OBJECT_STORE_BRAND] = true;
  readonly rootDir: string;
  /** Where cluster replicas using this store keep their local WAL (`ClusterServerOptions.localWalDir`). */
  readonly localWalDir: string;
  public rangeReadCount = 0;
  private readonly _tmpDir: string;
  private _tmpSeq = 0;

  constructor(rootDir: string) {
    this.rootDir = path.resolve(rootDir);
    this._tmpDir = path.join(this.rootDir, TMP_DIR);
    this.localWalDir = path.join(this.rootDir, LOCAL_WAL_DIR);
    mkdirSync(this._tmpDir, { recursive: true });
  }

  private resolveKey(key: string): string {
    const abs = path.resolve(this.rootDir, key.replace(/^\/+/, ""));
    if (abs !== this.rootDir && !abs.startsWith(this.rootDir + path.sep)) {
      throw new Error(`Invalid object key: ${key}`);
    }
    for (const reserved of [this._tmpDir, this.localWalDir]) {
      if (abs === reserved || abs.startsWith(reserved + path.sep)) throw new Error(`Invalid object key: ${key}`);
    }
    return abs;
  }

  private statObject(filePath: string): { size: number; etag: string; mtimeMs: number } | null {
    try {
      const st = statSync(filePath, { bigint: true });
      if (!st.isFile()) return null;
      return {
        size: Number(st.size),
        etag: `${st.ino.toString(36)}-${st.mtimeNs.toString(36)}-${st.size.toString(36)}`,
        mtimeMs: Number(st.mtimeNs / 1000000n),
      };
    } catch {
      return null;
    }
  }

  /** Run `fn` holding the cross-process lock of `filePath`. `fn` must be synchronous. */
  private withKeyLock<T>(filePath: string, fn: () => T): T {
    const lockPath = path.join(this._tmpDir, `${Bun.hash(filePath).toString(36)}.lock`);
    for (let attempt = 0; ; attempt++) {
      try {
        closeSync(openSync(lockPath, "wx"));
        break;
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== "EEXIST") throw err;
        // Holders only stat and rename, so a lock this old was left by a crash.
        try {
          if (Date.now() - statSync(lockPath).mtimeMs > 10_000) unlinkSync(lockPath);
        } catch {}
        if (attempt > 200_000) throw new Error(`Timed out locking ${filePath}`);
      }
    }
    try {
      return fn();
    } finally {
      try {
        unlinkSync(lockPath);
      } catch {}
    }
  }

  get(key: string, options?: R2GetOptionsLike): Promise<ObjectStoreBody | null>;
  get(key: string, options?: ObjectStoreGetOptions): Promise<ObjectStoreBody | "not-modified" | null>;
  async get(
    key: string,
    options?: ObjectStoreGetOptions,
  ): Promise<ObjectStoreBody | "not-modified" | null> {
    const filePath = this.resolveKey(key);
    const stat = this.statObject(filePath);
    if (!stat) return null;
    if (options?.ifNoneMatch !== undefined && options.ifNoneMatch === stat.etag) {
      return "not-modified";
    }
    // Read now: the object may be replaced or deleted before the body is consumed.
    const file = Bun.file(filePath);
    const total = stat.size;
    let blob: Blob = file;
    if (options?.range) {
      this.rangeReadCount++;
      if (options.range.suffix !== undefined) {
        blob = file.slice(Math.max(0, total - options.range.suffix), total);
      } else {
        const start = options.range.offset ?? 0;
        const end =
          options.range.length !== undefined ? Math.min(total, start + options.range.length) : total;
        blob = file.slice(start, end);
      }
    }
    if (options?.stream) {
      // Bun 1.4.0 sends all of the file when a response is the stream of a part of it, unless that goes through another.
      const body = options.range ? blob.stream().pipeThrough(new TransformStream<Uint8Array, Uint8Array>()) : blob.stream();
      return { key, size: total, etag: stat.etag, body, arrayBuffer: () => blob.arrayBuffer(), text: () => blob.text() };
    }
    let buf: ArrayBuffer;
    try {
      buf = await blob.arrayBuffer();
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
      throw err;
    }
    return {
      key,
      size: total,
      etag: stat.etag,
      arrayBuffer: async () => buf.slice(0),
      text: async () => new TextDecoder().decode(buf),
    };
  }

  async head(key: string): Promise<ObjectStoreHead | null> {
    const stat = this.statObject(this.resolveKey(key));
    return stat ? { key, size: stat.size, etag: stat.etag } : null;
  }

  async put(
    key: string,
    value: ObjectStoreValue,
    options?: ObjectStorePutOptions,
  ): Promise<{ etag: string } | "conflict"> {
    const filePath = this.resolveKey(key);
    const tmpPath = this.tmpFileFor(filePath);
    const cond = options?.onlyIf;
    try {
      if (value instanceof ReadableStream) {
        const out = Bun.file(tmpPath).writer();
        let size = 0;
        try {
          for await (const chunk of value) {
            size += chunk.byteLength;
            out.write(chunk);
            await out.flush();
          }
        } finally {
          await out.end();
        }
        if (size !== options?.size) throw new Error(`Got ${size} of ${options?.size} bytes for ${key}`);
      } else if (typeof value === "string") await Bun.write(tmpPath, value);
      else if (value instanceof ArrayBuffer) await Bun.write(tmpPath, new Uint8Array(value));
      else await Bun.write(tmpPath, new Uint8Array(value.buffer, value.byteOffset, value.byteLength));

      if (cond && "absent" in cond) {
        try {
          // Atomic create-if-absent: `link` never replaces an existing name.
          linkSync(tmpPath, filePath);
        } catch (err) {
          if ((err as NodeJS.ErrnoException).code === "EEXIST") return "conflict";
          throw err;
        }
        return { etag: this.statObject(filePath)!.etag };
      }
      return this.withKeyLock(filePath, () => {
        if (cond && this.statObject(filePath)?.etag !== cond.etag) return "conflict";
        // The etag of the temp file is the etag after the rename (same inode).
        const etag = this.statObject(tmpPath)!.etag;
        renameSync(tmpPath, filePath);
        return { etag };
      });
    } finally {
      try {
        unlinkSync(tmpPath);
      } catch {}
    }
  }

  /** A new name to write what goes to `filePath`, whose folder is there. */
  private tmpFileFor(filePath: string): string {
    mkdirSync(path.dirname(filePath), { recursive: true });
    mkdirSync(this._tmpDir, { recursive: true });
    return path.join(
      this._tmpDir,
      `${process.pid}-${Date.now().toString(36)}-${(this._tmpSeq++).toString(36)}-${Math.random().toString(36).slice(2)}.tmp`,
    );
  }

  async upload(key: string): Promise<ObjectUpload> {
    const filePath = this.resolveKey(key);
    const tmpPath = this.tmpFileFor(filePath);
    return {
      part: async (_number, bytes) => appendFile(tmpPath, bytes),
      finish: async () => this.withKeyLock(filePath, () => renameSync(tmpPath, filePath)),
      abort: () => rm(tmpPath, { force: true }),
    };
  }

  async deleteIfMatch(key: string, etag: string) {
    const file = this.resolveKey(key);
    return this.withKeyLock(file, () => {
      if (this.statObject(file)?.etag !== etag) return false;
      unlinkSync(file);
      return true;
    });
  }

  async delete(key: string | string[]): Promise<void> {
    for (const k of Array.isArray(key) ? key : [key]) {
      const p = this.resolveKey(k);
      if (!existsSync(p)) continue;
      this.withKeyLock(p, () => {
        try {
          unlinkSync(p);
        } catch {}
      });
    }
  }

  /** Objects under `prefix`, sorted by key, with sizes and etags. */
  async list(opts: ObjectStoreListOptions): Promise<ObjectStoreListResult> {
    const prefix = opts.prefix.replace(/^\/+/, "");
    // Only the directory part of the prefix needs walking.
    const dirPart = prefix.includes("/") ? prefix.slice(0, prefix.lastIndexOf("/")) : "";
    const startDir = dirPart ? this.resolveKey(dirPart) : this.rootDir;
    const keys: string[] = [];
    const walk = (dir: string, rel: string) => {
      let entries: Dirent[];
      try {
        entries = readdirSync(dir, { withFileTypes: true });
      } catch {
        return;
      }
      for (const entry of entries) {
        const childRel = rel ? `${rel}/${entry.name}` : entry.name;
        if (childRel === TMP_DIR || childRel === LOCAL_WAL_DIR) continue;
        if (entry.isDirectory()) {
          // Skip subtrees that cannot hold a key with this prefix.
          if (prefix.startsWith(`${childRel}/`) || childRel.startsWith(prefix)) {
            walk(path.join(dir, entry.name), childRel);
          }
        } else if (entry.isFile() && childRel.startsWith(prefix)) {
          if (opts.startAfter === undefined || childRel > opts.startAfter) keys.push(childRel);
        }
      }
    };
    walk(startDir, dirPart);
    keys.sort();

    const limit = opts.limit !== undefined && opts.limit > 0 ? opts.limit : keys.length;
    const objects: ObjectStoreListResult["objects"] = [];
    let truncated = false;
    for (const k of keys) {
      const stat = this.statObject(path.join(this.rootDir, k));
      if (!stat) continue; // deleted while listing
      if (objects.length >= limit) {
        truncated = true;
        break;
      }
      objects.push({ key: k, size: stat.size, etag: stat.etag, lastModifiedMs: stat.mtimeMs });
    }
    return {
      objects,
      truncated,
      ...(truncated && objects.length > 0 ? { nextCursor: objects[objects.length - 1]!.key } : {}),
    };
  }
}

export interface StandaloneServerOptions extends ReceiptRetention {
  outbox?: import("@syncbase/runtime").OutboxOptions;
  http?: import("@syncbase/runtime").SyncbaseApp["http"];
  durableReceipts?: boolean;
  schemaVersion?: number;
  minClientSchemaVersion?: number;
  migrations?: import("@syncbase/runtime").WorkspaceSequencerOptions["migrations"];
  authorizeScope?(auth: AuthenticatedUser, key: string): ScopeAuthorization | Promise<ScopeAuthorization>;
  searchProjection?: SearchProjectionOptions;
  projectionTargets?: ProjectionTargets;
  resolveQueryOnlyPartitions?(auth: AuthenticatedUser, model: string): string[] | Promise<string[]>;
  workspaceId: string;
  /** The `@model` classes of the app. Give this or `schema`. */
  models?: ModelClass[];
  /** A ready schema descriptor (e.g. `schemaIRToDescriptor` of a lockfile), for hosts without the model classes. */
  schema?: SchemaDescriptor;
  commands?: CommandDefinition<any>[];
  dataDir: string;
  port?: number;
  hostname?: string;
  /** Optional custom object store (e.g. S3/MinIO); defaults to `FileSystemObjectStore`. */
  objectStore?: R2BucketLike;
  /** Enable `/sync/files` in the object store with a per-upload byte limit. Disabled by default. */
  maxFileBytes?: number;
  /** Enable expiring file links with this secret. */
  fileSigningSecret?: string;
  authenticate(req: Request): Promise<AuthenticatedUser | null> | AuthenticatedUser | null;
  beforeWrite?: BeforeWriteHook;
  sqliteSynchronous?: "FULL" | "NORMAL";
  serverCommands?: import("@syncbase/runtime").ServerCommandDefinition<any>[];
  policies?: Record<string, import("@syncbase/runtime").ModelWritePolicy>;
  crdtCompactors?: Record<string, CrdtMergeFn>;
  flushThresholdEvents?: number;
  /** Compact the rows and the search index after a flush leaves enough segments. Default: only when asked. */
  autoCompaction?: import("@syncbase/runtime").WorkspaceSequencerOptions["autoCompaction"];
  rateLimitPerSec?: number;
  onMetric?: (ev: SyncbaseMetricEvent) => void;
  /** Optional static frontend directory (`dist/`) to serve on the same port. */
  staticDir?: string;
}

export interface StandaloneWsData {
  scope?: SyncScope;
  readOnly?: boolean;
  adapter?: HibernatableWebSocket;
  userId: string;
  syncGroups: string[];
  expiresAt?: number;
  clientId: string;
}

/**
 * Self-hosted single-binary Syncbase server (Bun + SQLite WAL + disk/S3
 * `SBSEG001` segments + WASM + `SBW1` binary WebSockets & HTTP).
 */
export async function createStandaloneSyncbaseServer(options: StandaloneServerOptions) {
  if (!options.schema && !options.models) {
    throw new Error("createStandaloneSyncbaseServer: give `models` or `schema`");
  }
  const schema = options.schema ?? buildSchemaDescriptor(options.models!);
  const wasm = await loadSyncbaseWasm();
  const codec = createWasmSegmentCodec(wasm, { blockSize: 4096 });
  const r2 = options.objectStore ?? new FileSystemObjectStore(path.join(options.dataDir, "segments"));
  const seqDb = openDiskSqlite(path.join(options.dataDir, "sequencer.sqlite"), options.sqliteSynchronous);
  const fanoutDb = openDiskSqlite(path.join(options.dataDir, "fanout.sqlite"), options.sqliteSynchronous);
  const reader = new EdgeSegmentReader(r2, codec);
  const doState: DurableObjectStateLike = { storage: { sql: fanoutDb.sql } };

  let fanout!: WorkspaceFanout;
  const versions = { schemaVersion: options.schemaVersion, minClientSchemaVersion: options.minClientSchemaVersion,
    migrations: options.migrations, durableReceipts: options.durableReceipts,
    receiptRetentionMs: options.receiptRetentionMs, maxRetainedReceipts: options.maxRetainedReceipts };
  let closed = false;
  // Adoption can fail after SQLite commits. Retire the failed owner and its
  // sockets, then restore from the same database without waiting for traffic.
  function admission(scopeKey?: string) {
    return async <T>(run: () => Promise<T>) => {
      const scope = scopeKey ? scopes.get(scopeKey) : undefined;
      const owner = scope?.sequencer ?? sequencer;
      try {
        return await run();
      } finally {
        if (owner.walBroken && !closed) {
          await owner.waitForBackgroundWork();
          if (!closed && scopeKey && scope && scopes.get(scopeKey) === scope) {
            scope.fanout.closeAllSockets();
            scope.dispose();
            scopes.delete(scopeKey);
            await getScope(scopeKey, scope.acl).ensureInitialized();
          } else if (!closed && !scopeKey && sequencer === owner) {
            fanout.closeAllSockets();
            fanout.dispose();
            sequencer = openWorkspace();
            fanout = new WorkspaceFanout(doState, sequencer, versions);
            await sequencer.ensureInitialized();
          }
        }
      }
    };
  }
  let workspaceEpoch = 0;
  const openWorkspace = (epoch = ++workspaceEpoch): WorkspaceSequencer => new WorkspaceSequencer({
    ...versions,
    isFenced: () => closed || epoch !== workspaceEpoch,
    outbox: options.outbox,
    outboxHost: { admit: admission() },
    workspaceId: options.workspaceId,
    schema,
    sql: seqDb.sql,
    r2,
    segmentCodec: codec,
    commands: options.commands,
    serverCommands: options.serverCommands, policies: options.policies,
    beforeWrite: options.beforeWrite,
    crdtCompactors: options.crdtCompactors,
    flushThresholdEvents: options.flushThresholdEvents ?? 100,
    autoCompaction: options.autoCompaction,
    rateLimitPerSec: options.rateLimitPerSec,
    onMetric: options.onMetric,
    fanoutTargets: [
      { broadcastDelta: (batch) => fanout.broadcastDelta(batch) },
    ],
  });
  let sequencer = openWorkspace();
  fanout = new WorkspaceFanout(doState, sequencer, versions);
  await sequencer.ensureInitialized();

  const scopes = new Map<string, SyncScope>();
  const databases = new Map<string, ReturnType<typeof openDiskSqlite>>();
  const searches = new Map<string, SearchProjectionIngestor>();
  function sourceDb(key: string) {
    let db = databases.get(key);
    if (!db) {
      db = openDiskSqlite(path.join(options.dataDir, `${new Bun.CryptoHasher("sha256").update(key).digest("hex")}.sqlite`), options.sqliteSynchronous);
      databases.set(key, db);
    }
    return db.sql;
  }
  const common = { ...versions, schema, workspaceId: options.workspaceId, r2, segmentCodec: codec, flushThresholdEvents: options.flushThresholdEvents, autoCompaction: options.autoCompaction };
  function getScope(scopeKey: string, acl: ScopeAcl) {
    let scope = scopes.get(scopeKey);
    if (!scope) {
      scope = new SyncScope({ ...common, acl, scopeKey, sql: sourceDb(`scope:${scopeKey}`), commands: options.commands,
        outbox: options.outbox, outboxHost: { admit: admission(scopeKey), workspaceCommand: (key, cmd) => sequencer.commitProjection(key, cmd) },
        serverCommands: options.serverCommands, policies: options.policies,
        beforeWrite: options.beforeWrite, crdtCompactors: options.crdtCompactors, rateLimitPerSec: options.rateLimitPerSec,
        searchProjection: options.searchProjection });
      scopes.set(scopeKey, scope);
    }
    return scope;
  }
  // Filenames are opaque. Only open a scope when the database itself reports unfinished work.
  async function resumeScope(file: string) {
    const db = new Database(path.join(options.dataDir, file), { readonly: true });
    try {
      const tables = new Set(db.query<{ name: string }, []>("SELECT name FROM sqlite_master WHERE type='table'").all().map(t => t.name));
      if (!tables.has("sb_meta")) return;
      const source = db.query<{ workspaceId: string; scopeKey: string | null }, []>("SELECT workspaceId, scopeKey FROM sb_meta").get();
      if (source?.workspaceId !== options.workspaceId || !source.scopeKey) return;
      const hasWork = tables.has("sb_outbox") && db.query("SELECT 1 FROM sb_outbox WHERE json_extract(json,'$.status') IN ('pending','running') LIMIT 1").get();
      const deleting = tables.has("sb_scope_meta") && db.query(`SELECT 1 FROM sb_scope_meta WHERE key='meta' AND json_extract(value,'$.state') != 'active'
        AND NOT coalesce(json_extract(value,'$.sweepComplete'), 0)`).get();
      if (hasWork || deleting) {
        await getScope(source.scopeKey, { aclSeq: -1, syncGroups: [] }).ensureInitialized();
      }
    } finally { db.close(); }
  }
  /** One unreadable scope must not keep the workspace and its other scopes offline. */
  async function recoverScope(file: string): Promise<void> {
    if (closed) return;
    try { await resumeScope(file); } catch (cause) {
      (options.outbox?.onReport ?? console.error)(new Error(`could not resume scope database ${file}`, { cause }));
      setTimeout(() => void recoverScope(file), 30_000).unref();
    }
  }
  for (const file of readdirSync(options.dataDir)) {
    if (/^[a-f0-9]{64}\.sqlite$/.test(file)) await recoverScope(file);
  }
  const searchOwners = new Map<string, Promise<WorkspaceSequencer>>();
  async function openSearchOwner(partitionId: string) {
    const sql = sourceDb(`partition:${partitionId}`);
    const owner = new WorkspaceSequencer({ ...common, sql, partitionId });
    await owner.ensureInitialized();
    if (options.projectionTargets) {
      const ingestor = new SearchProjectionIngestor({
        sequencer: owner, targets: options.projectionTargets, stateStore: new DoSqliteProjectionStateStore(sql),
      });
      await ingestor.resume();
      searches.set(partitionId, ingestor);
    }
    return owner;
  }
  function searchOwner(partitionId: string) {
    const existing = searchOwners.get(partitionId);
    if (existing) return existing;
    const opening = openSearchOwner(partitionId).catch(err => {
      searchOwners.delete(partitionId);
      throw err;
    });
    searchOwners.set(partitionId, opening);
    return opening;
  }
  const worker = createSyncbaseWorker<{ auth: AuthenticatedUser; upgrade(data: StandaloneWsData): boolean; upgraded: boolean }>({
    ...versions, schema, segmentCodec: codec, authenticate: async (_, env) => env.auth,
    getR2: () => r2, getSequencer: () => sequencer,
    getFanout: () => fanout,
    authorizeScope: options.authorizeScope,
    getScope: (_, _ws, key) => getScope(key, { aclSeq: -1, syncGroups: [] }),
    resolveQueryOnlyPartitions: options.resolveQueryOnlyPartitions,
    readQueryOnlyTail: async (model, ids) => Object.assign({}, ...await Promise.all(ids.map(async id => (await searchOwner(id)).readDurableTail(model)))),
    upgradeToFanout: async () => new Response(null, { status: 400 }),
    upgradeToScope: async (req, env, auth, key, acl, readOnly) => {
      const clientId = new URL(req.url).searchParams.get("clientId") ?? crypto.randomUUID();
      env.upgraded = env.upgrade({ scope: getScope(key, acl), readOnly, userId: auth.userId, syncGroups: auth.syncGroups, expiresAt: auth.expiresAt, clientId });
      return new Response(null, { status: env.upgraded ? 200 : 400 });
    },
  });

  const instantModels = new Set(instantModelNames(schema));

  function respond(req: Request, payload: unknown, status = 200): Response {
    if ((req.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_MIME)) {
      return new Response(encodeWire(payload), {
        status,
        headers: {
          "content-type": SYNCBASE_BINARY_MIME,
          "access-control-allow-origin": "*",
        },
      });
    }
    return new Response(
      JSON.stringify(payload, (_k, v) => (v instanceof Uint8Array ? { __u8: Array.from(v) } : v)),
      {
        status,
        headers: {
          "content-type": "application/json",
          "access-control-allow-origin": "*",
        },
      },
    );
  }

  const server = Bun.serve<StandaloneWsData>({
    // Bun refuses a larger body itself. Its default is 128 MB.
    maxRequestBodySize: Math.max(128 * 1024 * 1024, options.maxFileBytes ?? 0),
    hostname: options.hostname ?? "127.0.0.1",
    port: options.port ?? 0,
    async fetch(req, srv) {
      if (req.method === "OPTIONS") return syncPreflight();

      const url = new URL(req.url);
      if (url.pathname === "/health") {
        return respond(req, { ok: true, workspaceId: options.workspaceId, headSeq: sequencer.manifest.headSeq });
      }

      if (options.http && !url.pathname.startsWith("/sync/") && url.pathname !== "/api/compact") {
        const auth = await options.authenticate(req);
        return auth ? options.http(req, auth) : new Response("Unauthorized", { status: 401 });
      }
      if (url.pathname.startsWith("/sync/") || url.pathname === "/api/compact") {
        const auth = asNamed(req, await options.authenticate(req));
        if (isFileRequest(url.pathname)) {
          return handleFileRequest(req, url, auth, r2, options);
        }
        if (!auth) return new Response("Unauthorized", { status: 401 });
        if (!validSyncGroups(auth.syncGroups)) return new Response("Invalid syncGroups", { status: 400 });

        if (url.pathname.startsWith("/sync/scopes/") || ["/sync/mutate", "/sync/partial", "/sync/partial-batch", "/sync/query", "/sync/aggregate", "/sync/explain"].includes(url.pathname)) {
          const env = { auth: { ...auth, workspaceId: options.workspaceId }, upgrade: (data: StandaloneWsData) => srv.upgrade(req, { data }), upgraded: false };
          const result = await worker.fetch(req, env);
          return env.upgraded ? undefined : result;
        }

        const requested = requestedSyncGroups(url);
        if (requested && !validSyncGroups(requested)) return new Response("Invalid syncGroups", { status: 400 });
        const syncGroups = resolveEffectiveGroups(auth.syncGroups, requested);
        if (url.pathname === "/sync/ws") {
          const clientId = url.searchParams.get("clientId") ?? crypto.randomUUID();
          if (srv.upgrade(req, { data: { userId: auth.userId, syncGroups, expiresAt: auth.expiresAt, clientId } })) {
            return undefined;
          }
          return new Response("Upgrade failed", { status: 400 });
        }

        if (url.pathname === "/sync/bootstrap") {
          const boot = await readInstantBootstrap({
            reader,
            workspaceId: options.workspaceId,
            schema,
            syncGroups,
            tail: (m) => sequencer.readTail(m),
            head: () => sequencer.getHeadSeq(),
            fallback: async () => {
              const boot = await reader.readBootstrap(options.workspaceId, syncGroups, sequencer.readHotRows(syncGroups));
              return { rows: boot.rows.filter((r) => instantModels.has(r.key.model)), headSeq: sequencer.manifest.headSeq };
            },
          });
          return respond(req, { ...boot, syncGroups });
        }

        if (url.pathname === "/sync/delta") {
          const options = await deltaOptions(url, req);
          if (!options) return new Response("Invalid delta options", { status: 400 });
          return respond(req, withGroups(await sequencer.readDelta(Number(url.searchParams.get("lastSeq")), syncGroups, options), syncGroups));
        }

        if (url.pathname === "/api/compact" && req.method === "POST") {
          await sequencer.flushL0ToR2();
          const compacted = await compactWorkspaceR2({
            workspaceId: options.workspaceId,
            schema,
            r2,
            sequencer,
            codec,
          });
          return respond(req, { compacted, manifest: sequencer.manifest });
        }
      }

      if (options.staticDir && existsSync(options.staticDir)) {
        const rel = url.pathname === "/" ? "index.html" : url.pathname.replace(/^\/+/, "");
        const abs = path.resolve(options.staticDir, rel);
        if (abs.startsWith(path.resolve(options.staticDir)) && existsSync(abs)) {
          return new Response(Bun.file(abs));
        }
        const fallback = path.join(options.staticDir, "index.html");
        if (existsSync(fallback)) return new Response(Bun.file(fallback));
      }

      return new Response("Not Found", { status: 404 });
    },
    websocket: {
      open(ws) {
        let att: unknown = null;
        const adapter: HibernatableWebSocket = {
          send: (m) => ws.send(m),
          close: (c, r) => ws.close(c, r),
          serializeAttachment: (a) => {
            att = JSON.parse(JSON.stringify(a));
          },
          deserializeAttachment: () => att,
        };
        ws.data.adapter = adapter;
        (ws.data.scope?.fanout ?? fanout).acceptClient(adapter, {
          scopeAuthorized: !!ws.data.scope, readOnly: ws.data.readOnly,
          clientId: ws.data.clientId,
          userId: ws.data.userId,
          syncGroups: ws.data.syncGroups,
          expiresAt: ws.data.expiresAt,
          subscriptions: [],
        });
      },
      async message(ws, msg) {
        if (ws.data.adapter) {
          const frame = typeof msg === "string" ? msg : new Uint8Array(msg);
          await (ws.data.scope ?? fanout).onWebSocketMessage(ws.data.adapter, frame);
        }
      },
      close(ws) {
        if (ws.data.adapter) (ws.data.scope ?? fanout).onWebSocketClose(ws.data.adapter);
      },
    },
  });

  return {
    server,
    port: server.port,
    url: `http://${server.hostname}:${server.port}`,
    get sequencer() { return sequencer; },
    get fanout() { return fanout; },
    reader,
    getScope,
    async ingestSearchProjection(partition: string, events: SearchProjectionEvent[]) {
      await searchOwner(partition);
      const ingestor = searches.get(partition);
      if (!ingestor) throw new Error("projectionTargets required");
      await ingestor.applyBatch(events);
    },
    async drain() {
      const drained = await Promise.allSettled([sequencer, ...scopes.values()].map(source => source.outboxRunner.drain()));
      const failed = drained.find(result => result.status === "rejected");
      if (failed) throw failed.reason;
    },
    close() {
      closed = true;
      server.stop(true);
      sequencer.outboxRunner.stop();
      for (const scope of scopes.values()) scope.dispose();
      for (const db of databases.values()) db.close();
      seqDb.close();
      fanoutDb.close();
    },
  };
}
