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
import path from "node:path";
import {
  type CommandDefinition,
  type ModelClass,
  SYNCBASE_BINARY_MIME,
  buildSchemaDescriptor,
  decodeWire,
  encodeWire,
} from "@syncbase/client";
import {
  type AuthenticatedUser,
  type BeforeWriteHook,
  type CrdtMergeFn,
  type DurableObjectStateLike,
  EdgeSegmentReader,
  type HibernatableWebSocket,
  OBJECT_STORE_BRAND,
  type ObjectStoreBody,
  type ObjectStoreBytes,
  type ObjectStoreGetOptions,
  type ObjectStoreHead,
  type ObjectStoreLike,
  type ObjectStoreListOptions,
  type ObjectStoreListResult,
  type ObjectStorePutOptions,
  type R2BucketLike,
  type R2GetOptionsLike,
  type SegmentBlockCache,
  type SqlStorageLike,
  type SyncbaseMetricEvent,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
} from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";

export * from "./s3-r2.ts";
export * from "./cluster.ts";

export function openDiskSqlite(dbPath: string): { sql: SqlStorageLike; close(): void } {
  mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new Database(dbPath);
  db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;");
  const sql: SqlStorageLike = {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
  };
  return { sql, close: () => db.close() };
}

const TMP_DIR = ".sb-tmp";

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
 */
export class FileSystemObjectStore implements ObjectStoreLike, R2BucketLike {
  readonly [OBJECT_STORE_BRAND] = true;
  readonly rootDir: string;
  public rangeReadCount = 0;
  private readonly _tmpDir: string;
  private _tmpSeq = 0;

  constructor(rootDir: string) {
    this.rootDir = path.resolve(rootDir);
    this._tmpDir = path.join(this.rootDir, TMP_DIR);
    mkdirSync(this._tmpDir, { recursive: true });
  }

  private resolveKey(key: string): string {
    const abs = path.resolve(this.rootDir, key.replace(/^\/+/, ""));
    if (abs !== this.rootDir && !abs.startsWith(this.rootDir + path.sep)) {
      throw new Error(`Invalid object key: ${key}`);
    }
    if (abs === this._tmpDir || abs.startsWith(this._tmpDir + path.sep)) {
      throw new Error(`Invalid object key: ${key}`);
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
    value: ObjectStoreBytes,
    options?: ObjectStorePutOptions,
  ): Promise<{ etag: string } | "conflict"> {
    const filePath = this.resolveKey(key);
    mkdirSync(path.dirname(filePath), { recursive: true });
    mkdirSync(this._tmpDir, { recursive: true });
    const tmpPath = path.join(
      this._tmpDir,
      `${process.pid}-${Date.now().toString(36)}-${(this._tmpSeq++).toString(36)}-${Math.random().toString(36).slice(2)}.tmp`,
    );
    if (typeof value === "string") await Bun.write(tmpPath, value);
    else if (value instanceof ArrayBuffer) await Bun.write(tmpPath, new Uint8Array(value));
    else await Bun.write(tmpPath, new Uint8Array(value.buffer, value.byteOffset, value.byteLength));

    const cond = options?.onlyIf;
    try {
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
        if (childRel === TMP_DIR) continue;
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

/**
 * `SegmentBlockCache` on local disk (NVMe on multi-node owners): one file per
 * cached footer or data block under `cacheDir`, named by the SHA-256 of the
 * cache key. Byte-bounded; the least recently used files are deleted first.
 * Segment bytes are immutable, so entries survive restarts and never go stale.
 */
export class DiskSegmentBlockCache implements SegmentBlockCache {
  readonly cacheDir: string;
  readonly maxBytes: number;
  public hits = 0;
  public misses = 0;
  /** File name -> size, in least-recently-used order. */
  private readonly _index = new Map<string, number>();
  private _bytes = 0;

  constructor(cacheDir: string, options: { maxBytes?: number } = {}) {
    this.cacheDir = path.resolve(cacheDir);
    this.maxBytes = options.maxBytes ?? 1024 * 1024 * 1024;
    mkdirSync(this.cacheDir, { recursive: true });
    // Adopt what an earlier process left behind, oldest first.
    const existing: Array<{ name: string; size: number; mtimeMs: number }> = [];
    for (const name of readdirSync(this.cacheDir)) {
      if (!name.endsWith(".blk")) {
        // Temp file of a write that never finished.
        try {
          unlinkSync(path.join(this.cacheDir, name));
        } catch {}
        continue;
      }
      try {
        const st = statSync(path.join(this.cacheDir, name));
        existing.push({ name, size: st.size, mtimeMs: st.mtimeMs });
      } catch {}
    }
    existing.sort((a, b) => a.mtimeMs - b.mtimeMs);
    for (const e of existing) {
      this._index.set(e.name, e.size);
      this._bytes += e.size;
    }
    this.evict();
  }

  get byteSize(): number {
    return this._bytes;
  }

  get size(): number {
    return this._index.size;
  }

  private fileName(key: string): string {
    return `${new Bun.CryptoHasher("sha256").update(key).digest("hex")}.blk`;
  }

  async get(key: string): Promise<Uint8Array | undefined> {
    const name = this.fileName(key);
    const size = this._index.get(name);
    if (size === undefined) {
      this.misses++;
      return undefined;
    }
    try {
      const bytes = new Uint8Array(await Bun.file(path.join(this.cacheDir, name)).arrayBuffer());
      this._index.delete(name);
      this._index.set(name, size);
      this.hits++;
      return bytes;
    } catch {
      // The file was removed behind our back.
      this._index.delete(name);
      this._bytes -= size;
      this.misses++;
      return undefined;
    }
  }

  async set(key: string, bytes: Uint8Array): Promise<void> {
    if (bytes.byteLength > this.maxBytes) return;
    const name = this.fileName(key);
    const tmp = path.join(
      this.cacheDir,
      `${name}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`,
    );
    await Bun.write(tmp, bytes);
    renameSync(tmp, path.join(this.cacheDir, name));
    const prev = this._index.get(name);
    if (prev !== undefined) {
      this._bytes -= prev;
      this._index.delete(name);
    }
    this._index.set(name, bytes.byteLength);
    this._bytes += bytes.byteLength;
    this.evict();
  }

  async delete(key: string): Promise<void> {
    this.remove(this.fileName(key));
  }

  private remove(name: string): void {
    const size = this._index.get(name);
    if (size === undefined) return;
    this._index.delete(name);
    this._bytes -= size;
    try {
      unlinkSync(path.join(this.cacheDir, name));
    } catch {}
  }

  private evict(): void {
    for (const name of this._index.keys()) {
      if (this._bytes <= this.maxBytes) break;
      this.remove(name);
    }
  }
}

export interface StandaloneServerOptions {
  workspaceId: string;
  models: ModelClass[];
  commands?: CommandDefinition<any>[];
  dataDir: string;
  port?: number;
  hostname?: string;
  /** Optional custom object store (e.g. S3/MinIO); defaults to `FileSystemObjectStore`. */
  objectStore?: R2BucketLike;
  authenticate(req: Request): Promise<AuthenticatedUser | null> | AuthenticatedUser | null;
  beforeWrite?: BeforeWriteHook;
  crdtCompactors?: Record<string, CrdtMergeFn>;
  flushThresholdEvents?: number;
  rateLimitPerSec?: number;
  onMetric?: (ev: SyncbaseMetricEvent) => void;
  /** Optional static frontend directory (`dist/`) to serve on the same port. */
  staticDir?: string;
}

export interface StandaloneWsData {
  adapter?: HibernatableWebSocket;
  userId: string;
  syncGroups: string[];
  clientId: string;
}

/**
 * Self-hosted single-binary Syncbase server (Bun + SQLite WAL + disk/S3
 * `SBSEG001` segments + Rust WASM + `SBW1` binary WebSockets & HTTP).
 */
export async function createStandaloneSyncbaseServer(options: StandaloneServerOptions) {
  const schema = buildSchemaDescriptor(options.models);
  const wasm = await loadSyncbaseWasm();
  const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
  const r2 = options.objectStore ?? new FileSystemObjectStore(path.join(options.dataDir, "segments"));
  const seqDb = openDiskSqlite(path.join(options.dataDir, "sequencer.sqlite"));
  const fanoutDb = openDiskSqlite(path.join(options.dataDir, "fanout.sqlite"));
  const reader = new EdgeSegmentReader(r2, codec);
  const doState: DurableObjectStateLike = { storage: { sql: fanoutDb.sql } };

  let fanout!: WorkspaceFanout;
  const sequencer = new WorkspaceSequencer({
    workspaceId: options.workspaceId,
    schema,
    sql: seqDb.sql,
    r2,
    segmentCodec: codec,
    commands: options.commands,
    beforeWrite: options.beforeWrite,
    crdtCompactors: options.crdtCompactors,
    flushThresholdEvents: options.flushThresholdEvents ?? 100,
    rateLimitPerSec: options.rateLimitPerSec,
    onMetric: options.onMetric,
    fanoutTargets: [
      { broadcastDelta: (batch, hashes) => fanout.broadcastDelta(batch, hashes) },
    ],
  });
  fanout = new WorkspaceFanout(doState, sequencer);
  await sequencer.ensureInitialized();

  const instantModels = new Set(
    Object.values(schema.models)
      .filter((m) => m.loadStrategy === "instant")
      .map((m) => m.name),
  );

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
    hostname: options.hostname ?? "127.0.0.1",
    port: options.port ?? 0,
    async fetch(req, srv) {
      if (req.method === "OPTIONS") {
        return new Response(null, {
          status: 204,
          headers: {
            "access-control-allow-origin": "*",
            "access-control-allow-methods": "GET, POST, OPTIONS",
            "access-control-allow-headers": "content-type, authorization, x-user",
          },
        });
      }

      const url = new URL(req.url);
      if (url.pathname === "/health") {
        return respond(req, { ok: true, workspaceId: options.workspaceId, headSeq: sequencer.manifest.headSeq });
      }

      if (url.pathname.startsWith("/sync/") || url.pathname === "/api/compact") {
        const auth = await options.authenticate(req);
        if (!auth) return new Response("Unauthorized", { status: 401 });

        if (url.pathname === "/sync/ws") {
          const clientId = url.searchParams.get("clientId") ?? crypto.randomUUID();
          if (srv.upgrade(req, { data: { userId: auth.userId, syncGroups: auth.syncGroups, clientId } })) {
            return undefined;
          }
          return new Response("Upgrade failed", { status: 400 });
        }

        if (url.pathname === "/sync/bootstrap") {
          const hot = sequencer.readHotRows(auth.syncGroups);
          const boot = await reader.readBootstrap(options.workspaceId, auth.syncGroups, hot);
          return respond(req, {
            rows: boot.rows.filter((r) => instantModels.has(r.key.model)),
            headSeq: sequencer.manifest.headSeq,
          });
        }

        if (url.pathname === "/sync/partial") {
          const model = url.searchParams.get("model") ?? "";
          const indexName = url.searchParams.get("index") ?? "";
          const keyValue = url.searchParams.get("value") ?? "";
          const hot = sequencer.readHotRows(auth.syncGroups, model);
          return respond(
            req,
            await reader.readPartial({
              workspaceId: options.workspaceId,
              model,
              indexName,
              keyValue,
              syncGroups: auth.syncGroups,
              hotRows: hot,
            }),
          );
        }

        if (url.pathname === "/sync/partial-batch" && req.method === "POST") {
          const ct = req.headers.get("content-type") ?? "";
          const body = ct.includes(SYNCBASE_BINARY_MIME)
            ? decodeWire<{
                requests: Array<{ model: string; indexName: string; keyValue: string }>;
              }>(new Uint8Array(await req.arrayBuffer()))
            : ((await req.json()) as {
                requests?: Array<{ model: string; indexName: string; keyValue: string }>;
              });
          const reqs = Array.isArray(body?.requests) ? body.requests : [];
          const hotByModel = new Map<string, ReturnType<typeof sequencer.readHotRows>>();
          for (const r of reqs) {
            if (!hotByModel.has(r.model)) {
              hotByModel.set(r.model, sequencer.readHotRows(auth.syncGroups, r.model));
            }
          }
          const results = await Promise.all(
            reqs.map((r) =>
              reader.readPartial({
                workspaceId: options.workspaceId,
                model: r.model,
                indexName: r.indexName,
                keyValue: r.keyValue,
                syncGroups: auth.syncGroups,
                hotRows: hotByModel.get(r.model)!,
              }),
            ),
          );
          return respond(req, { results });
        }

        if (url.pathname === "/sync/delta") {
          const afterSeq = Number(url.searchParams.get("lastSeq") ?? "0");
          const limit = url.searchParams.get("limit") ? Number(url.searchParams.get("limit")) : undefined;
          return respond(req, await sequencer.readDelta(afterSeq, auth.syncGroups, { limit }));
        }

        if (url.pathname === "/sync/mutate" && req.method === "POST") {
          const ct = req.headers.get("content-type") ?? "";
          const body = ct.includes(SYNCBASE_BINARY_MIME)
            ? decodeWire<{ mutations: any[] }>(new Uint8Array(await req.arrayBuffer()))
            : ((await req.json()) as { mutations: any[] });
          const res = await sequencer.commitBatch({
            userId: auth.userId,
            syncGroups: auth.syncGroups,
            mutations: body.mutations,
          });
          return respond(req, res);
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
        fanout.acceptClient(adapter, {
          clientId: ws.data.clientId,
          userId: ws.data.userId,
          syncGroups: ws.data.syncGroups,
          subscriptions: [],
        });
      },
      async message(ws, msg) {
        if (ws.data.adapter) {
          const frame = typeof msg === "string" ? msg : new Uint8Array(msg);
          await fanout.onWebSocketMessage(ws.data.adapter, frame);
        }
      },
      close(ws) {
        if (ws.data.adapter) fanout.onWebSocketClose(ws.data.adapter);
      },
    },
  });

  return {
    server,
    port: server.port,
    url: `http://${server.hostname}:${server.port}`,
    sequencer,
    fanout,
    reader,
    close() {
      server.stop(true);
      seqDb.close();
      fanoutDb.close();
    },
  };
}
