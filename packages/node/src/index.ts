import { Database } from "bun:sqlite";
import { existsSync, mkdirSync, unlinkSync } from "node:fs";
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
  type R2BucketLike,
  type R2GetOptionsLike,
  type R2ObjectBodyLike,
  type SqlStorageLike,
  type SyncbaseMetricEvent,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
} from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";

export * from "./s3-r2.ts";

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

/**
 * Filesystem-backed `R2BucketLike` for self-hosted Node/Bun deployments with
 * true byte-offset Range slicing for immutable `SBSEG001` segments.
 */
export class FileSystemObjectStore implements R2BucketLike {
  readonly rootDir: string;
  public rangeReadCount = 0;

  constructor(rootDir: string) {
    this.rootDir = path.resolve(rootDir);
    mkdirSync(this.rootDir, { recursive: true });
  }

  private resolveKey(key: string): string {
    const abs = path.resolve(this.rootDir, key.replace(/^\/+/, ""));
    if (!abs.startsWith(this.rootDir)) throw new Error(`Invalid object key: ${key}`);
    return abs;
  }

  async get(key: string, options?: R2GetOptionsLike): Promise<R2ObjectBodyLike | null> {
    const filePath = this.resolveKey(key);
    if (!existsSync(filePath)) return null;
    const file = Bun.file(filePath);
    const total = file.size;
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
    return {
      key,
      size: blob.size,
      arrayBuffer: () => blob.arrayBuffer(),
      text: () => blob.text(),
    };
  }

  async put(key: string, value: ArrayBuffer | ArrayBufferView | string): Promise<void> {
    const filePath = this.resolveKey(key);
    mkdirSync(path.dirname(filePath), { recursive: true });
    if (typeof value === "string") await Bun.write(filePath, value);
    else if (value instanceof ArrayBuffer) await Bun.write(filePath, new Uint8Array(value));
    else await Bun.write(filePath, new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
  }

  async delete(key: string | string[]): Promise<void> {
    for (const k of Array.isArray(key) ? key : [key]) {
      const p = this.resolveKey(k);
      if (existsSync(p)) {
        try {
          unlinkSync(p);
        } catch {}
      }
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
