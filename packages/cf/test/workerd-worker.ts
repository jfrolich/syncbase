/**
 * Real Cloudflare `workerd` Worker + Durable Objects harness for `@syncbase/cf`
 * verification and chaos tests (driven by Miniflare in `workerd.test.ts`).
 *
 * Exercises the exact production Cloudflare stack:
 * - Real `syncbase-wasm` compiled module (`initSyncbaseWasmSync`)
 * - Real DO SQLite (`ctx.storage.sql` + `transactionSync`)
 * - Real R2 bucket with `onlyIf` conditional writes + `caches.default` (`createEdgeCachedR2`)
 * - Real hibernatable WebSockets (`ctx.acceptWebSocket`, `serializeAttachment` / `deserializeAttachment`)
 * - Controllable R2 fault injection (`10058`/`429` throttling, `409` CAS conflicts,
 *   ambiguous PUT timeouts where bytes land in R2 before returning an error)
 * - Controllable DO eviction (drops in-memory runtime while keeping SQLite + R2)
 *   and production 2,048-byte `serializeAttachment` cap enforcement
 * - Duplicate at-least-once `alarm()` invocations mid-`CompactionSliceCheckpoint`
 */
import {
  type MutationOp,
  type RowKey,
  type RowState,
  SYNCBASE_BINARY_MIME,
  type SchemaDescriptor,
  type ServerBatch,
  decodeWire,
  encodeWire,
} from "@syncbase/client";
import {
  type CommitBatchEntry,
  type CompactionSliceBudget,
  type CompactionSliceCheckpoint,
  type DurableObjectStateLike,
  EdgeIndexCaches,
  type EdgeRootObject,
  type HibernatableWebSocket,
  MemoryLevelsManifestCache,
  ObjectManifestStore,
  type ObjectRange,
  type R2BucketLike,
  type R2GetOptionsLike,
  type RowEviction,
  SqlPageCache,
  type SyncbaseIndexWasm,
  type TailSnapshot,
  WorkspaceFanout,
  WorkspaceSequencer,
  createEdgeCachedR2,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  executorManifestJson,
  indexFilesOf,
  indexObjectKey,
  resolveAllSegments,
  resolveIndexLevels,
  segmentObjectKey,
  setDecodedCacheBytes,
  wrapR2Bucket,
} from "@syncbase/cf";
import { initSyncbaseWasmSync } from "@syncbase/wasm";
// Miniflare mounts `syncbase_wasm_bg.wasm` as a sibling CompiledWasm module.
// @ts-ignore resolved by Miniflare CompiledWasm module loader
import wasmModule from "./syncbase_wasm_bg.wasm";

interface FaultConfig {
  /** Inject Cloudflare R2 10058/429 throttling on the next N `put` calls matching `keyContains`. */
  throttlePuts: number;
  /** Inject R2 409 conflict on the next N conditional `put` calls matching `keyContains`. */
  conflictPuts: number;
  /** Write object to R2, then throw a timeout error on the next N `put` calls matching `keyContains`. */
  ambiguousPuts: number;
  /** Optional substring filter for injected faults. */
  keyContains: string;
}

const DEFAULT_FAULTS: FaultConfig = {
  throttlePuts: 0,
  conflictPuts: 0,
  ambiguousPuts: 0,
  keyContains: "",
};

const SCHEMA: SchemaDescriptor = {
  models: {
    Item: {
      name: "Item",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false, fullText: false },
        { name: "val", fieldType: "number", indexed: true, lazy: false, fullText: false },
      ],
      indexes: [{ name: "team_val", fields: ["teamId", "val"] }],
      allowedSyncGroupPrefixes: [],
    },
    Secret: {
      name: "Secret",
      loadStrategy: "partial",
      fields: [
        { name: "body", fieldType: "string", indexed: false, lazy: false, fullText: true },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false, fullText: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: [],
    },
  },
};

function getWasm() {
  return initSyncbaseWasmSync(wasmModule as unknown as WebAssembly.Module);
}

interface CfR2Bucket extends R2BucketLike {
  list(options?: { prefix?: string; cursor?: string; limit?: number; startAfter?: string }): Promise<{
    objects: Array<{ key: string; size: number; etag: string; uploaded?: Date }>;
    truncated: boolean;
    cursor?: string;
  }>;
  head(key: string): Promise<{ key: string; size: number; etag: string; uploaded?: Date } | null>;
}

interface Env {
  SEQUENCER: {
    idFromName(name: string): unknown;
    get(id: unknown): { fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> };
  };
  FANOUT: {
    idFromName(name: string): unknown;
    get(id: unknown): { fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> };
  };
  READER: {
    idFromName(name: string): unknown;
    get(id: unknown): { fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> };
  };
  SEGMENTS: CfR2Bucket;
}

interface DoCtx extends DurableObjectStateLike {
  storage: DurableObjectStateLike["storage"] & {
    getAlarm(): Promise<number | null>;
    deleteAlarm(): Promise<void>;
    deleteAll(): Promise<void>;
  };
  waitUntil(p: Promise<unknown>): void;
  acceptWebSocket(ws: HibernatableWebSocket, tags?: string[]): void;
  getWebSockets(tag?: string): HibernatableWebSocket[];
}

/**
 * Wrap a real R2 bucket with controllable fault injection (10058/429 throttling,
 * 409 conflicts, ambiguous PUT timeouts) while preserving real R2 `onlyIf`
 * conditional write semantics.
 */
function faultableR2(
  bucket: CfR2Bucket,
  faults: FaultConfig,
  counters: { r2Gets: number; r2Puts: number; r2RangeGets: number; injectedFaults: number },
): CfR2Bucket {
  const matches = (key: string) => !faults.keyContains || key.includes(faults.keyContains);
  return {
    async get(key: string, options?: R2GetOptionsLike) {
      counters.r2Gets++;
      if (options?.range) counters.r2RangeGets++;
      return bucket.get(key, options);
    },
    async put(key: string, value: ArrayBuffer | ArrayBufferView | string, options?: any) {
      counters.r2Puts++;
      if (matches(key)) {
        if (faults.throttlePuts > 0) {
          faults.throttlePuts--;
          counters.injectedFaults++;
          throw new Error("R2 Error 10058: concurrent request rate limit exceeded (429)");
        }
        if (faults.conflictPuts > 0 && options?.onlyIf) {
          faults.conflictPuts--;
          counters.injectedFaults++;
          throw new Error("R2 Error 409: concurrent conditional write conflict");
        }
        if (faults.ambiguousPuts > 0) {
          faults.ambiguousPuts--;
          counters.injectedFaults++;
          // Ambiguous timeout: the write actually commits in R2, then the network drops.
          await bucket.put(key, value, options);
          throw new Error("R2 network timeout after write (ambiguous PUT)");
        }
      }
      return bucket.put(key, value, options);
    },
    delete(key: string | string[]) {
      return bucket.delete(key);
    },
    list(options?: any) {
      return bucket.list(options);
    },
    head(key: string) {
      return bucket.head(key);
    },
  };
}

/**
 * Wrap a real `workerd` WebSocket to enforce Cloudflare's production 2,048-byte
 * `serializeAttachment` cap (local `workerd` is more permissive than production edge).
 */
function wrapWithAttachmentLimit(ws: HibernatableWebSocket, maxBytes: number): HibernatableWebSocket {
  if (maxBytes <= 0) return ws;
  return {
    send: (m) => ws.send(m),
    close: (c, r) => ws.close(c, r),
    deserializeAttachment: () => ws.deserializeAttachment(),
    serializeAttachment(att: unknown) {
      const encoded = new TextEncoder().encode(JSON.stringify(att));
      if (encoded.byteLength > maxBytes) {
        throw new RangeError(
          `WebSocket attachment size (${encoded.byteLength} bytes) exceeds Cloudflare ${maxBytes}-byte limit`,
        );
      }
      ws.serializeAttachment(att);
    },
  };
}

const WS_HEADER = "x-sb-ws";
const CHECKPOINT_KEY = "compaction_checkpoint";

export class TestSequencerDO {
  private sequencer: WorkspaceSequencer | null = null;
  private initPromise: Promise<WorkspaceSequencer> | null = null;
  private workspaceId = "ws-default";
  private faults: FaultConfig = { ...DEFAULT_FAULTS };
  private counters = {
    r2Gets: 0,
    r2Puts: 0,
    r2RangeGets: 0,
    injectedFaults: 0,
    alarms: 0,
    evictions: 0,
  };
  private sliceBudget: CompactionSliceBudget = { maxBytes: 16 * 1024 * 1024, maxRequests: 200 };

  constructor(
    private readonly ctx: DoCtx,
    private readonly env: Env,
  ) {}

  private loadWorkspaceId(req?: Request): string {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS test_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    const fromHeader = req?.headers.get(WS_HEADER);
    if (fromHeader) {
      sql.exec("INSERT OR REPLACE INTO test_meta (k, v) VALUES ('ws', ?)", fromHeader);
      this.workspaceId = fromHeader;
      return fromHeader;
    }
    const row = sql.exec<{ v: string }>("SELECT v FROM test_meta WHERE k = 'ws'").toArray()[0];
    if (row) this.workspaceId = row.v;
    return this.workspaceId;
  }

  private async getSequencer(req?: Request): Promise<WorkspaceSequencer> {
    const wsId = this.loadWorkspaceId(req);
    if (this.sequencer) return this.sequencer;
    if (!this.initPromise) {
      this.initPromise = (async () => {
        const wasm = getWasm();
        const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });
        const r2 = faultableR2(this.env.SEGMENTS, this.faults, this.counters);
        const fanout = this.env.FANOUT.get(this.env.FANOUT.idFromName(wsId));
        const seq = new WorkspaceSequencer({
          workspaceId: wsId,
          schema: SCHEMA,
          sql: {
            exec: (q, ...b) => this.ctx.storage.sql.exec(q, ...b),
            transactionSync: (fn) => this.ctx.storage.transactionSync!(fn),
          },
          r2,
          objectStore: wrapR2Bucket(r2 as any),
          wasm,
          segmentCodec: codec,
          flushThresholdEvents: 12,
          flushMode: "background",
          fanoutMode: "background",
          waitUntil: (p) => this.ctx.waitUntil(p),
          fanoutTargets: [
            {
              broadcastDelta: async (batch, hashes, evictions) => {
                await fanout.fetch("https://fanout/broadcast", {
                  method: "POST",
                  headers: { "content-type": SYNCBASE_BINARY_MIME, [WS_HEADER]: wsId },
                  body: encodeWire({ batch, hashes, evictions }),
                });
              },
            },
          ],
        });
        await seq.ensureInitialized();
        this.sequencer = seq;
        return seq;
      })().catch((err) => {
        this.initPromise = null;
        throw err;
      });
    }
    return this.initPromise;
  }

  private loadCheckpoint(): CompactionSliceCheckpoint | null {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS test_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    const row = sql.exec<{ v: string }>("SELECT v FROM test_meta WHERE k = ?", CHECKPOINT_KEY).toArray()[0];
    return row ? (JSON.parse(row.v) as CompactionSliceCheckpoint) : null;
  }

  private saveCheckpoint(cp: CompactionSliceCheckpoint | null): void {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS test_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    if (cp) {
      sql.exec("INSERT OR REPLACE INTO test_meta (k, v) VALUES (?, ?)", CHECKPOINT_KEY, JSON.stringify(cp));
    } else {
      sql.exec("DELETE FROM test_meta WHERE k = ?", CHECKPOINT_KEY);
    }
  }

  private async runAlarmStep(): Promise<{ status: string; moreDue: boolean; hasCheckpoint: boolean }> {
    this.counters.alarms++;
    const seq = await this.getSequencer();
    const resume = this.loadCheckpoint();
    if (!resume) await seq.flushL0ToR2();
    const res = await seq.compactStep({
      slice: this.sliceBudget,
      ...(resume ? { resume } : {}),
      force: !resume,
      forceIndex: !resume,
      rowOptions: { maxSegmentBytes: 64 * 1024 },
      indexOptions: { maxFileBytes: 64 * 1024 },
    });
    const cp = res.status === "in_progress" ? res.checkpoint : null;
    this.saveCheckpoint(cp);
    return { status: res.status, moreDue: Boolean(res.moreDue), hasCheckpoint: cp !== null };
  }

  async alarm(): Promise<void> {
    const res = await this.runAlarmStep();
    if (res.hasCheckpoint || res.moreDue) {
      await this.ctx.storage.setAlarm!(Date.now() + 20);
    }
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    // Control endpoints for chaos testing.
    if (url.pathname === "/ctrl/faults" && request.method === "POST") {
      const body = (await request.json()) as Partial<FaultConfig>;
      this.faults = { ...DEFAULT_FAULTS, ...body };
      return Response.json({ ok: true, faults: this.faults });
    }
    if (url.pathname === "/ctrl/slice-budget" && request.method === "POST") {
      const body = (await request.json()) as Partial<CompactionSliceBudget>;
      this.sliceBudget = { ...this.sliceBudget, ...body };
      return Response.json({ ok: true, sliceBudget: this.sliceBudget });
    }
    if (url.pathname === "/ctrl/evict" && request.method === "POST") {
      // Simulate Cloudflare DO eviction: drop all JS memory, keep DO SQLite + R2.
      this.sequencer = null;
      this.initPromise = null;
      this.counters.evictions++;
      return Response.json({ ok: true, evictions: this.counters.evictions });
    }
    if (url.pathname === "/ctrl/flush" && request.method === "POST") {
      const seq = await this.getSequencer(request);
      await seq.flushL0ToR2();
      return Response.json({
        headSeq: seq.manifest.headSeq,
        flushedSeq: seq.manifest.flushedSeq,
        segments: seq.manifest.segments.length,
      });
    }
    if (url.pathname === "/ctrl/alarm" && request.method === "POST") {
      const result = await this.runAlarmStep();
      return Response.json(result);
    }
    if (url.pathname === "/ctrl/alarm-duplicate" && request.method === "POST") {
      // Simulate at-least-once alarm delivery: run alarm step twice against the same checkpoint.
      const savedBefore = this.loadCheckpoint();
      const first = await this.runAlarmStep();
      if (savedBefore) {
        // Re-inject the same pre-alarm checkpoint and run again to simulate duplicate delivery.
        this.saveCheckpoint(savedBefore);
      }
      const second = await this.runAlarmStep();
      return Response.json({ first, second });
    }
    if (url.pathname === "/ctrl/verify-index" && request.method === "GET") {
      const seq = await this.getSequencer(request);
      const wsId = this.loadWorkspaceId(request);
      const prefix = `workspaces/${wsId}`;
      const store = wrapR2Bucket(this.env.SEGMENTS as any);
      const wasm = getWasm() as unknown as SyncbaseIndexWasm;
      const loaded = await new ObjectManifestStore(store, prefix).load();
      if (!loaded) return Response.json({ ok: true, empty: true });
      const manifest = loaded.manifest;
      const segments = await resolveAllSegments(store, prefix, manifest);
      const levels = await resolveIndexLevels(store, manifest.index);
      const keys: string[] = [];
      const blobs: Uint8Array[] = [];
      for (const seg of segments.all) {
        const obj = await store.get(segmentObjectKey(prefix, seg.id));
        if (!obj || obj === "not-modified") throw new Error(`segment ${seg.id} missing`);
        keys.push(seg.id);
        blobs.push(new Uint8Array(await obj.arrayBuffer()));
      }
      for (const f of indexFilesOf(manifest.index, levels)) {
        const obj = await store.get(indexObjectKey(prefix, f.id));
        if (!obj || obj === "not-modified") throw new Error(`index file ${f.id} missing`);
        keys.push(`index/${f.id}.sbidx`);
        blobs.push(new Uint8Array(await obj.arrayBuffer()));
      }
      const manifestJson = executorManifestJson(wasm, {
        segments: segments.all,
        index: manifest.index,
        levels,
        flushedSeq: manifest.flushedSeq,
        schemaVersion: manifest.schemaVersion,
      });
      const report = JSON.parse(
        wasm.checkIndexInvariants(JSON.stringify(SCHEMA), manifestJson, true, JSON.stringify(keys), blobs),
      );
      return Response.json({
        ok: true,
        report,
        headSeq: seq.manifest.headSeq,
        flushedSeq: seq.manifest.flushedSeq,
        segments: seq.manifest.segments.length,
        counters: this.counters,
      });
    }
    if (url.pathname === "/ctrl/state" && request.method === "GET") {
      const seq = await this.getSequencer(request);
      const walRows = this.ctx.storage.sql
        .exec<{ c: number }>("SELECT COUNT(*) as c FROM sb_wal")
        .toArray()[0]?.c ?? 0;
      return Response.json({
        headSeq: seq.manifest.headSeq,
        flushedSeq: seq.manifest.flushedSeq,
        generation: seq.manifest.generation,
        segments: seq.manifest.segments.length,
        walRows,
        hasCheckpoint: this.loadCheckpoint() !== null,
        counters: this.counters,
      });
    }

    const seq = await this.getSequencer(request);

    if (url.pathname === "/commit" && request.method === "POST") {
      const entry = decodeWire<CommitBatchEntry>(new Uint8Array(await request.arrayBuffer()));
      const batch = await seq.commitBatch(entry);
      return new Response(encodeWire(batch), { headers: { "content-type": SYNCBASE_BINARY_MIME } });
    }
    if (url.pathname === "/commit-multi" && request.method === "POST") {
      const entries = decodeWire<CommitBatchEntry[]>(new Uint8Array(await request.arrayBuffer()));
      const batch = await seq.commitMultiUserBatch(entries);
      return new Response(encodeWire(batch), { headers: { "content-type": SYNCBASE_BINARY_MIME } });
    }
    if (url.pathname === "/head") return Response.json(await seq.getHeadSeq());
    if (url.pathname === "/delta" && request.method === "POST") {
      const body = (await request.json()) as { afterSeq: number; syncGroups: string[]; options?: import("@syncbase/client").DeltaOptions };
      const batch = await seq.readDelta(body.afterSeq, body.syncGroups, body.options);
      return new Response(encodeWire(batch), { headers: { "content-type": SYNCBASE_BINARY_MIME } });
    }
    if (url.pathname === "/hot-rows" && request.method === "POST") {
      const body = (await request.json()) as { syncGroups: string[]; model?: string };
      const rows = await seq.readHotRows(body.syncGroups, body.model);
      return new Response(encodeWire(rows), { headers: { "content-type": SYNCBASE_BINARY_MIME } });
    }
    if (url.pathname === "/tail" && request.method === "POST") {
      const body = (await request.json()) as { model: string };
      const tail = await seq.readTail(body.model);
      return new Response(encodeWire(tail), { headers: { "content-type": SYNCBASE_BINARY_MIME } });
    }

    return new Response("Not Found", { status: 404 });
  }
}

export class TestFanoutDO {
  private fanout: WorkspaceFanout | null = null;
  private workspaceId = "ws-default";
  private attachmentLimitBytes = 0;
  private wrappedSockets = new WeakMap<HibernatableWebSocket, HibernatableWebSocket>();

  constructor(
    private readonly ctx: DoCtx,
    private readonly env: Env,
  ) {}

  private loadConfig(req?: Request): { wsId: string; attachmentLimitBytes: number } {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS fanout_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    const fromHeader = req?.headers.get(WS_HEADER);
    if (fromHeader) {
      sql.exec("INSERT OR REPLACE INTO fanout_meta (k, v) VALUES ('ws', ?)", fromHeader);
      this.workspaceId = fromHeader;
    } else {
      const row = sql.exec<{ v: string }>("SELECT v FROM fanout_meta WHERE k = 'ws'").toArray()[0];
      if (row) this.workspaceId = row.v;
    }
    const limRow = sql.exec<{ v: string }>("SELECT v FROM fanout_meta WHERE k = 'att_limit'").toArray()[0];
    this.attachmentLimitBytes = limRow ? Number(limRow.v) : 0;
    return { wsId: this.workspaceId, attachmentLimitBytes: this.attachmentLimitBytes };
  }

  private wrapSocket(ws: HibernatableWebSocket): HibernatableWebSocket {
    if (this.attachmentLimitBytes <= 0) return ws;
    let w = this.wrappedSockets.get(ws);
    if (!w) {
      w = wrapWithAttachmentLimit(ws, this.attachmentLimitBytes);
      this.wrappedSockets.set(ws, w);
    }
    return w;
  }

  private getFanout(req?: Request): WorkspaceFanout {
    const { wsId } = this.loadConfig(req);
    if (this.fanout) return this.fanout;
    const seqStub = this.env.SEQUENCER.get(this.env.SEQUENCER.idFromName(wsId));
    const wrappedCtx: DurableObjectStateLike = {
      storage: this.ctx.storage,
      waitUntil: (p) => this.ctx.waitUntil(p),
      acceptWebSocket: (ws, tags) => this.ctx.acceptWebSocket(ws, tags),
      getWebSockets: (tag) => this.ctx.getWebSockets(tag).map((s) => this.wrapSocket(s)),
    };
    this.fanout = new WorkspaceFanout(
      wrappedCtx,
      {
        getHeadSeq: async () => {
          const res = await seqStub.fetch("https://seq/head", { headers: { [WS_HEADER]: wsId } });
          if (!res.ok) throw new Error("owner unavailable");
          return await res.json() as { headSeq: number };
        },
        commitBatch: async (entry) => {
          const res = await seqStub.fetch("https://seq/commit", {
            method: "POST",
            headers: { "content-type": SYNCBASE_BINARY_MIME, [WS_HEADER]: wsId },
            body: encodeWire(entry),
          });
          return decodeWire<ServerBatch>(new Uint8Array(await res.arrayBuffer()));
        },
        commitMultiUserBatch: async (entries) => {
          const res = await seqStub.fetch("https://seq/commit-multi", {
            method: "POST",
            headers: { "content-type": SYNCBASE_BINARY_MIME, [WS_HEADER]: wsId },
            body: encodeWire(entries),
          });
          return decodeWire<ServerBatch>(new Uint8Array(await res.arrayBuffer()));
        },
      },
      { schema: SCHEMA, wasm: getWasm() },
    );
    return this.fanout;
  }

  async webSocketMessage(ws: HibernatableWebSocket, message: string | ArrayBuffer): Promise<void> {
    const fanout = this.getFanout();
    await fanout.onWebSocketMessage(this.wrapSocket(ws), message);
  }

  async webSocketClose(ws: HibernatableWebSocket): Promise<void> {
    const fanout = this.getFanout();
    fanout.onWebSocketClose(this.wrapSocket(ws));
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/ctrl/attachment-limit" && request.method === "POST") {
      const { maxBytes } = (await request.json()) as { maxBytes: number };
      this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS fanout_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
      this.ctx.storage.sql.exec(
        "INSERT OR REPLACE INTO fanout_meta (k, v) VALUES ('att_limit', ?)",
        String(maxBytes),
      );
      this.attachmentLimitBytes = maxBytes;
      return Response.json({ ok: true, maxBytes });
    }
    if (url.pathname === "/ctrl/hibernate" && request.method === "POST") {
      // Simulate Cloudflare DO hibernation: clear JS heap instance + socket wrappers,
      // preserving accepted WebSockets and DO SQLite (`sb_ws_attachments`).
      this.fanout = null;
      this.wrappedSockets = new WeakMap();
      return Response.json({ ok: true, sockets: this.ctx.getWebSockets().length });
    }
    if (url.pathname === "/ctrl/overflow-rows" && request.method === "GET") {
      const sql = this.ctx.storage.sql;
      const exists =
        sql
          .exec<{ name: string }>(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'sb_ws_attachments'",
          )
          .toArray().length > 0;
      const count = exists
        ? (sql.exec<{ c: number }>("SELECT COUNT(*) as c FROM sb_ws_attachments").toArray()[0]?.c ?? 0)
        : 0;
      return Response.json({ count, sockets: this.ctx.getWebSockets().length });
    }
    if (url.pathname === "/ctrl/revoke" && request.method === "POST") {
      const { userId, removedGroups } = (await request.json()) as {
        userId: string;
        removedGroups: string[];
      };
      const fanout = this.getFanout(request);
      const notified = await fanout.revokeSyncGroups(userId, removedGroups);
      return Response.json({ notified });
    }
    if (url.pathname === "/broadcast" && request.method === "POST") {
      const fanout = this.getFanout(request);
      const { batch, hashes, evictions } = decodeWire<{
        batch: ServerBatch;
        hashes: Record<number, number[]>;
        evictions?: Record<number, RowEviction[]>;
      }>(new Uint8Array(await request.arrayBuffer()));
      await fanout.broadcastDelta(batch, hashes, evictions);
      return new Response("ok");
    }
    if (url.pathname === "/ws") {
      const fanout = this.getFanout(request);
      const userId = url.searchParams.get("userId") ?? "alice";
      const clientId = url.searchParams.get("clientId") ?? crypto.randomUUID();
      const syncGroups = (url.searchParams.get("groups") ?? "team:eng")
        .split(",")
        .filter((s) => s.length > 0);
      const pair = new (globalThis as any).WebSocketPair();
      const client = pair[0] as HibernatableWebSocket;
      const server = pair[1] as HibernatableWebSocket;
      this.ctx.acceptWebSocket(server);
      const wrapped = this.wrapSocket(server);
      // Use acceptClient without re-calling acceptWebSocket (already accepted above).
      const prevAccept = (fanout as any)._ctx.acceptWebSocket;
      (fanout as any)._ctx.acceptWebSocket = undefined;
      try {
        fanout.acceptClient(wrapped, {
          clientId,
          userId,
          syncGroups,
          subscriptions: [],
        });
      } finally {
        (fanout as any)._ctx.acceptWebSocket = prevAccept;
      }
      return new Response(null, { status: 101, webSocket: client } as any);
    }

    return new Response("Not Found", { status: 404 });
  }
}

// Track edge cache misses reaching R2 inside the stateless Worker isolate.
const edgeStats = { r2Gets: 0, r2RangeGets: 0 };

/**
 * Durable Object reader exercising real DO SQLite `SqlPageCache` + `EdgeIndexCaches`
 * across R2 reads, concurrent `fill()` calls, compaction root swaps, and DO evictions.
 */
export class TestReaderDO {
  private pages: SqlPageCache | null = null;
  private caches: EdgeIndexCaches | null = null;
  private worker: ReturnType<typeof createSyncbaseWorker<Env>> | null = null;
  private r2Gets = 0;
  private r2RangeGets = 0;
  private lastObjects: EdgeRootObject[] = [];
  private lastPrefix = "";

  constructor(
    private readonly ctx: DoCtx,
    private readonly env: Env,
  ) {}

  private ensureInit(): void {
    if (this.worker && this.pages && this.caches) return;
    const wasm = getWasm();
    const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });
    const pages = new SqlPageCache(this.ctx.storage.sql, { pageBytes: 4096, maxBytes: 8 * 1024 * 1024 });
    const caches = new EdgeIndexCaches({
      levels: new MemoryLevelsManifestCache(),
      rootMaxAgeMs: 0,
      onRoot: (prefix, objects) => {
        this.lastPrefix = prefix;
        this.lastObjects = objects.slice();
        pages.setObjects(prefix, new Map(objects.map((o) => [o.key, o.byteSize])));
      },
    });
    const countingBucket: R2BucketLike = {
      get: async (key, options) => {
        this.r2Gets++;
        if (options?.range) this.r2RangeGets++;
        return this.env.SEGMENTS.get(key, options);
      },
      put: (k, v, o) => this.env.SEGMENTS.put(k, v, o),
      delete: (k) => this.env.SEGMENTS.delete(k),
    };
    const pagedBucket = pages.through(countingBucket);
    this.pages = pages;
    this.caches = caches;
    this.worker = createSyncbaseWorker<Env>({
      schema: SCHEMA,
      segmentCodec: codec,
      indexCaches: caches,
      edgeCacheCallsPerRequest: 0,
      authenticate: async (request) => {
        const url = new URL(request.url);
        const workspaceId = request.headers.get("x-sb-ws") ?? url.searchParams.get("ws") ?? "ws-default";
        const userId = request.headers.get("x-sb-user") ?? url.searchParams.get("userId") ?? "alice";
        const rawGroups = request.headers.get("x-sb-groups") ?? url.searchParams.get("groups") ?? "team:eng";
        return { userId, workspaceId, syncGroups: rawGroups.split(",").filter((s) => s.length > 0) };
      },
      getR2: () => pagedBucket,
      getSequencer: (env, wsId) => {
        const stub = env.SEQUENCER.get(env.SEQUENCER.idFromName(wsId));
        return {
          commitBatch: async (entry) => {
            const res = await stub.fetch("https://seq/commit", {
              method: "POST",
              headers: { "content-type": SYNCBASE_BINARY_MIME, [WS_HEADER]: wsId },
              body: encodeWire(entry),
            });
            return decodeWire<ServerBatch>(new Uint8Array(await res.arrayBuffer()));
          },
          readDelta: async (afterSeq, syncGroups, options) => {
            const res = await stub.fetch("https://seq/delta", {
              method: "POST",
              headers: { "content-type": "application/json", [WS_HEADER]: wsId },
              body: JSON.stringify({ afterSeq, syncGroups, options }),
            });
            return decodeWire<ServerBatch>(new Uint8Array(await res.arrayBuffer()));
          },
          readHotRows: async (syncGroups, model) => {
            const res = await stub.fetch("https://seq/hot-rows", {
              method: "POST",
              headers: { "content-type": "application/json", [WS_HEADER]: wsId },
              body: JSON.stringify({ syncGroups, model }),
            });
            return decodeWire<Array<{ key: RowKey; row: RowState }>>(new Uint8Array(await res.arrayBuffer()));
          },
          readTail: async (model) => {
            const res = await stub.fetch("https://seq/tail", {
              method: "POST",
              headers: { "content-type": "application/json", [WS_HEADER]: wsId },
              body: JSON.stringify({ model }),
            });
            return decodeWire<Record<string, TailSnapshot>>(new Uint8Array(await res.arrayBuffer()));
          },
        };
      },
      upgradeToFanout: async () => new Response("Reader DO does not upgrade WebSockets", { status: 405 }),
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/ctrl/evict" && request.method === "POST") {
      // Simulate full DO isolate eviction: drop JS state AND WASM decoded read caches,
      // while preserving DO SQLite `sb_pages`!
      setDecodedCacheBytes(getWasm() as unknown as SyncbaseIndexWasm, 0);
      this.pages = null;
      this.caches = null;
      this.worker = null;
      return Response.json({ evicted: true });
    }
    this.ensureInit();
    if (url.pathname === "/ctrl/fill" && request.method === "POST") {
      const ranges: ObjectRange[] = this.lastObjects.map((o) => ({ key: o.key, offset: 0, length: o.byteSize }));
      // Exercise concurrent overlapping fills against real DO SQLite UNIQUE(k, p)
      const [a, b] = await Promise.all([
        this.pages!.fill(this.env.SEGMENTS, ranges, { budgetBytes: 4 * 1024 * 1024, concurrency: 2 }),
        this.pages!.fill(this.env.SEGMENTS, ranges, { budgetBytes: 4 * 1024 * 1024, concurrency: 2 }),
      ]);
      return Response.json({
        a,
        b,
        byteSize: this.pages!.byteSize,
        objectCount: this.pages!.objects.size,
        prefix: this.lastPrefix,
      });
    }
    if (url.pathname === "/ctrl/stats") {
      const sqlBytes = Number(
        this.ctx.storage.sql
          .exec<{ b: number }>("SELECT COALESCE(SUM(n), 0) AS b FROM sb_pages")
          .toArray()[0]?.b ?? 0,
      );
      return Response.json({
        hits: this.pages!.hits,
        misses: this.pages!.misses,
        byteSize: this.pages!.byteSize,
        sqlBytes,
        objectCount: this.pages!.objects.size,
        r2Gets: this.r2Gets,
        r2RangeGets: this.r2RangeGets,
      });
    }
    if (url.pathname === "/ctrl/reset-stats" && request.method === "POST") {
      this.r2Gets = 0;
      this.r2RangeGets = 0;
      this.pages!.hits = 0;
      this.pages!.misses = 0;
      return Response.json({ ok: true });
    }
    return this.worker!.fetch(request, this.env);
  }
}

function countingEdgeR2(bucket: R2BucketLike): R2BucketLike {
  return {
    async get(key, options) {
      edgeStats.r2Gets++;
      if (options?.range) edgeStats.r2RangeGets++;
      return bucket.get(key, options);
    },
    put: (k, v, o) => bucket.put(k, v, o),
    delete: (k) => bucket.delete(k),
  };
}

let workerHandler: ReturnType<typeof createSyncbaseWorker<Env>> | null = null;

function getWorker(): ReturnType<typeof createSyncbaseWorker<Env>> {
  if (workerHandler) return workerHandler;
  const wasm = getWasm();
  const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });
  workerHandler = createSyncbaseWorker<Env>({
    schema: SCHEMA,
    segmentCodec: codec,
    maxFileBytes: 1024,
    getFileSigningSecret: () => "workerd-test",
    authenticate: async (request) => {
      const url = new URL(request.url);
      const workspaceId = request.headers.get("x-sb-ws") ?? url.searchParams.get("ws") ?? "ws-default";
      const userId = request.headers.get("x-sb-user") ?? url.searchParams.get("userId") ?? "alice";
      const rawGroups = request.headers.get("x-sb-groups") ?? url.searchParams.get("groups") ?? "team:eng";
      const syncGroups = rawGroups.split(",").filter((s) => s.length > 0);
      return { userId, workspaceId, syncGroups };
    },
    getR2: (env) => createEdgeCachedR2(countingEdgeR2(env.SEGMENTS)),
    getSequencer: (env, wsId) => {
      const stub = env.SEQUENCER.get(env.SEQUENCER.idFromName(wsId));
      return {
        commitBatch: async (entry) => {
          const res = await stub.fetch("https://seq/commit", {
            method: "POST",
            headers: { "content-type": SYNCBASE_BINARY_MIME, [WS_HEADER]: wsId },
            body: encodeWire(entry),
          });
          return decodeWire<ServerBatch>(new Uint8Array(await res.arrayBuffer()));
        },
        readDelta: async (afterSeq, syncGroups, options) => {
          const res = await stub.fetch("https://seq/delta", {
            method: "POST",
            headers: { "content-type": "application/json", [WS_HEADER]: wsId },
            body: JSON.stringify({ afterSeq, syncGroups, options }),
          });
          return decodeWire<ServerBatch>(new Uint8Array(await res.arrayBuffer()));
        },
        readHotRows: async (syncGroups, model) => {
          const res = await stub.fetch("https://seq/hot-rows", {
            method: "POST",
            headers: { "content-type": "application/json", [WS_HEADER]: wsId },
            body: JSON.stringify({ syncGroups, model }),
          });
          return decodeWire<Array<{ key: RowKey; row: RowState }>>(
            new Uint8Array(await res.arrayBuffer()),
          );
        },
        readTail: async (model) => {
          const res = await stub.fetch("https://seq/tail", {
            method: "POST",
            headers: { "content-type": "application/json", [WS_HEADER]: wsId },
            body: JSON.stringify({ model }),
          });
          return decodeWire<Record<string, TailSnapshot>>(new Uint8Array(await res.arrayBuffer()));
        },
      };
    },
    upgradeToFanout: (request, env, auth) => {
      const stub = env.FANOUT.get(env.FANOUT.idFromName(auth.workspaceId));
      const url = new URL(request.url);
      url.pathname = "/ws";
      url.searchParams.set("userId", auth.userId);
      url.searchParams.set("groups", auth.syncGroups.join(","));
      const nextHeaders = new Headers(request.headers);
      nextHeaders.set(WS_HEADER, auth.workspaceId);
      return stub.fetch(new Request(url.toString(), { headers: nextHeaders }));
    },
  });
  return workerHandler;
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const wsId = request.headers.get("x-sb-ws") ?? url.searchParams.get("ws") ?? "ws-default";

    if (url.pathname === "/ctrl/edge-stats") {
      return Response.json(edgeStats);
    }
    if (url.pathname === "/ctrl/edge-stats/reset" && request.method === "POST") {
      edgeStats.r2Gets = 0;
      edgeStats.r2RangeGets = 0;
      return Response.json({ ok: true });
    }
    if (url.pathname.startsWith("/ctrl/seq/")) {
      const stub = env.SEQUENCER.get(env.SEQUENCER.idFromName(wsId));
      const nextUrl = new URL(request.url);
      nextUrl.pathname = "/ctrl/" + url.pathname.slice("/ctrl/seq/".length);
      const headers = new Headers(request.headers);
      headers.set(WS_HEADER, wsId);
      return stub.fetch(
        new Request(nextUrl.toString(), {
          method: request.method,
          headers,
          body: request.method === "GET" ? undefined : await request.arrayBuffer(),
        }),
      );
    }
    if (url.pathname.startsWith("/ctrl/fanout/")) {
      const stub = env.FANOUT.get(env.FANOUT.idFromName(wsId));
      const nextUrl = new URL(request.url);
      nextUrl.pathname = "/ctrl/" + url.pathname.slice("/ctrl/fanout/".length);
      const headers = new Headers(request.headers);
      headers.set(WS_HEADER, wsId);
      return stub.fetch(
        new Request(nextUrl.toString(), {
          method: request.method,
          headers,
          body: request.method === "GET" ? undefined : await request.arrayBuffer(),
        }),
      );
    }
    if (url.pathname.startsWith("/reader/")) {
      const stub = env.READER.get(env.READER.idFromName(wsId));
      const nextUrl = new URL(request.url);
      nextUrl.pathname = "/" + url.pathname.slice("/reader/".length);
      const headers = new Headers(request.headers);
      headers.set(WS_HEADER, wsId);
      return stub.fetch(
        new Request(nextUrl.toString(), {
          method: request.method,
          headers,
          body: request.method === "GET" ? undefined : await request.arrayBuffer(),
        }),
      );
    }
    if (url.pathname === "/ctrl/r2-keys") {
      const list = await env.SEGMENTS.list({ prefix: `workspaces/${wsId}/` });
      return Response.json({ keys: list.objects.map((o) => o.key) });
    }

    return getWorker().fetch(request, env);
  },
};
