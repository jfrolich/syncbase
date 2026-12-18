import { buildSchemaDescriptor, type DeltaOptions, type ServerBatch } from "@syncbase/client";
import {
  createSyncbaseWorker, createWasmSegmentCodec, ScopedSyncRoom, WorkspaceFanout, WorkspaceSequencer,
  type AuthenticatedUser, type CommitBatchEntry, type DurableObjectStateLike, type FanoutTarget,
  type HibernatableWebSocket, type R2BucketLike, type ScopeAcl, type ScopedRoomClient,
  type SequencerRpcClient, type SequencerWorkerClient, type SocketAttachment, type SyncbaseApp,
  type SyncbaseServerWasmModule, type SyncbaseWorkerConfig,
} from "@syncbase/runtime";

interface State extends DurableObjectStateLike {
  id: { name?: string };
  storage: DurableObjectStateLike["storage"] & { transactionSync<T>(fn: () => T): T };
  waitUntil(task: Promise<unknown>): void;
}

interface Namespace<T> { getByName(name: string): T }
interface Upgrade { fetch(request: Request): Promise<Response> }
type ObjectClass<E, K extends "SEQUENCER" | "FANOUT" | "SCOPED_ROOM"> = new (ctx: State, env: E) =>
  ReturnType<NonNullable<CloudflareBindings[K]>["getByName"]>;
export interface CloudflareHost<E> {
  SequencerDO: ObjectClass<E, "SEQUENCER">;
  FanoutDO: ObjectClass<E, "FANOUT">;
  ScopedRoomDO: ObjectClass<E, "SCOPED_ROOM">;
  fetch(request: Request, env: E): Promise<Response>;
  scheduled(event: unknown, env: E): Promise<void>;
}
export interface CloudflareBindings {
  SYNCBASE_R2: R2BucketLike;
  SEQUENCER: Namespace<SequencerWorkerClient & SequencerRpcClient & { compact(): Promise<void> }>;
  FANOUT: Namespace<Upgrade & FanoutTarget & { submitMutations(entry: CommitBatchEntry): Promise<ServerBatch> }>;
  SCOPED_ROOM?: Namespace<Upgrade & ScopedRoomClient>;
  COMPACT_WORKSPACES?: string;
  SYNCBASE_MAX_FILE_BYTES?: string;
}

// A hibernated object can wake from its alarm or a socket without an idFromName call.
function identity(ctx: State): string {
  const sql = ctx.storage.sql;
  sql.exec("CREATE TABLE IF NOT EXISTS sb_identity (id INTEGER PRIMARY KEY, name TEXT NOT NULL)");
  if (ctx.id.name) sql.exec("INSERT OR IGNORE INTO sb_identity VALUES (1, ?)", ctx.id.name);
  const row = sql.exec<{ name: string }>("SELECT name FROM sb_identity WHERE id = 1").toArray()[0];
  if (!row) throw new Error("missing Durable Object name");
  return row.name;
}

function upgrade(stub: Upgrade, request: Request, auth: AuthenticatedUser, readOnly = false) {
  const headers = new Headers(request.headers);
  headers.set("x-sb-attachment", encodeURIComponent(JSON.stringify({ userId: auth.userId, syncGroups: auth.syncGroups,
    clientId: new URL(request.url).searchParams.get("clientId") ?? crypto.randomUUID(), subscriptions: [], readOnly })));
  return stub.fetch(new Request(request, { headers }));
}

async function accept(request: Request, target: Pick<ScopedSyncRoom | WorkspaceFanout, "acceptClient">) {
  const attachment: SocketAttachment = JSON.parse(decodeURIComponent(request.headers.get("x-sb-attachment")!));
  const { WebSocketPair } = globalThis as typeof globalThis & { WebSocketPair: new () => { 0: WebSocket; 1: HibernatableWebSocket } };
  const pair = new WebSocketPair();
  await target.acceptClient(pair[1], attachment);
  return new Response(null, { status: 101, webSocket: pair[0] } as ResponseInit);
}

/** Inject the Workers base class so importing @syncbase/cf also works outside workerd. */
export function createCloudflareSyncbase<Env extends CloudflareBindings>(app: SyncbaseApp, options: {
  DurableObject: new (...args: any[]) => object;
  wasm: SyncbaseServerWasmModule;
  authenticate: SyncbaseWorkerConfig<Env>["authenticate"];
  getFileSigningSecret?: (env: Env) => string;
}): CloudflareHost<Env> {
  const schema = app.schema ?? buildSchemaDescriptor(app.models!);
  const segmentCodec = createWasmSegmentCodec(options.wasm);
  function source(ctx: State, env: Env, workspaceId: string) {
    const { storage } = ctx;
    return { ...app, schema, segmentCodec, workspaceId, r2: env.SYNCBASE_R2,
      sql: { exec: storage.sql.exec.bind(storage.sql), transactionSync: storage.transactionSync.bind(storage) },
      waitUntil: ctx.waitUntil.bind(ctx) };
  }
  class SequencerDO extends options.DurableObject {
    readonly #seq: WorkspaceSequencer;
    constructor(ctx: State, env: Env) {
      super(ctx, env);
      const id = identity(ctx);
      this.#seq = new WorkspaceSequencer({ ...source(ctx, env, id), fanoutMode: "background",
        fanoutTargets: [{ broadcastDelta: (...args) => env.FANOUT.getByName(id).broadcastDelta(...args) }] });
    }
    getHeadSeq() { return this.#seq.getHeadSeq(); }
    commitBatch(entry: CommitBatchEntry) { return this.#seq.commitBatch(entry); }
    commitMultiUserBatch(entries: CommitBatchEntry[]) { return this.#seq.commitMultiUserBatch(entries); }
    readDelta(after: number, groups: string[], opts?: DeltaOptions) { return this.#seq.readDelta(after, groups, opts); }
    async readHotRows(groups: string[], model?: string) {
      await this.#seq.ensureInitialized();
      return this.#seq.readHotRows(groups, model);
    }
    readTail(model: string) { return this.#seq.readTail(model); }
    getMigrationStatus() { return this.#seq.getMigrationStatus(); }
    async compact() { await this.#seq.flushL0ToR2(); await this.#seq.compactLeveled(); }
  }
  class FanoutDO extends options.DurableObject {
    readonly #fanout: WorkspaceFanout;
    constructor(ctx: State, env: Env) {
      super(ctx, env);
      const id = identity(ctx);
      const seq = () => env.SEQUENCER.getByName(id);
      this.#fanout = new WorkspaceFanout(ctx, {
        getHeadSeq: groups => seq().getHeadSeq!(groups),
        commitBatch: e => seq().commitBatch(e), commitMultiUserBatch: entries => seq().commitMultiUserBatch!(entries),
      }, { schemaVersion: app.schemaVersion, minClientSchemaVersion: app.minClientSchemaVersion });
    }
    fetch(request: Request) { return accept(request, this.#fanout); }
    webSocketMessage(ws: HibernatableWebSocket, msg: string | ArrayBuffer) { return this.#fanout.onWebSocketMessage(ws, msg); }
    webSocketClose(ws: HibernatableWebSocket) { this.#fanout.onWebSocketClose(ws); }
    broadcastDelta(...args: Parameters<FanoutTarget["broadcastDelta"]>) { return this.#fanout.broadcastDelta(...args); }
    submitMutations(entry: CommitBatchEntry) { return this.#fanout.submitMutations(entry); }
  }
  class ScopedRoomDO extends options.DurableObject {
    readonly #room: ScopedSyncRoom;
    constructor(ctx: State, env: Env) {
      super(ctx, env);
      const [id, scopeKey]: [string, string] = JSON.parse(identity(ctx));
      this.#room = new ScopedSyncRoom({ ...source(ctx, env, id), ctx, scopeKey, acl: { aclSeq: -1, syncGroups: [] } });
    }
    fetch(request: Request) { return accept(request, this.#room); }
    webSocketMessage(ws: HibernatableWebSocket, msg: string | ArrayBuffer) { return this.#room.onWebSocketMessage(ws, msg); }
    webSocketClose(ws: HibernatableWebSocket) { this.#room.onWebSocketClose(ws); }
    alarm() { return this.#room.onAlarm(); }
    isDeleted() { return this.#room.isDeleted(); }
    updateScopeAcl(acl: ScopeAcl) { return this.#room.updateScopeAcl(acl); }
    submitMutations(entry: CommitBatchEntry) { return this.#room.submitMutations(entry); }
    readScopeHotRows(model?: string) { return this.#room.readScopeHotRows(model); }
    readScopeDelta(after: number, opts?: DeltaOptions) { return this.#room.readScopeDelta(after, opts); }
    readScopeTail(model: string) { return this.#room.readScopeTail(model); }
    destroyScope(grace?: number) { return this.#room.destroyScope(grace); }
    finishDeletion() { return this.#room.finishDeletion(); }
  }
  return { SequencerDO, FanoutDO, ScopedRoomDO,
    async fetch(request: Request, env: Env) {
      if (app.http && !new URL(request.url).pathname.startsWith("/sync/")) {
        const auth = await options.authenticate(request, env);
        return auth ? app.http(request, auth) : new Response("Unauthorized", { status: 401 });
      }
      const worker = createSyncbaseWorker<Env>({ ...app, schema, segmentCodec, authenticate: options.authenticate,
        getR2: e => e.SYNCBASE_R2, getFileSigningSecret: options.getFileSigningSecret,
        maxFileBytes: Number(env.SYNCBASE_MAX_FILE_BYTES ?? 0), hotReadSource: "sequencer",
        getSequencer: (e, id) => {
          const seq = e.SEQUENCER.getByName(id);
          return { commitBatch: entry => seq.commitBatch(entry), readHotRows: (...args) => seq.readHotRows(...args),
            readDelta: (...args) => seq.readDelta(...args), readTail: (...args) => seq.readTail(...args),
            getMigrationStatus: () => seq.getMigrationStatus!() };
        },
        getFanout: (e, id) => ({ submitMutations: entry => e.FANOUT.getByName(id).submitMutations(entry) }),
        upgradeToFanout: (req, e, auth) => upgrade(e.FANOUT.getByName(auth.workspaceId), req, auth),
        getScopeRoom: env.SCOPED_ROOM && ((e, id, key) => e.SCOPED_ROOM!.getByName(JSON.stringify([id, key]))),
        upgradeToScope: (req, e, auth, key, _, readOnly) => upgrade(e.SCOPED_ROOM!.getByName(JSON.stringify([auth.workspaceId, key])), req, auth, readOnly),
      });
      return worker.fetch(request, env);
    },
    async scheduled(_event: unknown, env: Env) {
      for (const name of (env.COMPACT_WORKSPACES ?? "").split(",").map(s => s.trim()).filter(Boolean)) {
        await env.SEQUENCER.getByName(name).compact();
      }
    },
  };
}
