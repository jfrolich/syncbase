import { buildSchemaDescriptor, type DeltaOptions, type ServerBatch } from "@syncbase/client";
import {
  createSyncbaseWorker, createWasmSegmentCodec, ScopedSyncRoom, WorkspaceFanout, WorkspaceSequencer,
  type AuthenticatedUser, type CommitBatchEntry, type DurableObjectStateLike, type FanoutTarget,
  type HibernatableWebSocket, type R2BucketLike, type ScopeAcl, type ScopedRoomClient,
  type SequencerRpcClient, type SequencerWorkerClient, type SocketAttachment, type SyncbaseApp,
  type SyncbaseServerWasmModule, type SyncbaseWorkerConfig, type WorkspaceCommand, type OutboxFilter,
} from "@syncbase/runtime";

interface State extends DurableObjectStateLike {
  id: { name?: string };
  storage: DurableObjectStateLike["storage"] & { transactionSync<T>(fn: () => T): T; deleteAlarm?(): Promise<void> };
  blockConcurrencyWhile?<T>(fn: () => Promise<T>): Promise<T>;
  abort?(message: string): void;
  waitUntil(task: Promise<unknown>): void;
}

type Source = WorkspaceSequencer | ScopedSyncRoom;
type Operations = Pick<WorkspaceSequencer["outboxRunner"], "listOutbox" | "replayDeadLetter" | "purgeDeadLetter"> & { alarm(): Promise<void> };

// Bound the application callbacks inside the room's drain so a timeout releases it for retries.
async function projectionDeadline<T>(result: T | Promise<T>) {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([result, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error("search projection timeout")), 10000);
    })]);
  } finally { clearTimeout(timer); }
}

/** All alarm writes, including idle deletion, join this queue. Only the writer computes the deadline. */
class SourceAlarm {
  private queue = Promise.resolve();
  private maintenance = Infinity;
  private inFlightAdmissions = 0;
  private source?: Source;
  constructor(private ctx: State) {}

  boot(open: () => Source) {
    if (!this.ctx.blockConcurrencyWhile) { this.source = open(); return; }
    this.ctx.blockConcurrencyWhile(async () => {
      const pending = await this.ctx.storage.getAlarm?.() ?? Infinity;
      this.maintenance = Math.min(pending, Date.now() + 60000);
      await this.arm(pending);
      this.source = open();
      await this.source.ensureInitialized();
      await this.arm(pending);
    });
  }

  /** Leaves an alarm `pending` for the same time alone: setting the one that woke this object makes it fire twice. */
  private arm(pending?: number) {
    return this.queue = this.queue.then(async () => {
      const runner = this.source?.outboxRunner;
      const owner = this.source instanceof ScopedSyncRoom ? this.source.sequencer : this.source;
      const active = this.inFlightAdmissions > 0 || runner?.hasActiveOrDueWork();
      // SQLite may already contain work the failed owner never adopted. Keep
      // a wake for its replacement even when the stopped runner looks idle.
      const at = Math.min(owner?.walBroken ? Date.now() + 1000 : Infinity,
        active ? Date.now() + 60000 : Infinity, runner?.nextWakeAt() ?? Infinity, this.maintenance);
      if (at === pending) return;
      try {
        if (Number.isFinite(at)) await this.ctx.storage.setAlarm?.(at);
        else await this.ctx.storage.deleteAlarm?.();
      } catch (error) {
        console.error("Alarm update failed", error);
        this.ctx.abort?.("Alarm update failed");
        throw error;
      }
      if (owner?.walBroken) this.ctx.abort?.("Reload committed SQLite state");
    });
  }

  schedule = (at: number) => {
    this.maintenance = Math.min(this.maintenance, at);
    return this.arm();
  };
  admit = async <T>(run: () => Promise<T>) => {
    this.inFlightAdmissions++;
    try {
      await this.arm();
      return await run();
    } finally {
      this.inFlightAdmissions--;
      await this.arm();
    }
  };
  host = { manualStart: true, admit: this.admit, changed: () => this.ctx.waitUntil(this.arm()) };

  private dispatch(run: () => Promise<unknown>) {
    this.ctx.waitUntil(this.admit(run).catch(async err => {
      console.error("Source alarm task failed", err);
      await this.schedule(Date.now() + 1000);
    }));
  }

  async alarm() {
    const source = this.source!;
    this.maintenance = Infinity;
    await this.admit(async () => {
      await source.ensureInitialized();
      if (source instanceof ScopedSyncRoom && await source.isDeleted()) {
        this.dispatch(() => source.onAlarm());
        return;
      }
      const seq = source instanceof ScopedSyncRoom ? source.sequencer : source;
      this.dispatch(() => source.outboxRunner.wake());
      this.dispatch(() => seq.onAlarm());
      if (source instanceof ScopedSyncRoom) this.dispatch(() => source.flushSearchProjection());
    });
  }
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
  /**
   * End what a user's open connections may still see and write, in the workspace and its rooms:
   * `syncGroups`, or everything without it. Call it after `authenticate` refuses the user (or no
   * longer gives those groups), or their client connects again with the token it has.
   */
  revokeAccess(env: E, access: { workspaceId: string; userId: string; syncGroups?: string[] }): Promise<void>;
}
export interface CloudflareBindings {
  SYNCBASE_R2: R2BucketLike;
  SEQUENCER: Namespace<SequencerWorkerClient & SequencerRpcClient & Operations & Pick<WorkspaceSequencer, "commitProjection"> & { compact(): Promise<void> }>;
  FANOUT: Namespace<Upgrade & FanoutTarget & { submitMutations(entry: CommitBatchEntry): Promise<ServerBatch>;
    noteRoom(userId: string, scopeKey: string, expiresAt?: number): void | Promise<void>;
    revokeUser(userId: string, removedGroups?: string[]): Promise<void> }>;
  SCOPED_ROOM?: Namespace<Upgrade & ScopedRoomClient & Operations & Pick<ScopedSyncRoom, "revokeUser">>;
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
  headers.set("x-sb-attachment", encodeURIComponent(JSON.stringify({ userId: auth.userId, syncGroups: auth.syncGroups, expiresAt: auth.expiresAt,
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
  function source(ctx: State, env: Env, workspaceId: string, alarm: SourceAlarm) {
    const { storage } = ctx;
    return { ...app, schema, segmentCodec, workspaceId, r2: env.SYNCBASE_R2,
      outboxHost: alarm.host, scheduleAlarm: alarm.schedule, flushMode: "alarm" as const,
      sql: { exec: storage.sql.exec.bind(storage.sql), transactionSync: storage.transactionSync.bind(storage) },
      waitUntil: ctx.waitUntil.bind(ctx) };
  }
  class SequencerDO extends options.DurableObject {
    #seq!: WorkspaceSequencer;
    readonly #alarm: SourceAlarm;
    constructor(ctx: State, env: Env) {
      super(ctx, env);
      this.#alarm = new SourceAlarm(ctx);
      this.#alarm.boot(() => {
        const id = identity(ctx);
        return this.#seq = new WorkspaceSequencer({ ...source(ctx, env, id, this.#alarm), fanoutMode: "background",
          fanoutTargets: [{ broadcastDelta: (...args) => env.FANOUT.getByName(id).broadcastDelta(...args) }] });
      });
    }
    alarm() { return this.#alarm.alarm(); }
    commitProjection(key: string, command: WorkspaceCommand) { return this.#seq.commitProjection(key, command); }
    listOutbox(filter: OutboxFilter, principal?: unknown) { return this.#seq.outboxRunner.listOutbox(filter, principal); }
    replayDeadLetter(...args: Parameters<Operations["replayDeadLetter"]>) { return this.#seq.outboxRunner.replayDeadLetter(...args); }
    purgeDeadLetter(...args: Parameters<Operations["purgeDeadLetter"]>) { return this.#seq.outboxRunner.purgeDeadLetter(...args); }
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
    readonly #sql: State["storage"]["sql"];
    readonly #room: (scopeKey: string) => Pick<ScopedSyncRoom, "revokeUser">;
    constructor(ctx: State, env: Env) {
      super(ctx, env);
      const id = identity(ctx);
      this.#sql = ctx.storage.sql;
      this.#sql.exec("CREATE TABLE IF NOT EXISTS sb_user_rooms (user_id TEXT, scope_key TEXT, expires_at INTEGER, PRIMARY KEY (user_id, scope_key))");
      this.#room = key => env.SCOPED_ROOM!.getByName(JSON.stringify([id, key]));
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
    /** A room is an object of its own: `revokeUser` finds the ones a user may be connected to here. */
    noteRoom(userId: string, scopeKey: string, expiresAt?: number) {
      this.#sql.exec("DELETE FROM sb_user_rooms WHERE expires_at <= ?", Date.now());
      this.#sql.exec("INSERT OR REPLACE INTO sb_user_rooms VALUES (?, ?, ?)", userId, scopeKey, expiresAt ?? null);
    }
    async revokeUser(userId: string, removedGroups?: string[]) {
      if (removedGroups) await this.#fanout.revokeSyncGroups(userId, removedGroups);
      else this.#fanout.disconnectUser(userId);
      const rooms = this.#sql.exec<{ scope_key: string }>("SELECT scope_key FROM sb_user_rooms WHERE user_id = ?", userId).toArray();
      await Promise.all(rooms.map(r => this.#room(r.scope_key).revokeUser(userId, removedGroups)));
      if (!removedGroups) this.#sql.exec("DELETE FROM sb_user_rooms WHERE user_id = ?", userId);
    }
  }
  class ScopedRoomDO extends options.DurableObject {
    #room!: ScopedSyncRoom;
    readonly #alarm: SourceAlarm;
    constructor(ctx: State, env: Env) {
      super(ctx, env);
      this.#alarm = new SourceAlarm(ctx);
      this.#alarm.boot(() => {
        const [id, scopeKey]: [string, string] = JSON.parse(identity(ctx));
        const search = app.searchProjection;
        return this.#room = new ScopedSyncRoom({ ...source(ctx, env, id, this.#alarm), ctx, scopeKey, acl: { aclSeq: -1, syncGroups: [] },
          searchProjection: search && { ...search, projector: input => projectionDeadline(search.projector(input)),
            sink: { emit: event => projectionDeadline(search.sink.emit(event)) } },
          outboxHost: { ...this.#alarm.host, workspaceCommand: (key, cmd) => env.SEQUENCER.getByName(id).commitProjection(key, cmd) } });
      });
    }
    listOutbox(filter: OutboxFilter, principal?: unknown) { return this.#room.outboxRunner.listOutbox(filter, principal); }
    replayDeadLetter(...args: Parameters<Operations["replayDeadLetter"]>) { return this.#room.outboxRunner.replayDeadLetter(...args); }
    purgeDeadLetter(...args: Parameters<Operations["purgeDeadLetter"]>) { return this.#room.outboxRunner.purgeDeadLetter(...args); }
    fetch(request: Request) { return accept(request, this.#room); }
    webSocketMessage(ws: HibernatableWebSocket, msg: string | ArrayBuffer) { return this.#room.onWebSocketMessage(ws, msg); }
    webSocketClose(ws: HibernatableWebSocket) { this.#room.onWebSocketClose(ws); }
    alarm() { return this.#alarm.alarm(); }
    isDeleted() { return this.#room.isDeleted(); }
    revokeUser(userId: string, removedGroups?: string[]) { return this.#room.revokeUser(userId, removedGroups); }
    updateScopeAcl(acl: ScopeAcl) { return this.#alarm.admit(() => this.#room.updateScopeAcl(acl)); }
    getHeadSeq() { return this.#room.getHeadSeq(); }
    submitMutations(entry: CommitBatchEntry) { return this.#room.submitMutations(entry); }
    remoteJob(...args: Parameters<ScopedSyncRoom["remoteJob"]>) { return this.#alarm.admit(() => this.#room.remoteJob(...args)); }
    readScopeHotRows(model?: string) { return this.#room.readScopeHotRows(model); }
    readScopeDelta(after: number, opts?: DeltaOptions) { return this.#room.readScopeDelta(after, opts); }
    readScopeTail(model: string) { return this.#room.readScopeTail(model); }
    destroyScope(grace?: number) { return this.#alarm.admit(async () => {
      const result = await this.#room.destroyScope(grace);
      await this.#alarm.schedule(Date.now());
      return result;
    }); }
    finishDeletion() { return this.#alarm.admit(() => this.#room.finishDeletion()); }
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
          return { getHeadSeq: groups => seq.getHeadSeq!(groups), commitBatch: entry => seq.commitBatch(entry), readHotRows: (...args) => seq.readHotRows(...args),
            readDelta: (...args) => seq.readDelta(...args), readTail: (...args) => seq.readTail(...args),
            getMigrationStatus: () => seq.getMigrationStatus!() };
        },
        getFanout: (e, id) => ({ submitMutations: entry => e.FANOUT.getByName(id).submitMutations(entry) }),
        upgradeToFanout: (req, e, auth) => upgrade(e.FANOUT.getByName(auth.workspaceId), req, auth),
        getScopeRoom: env.SCOPED_ROOM && ((e, id, key) => e.SCOPED_ROOM!.getByName(JSON.stringify([id, key]))),
        upgradeToScope: async (req, e, auth, key, _, readOnly) => {
          await e.FANOUT.getByName(auth.workspaceId).noteRoom(auth.userId, key, auth.expiresAt);
          return upgrade(e.SCOPED_ROOM!.getByName(JSON.stringify([auth.workspaceId, key])), req, auth, readOnly);
        },
      });
      return worker.fetch(request, env);
    },
    revokeAccess: (env: Env, { workspaceId, userId, syncGroups }) => env.FANOUT.getByName(workspaceId).revokeUser(userId, syncGroups),
    async scheduled(_event: unknown, env: Env) {
      for (const name of (env.COMPACT_WORKSPACES ?? "").split(",").map(s => s.trim()).filter(Boolean)) {
        await env.SEQUENCER.getByName(name).compact();
      }
    },
  };
}
