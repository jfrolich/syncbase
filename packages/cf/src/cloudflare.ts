import { buildSchemaDescriptor, type DeltaOptions, type ServerBatch } from "@syncbase/client";
import {
  createSyncbaseWorker, createWasmSegmentCodec, SyncScope, WorkspaceFanout, WorkspaceSequencer,
  type AuthenticatedUser, type CommitBatchEntry, type DurableObjectStateLike, type FanoutTarget,
  type HibernatableWebSocket, type R2BucketLike, type ScopeAcl, type ScopeClient,
  type SequencerRpcClient, type SequencerWorkerClient, type SocketAttachment, type SyncbaseApp,
  type SyncbaseServerWasmModule, type SyncbaseWorkerConfig, type WorkspaceCommand, type OutboxFilter,
} from "@syncbase/runtime";

interface State extends DurableObjectStateLike {
  id: { name?: string };
  storage: DurableObjectStateLike["storage"] & Partial<ScopeStorage> & { transactionSync<T>(fn: () => T): T; deleteAlarm?(): Promise<void> };
  blockConcurrencyWhile?<T>(fn: () => Promise<T>): Promise<T>;
  abort?(message: string): void;
  waitUntil(task: Promise<unknown>): void;
}

/** The key-value storage of a Durable Object. Values can be anything that can be cloned, up to 2 MB. */
export interface ScopeStorage {
  get<T = unknown>(key: string): Promise<T | undefined>;
  put<T>(key: string, value: T): Promise<void>;
  delete(key: string): Promise<boolean>;
  list<T = unknown>(options?: { prefix?: string; start?: string; end?: string; limit?: number; reverse?: boolean }): Promise<Map<string, T>>;
}

/** What a scope gives the app's own object in it. */
export interface ScopeHost<Env = unknown> {
  readonly env: Env;
  readonly workspaceId: string;
  readonly scopeKey: string;
  /** Private to the server: it never syncs. It is emptied when the scope is deleted, and refuses writes after that. */
  readonly storage: ScopeStorage;
  /** Calls `wake` at this time, also if the object was evicted by then. One time per scope: it replaces the last one, and `null` cancels it. Does nothing once the scope is deleted. */
  wakeAt(time: number | null): Promise<void>;
}

/** The app's own object in a scope. It shares the Durable Object, so also its memory and its one alarm. */
export interface ScopeObject {
  /** The time from `wakeAt` has come. One call at a time. If it throws or the object ends in the middle, it is called again. Not once the scope is deleted. */
  wake?(): void | Promise<void>;
  /** The scope is deleted: its jobs were told to stop and nothing is written any more. Called again until it succeeds. */
  destroy?(): void | Promise<void>;
}

type Source = WorkspaceSequencer | SyncScope;
type Operations = Pick<WorkspaceSequencer["outboxRunner"], "listOutbox" | "replayDeadLetter" | "purgeDeadLetter"> & { alarm(): Promise<void> };

// Bound the application callbacks inside the scope's drain so a timeout releases it for retries.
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
  /** The app's own object, in a scope that has one. */
  app?: AppObject<any>;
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
  arm(pending?: number) {
    return this.queue = this.queue.then(async () => {
      const runner = this.source?.outboxRunner;
      const owner = this.source instanceof SyncScope ? this.source.sequencer : this.source;
      const active = this.inFlightAdmissions > 0 || runner?.hasActiveOrDueWork();
      // SQLite may already contain work the failed owner never adopted. Keep
      // a wake for its replacement even when the stopped runner looks idle.
      const at = Math.min(owner?.walBroken ? Date.now() + 1000 : Infinity,
        active ? Date.now() + 60000 : Infinity, runner?.nextWakeAt() ?? Infinity, this.app?.due() ?? Infinity, this.maintenance);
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
      if (source instanceof SyncScope && await source.isDeleted()) {
        this.dispatch(() => source.onAlarm());
        if (this.app) this.dispatch(() => this.app!.destroy().catch(() => {})); // It scheduled its next try.
        return;
      }
      const seq = source instanceof SyncScope ? source.sequencer : source;
      this.dispatch(() => source.outboxRunner.wake());
      this.dispatch(() => seq.onAlarm());
      if (source instanceof SyncScope) this.dispatch(() => source.flushSearchProjection());
      if (this.app) this.dispatch(() => this.app!.wake());
    });
  }
}

/** Keeps the app's own object of one scope: when to wake it, and whether it was told that the scope is deleted. */
class AppObject<E> {
  readonly object: ScopeObject;
  private at: number;
  private destroyed: boolean;
  private running = false;
  /** Its deletion began: `destroy` has its own retries, and it wakes no more. */
  private ending = false;
  private destroying?: Promise<void>;
  private retryMs = 1000;

  constructor(private ctx: State, private alarm: SourceAlarm, make: (host: ScopeHost<E>) => ScopeObject, source: Pick<ScopeHost<E>, "env" | "workspaceId" | "scopeKey">) {
    const { sql } = ctx.storage;
    // Deployed objects have this table and `sb_user_rooms`, from when scopes were called rooms.
    sql.exec("CREATE TABLE IF NOT EXISTS sb_app_room (id INTEGER PRIMARY KEY, wake_at INTEGER, destroyed INTEGER NOT NULL DEFAULT 0)");
    sql.exec("INSERT OR IGNORE INTO sb_app_room (id) VALUES (1)");
    const saved = sql.exec<{ wake_at: number | null; destroyed: number }>("SELECT wake_at, destroyed FROM sb_app_room").toArray()[0]!;
    this.at = saved.wake_at ?? Infinity;
    this.ending = this.destroyed = saved.destroyed === 1;
    const kv = ctx.storage as State["storage"] & ScopeStorage;
    this.object = make({ ...source,
      storage: {
        get: key => kv.get(key), delete: key => kv.delete(key), list: options => kv.list(options),
        put: async (key, value) => {
          if (this.destroyed) throw new Error("scope_deleted");
          await kv.put(key, value);
        },
      },
      wakeAt: async time => {
        if (time !== null && !Number.isSafeInteger(time)) throw new Error("invalid wake time");
        if (this.ending) return;
        this.set(time ?? Infinity);
        await alarm.arm();
      },
    });
  }

  private set(at: number) {
    this.at = at;
    this.ctx.storage.sql.exec("UPDATE sb_app_room SET wake_at = ?", Number.isFinite(at) ? at : null);
  }
  private backoff() {
    const at = Date.now() + this.retryMs;
    this.retryMs = Math.min(60000, this.retryMs * 2);
    return at;
  }

  /** While `wake` runs the alarm is only the heartbeat of its admission: a time that passes meanwhile waits for its end. */
  due() { return this.running || this.ending ? Infinity : this.at; }

  async wake() {
    if (this.due() > Date.now()) return;
    this.running = true;
    // The saved time stays until this is done: if the object ends in the middle, the next one starts here again.
    this.at = Infinity;
    let next = Infinity;
    try {
      await this.object.wake?.();
      this.retryMs = 1000;
    } catch (err) {
      console.error("Scope wake failed", err);
      next = this.backoff();
    } finally {
      this.running = false;
      // Unless it asked for another time itself.
      if (this.at === Infinity && !this.ending) this.set(next);
    }
  }

  destroy(): Promise<void> {
    if (this.destroyed) return Promise.resolve();
    this.ending = true;
    return this.destroying ??= (async () => {
      await this.object.destroy?.();
      // From here on nothing is written, so what is deleted stays that way.
      this.destroyed = true;
      const kv = this.ctx.storage as State["storage"] & ScopeStorage;
      for (let keys; (keys = [...(await kv.list({ limit: 128 })).keys()]).length;) await Promise.all(keys.map(key => kv.delete(key)));
      this.ctx.storage.sql.exec("UPDATE sb_app_room SET wake_at = NULL, destroyed = 1");
    })().catch(async err => {
      this.destroyed = false;
      console.error("Scope destroy failed", err);
      await this.alarm.schedule(this.backoff());
      throw err;
    }).finally(() => { this.destroying = undefined; });
  }
}

interface Namespace<T> { getByName(name: string): T }
interface Upgrade { fetch(request: Request): Promise<Response> }
type ObjectClass<E, K extends "SEQUENCER" | "FANOUT" | "SCOPE"> = new (ctx: State, env: E) =>
  ReturnType<NonNullable<CloudflareBindings[K]>["getByName"]>;
export interface CloudflareHost<E> {
  SequencerDO: ObjectClass<E, "SEQUENCER">;
  FanoutDO: ObjectClass<E, "FANOUT">;
  ScopeDO: ObjectClass<E, "SCOPE">;
  fetch(request: Request, env: E): Promise<Response>;
  scheduled(event: unknown, env: E): Promise<void>;
  /**
   * End what a user's open connections may still see and write, in the workspace and its scopes:
   * `syncGroups`, or everything without it. Call it after `authenticate` refuses the user (or no
   * longer gives those groups), or their client connects again with the token it has.
   */
  revokeAccess(env: E, access: { workspaceId: string; userId: string; syncGroups?: string[] }): Promise<void>;
}
export interface CloudflareBindings {
  SYNCBASE_R2: R2BucketLike;
  SEQUENCER: Namespace<SequencerWorkerClient & SequencerRpcClient & Operations & Pick<WorkspaceSequencer, "commitProjection"> & { compact(): Promise<void> }>;
  FANOUT: Namespace<Upgrade & FanoutTarget & { submitMutations(entry: CommitBatchEntry): Promise<ServerBatch>;
    noteScope(userId: string, scopeKey: string, expiresAt?: number): void | Promise<void>;
    revokeUser(userId: string, removedGroups?: string[]): Promise<void> }>;
  SCOPE?: Namespace<Upgrade & ScopeClient & Operations & Pick<SyncScope, "revokeUser"> & { readonly scopeObject?: unknown }>;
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

async function accept(request: Request, target: Pick<SyncScope | WorkspaceFanout, "acceptClient">) {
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
  /**
   * Makes an object of the app's own in every scope, for what belongs to the scope and does not sync, such as
   * the sandbox its agent works in. Outbox handlers in the scope get it as `ctx.scopeObject`. If its class extends
   * `RpcTarget`, others reach it as `env.SCOPE.getByName(name).scopeObject`.
   */
  scopeObject?: (host: ScopeHost<Env>) => ScopeObject;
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
    readonly #scope: (scopeKey: string) => Pick<SyncScope, "revokeUser">;
    constructor(ctx: State, env: Env) {
      super(ctx, env);
      const id = identity(ctx);
      this.#sql = ctx.storage.sql;
      this.#sql.exec("CREATE TABLE IF NOT EXISTS sb_user_rooms (user_id TEXT, scope_key TEXT, expires_at INTEGER, PRIMARY KEY (user_id, scope_key))");
      this.#scope = key => env.SCOPE!.getByName(JSON.stringify([id, key]));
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
    /** A scope is an object of its own: `revokeUser` finds the ones a user may be connected to here. */
    noteScope(userId: string, scopeKey: string, expiresAt?: number) {
      this.#sql.exec("DELETE FROM sb_user_rooms WHERE expires_at <= ?", Date.now());
      this.#sql.exec("INSERT OR REPLACE INTO sb_user_rooms VALUES (?, ?, ?)", userId, scopeKey, expiresAt ?? null);
    }
    async revokeUser(userId: string, removedGroups?: string[]) {
      if (removedGroups) await this.#fanout.revokeSyncGroups(userId, removedGroups);
      else this.#fanout.disconnectUser(userId);
      const scopes = this.#sql.exec<{ scope_key: string }>("SELECT scope_key FROM sb_user_rooms WHERE user_id = ?", userId).toArray();
      await Promise.all(scopes.map(r => this.#scope(r.scope_key).revokeUser(userId, removedGroups)));
      if (!removedGroups) this.#sql.exec("DELETE FROM sb_user_rooms WHERE user_id = ?", userId);
    }
  }
  class ScopeDO extends options.DurableObject {
    #scope!: SyncScope;
    readonly #alarm: SourceAlarm;
    constructor(ctx: State, env: Env) {
      super(ctx, env);
      this.#alarm = new SourceAlarm(ctx);
      this.#alarm.boot(() => {
        const [id, scopeKey]: [string, string] = JSON.parse(identity(ctx));
        const search = app.searchProjection;
        if (options.scopeObject) this.#alarm.app = new AppObject(ctx, this.#alarm, options.scopeObject, { env, workspaceId: id, scopeKey });
        return this.#scope = new SyncScope({ ...source(ctx, env, id, this.#alarm), ctx, scopeKey, acl: { aclSeq: -1, syncGroups: [] },
          searchProjection: search && { ...search, projector: input => projectionDeadline(search.projector(input)),
            sink: { emit: event => projectionDeadline(search.sink.emit(event)) } },
          outboxHost: { ...this.#alarm.host, scopeObject: this.#alarm.app?.object, workspaceCommand: (key, cmd) => env.SEQUENCER.getByName(id).commitProjection(key, cmd) } });
      });
    }
    listOutbox(filter: OutboxFilter, principal?: unknown) { return this.#scope.outboxRunner.listOutbox(filter, principal); }
    replayDeadLetter(...args: Parameters<Operations["replayDeadLetter"]>) { return this.#scope.outboxRunner.replayDeadLetter(...args); }
    purgeDeadLetter(...args: Parameters<Operations["purgeDeadLetter"]>) { return this.#scope.outboxRunner.purgeDeadLetter(...args); }
    fetch(request: Request) { return accept(request, this.#scope); }
    webSocketMessage(ws: HibernatableWebSocket, msg: string | ArrayBuffer) { return this.#scope.onWebSocketMessage(ws, msg); }
    webSocketClose(ws: HibernatableWebSocket) { this.#scope.onWebSocketClose(ws); }
    alarm() { return this.#alarm.alarm(); }
    /** The app's own object. On the prototype, so it can be reached over RPC. */
    get scopeObject() { return this.#alarm.app?.object; }
    isDeleted() { return this.#scope.isDeleted(); }
    revokeUser(userId: string, removedGroups?: string[]) { return this.#scope.revokeUser(userId, removedGroups); }
    updateScopeAcl(acl: ScopeAcl) { return this.#alarm.admit(() => this.#scope.updateScopeAcl(acl)); }
    getHeadSeq() { return this.#scope.getHeadSeq(); }
    submitMutations(entry: CommitBatchEntry) { return this.#scope.submitMutations(entry); }
    remoteJob(...args: Parameters<SyncScope["remoteJob"]>) { return this.#alarm.admit(() => this.#scope.remoteJob(...args)); }
    readScopeHotRows(model?: string) { return this.#scope.readScopeHotRows(model); }
    readScopeDelta(after: number, opts?: DeltaOptions) { return this.#scope.readScopeDelta(after, opts); }
    readScopeTail(model: string) { return this.#scope.readScopeTail(model); }
    destroyScope(grace?: number) { return this.#alarm.admit(async () => {
      const result = await this.#scope.destroyScope(grace);
      await this.#alarm.schedule(Date.now());
      await this.#alarm.app?.destroy();
      return result;
    }); }
    finishDeletion() { return this.#alarm.admit(() => this.#scope.finishDeletion()); }
  }
  return { SequencerDO, FanoutDO, ScopeDO,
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
        getScope: env.SCOPE && ((e, id, key) => e.SCOPE!.getByName(JSON.stringify([id, key]))),
        upgradeToScope: async (req, e, auth, key, _, readOnly) => {
          await e.FANOUT.getByName(auth.workspaceId).noteScope(auth.userId, key, auth.expiresAt);
          return upgrade(e.SCOPE!.getByName(JSON.stringify([auth.workspaceId, key])), req, auth, readOnly);
        },
      });
      try {
        return await worker.fetch(request, env);
      } catch (err) {
        // A deploy or a move restarts an object while it answers. An upload may have arrived: it is not sent again.
        const { retryable, overloaded } = (err ?? {}) as { retryable?: boolean; overloaded?: boolean };
        if (!retryable || overloaded || (request.method === "POST" && new URL(request.url).pathname === "/sync/files")) throw err;
        console.warn("An object restarted:", String(err));
        return Response.json({ error: "The server restarts: try again", retryable: true }, { status: 503, headers: { "retry-after": "1" } });
      }
    },
    revokeAccess: (env: Env, { workspaceId, userId, syncGroups }) => env.FANOUT.getByName(workspaceId).revokeUser(userId, syncGroups),
    async scheduled(_event: unknown, env: Env) {
      for (const name of (env.COMPACT_WORKSPACES ?? "").split(",").map(s => s.trim()).filter(Boolean)) {
        await env.SEQUENCER.getByName(name).compact();
      }
    },
  };
}
