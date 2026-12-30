import { Signal, batch, isCapturingRender, runInTransition, signal, suspendOn } from "@syncbase/reactive";
import { HostCache, type LiveEntry, type LiveEntryStatus, type LiveQueryKey } from "./cache.ts";
import { type LiveHostStatus, LiveHostClient } from "./host.ts";
import { type HostSyncStatus, type SliceKey, modelSlice } from "./host-sync.ts";
import { SavedDataError, type SavedSlice } from "./opfs-worker.ts";
import { SharedPortClient } from "./shared-syncbase-client.ts";
import type { HostEngineRequest, HostSyncRequest, SharedPortLike } from "./shared-syncbase-host.ts";
import type { HostAddress } from "./opfs-worker.ts";
import { DEFAULT_PAGE_SIZE, type CollectionOptions, ReactiveCollection } from "./collection.ts";
import type { CommandDefinition } from "./command.ts";
import { type ModelClass, getModelMeta, parseScopeKey } from "./decorators.ts";
import type { ScopeSyncStatus } from "./scope-sources.ts";
import { type SchemaLockfileLike, resolveSchema } from "./schema.ts";
import { Model, unwrapModel } from "./model.ts";
import { SyncbaseQuery } from "./query.ts";
import {
  type AggregateResult,
  type AggregateSpec,
  type ExplainReport,
  type FilterExpr,
  type QueryResult,
  type QuerySpec,
  type SortField,
  type WireAggregateResult,
  DEFAULT_QUERY_LIMITS,
  fromWireAggregateResult,
  fromWireExplainReport,
  indexKeyFields,
  toWireQuerySpec,
} from "./query-types.ts";
import { type AnswerHead, checkedSyncGroups, type ConnectionState, SyncbaseFiles, type SyncGroups, UpgradeRequiredError, type UpgradeRequiredInfo } from "./transport.ts";
import {
  type AwarenessFrame,
  type CrdtFieldState,
  type CrdtRelayFrame,
  type MutationOp,
  type PartitionCursorMap,
  type RowKey,
  type ScalarValue,
  type SchemaDescriptor,
  generateId,
  subscriptionHash,
  rowIdError,
  writeError,
} from "./types.ts";

/**
 * The engine host a store reads through (RFC 0004 section 8.1): `createInProcessHost(...)`, the
 * browser's worker (`createBrowserSyncbase`), or anything that hands out ports to a
 * `SharedSyncbaseHost`.
 */
export interface SyncbaseHostConnection {
  connect(): SharedPortLike;
  /** The host has an upstream transport (the store then syncs through it). */
  readonly upstream?: boolean;
  /** Direct file transfers for an in-process transport. */
  readonly files?: SyncbaseFiles;
  /** Name of the host's local database (default `"syncbase"`). */
  readonly dbName?: string;
  /**
   * The upstream the host opens when it has none yet (`createBrowserSyncbase`): the first tab
   * configures the host's one connection.
   */
  readonly transport?: { baseUrl: string; token?: import("./transport.ts").AuthToken; binary?: boolean; autoReconnect?: boolean };
}

export interface SyncedStoreOptions {
  models: ModelClass[];
  /**
   * The app's `syncbase.lock.json` (`import lockfile from "./syncbase.lock.json"`), written by
   * `syncbase lock` from the models' TypeScript types. The store takes its schema and its schema
   * version from it, so a field needs no `type`, and refuses `models` that changed since it was
   * written. Without it the schema is built from the decorators.
   */
  lockfile?: SchemaLockfileLike;
  /**
   * The engine host (RFC 0004): it owns the engine, its storage, the upstream transport, the
   * commands and the migrations. The store keeps a cache of the host's rows and live query
   * results, and a patch layer of its writes the host has not processed yet.
   */
  host: SyncbaseHostConnection;
  clientId?: string;
  /**
   * Whose tab this is, as the server knows them. The host saves this user's rows and unsent writes, and
   * refuses a store of another one with `SavedDataError` (`connect`, `restoreLocal`) until
   * `clearPersistence()`. An app without sign-in passes one fixed ID.
   */
  userId: string;
  /**
   * The groups this tab syncs, of those its user has (default: none, so public rows only). `"all"`:
   * every group the user may read.
   */
  syncGroups?: SyncGroups;
  /** Rows cached beyond those live queries reference (default 5,000, RFC 0004 section 9). */
  maxCachedModels?: number;
  /**
   * How long (ms) a query nobody watches keeps its cached result (default 30,000). When set
   * explicitly, this tab also frees the rows of a partial slice's unwatched collection after it.
   */
  dehydrateAfterMs?: number;
  /** The app's schema version; must equal the host's (default: the lockfile's, else 1). */
  schemaVersion?: number;
  /** Invoked when the server or the host needs another schema version of this tab. */
  onUpgradeRequired?: (info: UpgradeRequiredInfo) => void;
  /**
   * Invoked when this store's host handed the local database to the host of another build of
   * the app and closed (`HostSyncStatus.databaseHandedOver`): the store is answered nothing
   * until it talks to the host that has it (`to`, see `_rebindHost`). `createBrowserSyncbase`
   * connects to that host, or reloads the page when the tab cannot talk to it.
   */
  onDatabaseHandedOver?: (to: HostAddress | null) => void;
  /**
   * Called when the host or the server rejects one of this store's writes, after the cache
   * dropped it (RFC 0004 section 6.5). `op` is the write as the store sent it; the write's
   * Promise rejects with the same reason.
   */
  onReject?: (reject: StoreReject) => void;
}

/** A write of this store the host or the server refused (`onReject`). */
export interface StoreReject {
  clientEventId: string;
  /** The host's or the server's reason. */
  error: string;
  /** The write, as the store sent it (absent only for a write sent before a host change). */
  op?: MutationOp;
  /** The named overlay it was written to, if any. */
  overlay?: string;
}

export interface StoreDiagnostics {
  clientId: string;
  userId: string;
  schemaVersion: number;
  connectionState: ConnectionState;
  persistenceBackend: string;
  headSeq: number;
  partitionSeqs: PartitionCursorMap;
  pendingCount: number;
  syncGroups: SyncGroups;
  activeSubscriptions: number;
  hydratedModels: Record<string, number>;
}

const EMPTY_PAYLOAD = new Uint8Array(0);
/** How long a tab that found a new host waits before it asks that to read the saved data again. */
const REOPEN_MS = 100;
/** How long a suspended read keeps its scope open for a view to watch it, while it loads and after. */
const UNWATCHED_SCOPE_WAIT_MS = 30_000;

/**
 * A tab's store (RFC 0004): the main-thread cache of an engine host. It owns the model object
 * pool, the live query entries and the patch layer of its writes (`HostCache`), partial-load and
 * Suspense coordination, subscription refcounting, CRDT relays and awareness. The engine, its
 * storage and the sync loop run in the host.
 */
export class SyncedStore {
  readonly clientId: string;
  readonly userId: string;
  readonly schemaVersion: number;
  readonly schema: SchemaDescriptor;
  private readonly _files?: SyncbaseFiles;
  private readonly _cache: HostCache;
  private readonly _port: SharedPortClient;
  /** The host has an upstream: partial slices are fetched, presence and relays travel. */
  private readonly _upstream: boolean;
  /** The host's sync cursor (`syncState`, and every update's status). */
  private _hostHead = 0;
  /** The host's sync loop status (`syncStatus`, RFC 0004 section 8.1). */
  private _hostSync: HostSyncStatus | null = null;
  private readonly _hostSyncVersion = signal(0);
  /** Partial slices this store knows are loaded on its host (the host owns and saves them). */
  private readonly _hostSlices = new Map<string, SliceKey>();
  /** `connect()` was called and no `disconnect()` since: a new host (failover) is asked to connect too. */
  private _hostOnline = false;
  /** Overlays this store created and has not discarded or promoted. */
  private readonly _hostOverlays = new Set<string>();
  /** Point reads a render suspended on: the server fetch (partial models) and the host's answer. */
  private readonly _pointLoads = new Map<string, Promise<void>>();
  private _hostInit: Promise<{ headSeq: number; hasSnapshot: boolean }> | null = null;
  private readonly _hostDbName: string;
  /** The host had a replica (or unsent writes) when this store opened it. */
  private _restored = false;

  private readonly _modelCtors = new Map<string, ModelClass>();
  private readonly _pool = new Map<string, Map<string, Model>>();
  private readonly _modelVersions = new Map<string, Signal<number>>();
  private readonly _collections = new Map<string, ReactiveCollection<any>>();
  private readonly _activeSubscriptions = new Map<number, number>();
  private readonly _inFlightLoads = new Map<string, Promise<void>>();
  /** Per-tick microtask DataLoader queue collapsing horizontal Suspense partial fetches. */
  private _partialBatchQueue: Array<{
    key: string;
    model: string;
    indexName: string;
    keyValue: string;
    resolve: () => void;
    reject: (err: unknown) => void;
  }> = [];
  private _partialBatchScheduled = false;
  private readonly _awareness = new Map<string, Signal<Map<string, AwarenessFrame>>>();
  /** This client's own state per channel, kept so it can be sent again (query, reconnect). */
  private readonly _awarenessLocal = new Map<string, Uint8Array>();
  /** Channels this client reads; peers are asked for their state once per connection. */
  private readonly _awarenessWatched = new Set<string>();
  private _awarenessPaused = false;
  private readonly _connectionState = signal<ConnectionState>("disconnected");
  private readonly _pendingCount = signal<number>(0);
  private readonly _persistenceBackend = signal<string>("host");
  private readonly _upgradeRequired = signal<UpgradeRequiredInfo | null>(null);
  private readonly _onUpgradeRequired?: (info: UpgradeRequiredInfo) => void;
  private readonly _onDatabaseHandedOver?: (to: HostAddress | null) => void;
  private readonly _dehydrateAfterMs: number;
  private readonly _alwaysDehydrateOnIdle: boolean;
  private readonly _dehydrateTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private _syncGroups: SyncGroups;
  private _unsubPort: Array<() => void> = [];

  constructor(options: SyncedStoreOptions) {
    if (!options.host) {
      throw new Error("SyncedStore needs an engine host: createBrowserSyncbase(...), or { host: createInProcessHost(...) }");
    }
    this.clientId = options.clientId ?? generateId();
    if (!options.userId) throw new Error("SyncedStore needs a userId: the ID of the signed-in user (an app without sign-in passes one fixed ID)");
    this.userId = options.userId;
    const resolved = resolveSchema(options);
    this.schema = resolved.schema;
    this.schemaVersion = resolved.schemaVersion;
    this._onUpgradeRequired = options.onUpgradeRequired;
    this._onDatabaseHandedOver = options.onDatabaseHandedOver;
    this._syncGroups = checkedSyncGroups(options.syncGroups ?? []);
    this._alwaysDehydrateOnIdle = options.dehydrateAfterMs !== undefined;
    this._dehydrateAfterMs = options.dehydrateAfterMs ?? 30_000;

    for (const ctor of options.models) {
      const meta = getModelMeta(ctor);
      this._modelCtors.set(meta.name, ctor);
      this._pool.set(meta.name, new Map());
      this._modelVersions.set(meta.name, signal(0));
    }

    this._hostDbName = options.host.dbName ?? "syncbase";
    this._files = options.host.files ?? (options.host.transport && new SyncbaseFiles({ ...options.host.transport, userId: this.userId }));
    this._port = new SharedPortClient({ port: options.host.connect(), ...(options.host.transport ?? {}) });
    this._upstream = Boolean(options.host.upstream);
    const live = new LiveHostClient(this._port.port, this.userId);
    this._port.beforePost = () => live.flush();
    live.onHost = (clearId) => this.heardClear(clearId);
    this._cache = new HostCache({
      client: live,
      defaultPool: this._pool,
      ctorOf: (name) => this._modelCtors.get(name),
      construct: (ctor, id) => new ctor(this, undefined, { id, isNew: false }),
      maxRows: options.maxCachedModels ?? 5_000,
      retainMs: this._dehydrateAfterMs,
      onModelRows: (model) => this._modelVersions.get(model)?.bump(),
      onStatus: (st) => this.applyHostStatus(st),
      ...(options.onReject
        ? {
            onReject: (rej) =>
              options.onReject!({
                clientEventId: rej.clientEventId,
                error: rej.error,
                ...(rej.op ? { op: rej.op } : {}),
                ...(rej.overlay !== undefined ? { overlay: rej.overlay } : {}),
              }),
          }
        : {}),
    });
    this._unsubPort.push(
      this._port.onHostReplaced(() => this._rebindHost()),
      this._port.onSyncStatus((st) => this.applySyncStatus(st)),
      this._port.onStream(m => m.type === "streamRelay" ? this._cache.streamRelay(m.frame) : this._cache.clearStream(m.scopeKey, m.rows, m.seq)),
    );
    if (this._upstream) this.attachUpstreamListeners();
  }

  /** Online uploads and downloads bypass the engine and its offline mutation queue. */
  get files(): SyncbaseFiles {
    if (!this._files) throw new Error("File transfers require an HTTP sync transport");
    return this._files;
  }

  /** The main-thread cache (tests and diagnostics). */
  get cache(): HostCache {
    return this._cache;
  }

  /**
   * The host's sync loop takes server batches, reconnects, revocations and evictions
   * (RFC 0004 section 8.1): the store only hears connection state, presence and relays.
   */
  private attachUpstreamListeners(): void {
    const port = this._port;
    this._unsubPort.push(
      port.onAwareness((frame) => runInTransition(() => this.handleIncomingAwareness(frame))),
      port.onCrdtRelay((frame) => runInTransition(() => this.handleIncomingCrdtRelay(frame))),
      port.onConnectionState((st) =>
        runInTransition(() => {
          const was = this._connectionState.peek();
          this._connectionState.set(st);
          if (st === "connected" && was !== "connected") this.announceAwareness();
          if (st !== "connected" && was === "connected") this.dropRemoteAwareness();
        }),
      ),
      port.onUpgradeRequired((info) => {
        this._upgradeRequired.set(info);
        this._onUpgradeRequired?.(info);
      }),
    );
  }

  get connectionState(): ConnectionState {
    return this._connectionState.get();
  }

  /** Reactive upgrade notice when the server or the host requires another schema version. */
  get upgradeRequired(): UpgradeRequiredInfo | null {
    return this._upgradeRequired.get();
  }

  /** Reactive count of the host's writes waiting for the server's confirmation. */
  get pendingCount(): number {
    return this._pendingCount.get();
  }

  /** Where the host keeps its replica (`host:opfs` or `host:memory`; `host` until it opened). */
  get persistenceBackend(): string {
    return this._persistenceBackend.get();
  }

  get syncGroups(): SyncGroups {
    return this._syncGroups === "all" ? "all" : [...this._syncGroups];
  }

  /**
   * The host's sync loop status (connection, whether the replica was bootstrapped, sync
   * progress, cursors, pending writes, last error), as last pushed; `null` before the first.
   */
  get hostSyncStatus(): HostSyncStatus | null {
    this._hostSyncVersion.get();
    return this._hostSync;
  }

  /** The replica's sync cursor (reactive: views showing it follow the host's status). */
  get headSeq(): number {
    this._hostSyncVersion.get();
    return this._hostHead;
  }

  /** Partition cursors of the host's sync loop, as last pushed. */
  get partitionSeqs(): PartitionCursorMap {
    return { ...(this._hostSync?.partitionSeqs ?? {}) };
  }

  /**
   * Highest seq known to be durable on the server. Equals `headSeq` unless the server relays
   * speculatively and events above its durable watermark have been applied by the host.
   */
  get durableSeq(): number {
    const head = this.headSeq;
    const d = this._hostSync?.durableSeq ?? null;
    return d === null ? head : Math.min(d, head);
  }

  /** The host's writes committed above the durable watermark and held for a possible replay. */
  get provisionalMutationCount(): number {
    return this._hostSync?.provisional ?? 0;
  }

  private _localRestore: Promise<boolean> | null = null;

  /**
   * Open the host's replica without touching the network. Resolves `true` when it had a replica
   * (or unsent writes) from an earlier session, so an app can render from it at once and let
   * `connect()` catch up in the background. `connect()` calls this itself.
   */
  restoreLocal(): Promise<boolean> {
    this._localRestore ??= (async () => {
      const init = await this.hostInit();
      if (init.headSeq > 0 || init.hasSnapshot) this._restored = true;
      return this._restored;
    })();
    const attempt = this._localRestore;
    // A failed attempt (e.g. worker not ready) must not be cached: the next call retries.
    attempt.catch(() => {
      if (this._localRestore === attempt) this._localRestore = null;
    });
    return attempt;
  }

  /**
   * Open the replica and ask the host to sync: it bootstraps or catches up, opens its one
   * upstream connection and sends its pending writes. Resolves once the host did and this tab's
   * cache shows it; offline with a restored replica it resolves too (the host retries). Rejects with
   * `SavedDataError` when the saved data is another user's, was cleared by another tab meanwhile, or
   * cannot be read.
   */
  async connect(): Promise<void> {
    const client = this._cache.client;
    // Refused, or the data was cleared: the app says that this tab goes on, with the data as it is now.
    if (client.clearId === null) this._hostInit = this._localRestore = null;
    client.clearId = this._clearing ?? this._heardClearId;
    const opens = !this._hostInit;
    const restored = this.restoreLocal();
    if (!this._upstream) {
      await restored;
      return;
    }
    // The connect request goes out at once, ahead of live queries mounted right after this
    // call (a first bootstrap holds them, RFC 0004 section 6.8).
    const connected = this.hostConnect(restored);
    connected.catch(() => {});
    await restored;
    if (opens) this.sendWatched();
    return connected;
  }

  /** The own clear that waits for the host. */
  private _clearing: string | null = null;
  /** The last clear the host named. */
  private _heardClearId: string | undefined;

  /** The host's saved data is as of the clear `id`: another tab may have cleared it (`LiveHostClient.clearId`). */
  private heardClear(id: string | undefined): void {
    if (id === undefined) return;
    this._heardClearId = id;
    const client = this._cache.client;
    if (id === client.clearId || client.clearId === null || this._clearing) return;
    // A host that keeps nothing on disk does not know of the clears before it.
    if (client.clearId === undefined || id === "") client.setClearId(id, false);
    else this.forgetSaved();
  }

  /** The host refused what this tab asked as of the clear `clearId`: it takes no part until the app connects it again. */
  private refused(err: unknown, clearId: string | null | undefined): void {
    if (err instanceof SavedDataError && err.code !== "unreadable" && this._cache.client.clearId === clearId) this.forgetSaved();
  }

  /** The host's saved data is gone; it loads nothing before this tab connects again. */
  private forgetSaved(): void {
    this._cache.client.setClearId(null, true);
    this._restored = false;
    this._files?.forgetToken();
    this._hostSlices.clear();
    this._hostOnline = false;
    this._port.goOffline();
    for (const name of this._hostOverlays) this._cache.dropView(name);
    this._hostOverlays.clear();
  }

  /**
   * Fetch, clear and replace the host's confirmed state (and its partial slices), keeping
   * pending writes; tabs keep their screen meanwhile (RFC 0004 section 6.8).
   */
  async performRebootstrap(): Promise<void> {
    if (!this._upstream) return;
    await this.hostSync({ kind: "rebootstrap" });
    await this._cache.client.sync();
  }

  /**
   * Update this client's authorized sync groups (e.g. after team/project removal). The host
   * syncs the union of its tabs' groups and purges rows outside it.
   */
  async setSyncGroups(syncGroups: SyncGroups): Promise<number> {
    checkedSyncGroups(syncGroups);
    this._syncGroups = syncGroups;
    await this.hostInit();
    const n = (await this.hostSync({ kind: "setSyncGroups", syncGroups })) as number;
    await this._cache.client.sync();
    return n;
  }

  /** Revoke specific sync groups and purge all cached & persisted rows belonging only to them. */
  revokeSyncGroups(removedGroups: string[]): Promise<number> {
    const removed = new Set(removedGroups);
    const held = this._syncGroups === "all" ? this._hostSync?.syncGroups ?? [] : this._syncGroups;
    return this.setSyncGroups(held === "all" ? [] : held.filter((g) => !removed.has(g)));
  }

  /**
   * Evict specific rows from the host (e.g. when a row's syncGroups moved out of this client's
   * access). With `atSeq`, rows that received a newer authoritative update (`updatedSeq > atSeq`)
   * stay, so a delayed eviction cannot clobber a row that moved back into this client's groups.
   */
  async evictRows(keys: RowKey[], atSeq?: number): Promise<number> {
    if (keys.length === 0) return 0;
    const n = (await this.hostRequest({ type: "evictRows", keys, ...(atSeq !== undefined ? { atSeq } : {}) })) as number;
    await this._cache.client.sync();
    return n;
  }

  /**
   * Clear the host's replica, its unsent writes and drafts included, whoever's they are, and close its
   * connection. No tab loads or saves anything until the app calls its `connect()`, and the user of the
   * first one that does owns the data from then on (e.g. on sign-out or a DevTools reset).
   */
  async clearPersistence(): Promise<void> {
    const clearId = generateId();
    this.forgetSaved();
    this._clearing = clearId;
    try {
      await this._port.request({ type: "clearOpfs", clearId, schemaJson: JSON.stringify(this.schema), dbName: this._hostDbName });
    } finally {
      // The host named it (`heardClear`), and any clear of another tab after it.
      if (this._clearing === clearId) this._clearing = null;
    }
    await this._cache.client.sync();
  }

  /** Ask the host to write its memtable to its replica now. */
  async flushPersistence(): Promise<void> {
    await this.hostRequest({ type: "flushL0" });
  }

  /** Snapshot of live runtime metrics for DevTools / diagnostics. */
  getDiagnostics(): StoreDiagnostics {
    const hydratedModels: Record<string, number> = {};
    for (const [name, map] of this._pool) {
      hydratedModels[name] = map.size;
    }
    return {
      clientId: this.clientId,
      userId: this.userId,
      schemaVersion: this.schemaVersion,
      connectionState: this._connectionState.get(),
      persistenceBackend: this._persistenceBackend.get(),
      headSeq: this.headSeq,
      partitionSeqs: this.partitionSeqs,
      pendingCount: this._pendingCount.get(),
      syncGroups: this.syncGroups,
      activeSubscriptions: this._activeSubscriptions.size,
      hydratedModels,
    };
  }

  /** Start a chainable reactive query (`.where()`, `.whereRange()`, `.search()`, `.orderBy()`, `.limit()`). */
  query<T extends Model>(ModelCtor: ModelClass<T>): SyncbaseQuery<T> {
    return new SyncbaseQuery(this, ModelCtor);
  }

  /**
   * Reactive grouped aggregate over `ModelCtor` rows matching `options.filter`
   * (in the optimistic view, or the named `options.overlay`).
   */
  aggregate<T extends Model>(
    ModelCtor: ModelClass<T>,
    spec: AggregateSpec,
    options?: { filter?: FilterExpr; overlay?: string },
  ): AggregateResult {
    const model = getModelMeta(ModelCtor).name;
    const query: QuerySpec = { model, aggregate: spec };
    if (options?.filter) query.filter = options.filter;
    return this._liveAggregate(query, options?.overlay, undefined);
  }

  /**
   * Planner report for a query over `ModelCtor` (`analyze: true` also executes it). Asynchronous:
   * the engine that plans the query is in the host (RFC 0004 section 8.2).
   */
  async explain<T extends Model>(
    ModelCtor: ModelClass<T>,
    spec: Omit<QuerySpec, "model"> = {},
    options?: { analyze?: boolean; overlay?: string },
  ): Promise<ExplainReport> {
    const model = getModelMeta(ModelCtor).name;
    return this._explainQuery({ ...spec, model }, options, options?.overlay);
  }

  /**
   * Run a declarative `QuerySpec` on the server over every authorized row
   * (R2 segments + hot rows), not just the locally hydrated ones. Cursors are
   * interchangeable with local `query()` cursors for the same spec.
   */
  async remoteQuery(spec: QuerySpec): Promise<QueryResult & AnswerHead> {
    await this.requireRemote("remoteQuery");
    return (await this._port.remote("remoteQuery", spec, { schemaVersion: this.schemaVersion })) as QueryResult & AnswerHead;
  }

  /** Grouped aggregate (`spec.aggregate`) computed on the server. */
  async remoteAggregate(spec: QuerySpec): Promise<AggregateResult & AnswerHead> {
    await this.requireRemote("remoteAggregate");
    return (await this._port.remote("remoteAggregate", spec, { schemaVersion: this.schemaVersion })) as AggregateResult & AnswerHead;
  }

  /** Server planner report for `spec` (`analyze: true` also executes it there). */
  async remoteExplain(spec: QuerySpec, opts?: { analyze?: boolean }): Promise<ExplainReport & { headSeq: number }> {
    await this.requireRemote("remoteExplain");
    return (await this._port.remote("remoteExplain", spec, {
      analyze: opts?.analyze ?? false,
      schemaVersion: this.schemaVersion,
    })) as ExplainReport & { headSeq: number };
  }

  private async requireRemote(method: "remoteQuery" | "remoteAggregate" | "remoteExplain"): Promise<void> {
    if (!this._upstream) {
      throw new Error(`SyncedStore.${method}() requires a transport: its host has no upstream`);
    }
    await this.hostInit();
  }

  /** @internal Planner report from the host's engine. */
  async _explainQuery(spec: QuerySpec, opts?: { analyze?: boolean }, overlay?: string): Promise<ExplainReport> {
    const report = (await this.hostRequest({
      type: "explain",
      specJson: JSON.stringify(toWireQuerySpec(spec)),
      ...(overlay !== undefined ? { overlay } : {}),
      analyze: opts?.analyze ?? false,
    })) as ExplainReport;
    return fromWireExplainReport(report);
  }

  disconnect(): void {
    // Tell peers now: tabs that share this browser's connection do not see it close.
    if (!this._awarenessPaused) {
      for (const channel of this._awarenessLocal.keys()) {
        this.sendAwareness(this.awarenessFrame(channel, EMPTY_PAYLOAD));
      }
    }
    // The connection is the host's: it closes once no tab of it is connected.
    this._hostOnline = false;
    this._port.goOffline();
  }

  dispose(): void {
    this.disconnect();
    for (const t of this._dehydrateTimers.values()) clearTimeout(t);
    this._dehydrateTimers.clear();
    this._cache.dispose();
    this._cache.client.dispose();
    this._port.disconnect();
    for (const u of this._unsubPort) u();
    this._unsubPort = [];
    for (const map of this._pool.values()) {
      for (const m of map.values()) m._dispose();
      map.clear();
    }
  }

  /** Instantiate a new unsaved model bound to this store. Call `await item.save()` to commit. */
  create<T extends Model>(
    ModelCtor: ModelClass<T>,
    initial?: Record<string, unknown>,
    opts?: { id?: string; syncGroups?: string[] },
  ): T {
    const model = new ModelCtor(this, initial, { ...opts, isNew: true });
    const invalid = rowIdError(model.id);
    if (invalid) throw new Error(invalid);
    return model;
  }

  /**
   * Point lookup: the cached model. Inside a React render a row that is not cached suspends
   * until the host answered (RFC 0004 section 8.3); elsewhere it is `undefined`
   * (`await store.load(Model, id)` fetches first).
   */
  get<T extends Model>(ModelCtor: ModelClass<T>, id: string): T | undefined {
    return this.hostGet(ModelCtor, id, isCapturingRender());
  }

  /** @internal Non-tracking point lookup (used by per-row `useModel` & snapshot proxies). */
  _peekModel<T extends Model>(ModelCtor: ModelClass<T>, id: string): T | undefined {
    const meta = getModelMeta(ModelCtor);
    const m = this._cache.pool(undefined, meta.name).get(id) ?? this._cache.model(undefined, meta.name, id);
    return m && !m.isDeleted ? (m as T) : undefined;
  }

  /** @internal Model-level version signal (watched when a row is missing/unhydrated). */
  _modelVersionSignal(modelName: string): Signal<number> | undefined {
    return this._modelVersions.get(modelName);
  }

  /**
   * Suspense-aware point lookup: the model when cached, else the host is asked (and the server,
   * for a partial model's row not loaded yet) and the read suspends.
   */
  getSuspense<T extends Model>(ModelCtor: ModelClass<T>, id: string): T | undefined {
    return this.hostGet(ModelCtor, id, true);
  }

  /**
   * The rows of `ModelCtor` (reactive), `query(ModelCtor).all()`: every row of a model held
   * whole (`instant`, `local`), the first `DEFAULT_PAGE_SIZE` of a partial one.
   */
  all<T extends Model>(ModelCtor: ModelClass<T>): T[] {
    return this.query(ModelCtor).all();
  }

  /**
   * Return a cached, Suspense-ready `ReactiveCollection<T>` for an indexed
   * equality slice `(ModelCtor, indexName, keyValue)`: a page of its rows (`options.pageSize`,
   * in `options.orderBy` order) that `loadMore()` grows. One collection per slice and options.
   * `indexName` is an indexed field or a declared index; the key of one with several fields is
   * `encodeCompositeIndexKey([...])`, a value per field.
   */
  where<T extends Model>(
    ModelCtor: ModelClass<T>,
    indexName: string,
    keyValue: string,
    options?: CollectionOptions<T>,
  ): ReactiveCollection<T> {
    const meta = getModelMeta(ModelCtor);
    const pageSize = Math.max(1, Math.floor(options?.pageSize ?? DEFAULT_PAGE_SIZE));
    const order = options?.orderBy;
    const sort: SortField | null = order === undefined ? null : typeof order === "string" ? { field: order, direction: "asc" } : { field: order[0], direction: order[1] };
    const colKey = JSON.stringify([meta.name, indexName, keyValue, pageSize, sort]);
    const existing = this._collections.get(colKey);
    if (existing) {
      return existing as ReactiveCollection<T>;
    }
    const subHash = subscriptionHash(meta.name, indexName, keyValue);
    const col = this.hostCollection(ModelCtor, indexName, keyValue, colKey, subHash, pageSize, sort);
    this._collections.set(colKey, col);
    return col;
  }

  /**
   * Run a named semantic command: the host expands it against its rows, saves it and ships it
   * to the server, so concurrent replays preserve user intent. A command with a `preview` shows
   * its field overwrites at once (RFC 0004 section 6.5). In a workspace whose writes name their
   * partition, `opts.partition` says where `target` is when the host does not hold its row, and
   * `opts.scopeKey` (`"session:<id>"`) says which scope it is in when this tab does not.
   */
  async runCommand<TPayload>(
    cmd: CommandDefinition<TPayload>,
    target: Model | string,
    payload: TPayload,
    opts?: { partition?: string; scopeKey?: string },
  ): Promise<void> {
    const id = typeof target === "string" ? target : target.id;
    const syncGroups = typeof target === "string" ? undefined : target.syncGroups;
    const op: MutationOp = { op: "command", name: cmd.name, model: cmd.model, id, payload, syncGroups, ...(opts?.partition !== undefined && { partition: opts.partition }) };
    const clientEventId = `${this.clientId}:${generateId()}`;
    const scopeKey = this.sourceOf(op, undefined, opts?.scopeKey);
    if (cmd.preview) {
      const current = this._cache.row(undefined, cmd.model, id) ?? null;
      const preview = cmd.preview({ model: cmd.model, id, current, payload });
      if (preview.some(p => this.sourceOf(p, undefined, scopeKey) !== scopeKey)) throw new Error("Command mixes sync sources");
      await this._cache.write(op, { clientEventId, preview, scopeKey });
      return;
    }
    await this._cache.write(op, { clientEventId, scopeKey });
  }

  /**
   * Create a lightweight named overlay (fork / draft / sandbox) in the host, sharing the
   * confirmed base without duplicating confirmed data.
   */
  createOverlay(name: string, opts?: { fromOptimistic?: boolean }): void {
    if (this._hostOverlays.has(name)) throw new Error(`Overlay '${name}' already exists`);
    this._hostOverlays.add(name);
    this._cache.dropView(name);
    this._cache.client.overlay("create", name, opts?.fromOptimistic ?? false);
  }

  /** The overlays this store created (another tab's on the same host are not listed). */
  listOverlays(): string[] {
    return [...this._hostOverlays];
  }

  /** Discard a named overlay in O(1), leaving confirmed state untouched. */
  discardOverlay(name: string): boolean {
    if (!this._hostOverlays.delete(name)) return false;
    this._cache.client.overlay("discard", name);
    this._cache.dropView(name);
    return true;
  }

  /** Apply a mutation into a named overlay without affecting the live reactive view. */
  async applyLocalToOverlay(name: string, op: MutationOp): Promise<void> {
    await this._cache.write(op, { clientEventId: `${this.clientId}:${generateId()}`, overlay: name, scopeKey: this.sourceOf(op, name) });
  }

  /**
   * Promote a named overlay's pending edits into the default view: the host queues them as its
   * own writes and sends them upstream; their rows arrive with this update.
   */
  async promoteOverlay(name: string): Promise<void> {
    this._hostOverlays.delete(name);
    this._cache.client.overlay("promote", name);
    await this._cache.client.sync();
    this._cache.dropView(name);
  }

  /**
   * Publish this client's ephemeral state on a channel (e.g. a rich-text cursor), replacing
   * the previous one. `null` (or an empty payload) leaves the channel.
   *
   * The state is sent again when a peer starts watching the channel and after a reconnect,
   * and peers drop it when this client leaves, closes the page or loses its connection.
   */
  setAwareness(channel: string, payload: Uint8Array | null): void {
    const state = payload ?? EMPTY_PAYLOAD;
    if (state.byteLength === 0) {
      if (!this._awarenessLocal.delete(channel)) return;
    } else {
      this._awarenessLocal.set(channel, state);
    }
    const frame = this.awarenessFrame(channel, state);
    this.handleIncomingAwareness(frame);
    if (!this._awarenessPaused) this.sendAwareness(frame);
  }

  /**
   * Reactive map of the clients that currently have state on a channel (e.g. `doc:<id>`),
   * by client id, this client included. Reading a channel starts watching it.
   */
  awareness(channel: string): Map<string, AwarenessFrame> {
    if (!this._awarenessWatched.has(channel)) {
      this._awarenessWatched.add(channel);
      this.sendAwareness(this.awarenessFrame(channel, EMPTY_PAYLOAD, "query"));
    }
    return this.ensureAwarenessSignal(channel).get();
  }

  /**
   * Hide this client from its peers without forgetting its state, e.g. while the page is
   * hidden for good (`pagehide`). `resumeAwareness()` shows it again.
   */
  pauseAwareness(): void {
    if (this._awarenessPaused) return;
    this._awarenessPaused = true;
    for (const channel of this._awarenessLocal.keys()) {
      this.sendAwareness(this.awarenessFrame(channel, EMPTY_PAYLOAD));
    }
  }

  resumeAwareness(): void {
    if (!this._awarenessPaused) return;
    this._awarenessPaused = false;
    this.announceAwareness();
  }

  /**
   * Free what this tab caches of an unwatched collection: its live entries and the rows nothing
   * else shows. The host keeps the rows and their subscription, so reading the collection again
   * needs no fetch. Returns how many rows went.
   */
  dehydrateSlice(col: ReactiveCollection<any>): number {
    if (col.isWatched) return 0;
    // The collection's own entries (`hostCollection`: its pages), not another query of the slice.
    const own = this._collectionPages.get(col)?.reset() ?? [];
    const ids = new Set(own.flatMap((e) => e.result?.ids ?? []));
    // Its entries may have gone already (retention).
    const key = indexKeyFields(this.schema, col.modelName, col.indexName, col.keyValue);
    for (const m of this._pool.get(col.modelName)?.values() ?? []) if (key.every(([field, value]) => (m as unknown as Record<string, unknown>)[field] === value)) ids.add(m.id);
    for (const e of own) if (e.watchers === 0 && e.holds === 0) this._cache.drop(e);
    const released = this._cache.releaseUnused(col.modelName, [...ids]);
    col.notifyChanged();
    return released;
  }

  /** Release cached rows beyond `targetLimit` (pinned rows of live queries stay). */
  dehydrateUnused(targetLimit = this._cache.maxRows): number {
    const before = this._cache.stats.released;
    const max = this._cache.maxRows;
    this._cache.maxRows = targetLimit;
    this._cache.evict();
    this._cache.maxRows = max;
    return this._cache.stats.released - before;
  }

  // --- Internal hooks called by Model ---

  async _saveNewModel(instance: Model, fields: Record<string, ScalarValue>): Promise<void> {
    const live = unwrapModel(instance);
    const modelName = getModelMeta(live.constructor).name;
    this._pool.get(modelName)?.set(live.id, live);
    this._cache.adopt(live, modelName);
    await this.commitLocalOp({
      op: "put",
      model: modelName,
      id: live.id,
      fields,
      syncGroups: live.syncGroups,
    });
  }

  async _patchModel(instance: Model, fields: Record<string, ScalarValue>): Promise<void> {
    const live = unwrapModel(instance);
    const modelName = getModelMeta(live.constructor).name;
    await this.commitLocalOp({
      op: "patch",
      model: modelName,
      id: live.id,
      fields,
      syncGroups: !this.schema.models[modelName]?.scope && live.syncGroups.length > 0 ? live.syncGroups : undefined,
    });
  }

  async _deleteModel(instance: Model): Promise<void> {
    const live = unwrapModel(instance);
    const modelName = getModelMeta(live.constructor).name;
    await this.commitLocalOp({
      op: "delete",
      model: modelName,
      id: live.id,
      syncGroups: live.syncGroups.length > 0 ? live.syncGroups : undefined,
    });
  }

  async _commitCrdtUpdate(instance: Model, field: string, update: Uint8Array): Promise<void> {
    const live = unwrapModel(instance);
    const modelName = getModelMeta(live.constructor).name;
    await this.commitLocalOp({
      op: "crdtUpdate",
      model: modelName,
      id: live.id,
      field,
      update,
      syncGroups: live.syncGroups.length > 0 ? live.syncGroups : undefined,
    });
  }

  _peekCrdtState(model: string, id: string, field: string): CrdtFieldState | undefined {
    const entry = this._cache.row(undefined, model, id)?.fields[field];
    if (entry && entry.kind === "crdt") {
      return entry.value;
    }
    return undefined;
  }

  /**
   * Shown at once from the patch layer; resolves once the host processed it. The host saves it
   * and sends it upstream.
   */
  private commitLocalOp(op: MutationOp): Promise<void> {
    return this._cache.write(op, { clientEventId: `${this.clientId}:${generateId()}`, scopeKey: this.sourceOf(op) });
  }

  /** The scope `op` writes to, if any. `scope`: the one its rows are in, for a row this tab does not hold. */
  private sourceOf(op: MutationOp, view?: string, scope?: string): string | undefined {
    if (op.syncGroups !== undefined) checkedSyncGroups(op.syncGroups);
    const model = this.schema.models[op.model];
    const invalid = writeError(model, op);
    if (invalid) throw new Error(invalid);
    if (op.op === "batch") {
      const sources = new Set(op.ops.map(child => this.sourceOf(child, view, scope)));
      if (sources.size !== 1) throw new Error("Batch must target one sync source");
      return sources.values().next().value;
    }
    if (model?.syncMode === "query-only") throw new Error("Cannot write a query-only model");
    if (model?.syncMode === "server-only" && op.op !== "command") throw new Error("Cannot write a server-only model: use a server command");
    if (!model?.scope) {
      if (scope !== undefined) throw new Error(`${op.model} is not in ${scope}`);
      return;
    }
    const { kind, foreignKey } = model.scope;
    const before = (this._cache.row(view, op.model, op.id) ?? this._cache.row(undefined, op.model, op.id))?.fields[foreignKey]?.value;
    const id = "fields" in op && Object.hasOwn(op.fields, foreignKey) ? op.fields[foreignKey] : before ?? scope?.slice(scope.indexOf(":") + 1);
    if (typeof id !== "string" || (before !== undefined && before !== id)) throw new Error(`Missing or changed scope field ${foreignKey}`);
    const key = `${kind}:${id}`;
    parseScopeKey(key);
    if (scope !== undefined && scope !== key) throw new Error(`${op.model} '${op.id}' is not in ${scope}`);
    if (this.scopeStatus(key).state === "revoked") throw new Error("scope_revoked");
    return key;
  }

  private loadPartialSlice(modelName: string, indexName: string, keyValue: string): Promise<void> {
    const source = this.schema.models[modelName];
    if (source?.scope || source?.syncMode === "query-only" || source?.syncMode === "server-only") return Promise.resolve();
    if (!this._upstream) {
      this.markSlice(modelName, indexName, keyValue);
      return Promise.resolve();
    }
    // Coalesce partial fetches started within the same microtask tick (e.g. 50 sibling Suspense
    // rows loading lazy relations) into ONE `loadPartial` request, which the host sends as one
    // batched round trip.
    return new Promise<void>((resolve, reject) => {
      const key = this.sliceKey(modelName, indexName, keyValue);
      this._partialBatchQueue.push({ key, model: modelName, indexName, keyValue, resolve, reject });
      if (!this._partialBatchScheduled) {
        this._partialBatchScheduled = true;
        queueMicrotask(() => {
          void this.flushPartialBatchQueue();
        });
      }
    });
  }

  private async flushPartialBatchQueue(): Promise<void> {
    this._partialBatchScheduled = false;
    const queued = this._partialBatchQueue.splice(0, this._partialBatchQueue.length);
    if (queued.length === 0) return;
    // Deduplicate identical `(model, indexName, keyValue)` entries within the tick.
    const grouped = new Map<
      string,
      { model: string; indexName: string; keyValue: string; waiters: Array<{ resolve: () => void; reject: (err: unknown) => void }> }
    >();
    for (const item of queued) {
      let g = grouped.get(item.key);
      if (!g) {
        g = { model: item.model, indexName: item.indexName, keyValue: item.keyValue, waiters: [] };
        grouped.set(item.key, g);
      }
      g.waiters.push({ resolve: item.resolve, reject: item.reject });
    }
    const unique = Array.from(grouped.values());
    // The host fetches the slices and hydrates its engine; the rows reach this tab only as row
    // fills of its live queries (RFC 0004 section 8.1).
    try {
      await this.hostSync({ kind: "loadPartial", slices: unique.map((u) => ({ model: u.model, indexName: u.indexName, keyValue: u.keyValue })) });
      for (const u of unique) this.markSlice(u.model, u.indexName, u.keyValue);
      await this._cache.client.sync();
      runInTransition(() => {
        for (const u of unique) this.notifyCollectionsForModel(u.model);
      });
      for (const u of unique) for (const w of u.waiters) w.resolve();
    } catch (err) {
      for (const u of unique) for (const w of u.waiters) w.reject(err);
    }
  }

  // ---------------------------------------------------------------------------
  // Host requests
  // ---------------------------------------------------------------------------

  /** One engine request to the host, once its engine is open; its result, or the host's error. */
  private async hostRequest(req: HostEngineRequest): Promise<unknown> {
    await this.hostInit();
    return this._port.request(req);
  }

  /** Open the host's engine with this store's schema (once; the host answers at once when open). */
  private hostInit(resumed = false): Promise<{ headSeq: number; hasSnapshot: boolean }> {
    const port = this._port;
    const { clearId } = this._cache.client;
    this._hostInit ??= (async () => {
      const init = (await port.request({ type: "init", schemaJson: JSON.stringify(this.schema), dbName: this._hostDbName, userId: this.userId, ...(clearId !== undefined && { clearId }), ...(resumed && { resumed }) })) as {
        headSeq: number;
        hasSnapshot: boolean;
        clearId: string;
        opfs?: boolean;
        schemaVersion?: number;
      };
      this.heardClear(init.clearId);
      if (init.schemaVersion !== undefined && init.schemaVersion !== this.schemaVersion) {
        // Another version of the app runs the host (RFC 0004 section 8.1).
        const info = {
          serverSchemaVersion: init.schemaVersion,
          minClientSchemaVersion: init.schemaVersion,
          reason: this.schemaVersion < init.schemaVersion ? "the engine host runs a newer schema: reload this tab" : "the engine host runs an older schema: reload the app's other tabs",
        };
        this._upgradeRequired.set(info);
        this._onUpgradeRequired?.(info);
        throw new UpgradeRequiredError(info);
      }
      this._persistenceBackend.set(init.opfs ? "host:opfs" : "host:memory");
      await this.refreshHostState();
      return init;
    })();
    const attempt = this._hostInit;
    attempt.catch((err: unknown) => {
      this.refused(err, clearId);
      if (this._hostInit === attempt) this._hostInit = null;
    });
    return attempt;
  }

  /** The host's cursor, pending writes and slice markers. */
  private async refreshHostState(): Promise<void> {
    const st = (await this._port.request({ type: "syncState" })) as { headSeq: number; pending: number; slices: SavedSlice[] };
    this.applyHostStatus(st);
    // Slices the host has (restored, or another tab's): this tab reads them without a fetch.
    for (const [model, indexName, keyValue] of st.slices) this.markSlice(model, indexName, keyValue);
  }

  private applyHostStatus(st: LiveHostStatus): void {
    if (st.headSeq > this._hostHead || st.headSeq === 0) {
      const moved = st.headSeq !== this._hostHead;
      this._hostHead = st.headSeq;
      if (moved) runInTransition(() => this._hostSyncVersion.bump());
    }
    if (this._pendingCount.peek() !== st.pending) runInTransition(() => this._pendingCount.set(st.pending));
  }

  /** The host's sync loop status: cursors, durable watermark, upgrade notice. */
  private applySyncStatus(st: HostSyncStatus): void {
    this.heardClear(st.clearId);
    if (st.databaseHandedOver && !this._hostSync?.databaseHandedOver) this._onDatabaseHandedOver?.(st.databaseHandedOver.to);
    this._hostSync = st;
    for (const check of this.scopeWaiters) check();
    this._hostHead = st.headSeq;
    runInTransition(() => {
      this._pendingCount.set(st.pending);
      if (st.upgradeRequired && !this._upgradeRequired.peek()) {
        this._upgradeRequired.set(st.upgradeRequired);
        this._onUpgradeRequired?.(st.upgradeRequired);
      }
      this._hostSyncVersion.bump();
    });
  }

  private readonly leases = new Map<string, number>();
  private readonly scopeWaiters = new Set<() => void>();

  scopeStatus(key: string): ScopeSyncStatus {
    return this.hostSyncStatus?.scopes?.[key] ?? { state: "detached", error: null };
  }

  attachScope(scopeKey: string): () => void {
    const { kind } = parseScopeKey(scopeKey);
    if (!Object.values(this.schema.models).some(m => m.scope?.kind === kind)) throw new Error(`Unknown scope kind ${kind}`);
    this.leases.set(scopeKey, (this.leases.get(scopeKey) ?? 0) + 1);
    // Refused: `connect` attaches it.
    void this.hostInit().then(() => this.leases.has(scopeKey) && this.hostSync({ kind: "attachScope", scopeKey })).catch(() => {});
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const n = this.leases.get(scopeKey)! - 1;
      if (n) return void this.leases.set(scopeKey, n);
      this.leases.delete(scopeKey);
      void this._hostInit?.then(() => this.leases.has(scopeKey) || this.hostSync({ kind: "detachScope", scopeKey })).catch(() => {});
    };
  }

  /** What this tab watches, for a host that does not know it: a new one, or one that refused this tab. */
  private sendWatched(): void {
    if (this._activeSubscriptions.size > 0) this.sendSubscriptions();
    for (const scopeKey of this.leases.keys()) this.hostSync({ kind: "attachScope", scopeKey }).catch(() => {});
  }

  /** Resolves once the scope settles. While `retrying()`, a failed scope has not: the host tries it again. */
  private waitForScope(key: string, retrying: () => boolean) {
    return new Promise<ScopeSyncStatus>((resolve) => {
      const check = () => {
        const status = this.scopeStatus(key);
        const { state } = status;
        if (state !== "live" && state !== "revoked" && (state !== "error" || retrying())) return;
        this.scopeWaiters.delete(check);
        resolve(status);
      };
      this.scopeWaiters.add(check);
      check();
    });
  }

  /** One request to the host's sync loop. */
  private hostSync(req: HostSyncRequest): Promise<unknown> {
    return this._port.sync(req);
  }

  /**
   * `connect()`: the host bootstraps (or catches up) and opens its connection, for every tab on
   * it at once; resolves once it did, and this tab's cache shows it. Offline with a restored
   * replica it resolves too (the host retries in the background).
   */
  private async hostConnect(restored?: Promise<boolean>): Promise<void> {
    this._hostOnline = true;
    const { clearId } = this._cache.client;
    try {
      const st = (await this.hostSync({
        kind: "connect",
        params: { clientId: this.clientId, userId: this.userId, syncGroups: this._syncGroups, schemaVersion: this.schemaVersion, ...(clearId != null && { clearId }) },
      })) as HostSyncStatus;
      this.applySyncStatus(st);
      await this._cache.client.sync();
    } catch (err) {
      if (err instanceof UpgradeRequiredError) {
        this._upgradeRequired.set(err.info);
        this._onUpgradeRequired?.(err.info);
        throw err;
      }
      this.refused(err, clearId);
      if (err instanceof SavedDataError) throw err;
      await restored?.catch(() => false);
      if (!this._restored) throw err;
    }
  }

  private sliceKey(model: string, indexName: string, keyValue: string): string {
    return `${model}\x1f${indexName}\x1f${keyValue}`;
  }

  private markSlice(model: string, indexName: string, keyValue: string): void {
    this._hostSlices.set(this.sliceKey(model, indexName, keyValue), { model, indexName, keyValue });
  }

  private isSliceLoaded(model: string, indexName: string, keyValue: string): boolean {
    return this._hostSlices.has(this.sliceKey(model, indexName, keyValue));
  }

  /** @internal Whether `.where(field, …)` names a slice: an indexed field, whose values the server's events carry. */
  _indexed(ModelCtor: ModelClass, field: string): boolean {
    const meta = getModelMeta(ModelCtor);
    if (field === "id") return true;
    if (meta.fields.get(field)?.indexed) return true;
    for (const rel of meta.belongsTo.values()) if (rel.foreignKey === field && rel.indexed) return true;
    return false;
  }

  /**
   * @internal What a query of a model this store reads in parts binds (`null` for any other
   * model): the slice its `.where(indexedField, value)` names, or the model (`MODEL_SLICE`) when
   * it names none. Sent with the query's subscription: unless the host holds the slice whole,
   * the server answers the query and the host keeps the rows it names (section 6.8). A query
   * never loads its slice.
   */
  _sliceOf(ModelCtor: ModelClass, indexName?: string, keyValue?: string): SliceKey | null {
    const meta = getModelMeta(ModelCtor);
    const scope = this.schema.models[meta.name]?.scope;
    if (!this._upstream || meta.loadStrategy !== "partial" || (scope && scope.load !== "partial")) return null;
    return indexName === undefined || keyValue === undefined ? modelSlice(meta.name) : { model: meta.name, indexName, keyValue };
  }

  /** @internal The live entry of a query key (subscribed on first use). */
  _live(q: LiveQueryKey): LiveEntry {
    return this._cache.entry(q);
  }

  /** @internal Aggregate through a live entry. */
  _liveAggregate(
    spec: QuerySpec,
    overlay: string | undefined,
    suspend: boolean | undefined,
    slice?: { model: string; indexName: string; keyValue: string } | null,
  ): AggregateResult {
    const cache = this._cache;
    const e = cache.entry({ spec, mode: "aggregate", ...(overlay !== undefined ? { overlay } : {}), ...(slice ? { slice } : {}) });
    const r = cache.read(e, suspend);
    if (!r?.aggregate) return { groups: [] } as unknown as AggregateResult;
    return fromWireAggregateResult(r.aggregate as WireAggregateResult);
  }

  private hostGet<T extends Model>(ModelCtor: ModelClass<T>, id: string, suspend: boolean): T | undefined {
    const cache = this._cache;
    const meta = getModelMeta(ModelCtor);
    const found = (cache.pool(undefined, meta.name).get(id) ?? cache.model(undefined, meta.name, id)) as T | undefined;
    if (found) {
      // One row's lifecycle, not every row of the model.
      found._lifecycleSignal.get();
      if (!found.isDeleted) return found;
      // A deleted instance leaves the pool; a row that comes back is a new instance, so a
      // reader of a deleted row re-runs when rows of the model arrive.
      this._modelVersions.get(meta.name)?.get();
      return undefined;
    }
    if (!suspend) {
      // Re-run when rows of the model arrive.
      this._modelVersions.get(meta.name)?.get();
      // The host sends a row only to a tab that asked for it, and a scope may still be loading.
      if (this.schema.models[meta.name]?.scope) this.pointEntry(meta.name, id).version.get();
      return undefined;
    }
    const e = this.pointEntry(meta.name, id);
    const slice = this.pointSlice(meta, id);
    // One Promise for the fetch and the host's answer, so a replayed render suspends on the same one.
    if (slice || !e.result) {
      const key = `id:${meta.name}:${id}`;
      let p = this._pointLoads.get(key);
      if (!p) {
        p = (slice ?? Promise.resolve()).then(() => e.ready()).finally(() => this._pointLoads.delete(key));
        this._pointLoads.set(key, p);
      }
      e.version.get();
      suspendOn(p);
      return undefined;
    }
    const r = cache.read(e, true);
    if (!r?.ids?.includes(id)) return undefined;
    const m = cache.model(undefined, meta.name, id) as T | undefined;
    m?._lifecycleSignal.get();
    return m && !m.isDeleted ? m : undefined;
  }

  private pointEntry(model: string, id: string): LiveEntry {
    return this._cache.entry({ spec: { model }, mode: "get", ids: [id] });
  }

  /** A row of a model that is not loaded whole, which the server was not asked for yet: its fetch. */
  private pointSlice(meta: ReturnType<typeof getModelMeta>, id: string): Promise<void> | null {
    const source = this.schema.models[meta.name];
    if (source?.scope || source?.syncMode === "query-only" || source?.syncMode === "server-only") return null;
    if (!this._upstream || meta.loadStrategy === "instant" || meta.loadStrategy === "local") return null;
    if (this.isSliceLoaded(meta.name, "id", id)) return null;
    const loadKey = `id:${meta.name}:${id}`;
    let p = this._inFlightLoads.get(loadKey);
    if (!p) {
      p = this.loadPartialSlice(meta.name, "id", id).finally(() => {
        this._inFlightLoads.delete(loadKey);
      });
      this._inFlightLoads.set(loadKey, p);
    }
    return p;
  }

  /**
   * Fetch a row into the cache (RFC 0004 section 8.3): resolves with the model, or `undefined`
   * when there is none. The row stays cached `dehydrateAfterMs` (longer while a view shows it).
   */
  async load<T extends Model>(ModelCtor: ModelClass<T>, id: string): Promise<T | undefined> {
    const meta = getModelMeta(ModelCtor);
    const e = this.pointEntry(meta.name, id);
    await this.pointSlice(meta, id);
    await e.ready();
    return this.hostGet(ModelCtor, id, false);
  }

  /**
   * Subscribe a query and wait for its first result (route loaders, hover, tests): a later
   * read of the same query is answered from the cache.
   */
  async preload(query: { _liveEntry(): LiveEntry | null }): Promise<void> {
    const e = query._liveEntry();
    if (!e) return;
    const release = this._cache.hold(e);
    try {
      await e.ready();
    } finally {
      release();
    }
  }

  /**
   * Whether a query waits for the host (reactive; RFC 0004 section 10.4): its first result has
   * not arrived, or this tab's writes to its model have not been processed yet, so the host's
   * re-run may still change it. `useQueryPending` shows this after a delay.
   */
  queryPending(query: { _liveEntry(): LiveEntry | null }): boolean {
    const e = query._liveEntry();
    if (!e) return false;
    e.version.get();
    if (e.status === "pending") return true;
    return this._cache.writesInFlight(e.view, e.model);
  }

  /**
   * Whether a read of `query` answers now, without waiting for the host: its result is cached.
   * A view whose queries are all cached can render in the event's own frame instead of in a
   * transition (RFC 0004 section 10.4). Not reactive.
   */
  isCached(query: { _liveEntry(): LiveEntry | null }): boolean {
    const e = query._liveEntry();
    return !e || e.status !== "pending";
  }

  /** Whether a query's result is cached: `"pending"` until the host answered it first. */
  queryStatus(query: { _liveEntry(): LiveEntry | null }): LiveEntryStatus {
    const e = query._liveEntry();
    return e ? e.status : "ready";
  }

  /**
   * Resolves once everything this store sent the host (writes, subscriptions, engine requests) is processed and the updates carrying it are applied. Tests
   * and tools; an app reads `queryStatus` or suspends instead.
   */
  async settled(): Promise<void> {
    for (let i = 0; i < 20; i++) {
      const before = this._cache.client.updates;
      await this._cache.client.sync();
      if (this._cache.client.updates === before + 1 && this._partialBatchQueue.length === 0) return;
    }
  }

  /** @internal The host behind the port was replaced (leader failover), or the tab reached it on a new port. */
  _rebindHost(port?: SharedPortLike): void {
    if (port) this._port.rebind(port);
    this._hostInit = null;
    this._clearing = null;
    // The new host knows nothing of this tab's sync. It hears first that this tab shows rows of
    // the replica (`resumed`), so it removes none as it opens. It is asked to connect before the live
    // queries are sent again, so a new host with an empty replica holds them for its bootstrap
    // (the views keep their screen, RFC 0004 section 6.8); then the tab's slices. Not when the
    // saved data was cleared since this tab connected: the app connects it.
    const cache = this._cache;
    // What was queued for the old host would reach the new one before that; `rebind` sends it again.
    cache.client.dropQueued();
    const opened = this.hostInit(true);
    if (!this._hostOnline) cache.client.rebind(port);
    const rebound = !this._hostOnline;
    void (async () => {
      const on = this._port.port;
      const reopen = async (err: unknown): Promise<boolean> => {
        // The app did not ask to open it here, so it does not try again.
        if (!(err instanceof SavedDataError) || err.code !== "unreadable") return false;
        await new Promise((r) => setTimeout(r, REOPEN_MS));
        return this._port.port === on && this.hostInit(true).then(() => true, reopen);
      };
      const open = await opened.then(() => true, reopen);
      if (this._port.port !== on) return;
      const connected = open && this._hostOnline ? this.hostConnect() : undefined;
      if (open) this.sendWatched();
      if (!rebound) cache.client.rebind(port);
      const slices = [...this._hostSlices.values()];
      if (open && slices.length > 0) await this.hostSync({ kind: "loadPartial", slices });
      await connected;
    })().catch(() => {});
  }

  /** Per collection: forget how far it was paged, and return the live entries of its pages. */
  private readonly _collectionPages = new WeakMap<ReactiveCollection<any>, { reset(): LiveEntry[] }>();

  /**
   * A collection is a page of its slice's rows: the query `index = key` (each field of the
   * index equal to its part of the key) with the collection's
   * order, a limit (`pageSize`, more after each `loadMore`) and the total. Its query has a
   * limit, so a partial model's slice is never downloaded for it (RFC 0004 section 6.8): the
   * server answers the page, and the host keeps its rows.
   */
  private hostCollection<T extends Model>(
    ModelCtor: ModelClass<T>,
    indexName: string,
    keyValue: string,
    colKey: string,
    subHash: number,
    pageSize: number,
    sort: SortField | null,
  ): ReactiveCollection<T> {
    const cache = this._cache;
    const meta = getModelMeta(ModelCtor);
    const slice = this._sliceOf(ModelCtor, indexName, keyValue);
    const parts = indexKeyFields(this.schema, meta.name, indexName, keyValue).map(([field, value]): FilterExpr => ({ type: "eq", field, value }));
    const filter = parts.length === 1 ? parts[0]! : { type: "and" as const, clauses: parts };
    const keyOf = (limit: number): LiveQueryKey => ({
      spec: { model: meta.name, filter, ...(sort ? { sort: [sort] } : {}), limit, includeTotal: true },
      mode: "rows",
      ...(slice ? { slice } : {}),
    });
    const entryOf = (limit: number) => cache.entry(keyOf(limit));
    /** Rows asked for, and the limit of the page that shows (the larger one once it is in). */
    let limit = pageSize;
    let shown = pageSize;
    let more: Promise<void> | null = null;
    let watched = false;
    let release: (() => void) | null = null;
    /** The page that shows: the one asked for, or while that loads, the one before. */
    const page = (): LiveEntry => {
      const wanted = entryOf(limit);
      // Read by every reader, so the larger page's arrival re-runs them.
      wanted.version.get();
      if (limit === shown) return wanted;
      if (wanted.status !== "pending") {
        shown = limit;
        return wanted;
      }
      const prev = entryOf(shown);
      prev.version.get();
      return prev;
    };
    /** The page that shows, if it is subscribed: a read that must not subscribe (a dehydrated collection stays so). */
    const loaded = (): LiveEntry | undefined => {
      const wanted = cache.peek(keyOf(limit));
      wanted?.version.get();
      if (limit === shown || (wanted && wanted.status !== "pending")) return wanted;
      const prev = cache.peek(keyOf(shown));
      prev?.version.get();
      return prev;
    };
    const hold = () => {
      release?.();
      release = watched ? cache.hold(entryOf(limit)) : null;
    };
    const scope = this.schema.models[meta.name]?.scope;
    const scopeKey = this._upstream && scope?.foreignKey === indexName ? `${scope.kind}:${keyValue}` : undefined;
    let lease: (() => void) | undefined;
    let loads = 0;
    /** Runs while a suspended read may still become a watcher: React does not say when its view is gone. */
    let expected: ReturnType<typeof setTimeout> | undefined;
    const expectWatcher = () => {
      clearTimeout(expected);
      expected = setTimeout(abandon, UNWATCHED_SCOPE_WAIT_MS);
      (expected as { unref?: () => void }).unref?.();
    };
    const settleExpected = () => { clearTimeout(expected); expected = undefined; };
    /** Nobody watches: a reader's load stops waiting for a scope that fails, and the scope can close. */
    const abandon = () => {
      settleExpected();
      for (const check of this.scopeWaiters) check();
      releaseIfIdle();
    };
    const acquire = () => { if (scopeKey) lease ??= this.attachScope(scopeKey); };
    const releaseIfIdle = () => { if (!watched && !expected && !loads) { lease?.(); lease = undefined; } };
    const partial = () => !scope && this._upstream && meta.loadStrategy === "partial";
    // Revocation is a settled, empty result. Never expose a cached page during the purge.
    const unavailable = () => {
      const state = scopeKey && this.scopeStatus(scopeKey).state;
      return state === "revoked" || state === "evicting";
    };
    const col = new ReactiveCollection<T>({
      modelName: meta.name,
      indexName,
      keyValue,
      getItems: () => {
        if (unavailable()) return [];
        const e = page();
        if (!e.result || e.result.error) return [];
        return cache.items(e, e.result) as T[];
      },
      hydrator: {
        isHydrated: () => {
          if (unavailable()) return true;
          if (scopeKey && this.scopeStatus(scopeKey).state !== "live") return false;
          const e = loaded();
          return e !== undefined && e.status !== "pending";
        },
        ensureHydrated: async (failFast = false) => {
          acquire();
          loads++;
          if (scopeKey && !failFast && !watched) expectWatcher();
          const e = page();
          const held = cache.hold(e);
          try {
            if (scopeKey) {
              const { state, error } = await this.waitForScope(scopeKey, () => !failFast && (watched || expected !== undefined));
              if (state === "error" && failFast) throw new Error(error ?? state);
              if (state === "error" || unavailable()) return;
              // The page is of the server once the scope is live, not of the rows that were here.
              if (scope?.load === "partial") await this.hostSync({ kind: "scopeAnswers", scopeKey });
              await cache.client.sync();
            }
            await e.ready();
          } finally {
            held();
            loads--;
            // The view renders the rows, and watches them, only after this.
            if (!failFast && expected) expectWatcher();
            releaseIfIdle();
          }
        },
        hasMore: () => !unavailable() && (loaded()?.result?.hasNext ?? false),
        count: () => {
          if (unavailable()) return 0;
          const r = loaded()?.result;
          return r?.total ?? r?.ids?.length ?? 0;
        },
        loadMore: (rows = pageSize) => {
          if (unavailable()) return Promise.resolve();
          if (more) return more;
          const cur = page();
          if (!cur.result?.hasNext) return cur.ready();
          // The page that shows stays (held) until the larger one is in.
          const keep = cache.hold(cur);
          limit = Math.min(shown + Math.max(1, Math.floor(rows)), DEFAULT_QUERY_LIMITS.maxLimit);
          const wanted = entryOf(limit);
          const held = cache.hold(wanted);
          hold();
          more = wanted.ready().finally(() => {
            more = null;
            keep();
            held();
          });
          return more;
        },
        onWatched: () => {
          watched = true;
          settleExpected();
          acquire();
          hold();
          if (scope) return;
          const pendingTimer = this._dehydrateTimers.get(colKey);
          if (pendingTimer) {
            clearTimeout(pendingTimer);
            this._dehydrateTimers.delete(colKey);
          }
          const prev = this._activeSubscriptions.get(subHash) ?? 0;
          this._activeSubscriptions.set(subHash, prev + 1);
          if (prev === 0) this.sendSubscriptions();
        },
        onUnwatched: () => {
          watched = false;
          hold();
          abandon();
          if (scope) return;
          const prev = this._activeSubscriptions.get(subHash) ?? 0;
          if (prev <= 1) {
            this._activeSubscriptions.delete(subHash);
            this.sendSubscriptions();
          } else {
            this._activeSubscriptions.set(subHash, prev - 1);
          }
          if (partial() && this._dehydrateAfterMs >= 0) {
            const existingTimer = this._dehydrateTimers.get(colKey);
            if (existingTimer) clearTimeout(existingTimer);
            const timer = setTimeout(() => {
              this._dehydrateTimers.delete(colKey);
              const curCol = this._collections.get(colKey);
              if (!curCol || curCol.isWatched) return;
              if (this._alwaysDehydrateOnIdle) this.dehydrateSlice(curCol);
            }, this._dehydrateAfterMs);
            if (typeof timer === "object" && "unref" in timer && typeof timer.unref === "function") timer.unref();
            this._dehydrateTimers.set(colKey, timer);
          }
        },
      },
    });
    this._collectionPages.set(col, {
      reset: () => {
        const limits = new Set([pageSize, shown, limit]);
        if (!more) limit = shown = pageSize;
        return [...limits].flatMap((n) => cache.peek(keyOf(n)) ?? []);
      },
    });
    return col;
  }

  private notifyCollectionsForModel(modelName: string): void {
    for (const col of this._collections.values()) {
      if (col.modelName === modelName) {
        col.notifyChanged();
      }
    }
  }

  /** The partial slices' subscription hashes this tab watches, for the host's upstream. */
  private sendSubscriptions(): void {
    if (this._upstream) void this._port.updateSubscriptions(Array.from(this._activeSubscriptions.keys())).catch(() => {});
  }

  private sendAwareness(frame: AwarenessFrame): void {
    if (this._upstream) this._port.sendAwareness(frame);
  }

  private ensureAwarenessSignal(channel: string): Signal<Map<string, AwarenessFrame>> {
    let sig = this._awareness.get(channel);
    if (!sig) {
      sig = signal(new Map<string, AwarenessFrame>(), { equals: () => false });
      this._awareness.set(channel, sig);
    }
    return sig;
  }

  private awarenessFrame(
    channel: string,
    payload: Uint8Array,
    kind?: AwarenessFrame["kind"],
  ): AwarenessFrame {
    const frame: AwarenessFrame = {
      channel,
      clientId: this.clientId,
      userId: this.userId,
      payload,
      timestampMs: Date.now(),
    };
    if (kind) frame.kind = kind;
    return frame;
  }

  /** A new connection knows nothing about us: send our states, and ask for the peers'. */
  private announceAwareness(): void {
    if (!this._upstream) return;
    for (const channel of this._awarenessWatched) {
      this.sendAwareness(this.awarenessFrame(channel, EMPTY_PAYLOAD, "query"));
    }
    if (this._awarenessPaused) return;
    for (const [channel, payload] of this._awarenessLocal) {
      this.sendAwareness(this.awarenessFrame(channel, payload));
    }
  }

  /** Remove peers' states that match `gone`. A channel's signal only changes if something was removed. */
  private removeAwareness(gone: (frame: AwarenessFrame) => boolean): void {
    for (const sig of this._awareness.values()) {
      const current = sig.peek();
      let next: Map<string, AwarenessFrame> | null = null;
      for (const [clientId, frame] of current) {
        if (clientId === this.clientId || !gone(frame)) continue;
        next ??= new Map(current);
        next.delete(clientId);
      }
      if (next) sig.set(next);
    }
  }

  /** Without a connection we would not hear peers leave. Tabs of this browser are not affected. */
  private dropRemoteAwareness(): void {
    this.removeAwareness((frame) => frame.connectionId !== undefined);
  }

  private handleIncomingAwareness(frame: AwarenessFrame): void {
    if (frame.kind === "gone") {
      if (!frame.connectionId) return;
      this.removeAwareness(
        (f) => f.connectionId === frame.connectionId && f.userId === frame.userId,
      );
      return;
    }
    if (frame.kind === "query") {
      const mine = this._awarenessLocal.get(frame.channel);
      if (mine && frame.clientId !== this.clientId && !this._awarenessPaused) {
        this.sendAwareness(this.awarenessFrame(frame.channel, mine));
      }
      return;
    }
    const sig = this.ensureAwarenessSignal(frame.channel);
    const current = sig.peek();
    if (frame.payload.byteLength === 0) {
      if (!current.has(frame.clientId)) return;
      const next = new Map(current);
      next.delete(frame.clientId);
      sig.set(next);
      return;
    }
    const next = new Map(current);
    next.set(frame.clientId, frame);
    sig.set(next);
  }

  private handleIncomingCrdtRelay(frame: CrdtRelayFrame): void {
    if (frame.clientId === this.clientId) return;
    const inst = this._pool.get(frame.model)?.get(frame.id);
    if (inst) {
      inst._applyEphemeralCrdtUpdate(frame.field, frame.update);
    }
  }
}
