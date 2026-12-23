/**
 * The engine host's sync loop (RFC 0004 sections 4, 6.8 and 8.1): connect,
 * bootstrap, catch-up, sequence-gap repair, live server batches, partial
 * loads, sync groups and revocation, partitioned workspaces, the speculative
 * relay's durable watermark, reconnects and rebootstraps all run here, in
 * the host. Rows go from the transport into the engine and never to a tab:
 * a tab sends small explicit requests (`connect`, `setSyncGroups`,
 * `loadPartial`, ...) and reads the status the host pushes (`HostSyncStatus`);
 * the only rows it receives are the row fills of its live updates.
 *
 * Several tabs share one loop. What they ask for is united: the host syncs
 * the union of the sync groups of its tabs, keeps a partial slice while any
 * tab that loaded it keeps it, and stays online while any tab wants to be.
 *
 * All sync work that changes the engine runs on one chain, in order: the
 * bootstrap or catch-up, server batches (a batch committed while a catch-up
 * is fetched applies after it), partial loads, purges, rebootstraps and
 * rollbacks. Engine writes go through `OpfsWorkerHost` (sliced through the
 * host's queue when large), so queries are answered between slices.
 */

import { encodeRows, decodeRow, decodeRows } from "./row-codec.ts";
import { ScopeSources, type ScopeSyncStatus } from "./scope-sources.ts";
import type { StreamRelayFrame } from "./types.ts";
import type { DroppedWrite, HostAddress, OpfsWorkerHost } from "./opfs-worker.ts";
import { yieldMacrotask } from "./opfs-worker.ts";
import {
  type BootstrapResult,
  checkedSyncGroups,
  type ConnectionState,
  type PartialLoadRequest,
  type PartialLoadResult,
  syncFetchSignal,
  type SyncTransport,
  UpgradeRequiredError,
  type UpgradeRequiredInfo,
} from "./transport.ts";
import {
  type CommittedEvent,
  type IdClash,
  type MutationOp,
  type PartitionCursorMap,
  type PendingMutation,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type ServerBatch,
  isRowDeleted,
  modelSubscriptionHash,
  subscriptionHash,
} from "./types.ts";
import { opToRustJson } from "./engine-binding.ts";
import { encodeCompositeIndexKey, indexKeyFields } from "./query-types.ts";
import type { HostTrace } from "./host-trace.ts";

/** What the host pushes to its tabs (`syncStatus`), from which a store serves its sync observables. */
export interface HostSyncStatus {
  scopes: Record<string, ScopeSyncStatus>;
  connection: ConnectionState;
  /** The replica holds the server's state once: a bootstrap or catch-up finished, or a replica was restored. */
  bootstrapped: boolean;
  /** Sync work in progress: rows ingested so far of the bootstrap or catch-up running. */
  syncing: { phase: "bootstrap" | "catchUp" | "rebootstrap" | "rollback"; rows: number; totalRows?: number } | null;
  headSeq: number;
  partitionSeqs: PartitionCursorMap;
  /** The speculative relay's durable watermark (`null`: everything applied is durable). */
  durableSeq: number | null;
  /** This host's writes committed above the durable watermark, held for a possible replay. */
  provisional: number;
  /** Writes the host holds for the server. */
  pending: number;
  /** The sync groups the host syncs (the union of its tabs'). */
  syncGroups: string[];
  /** The last sync error (cleared by the next success). */
  error: string | null;
  upgradeRequired: UpgradeRequiredInfo | null;
  /** IDs that live rows of two partitions share (up to 100): the app reused an ID. */
  idClashes?: IdClash[];
  /** Writes saved by an earlier session that this host could not restore (up to 100). */
  droppedWrites?: DroppedWrite[];
  /**
   * The host of another build of the app (an older worker whose tabs are still open) keeps the
   * local database and did not hand it over (`OpfsWorkerHostOptions.onDatabaseUnavailable`):
   * this host runs without it. It loaded from the server and saves nothing.
   */
  localDatabaseUnavailable?: boolean;
  /**
   * The host handed the local database to the host of another build of the app (a tab opened
   * or reloaded on that build) and is closed: nothing this tab asks is answered any more. `to`
   * is the worker of the host that has it now (`null` when a tab cannot connect to it): a tab
   * that speaks its protocol connects to it, any other reloads the page
   * (`createBrowserSyncbase`). The writes the tab made are in the replica.
   */
  databaseHandedOver?: { to: HostAddress | null };
}

/** A tab's part in the sync loop. */
export interface HostSyncTabParams {
  clientId: string;
  userId: string;
  syncGroups: string[];
  schemaVersion: number;
}

/** A partial slice (`store.where(Model, index, value)` of a partial model). */
export interface SliceKey {
  model: string;
  indexName: string;
  keyValue: string;
}

/**
 * What a query of a partial model binds when its filter names no slice: the model. Its hash is
 * the model's (`modelSubscriptionHash`), which every event of the model carries, so the host
 * follows such a query as it follows a slice's. Only ever a window: the model is never loaded.
 */
export function modelSlice(model: string): SliceKey {
  return { model, indexName: "*", keyValue: "" };
}

export function isModelSlice(slice: SliceKey): boolean {
  return slice.indexName === "*";
}

/** What `SharedSyncbaseHost` gives the loop. */
export interface HostSyncDeps {
  scopeTransport?(key: string): SyncTransport;
  relay?(frame: StreamRelayFrame): void;
  clearStream?(key: string, rows?: RowKey[], seq?: number): void;
  maxCachedScopes?: number;
  scopeDetachMs?: number;
  transport(): SyncTransport | null;
  /** The engine host, open (the engine initialized with the app's schema). */
  ready(): Promise<OpfsWorkerHost>;
  /** Run a task on the host's queue (RFC 0004 section 10.3). */
  run<T>(priority: 0 | 1 | 2, task: () => Promise<T>): Promise<T>;
  /** Something changed the engine: tabs get their live updates. */
  flushLive(): void;
  /** Send the host's pending writes this connection has not carried. */
  sendLiveWrites(): Promise<void>;
  /** The union of the tabs' live subscription hashes (watched collections). */
  subscriptions(): number[];
  /**
   * A first bootstrap is loading these models (a model goes once its rows are all in):
   * live queries of a loading model wait, so their first answer is final (section 6.8).
   */
  holdModels(models: ReadonlySet<string>): void;
  /**
   * Before a slice's rows are fetched: resolves once the server answered the queries waiting
   * for it (RFC 0004 section 6.8), so the slice's large read does not delay the screen's small
   * ones on the server.
   */
  beforeSliceFetch?(slices: SliceKey[]): Promise<void>;
  /** Whether a tab's live query binds the slice (it stays loaded while one does). */
  sliceBound?(slice: SliceKey): boolean;
  /**
   * Slices left the replica (a rebootstrap cleared it): live queries that bind one are held
   * with the result they show until it is back (RFC 0004 section 6.8); `reload` slices are
   * loaded again for them, the others the caller loads itself (then `slicesReady`). `cleared`:
   * every row left, so every query the server answers is held, also one whose window the host
   * does not follow yet (it runs on the replica's rows until it could ask the server).
   */
  slicesDropped?(slices: SliceKey[], reload: ReadonlySet<string>, cleared?: boolean): void;
  /** Slices are in again: the queries held for them run on the replica. */
  slicesReady?(slices: SliceKey[]): void;
  /**
   * A server batch (or a catch-up page) was applied: queries the server answers for a slice
   * the replica holds only a part of are asked again when it can change their answer (RFC 0004
   * section 6.8, "windows"). Without a batch: every such query (rows left with their sync group).
   */
  batchApplied?(batch: ServerBatch | null): void;
  /**
   * The replica holds the server's state as of a head the server gave this host (the bootstrap
   * or catch-up that precedes every connect answers with it) and what the connection delivered
   * since: views kept from a previous host may run on it (RFC 0004 section 6.8).
   */
  caughtUp?(): void;
  /** Phases of loads, for benchmarks (`host-trace.ts`). */
  trace?: HostTrace;
  releaseModel(model: string): void;
  status(status: HostSyncStatus): void;
  /** `transport.connect` resolved: a transport without connection events is connected from now on. */
  opened(transport: SyncTransport): void;
}

/** Rows encoded and hydrated per queue task of a bootstrap (encoding 512 rows of 1 KB takes about 0.3 ms). */
export const BOOTSTRAP_CHUNK = 512;
/** Rows per catch-up page asked of the server. */
const DELTA_PAGE = 250;

/** A custom transport can ignore its signal. Never let a stale HTTP read
 * keep a revoke waiting on the publication queue. */
function readUntilAbort<T>(read: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
    read.then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
  });
}

function readPartials(transport: SyncTransport, reqs: PartialLoadRequest[], signal: AbortSignal) {
  const read = reqs.length === 1 || !transport.fetchPartialBatch
    ? Promise.all(reqs.map(r => transport.fetchPartial(r, signal)))
    : transport.fetchPartialBatch(reqs, signal);
  return readUntilAbort(read, signal);
}

interface SyncTab {
  params: HostSyncTabParams | null;
  /** The tab wants the host online (`connect` without a later `offline`). */
  online: boolean;
}

/** `idle --goOnline--> connecting --ok--> online`; `--error--> idle` (a retry is scheduled while a tab wants to be online). */
type UpstreamState =
  | { status: "idle" }
  | { status: "connecting"; promise: Promise<void> }
  | { status: "online" };

export class HostSync {
  private readonly _deps: HostSyncDeps;
  private readonly _tabs = new Map<string, SyncTab>();
  /** Server batches, catch-up, partial loads and resets, in order. */
  private _chain: Promise<unknown> = Promise.resolve();
  private _chainDepth = 0;
  private groupTransition: Promise<unknown> = Promise.resolve();
  private purgePending = false;
  private _authEpoch = 0;
  private _auth = new AbortController();
  private _attempt = new AbortController();
  private _socketSignal?: AbortSignal;
  private _repair?: { error?: unknown };
  readonly scopes = new ScopeSources({
    ready: () => this._deps.ready(),
    transport: key => this._deps.scopeTransport!(key),
    params: () => ({ ...this.defaultParams(), syncGroups: this.groups() }),
    online: () => !this._disposed && this.wantsOnline(),
    publish: fn => this.enqueue(fn),
    apply: (host, batch, key) => this.applyBatch(host, batch, key),
    status: () => this.pushStatus(),
    flush: () => this._deps.flushLive(),
    relay: frame => this._deps.relay?.(frame),
    clear: (key, rows, seq) => this._deps.clearStream?.(key, rows, seq),
    limit: () => this._deps.maxCachedScopes ?? 32,
    grace: () => this._deps.scopeDetachMs ?? 15000,
  });
  private _upstream: UpstreamState = { status: "idle" };
  private _bootstrapped = false;
  /** Only a successful snapshot can grow coverage. A request can only narrow it. */
  private _heldGroups: string[] | null = null;
  private _requestedGroups: string[] | null = null;
  private get groupsBehind(): boolean {
    return !!this._requestedGroups?.some(g => !this._heldGroups?.includes(g));
  }
  private _connection: ConnectionState = "disconnected";
  private _syncing: HostSyncStatus["syncing"] = null;
  private _error: string | null = null;
  private _upgradeRequired: UpgradeRequiredInfo | null = null;
  /** Tab intent survives a failed replacement. Only loaded slices go to disk. */
  private readonly _desiredSlices = new Map<string, { slice: SliceKey; tabs: Set<string>; gen: number; loaded: boolean }>();
  private _sliceGeneration = 0;
  private readonly _slices = new Map<string, SliceKey>();
  private _readEpoch = 0;
  /**
   * Slices the replica holds only a part of (RFC 0004 section 6.8, "windows"): the rows the
   * server's answers to queries of them named. Subscribed like a loaded slice, so the rows the
   * replica has of them stay current; never complete, so a query of one is asked of the server.
   */
  private readonly _windows = new Map<string, Window>();
  /** Rows followed by id because this host wrote them (`followWrites`). */
  private readonly _written = new Map<string, SliceKey>();
  /** `followWrites` changed the set since the connection was last given it. */
  private _followedAnew = false;
  private _slicesRestored = false;
  private readonly _partialLoads = new Map<string, Promise<void>>();
  /** Slices being fetched: subscribed before their rows are asked for (section 8.9). */
  private readonly _fetching = new Map<string, { slice: SliceKey; n: number }>();
  /** The instant models (held whole: subscribed with their model hash), from the host's schema. */
  private _schema: SchemaDescriptor | null = null;
  private _instant: string[] | null = null;
  /** The subscription set last given to the transport (sorted, joined). */
  private _sentSubs: string | null = null;
  /** Speculative relay (RFC 0002 section 8.1). */
  private _durableSeq: number | null = null;
  private _provisionalHead = 0;
  private readonly _provisional = new Map<string, { seq: number; mutation: PendingMutation }>();
  private _rollback: Promise<void> | null = null;
  private _retry: ReturnType<typeof setTimeout> | null = null;
  private _resyncRetry: ReturnType<typeof setTimeout> | null = null;
  private _resyncAttempt = 0;
  private _retryAttempt = 0;
  private _statusScheduled = false;
  private _disposed = false;
  private _active = false;
  private readonly _chunk: number;
  private readonly _retryBaseMs: number;
  /** Models held for a first bootstrap (`holdModels`), released as their rows come in. */
  private readonly _held = new Set<string>();
  /** A tab asked to connect and the engine was not open yet (`prepareConnect`). */
  private _connectRequested = false;

  constructor(deps: HostSyncDeps, opts: { bootstrapChunkRows?: number; retryBaseDelayMs?: number } = {}) {
    this._deps = deps;
    this._chunk = Math.max(1, opts.bootstrapChunkRows ?? BOOTSTRAP_CHUNK);
    this._retryBaseMs = Math.max(1, opts.retryBaseDelayMs ?? 500);
  }

  /**
   * A tab asked to connect (called synchronously when the request arrives, before anything else
   * of that tab runs): when the replica is empty, a first bootstrap follows, so live queries of
   * the instant models wait for it from now on (RFC 0004 section 6.8). A tab reaching a new,
   * empty host (failover) asks to connect before it subscribes again, so its views keep the
   * screen they have until the bootstrap answers them.
   */
  prepareConnect(host: OpfsWorkerHost | null): void {
    this._connectRequested = true;
    this.preparePending(host);
  }

  /**
   * The decision of `prepareConnect` once the engine is open (a connect can arrive while it
   * opens): called again before a live message of any tab runs.
   */
  preparePending(host: OpfsWorkerHost | null): void {
    if (!this._connectRequested || !host?.engine) return;
    this._connectRequested = false;
    if (this._bootstrapped || !this._deps.transport() || this._upstream.status !== "idle") return;
    if (this.replicaRestored(host)) return;
    this.hold(new Set(this.instantModels(host)));
  }

  private hold(models: ReadonlySet<string>): void {
    const fresh = new Set([...models].filter((m) => !this._held.has(m)));
    if (fresh.size === 0) return;
    for (const m of fresh) this._held.add(m);
    this._deps.holdModels(fresh);
  }

  private release(model: string): void {
    if (!this._held.delete(model)) return;
    this._deps.releaseModel(model);
  }

  private releaseAll(): void {
    for (const m of [...this._held]) this.release(m);
  }

  /** A tab asked for sync (`connect`): server messages are the loop's from then on, not relayed to tabs. */
  get active(): boolean {
    return this._active;
  }

  get connection(): ConnectionState {
    return this._connection;
  }

  private get authEpoch(): number { return this._authEpoch; }
  get readEpoch(): number { return this._readEpoch; }

  /** HTTP requests can also run offline. When live, a socket loss must release the queue. */
  fetchSignal(parent = this._socketSignal?.aborted ? undefined : this._socketSignal, bounded = true): AbortSignal {
    return syncFetchSignal(parent, this._auth.signal, bounded);
  }

  private whileLoading<T>(load: () => Promise<T>): Promise<T> {
    return this._deps.transport()?.whileLoading?.(load) ?? load();
  }

  // -- tabs ---------------------------------------------------------------------

  /** A tab connects: its sync groups join the union, and the host goes online (bootstrap or catch-up, then the connection). */
  async connect(tabId: string, params: HostSyncTabParams): Promise<void> {
    const host = await this._deps.ready();
    // A tab of another version of the app than the host's (RFC 0004 section 8.9): its queries
    // and writes name another schema, so it does not sync through this host. An older tab
    // reloads; a newer one waits for the old host to go (the app's other tabs reload).
    const tabVersion = params.schemaVersion ?? 1;
    if (tabVersion !== host.schemaVersion) {
      throw new UpgradeRequiredError({
        serverSchemaVersion: host.schemaVersion,
        minClientSchemaVersion: host.schemaVersion,
        reason: tabVersion < host.schemaVersion ? "the engine host runs a newer schema: reload this tab" : "the engine host runs an older schema: reload the app's other tabs",
      });
    }
    this._active = true;
    const tab = this.tab(tabId);
    tab.params = { ...params, syncGroups: [...checkedSyncGroups(params.syncGroups)] };
    tab.online = true;
    this.restoreSlices(host);
    // A restored replica is usable at once; the catch-up follows.
    if (this.replicaRestored(host)) this._bootstrapped = true;
    await this.applyGroups();
    try {
      await this.goOnline();
    } catch (err) {
      // An upgrade block is final; any other error leaves the host usable offline from a restored
      // replica (a retry follows), so only a host with nothing to show reports it to the tab.
      if (err instanceof UpgradeRequiredError || !this._bootstrapped) throw err;
    }
  }

  /** A tab goes offline (`store.disconnect()`); the connection closes once no tab wants it. */
  offline(tabId: string): void {
    const tab = this._tabs.get(tabId);
    if (tab) tab.online = false;
    if (!this.wantsOnline()) this.scopes.stop();
    this.maybeGoIdle();
  }

  /** A tab went away: its sync groups and slices leave the union. */
  detach(tabId: string): void {
    this.scopes.releaseTab(tabId);
    if (!this._tabs.delete(tabId)) return;
    if (!this.wantsOnline()) this.scopes.stop();
    for (const [key, s] of this._desiredSlices) {
      s.tabs.delete(tabId);
      if (!s.tabs.size) this.releaseSlice(key);
    }
    this.maybeGoIdle();
  }

  /**
   * A tab's sync groups change (`store.setSyncGroups`): rows outside the new union are purged
   * at once; when the union grew, the host bootstraps the new groups' rows (and reconnects so the
   * server sends their changes). Resolves with the number of rows purged.
   */
  setSyncGroups(tabId: string, groups: string[]): Promise<number> {
    const tab = this.tab(tabId);
    return this.changeGroups(() => {
      tab.params = { ...(tab.params ?? this.defaultParams()), syncGroups: [...checkedSyncGroups(groups)] };
    });
  }

  private changeGroups(update: () => void): Promise<number> {
    const run = this.groupTransition.then(() => {
      update();
      return this.applyGroups(true);
    });
    // Serialize local purges, not network repair. A later revoke must be
    // able to cancel a growth bootstrap or handshake that is still waiting.
    this.groupTransition = run.catch(() => {});
    return run.then(async change => {
      if (!change) return 0;
      if (change.epoch === this.authEpoch) {
        if (this.wantsOnline()) await this.goOnline();
        else if (this.groupsBehind && this._bootstrapped) {
          const signal = this._auth.signal;
          await this.enqueue(() => this.rebootstrap(signal));
        }
        this.pushStatus();
      }
      return change.purged;
    });
  }

  /** The server revoked groups: they leave every tab's set. */
  private async revoke(removed: string[]): Promise<void> {
    const gone = new Set(removed);
    await this.changeGroups(() => {
      for (const t of this._tabs.values()) {
        if (t.params) t.params = { ...t.params, syncGroups: t.params.syncGroups.filter((g) => !gone.has(g)) };
      }
    });
  }

  /**
   * Fetch partial slices this host has not loaded (one `fetchPartialBatch` round trip for the
   * ones a tab asked for in one tick) into the engine; the tab keeps them until it unloads them.
   */
  async loadPartial(tabId: string, slices: SliceKey[]): Promise<void> {
    const host = await this._deps.ready();
    this.restoreSlices(host);
    const waits: Promise<void>[] = [];
    const todo: SliceKey[] = [];
    for (const s of slices) {
      const key = sliceKey(s);
      const desired = this._desiredSlices.get(key);
      if (desired) desired.tabs.add(tabId);
      else this._desiredSlices.set(key, { slice: s, tabs: new Set([tabId]), gen: ++this._sliceGeneration, loaded: this._slices.has(key) });
      if (this._slices.has(key)) continue;
      const inFlight = this._partialLoads.get(key);
      if (inFlight) {
        waits.push(inFlight);
        continue;
      }
      todo.push(s);
    }
    if (todo.length > 0) {
      const p = this.fetchSlices(host, todo);
      for (const s of todo) {
        const key = sliceKey(s);
        const tracked = p.finally(() => {
          if (this._partialLoads.get(key) === tracked) this._partialLoads.delete(key);
        });
        tracked.catch(() => {});
        this._partialLoads.set(key, tracked);
      }
      waits.push(p);
    }
    await Promise.all(waits);
  }

  private releaseSlice(key: string): void {
    this._desiredSlices.delete(key);
    this._partialLoads.delete(key);
  }

  /** A tab dropped slices (dehydration): a slice no tab keeps goes, with its rows (`keys`). */
  async unloadSlices(tabId: string, slices: SliceKey[], keys: RowKey[]): Promise<number> {
    const host = await this._deps.ready();
    // Rows written earlier that one of these slices holds go with it.
    this.followWrites(host);
    const dropped: SliceKey[] = [];
    for (const s of slices) {
      const e = this._desiredSlices.get(sliceKey(s));
      const window = this._windows.has(sliceKey(s));
      e?.tabs.delete(tabId);
      if (!e?.tabs.size) this.releaseSlice(sliceKey(s));
      if (!this._slices.has(sliceKey(s)) && !window) continue;
      // A slice a tab's live query binds stays: no mounted view loses its rows (section 6.8).
      if ((e?.tabs.size ?? 0) === 0 && !this._deps.sliceBound?.(s)) {
        this._slices.delete(sliceKey(s));
        this._windows.delete(sliceKey(s));
        dropped.push(s);
      }
    }
    if (!dropped.length) return 0;
    this.saveSlices(host);
    void this.syncSubscriptions();
    return this.evictUncovered(host, dropped, keys);
  }

  /** Remove the rows of slices no longer followed, and `keys`, unless something else holds them. */
  private evictUncovered(host: OpfsWorkerHost, dropped: SliceKey[], keys: RowKey[]): Promise<number> {
    // In line with server batches: one queued before may move a row into a slice that stays.
    return this.enqueue(async () => {
      const evict = new Map<string, RowKey>(keys.map((k) => [`${k.model}\u0000${k.id}`, k]));
      // Its rows as the replica holds them, not only the ones the tab knows of (its cache
      // entry may have gone, or never named them all).
      for (const s of dropped) {
        try {
          for (const r of decodeRows(host.engine!.scanIndex(s.model, s.indexName, s.keyValue))) evict.set(`${r.key.model}\u0000${r.key.id}`, r.key);
        } catch {}
      }
      // An unsent write keeps its row: an eviction would drop the write with it.
      this.followWrites(host);
      const covered = this.covering(host);
      const gone = [...evict.values()].filter(({ model, id }) =>
        ![host.engine!.get(model, id), host.engine!.getRawConfirmed?.(model, id)].some(row => row && covered({ model, id }, decodeRow(row))));
      return gone.length ? this.evict(host, gone) : 0;
    });
  }

  /** Whether a loaded slice, a window or a view of the whole model still holds a row, so an unload must leave it. */
  private covering(host: OpfsWorkerHost, extra: SliceKey[] = []): (key: RowKey, row: RowState) => boolean {
    const kept = [...this.slices(), ...extra, ...Array.from(this._windows.values(), w => w.slice)]
      // The window of a model outlives the views that asked for it. Only a mounted one keeps rows.
      .filter(s => !isModelSlice(s) || this._deps.sliceBound?.(s))
      .map(s => ({ s, matches: this.sliceFilter(host, s) }));
    return (key, row) => kept.some(({ s, matches }) => s.model === key.model && (isModelSlice(s) ||
      (s.indexName === "id" ? key.id === s.keyValue : matches(f => (row.fields[f] as { value?: unknown } | undefined)?.value))));
  }

  /** Whether the values `read` gives (of every field, or with `partial` of the ones that changed) fit a slice's index key. */
  private sliceFilter(host: OpfsWorkerHost, s: SliceKey) {
    const fields = indexKeyFields(this.schema(host)!, s.model, s.indexName, s.keyValue);
    return (read: (field: string) => unknown, partial = false): boolean => {
      const values = fields.map(([field, want]) => [read(field), want] as const).filter(([v]) => !partial || v !== undefined);
      return values.length > 0 && values.every(([v, want]) => v != null && (typeof want === "string" ? String(v) : v) === want);
    };
  }

  /** Whether a slice's rows are in the replica (loaded this session, or restored with it). */
  sliceLoaded(host: OpfsWorkerHost, slice: SliceKey): boolean {
    if (host.engine) this.restoreSlices(host);
    return this._slices.has(sliceKey(slice));
  }

  /**
   * Follow a slice the replica will hold a part of (a window): subscribed before the server is
   * asked for rows of it, so a change committed after the server read them reaches this host
   * (one committed before is in the rows). Resolves once the server filters by it.
   */
  async trackWindow(slice: SliceKey): Promise<void> {
    const host = await this._deps.ready();
    this.restoreSlices(host);
    const key = sliceKey(slice);
    this._written.delete(key);
    if (!this._windows.has(key) && !this._slices.has(key)) {
      this._windows.set(key, { slice: { model: slice.model, indexName: slice.indexName, keyValue: slice.keyValue }, facts: new Map() });
      this.saveSlices(host);
    }
    await this.syncSubscriptions();
  }

  /**
   * Rows the server answered a query of a window with join the replica, in line with server
   * batches. The replica catches up first when it is behind them: hydration moves the engine's
   * head to the newest row, which would skip the events in between (as for a slice,
   * `hydrateResults`); and while this host has writes pending, when it is behind the answer's
   * head at all: the answer may count a write the replica still holds as pending (the engine
   * would count it twice). A partitioned replica cannot compare its cursors with either, so it
   * catches up before it takes rows.
   *
   * `counts`: the answer carries a count or a total of `counts` rows. The engine adds what
   * this host's pending writes change in it, which it can tell only for rows whose confirmed
   * version the replica holds, so those are fetched first (`fetchPendingBases`).
   */
  async hydrateAnswer(epoch: number, rows: Array<{ key: RowKey; row: RowState }>, headSeq: number, counts?: string): Promise<void> {
    const host = await this._deps.ready();
    await this.enqueue(async () => {
      if (epoch !== this.readEpoch) return;
      if (counts !== undefined) await this.fetchPendingBases(host, counts);
      if (epoch !== this.readEpoch) return;
      const partitioned = Object.keys(host.partitionSeqs).length > 0;
      const synced = (this._bootstrapped || this.replicaRestored(host)) && Boolean(this._deps.transport()?.fetchDelta);
      const head = host.workspaceCursor;
      const newest = rows.reduce((n, r) => Math.max(n, r.row.updatedSeq ?? 0), 0);
      const behind = synced && (partitioned ? rows.length > 0 : newest > head || (headSeq > head && host.liveWrites().length > 0));
      if (!behind && rows.length === 0) return;
      if (behind) host.beginReplace();
      try {
        if (behind) await this.catchUp(host);
        if (epoch !== this.readEpoch) return;
        // In parts of a bootstrap chunk, as a slice (one ingest).
        const bytes: Uint8Array[] = [];
        for (let i = 0; i < rows.length; i += this._chunk) bytes.push(encodeRows(rows.slice(i, i + this._chunk)));
        if (bytes.length > 0) await this.write(() => host.hydrateRows(bytes));
      } finally {
        if (behind) {
          host.endReplace();
          this._deps.flushLive();
        }
      }
    });
  }

  /** Pending writes (by client event id) whose row's confirmed version was asked of the server. */
  private readonly _basesAsked = new Set<string>();

  /**
   * The confirmed rows of this host's pending writes to `model` that the replica lacks (it
   * holds a part of a partial model's rows; a rebootstrap cleared them): fetched by id, once
   * per write. A write that moves a row out of a list is then counted as one row less, not
   * as none. A command's writes to rows other than its own are not covered.
   */
  private async fetchPendingBases(host: OpfsWorkerHost, model: string): Promise<void> {
    const transport = this._deps.transport();
    const pending = host.liveWrites();
    if (this._basesAsked.size > 0) {
      const live = new Set(pending.map((m) => m.clientEventId));
      for (const cid of this._basesAsked) if (!live.has(cid)) this._basesAsked.delete(cid);
    }
    if (!transport || pending.length === 0 || this.instantModels(host).includes(model)) return;
    const engine = host.engine!;
    const ids = new Set<string>();
    const visit = (op: MutationOp): void => {
      if (op.op === "batch") for (const o of op.ops) visit(o);
      else if ((op as { model?: string }).model === model && typeof (op as { id?: unknown }).id === "string") {
        const id = (op as { id: string }).id;
        if (!engine.getRawConfirmed?.(model, id)) ids.add(id);
      }
    };
    for (const m of pending) {
      if (m.scopeKey || this._basesAsked.has(m.clientEventId)) continue;
      this._basesAsked.add(m.clientEventId);
      visit(m.op);
    }
    if (ids.size === 0) return;
    const p = this.defaultParams();
    const reqs: PartialLoadRequest[] = [...ids].map((id) => ({ model, indexName: "id", keyValue: id, syncGroups: this.sliceGroups(), schemaVersion: p.schemaVersion }));
    let results: PartialLoadResult[];
    const signal = this.fetchSignal();
    try {
      results = await readPartials(transport, reqs, signal);
      signal.throwIfAborted();
    } catch {
      // Asked again with the next answer.
      for (const m of pending) this._basesAsked.delete(m.clientEventId);
      return;
    }
    const rows = results.flatMap((r) => r.rows);
    if (rows.length > 0) await this.write(() => host.hydrateRows([encodeRows(rows)]));
  }

  /**
   * The server's answer to a query was every row of the slice (hydrated, `hydrateAnswer`), and
   * the host follows the slice: it is loaded, like one fetched whole. No tab keeps it, so a
   * rebootstrap does not fetch it again (its queries are asked again instead).
   */
  windowIsWhole(host: OpfsWorkerHost, slice: SliceKey): void {
    const key = sliceKey(slice);
    if (!this._windows.delete(key) || this._slices.has(key)) return;
    this._slices.set(key, { model: slice.model, indexName: slice.indexName, keyValue: slice.keyValue });
    this.saveSlices(host);
  }

  /**
   * What the server alone knows of a window's query (its count, total, and where more rows
   * follow), as of its last answer: saved with the replica, so the query is answered at once
   * the next time, also offline, from the rows the replica holds.
   */
  windowFacts(host: OpfsWorkerHost, slice: SliceKey, query: string): WindowFacts | null {
    if (host.engine) this.restoreSlices(host);
    return this._windows.get(sliceKey(slice))?.facts.get(query) ?? null;
  }

  saveWindowFacts(host: OpfsWorkerHost, slice: SliceKey, query: string, facts: WindowFacts): void {
    const w = this._windows.get(sliceKey(slice));
    if (!w || JSON.stringify(w.facts.get(query)) === JSON.stringify(facts)) return;
    // Most recently answered last; the oldest go (a search box asks a query per keystroke).
    w.facts.delete(query);
    w.facts.set(query, facts);
    for (const k of w.facts.keys()) {
      if (w.facts.size <= WINDOW_FACTS_KEPT) break;
      w.facts.delete(k);
    }
    this.saveSlices(host);
  }

  /** The groups a slice is fetched for (a server answer of a held query covers the same rows). */
  sliceGroups(): string[] {
    return this.groups();
  }

  /**
   * The groups the replica syncs: the tabs' union once one connected (`applyGroups`). Before
   * that, a restored replica's are the groups it was saved with plus the tabs': a restarted host
   * whose tabs are all offline still loads slices, and its catch-up may turn into a rebootstrap;
   * fetched for no groups, that cleared every row and kept the server's cursor
   * (`sync loop, regression seed 269268543`).
   */
  private groups(host?: OpfsWorkerHost): string[] {
    if (this._requestedGroups) return this._requestedGroups;
    if (host?.engine) this.replicaRestored(host);
    const saved = this._replicaRestored ? this._replicaGroups : null;
    return saved ? [...new Set([...saved, ...this.unionGroups()])].sort() : this.unionGroups();
  }

  /** Slices loaded (any tab's, and restored ones). */
  slices(): SliceKey[] {
    return [...this._slices.values()];
  }

  /** Replace the confirmed state with a fresh bootstrap (`store.performRebootstrap()`). */
  rebootstrapNow(): Promise<void> {
    return this.enqueue(() => this.rebootstrap());
  }

  // -- transport events (wired by `SharedSyncbaseHost`) ---------------------------

  onServerBatch(batch: ServerBatch): void {
    const epoch = this.authEpoch;
    const repair = this._repair;
    const signal = this._socketSignal ?? this._attempt.signal;
    void this.enqueue(async () => {
      const host = await this._deps.ready();
      if (epoch !== this.authEpoch || signal.aborted || (repair && "error" in repair)) return;
      // A batch behind a gap and the catch-up that fills it reach the tabs as one change: the
      // catch-up applied the missed events and then the batch its own, and a view showed both
      // steps (`sync loop, regression seed 1745688979`).
      const gap = this.hasGap(host, batch) && Boolean(this._deps.transport()?.fetchDelta);
      if (!gap) return this.applyBatch(host, batch, undefined, signal);
      host.beginReplace();
      try {
        await this.catchUp(host, batch.prevPartitionSeqs
          ? { partitionSeqs: batch.prevPartitionSeqs, headSeq: Math.max(0, ...Object.values(batch.prevPartitionSeqs)) }
          : { headSeq: batch.prevSeq! }, signal);
        if (signal.aborted) return;
        await this.applyBatch(host, batch, undefined, signal);
      } finally {
        host.endReplace();
        this._deps.flushLive();
      }
    }).catch((err: unknown) => {
      if (signal.aborted) return;
      if (repair) repair.error = err;
      else {
        // Discard queued successors. A new hello repairs from the last applied
        // prefix even when all subsequent broadcasts were filtered out.
        this.disconnectUpstream();
        if (!(err instanceof UpgradeRequiredError)) this.scheduleRetry();
      }
      this.fail(err);
    });
  }

  onConnectionState(state: ConnectionState): void {
    this._connection = state;
    if (state === "connected") this._repair = undefined;
    if (state !== "connected" && this._upstream.status === "online" && !this.wantsOnline()) this._upstream = { status: "idle" };
    this.pushStatus();
  }

  onReconnect(): void {
    this.resyncWithRetry();
  }

  /** Catch up after a reconnect; a failure (the server answers the socket but not the fetch) retries with backoff while connected. */
  private resyncWithRetry(): void {
    void this.resync().then(
      () => {
        this._resyncAttempt = 0;
      },
      (err: unknown) => {
        this.fail(err);
        if (err instanceof UpgradeRequiredError || this._disposed || this._resyncRetry) return;
        const delay = Math.min(30_000, this._retryBaseMs * 2 ** this._resyncAttempt++);
        const t = setTimeout(() => {
          this._resyncRetry = null;
          if (this._connection === "connected" && this._active) this.resyncWithRetry();
        }, delay);
        if (typeof t === "object" && "unref" in t && typeof t.unref === "function") t.unref();
        this._resyncRetry = t;
      },
    );
  }

  onRevoke(groups: string[]): void {
    void this.revoke(groups).catch((err: unknown) => this.fail(err));
  }

  onEvict(keys: RowKey[], seq?: number): void {
    const epoch = this.authEpoch;
    const signal = this._socketSignal;
    void this.enqueue(async () => {
      const host = await this._deps.ready();
      if (epoch !== this.authEpoch || signal?.aborted) return;
      await this.evict(host, keys, seq);
      this.scopes.parentsChanged(host, keys);
    }).catch((err: unknown) => this.fail(err));
  }

  onUpgradeRequired(info: UpgradeRequiredInfo): void {
    this._upgradeRequired = info;
    this.pushStatus();
  }

  /** Every write the server settled or that arrived meanwhile is accounted for: status follows the engine. */
  status(host: OpfsWorkerHost | null): HostSyncStatus {
    const head = host?.workspaceCursor ?? 0;
    return {
      scopes: this.scopes.status(),
      connection: this._connection,
      bootstrapped: this._bootstrapped,
      syncing: this._syncing,
      headSeq: head,
      partitionSeqs: host ? { ...host.partitionSeqs } : {},
      durableSeq: this._durableSeq === null ? null : Math.min(this._durableSeq, head),
      provisional: this._provisional.size,
      pending: host?.livePendingCount ?? 0,
      syncGroups: [...this.groups(host ?? undefined)],
      error: this._error,
      upgradeRequired: this._upgradeRequired,
      ...(host?.idClashes.size ? { idClashes: [...host.idClashes.values()] } : {}),
      ...(host?.droppedWrites.length ? { droppedWrites: [...host.droppedWrites] } : {}),
    };
  }

  /** Resolves once the sync work queued so far ran (tests, `settled`). */
  async idle(): Promise<void> {
    for (;;) {
      const c = this._chain;
      await c.catch(() => {});
      if (c === this._chain) return;
    }
  }

  dispose(): void {
    this._disposed = true;
    this._auth.abort();
    this._attempt.abort();
    this.scopes.stop();
    if (this._retry) clearTimeout(this._retry);
    this._retry = null;
    if (this._resyncRetry) clearTimeout(this._resyncRetry);
    this._resyncRetry = null;
  }

  // -- internals ------------------------------------------------------------------

  private tab(tabId: string): SyncTab {
    let t = this._tabs.get(tabId);
    if (!t) {
      t = { params: null, online: false };
      this._tabs.set(tabId, t);
    }
    return t;
  }

  /** The params the host connects with: the first online tab's identity (one connection per host). */
  private defaultParams(): HostSyncTabParams {
    for (const t of this._tabs.values()) if (t.params && t.online) return t.params;
    for (const t of this._tabs.values()) if (t.params) return t.params;
    return { clientId: "host", userId: "anonymous", syncGroups: [], schemaVersion: 1 };
  }

  private unionGroups(): string[] {
    const all = new Set<string>();
    for (const t of this._tabs.values()) for (const g of t.params?.syncGroups ?? []) all.add(g);
    return [...all].sort();
  }

  private wantsOnline(): boolean {
    for (const t of this._tabs.values()) if (t.online) return true;
    return false;
  }

  private enqueue<T>(fn: () => Promise<T>): Promise<T> {
    this._chainDepth++;
    const run = this._chain.then(fn, fn).finally(() => {
      this._chainDepth--;
    });
    this._chain = run.catch(() => {});
    return run;
  }

  private fail(err: unknown): void {
    if (err instanceof UpgradeRequiredError) this._upgradeRequired = err.info;
    this._error = err instanceof Error ? err.message : String(err);
    this.pushStatus();
  }

  pushStatus(): void {
    if (this._statusScheduled || this._disposed) return;
    this._statusScheduled = true;
    queueMicrotask(() => {
      this._statusScheduled = false;
      void this._deps.ready().then(
        (host) => this._deps.status(this.status(host)),
        () => this._deps.status(this.status(null)),
      );
    });
  }

  private _replicaRestored: boolean | null = null;
  /** The groups a restored replica was saved with. */
  private _replicaGroups: string[] | null = null;

  /** The host opened a replica with a cursor (decided once, before any slice of this session moves the head). */
  private replicaRestored(host: OpfsWorkerHost): boolean {
    if (this._replicaRestored === null) {
      this._replicaRestored = host.synced && (host.workspaceCursor > 0 || Object.keys(host.partitionSeqs).length > 0);
      this._replicaGroups = host.syncGroups;
    }
    return this._replicaRestored;
  }

  private restoreSlices(host: OpfsWorkerHost): void {
    this.replicaRestored(host);
    if (this._slicesRestored) return;
    this._slicesRestored = true;
    for (const s of JSON.parse(host.slicesJson || "[]") as SavedSlice[]) {
      const slice = { model: s.model, indexName: s.indexName, keyValue: s.keyValue };
      if (s.window) this._windows.set(sliceKey(s), { slice, facts: new Map(Object.entries(s.facts ?? {})) });
      else this._slices.set(sliceKey(s), slice);
    }
  }

  private saveSlices(host: OpfsWorkerHost): void {
    const windows: SavedSlice[] = [...this._windows.values()].map((w) => ({ ...w.slice, window: true, facts: Object.fromEntries(w.facts) }));
    host.setSlices(JSON.stringify([...this.slices(), ...windows]));
  }

  /**
   * The complete subscription set (RFC 0004 section 8.9): the model hash of every model held
   * whole (the instant ones, which the bootstrap carries), and the hash of every slice loaded,
   * held in part (a window), being fetched, or watched by a tab. The fan-out sends a connection with a set only the events
   * carrying one of its hashes.
   */
  private sliceHashes(host: OpfsWorkerHost): number[] {
    this.followWrites(host);
    const hashes = new Set<number>(this._deps.subscriptions());
    for (const m of this.instantModels(host)) hashes.add(modelSubscriptionHash(m));
    // Servers hash a row's typed values, so a key is written as they write it (`"0"` names `false` too).
    const add = (s: SliceKey) => hashes.add(subscriptionHash(s.model, s.indexName,
      encodeCompositeIndexKey(indexKeyFields(this.schema(host)!, s.model, s.indexName, s.keyValue).map(([, value]) => value))));
    for (const s of this._slices.values()) add(s);
    for (const { slice } of [...this._fetching.values(), ...this._windows.values()]) add(slice);
    return [...hashes].sort((a, b) => a - b);
  }

  /**
   * Follow the rows this host's pending writes change by their ids. The server sends a
   * connection only the events it subscribes to, its own included, and a row of a partial model
   * may be in no slice loaded here (or another client moves it out of one before the write
   * commits). A row stays followed once its write settled, so it does not go stale, unless a
   * loaded slice holds it or it is gone. Past `WRITTEN_ROWS_KEPT` of them, the next write takes
   * the ones written longest ago out of the replica. Returns whether the connection lacks the change.
   */
  followWrites(host: OpfsWorkerHost): boolean {
    this.restoreSlices(host);
    const rows = new Map<string, SliceKey>();
    const visit = (op: MutationOp): void => {
      if (op.op === "batch") return op.ops.forEach(visit);
      const s = { model: op.model, indexName: "id", keyValue: op.id };
      if (this.schema(host)?.models[op.model]?.loadStrategy === "partial") rows.set(sliceKey(s), s);
    };
    for (const m of host.liveWrites()) if (!m.scopeKey) visit(m.op);
    let changed = false;
    const settled = [...this._written].filter(([key]) => !rows.has(key));
    const followed = settled.flatMap(([key, s]) => {
      this._written.delete(key);
      const window = this._windows.get(key);
      this._windows.delete(key);
      return window ? [[key, s, window] as const] : [];
    });
    const covered = followed.length ? this.covering(host) : undefined;
    for (const [key, s, window] of followed) {
      const raw = host.engine!.getRawConfirmed?.(s.model, s.keyValue);
      const row = raw && decodeRow(raw);
      if (row && !row.incomplete && !isRowDeleted(row) && !covered!({ model: s.model, id: s.keyValue }, row)) this._windows.set(key, window);
      else changed = true;
    }
    for (const [key, s] of rows) {
      if (this._slices.has(key)) continue;
      const window = this._windows.get(key);
      // Most recently written last.
      if (window) this._windows.delete(key);
      this._windows.set(key, window ?? { slice: s, facts: new Map() });
      if (window) continue;
      this._written.set(key, s);
      changed = true;
    }
    const idle = [...this._windows].flatMap(([key, { slice }]) => slice.indexName === "id" && !rows.has(key) && !this._deps.sliceBound?.(slice) ? [slice] : []);
    const old = idle.slice(0, Math.max(0, idle.length - WRITTEN_ROWS_KEPT));
    if (old.length) {
      for (const s of old) this._windows.delete(sliceKey(s));
      changed = true;
      void this.evictUncovered(host, old, old.map((s) => ({ model: s.model, id: s.keyValue }))).catch(() => {});
    }
    if (changed) {
      this._followedAnew = true;
      this.saveSlices(host);
    }
    return this._followedAnew;
  }

  /** The app's schema, once the engine is open with it (a host never changes it). */
  private schema(host: OpfsWorkerHost): SchemaDescriptor | null {
    return this._schema ??= host.schemaJson ? JSON.parse(host.schemaJson) as SchemaDescriptor : null;
  }

  private instantModels(host: OpfsWorkerHost): string[] {
    const schema = this.schema(host);
    if (!schema) return [];
    return this._instant ??= Object.entries(schema.models ?? {})
      .filter(([, m]) => m.loadStrategy === "instant")
      .map(([name]) => name);
  }

  /**
   * Give the transport the subscription set when it changed (a slice loaded or dropped, a tab
   * joined or left); resolves once the server filters by it. A transport without an open
   * connection keeps it for its next `connect`. With `open`, the host's open engine, the set is
   * on its way before this returns: what the caller sends next comes after it.
   */
  async syncSubscriptions(open?: OpfsWorkerHost): Promise<void> {
    const transport = this._deps.transport();
    if (!transport || !this._active) return;
    const host = open ?? await this._deps.ready();
    const next = this.sliceHashes(host);
    this._followedAnew = false;
    const key = next.join(",");
    if (key === this._sentSubs) return;
    this._sentSubs = key;
    await transport.updateSubscriptions(next).catch(() => {});
  }

  /**
   * `revoking`: groups were taken away (`setSyncGroups`, a revoke), so rows outside the new
   * union go even when the replica's groups are unknown. A connect never purges: it only adds
   * groups (tabs reconnect one by one after a reload, so the first one's groups are not the
   * union yet; dropping the others' rows would drop their pending writes with them).
   */
  private async applyGroups(revoking = false) {
    const prev = this._requestedGroups ?? (this._replicaRestored ? this._replicaGroups : null);
    const next = revoking || prev === null ? this.unionGroups() : [...new Set([...prev, ...this.unionGroups()])].sort();
    if (!this.purgePending && this._requestedGroups && prev?.length === next.length && prev.every((g, i) => g === next[i])) return;
    // Invalidate reads before yielding. Even a superseded transition must run
    // its purge: the successor only knows which groups it removed itself.
    const epoch = ++this._authEpoch;
    this.invalidateReads();
    this._auth.abort();
    this._auth = new AbortController();
    if (this._requestedGroups) {
      this.disconnectUpstream();
      this.scopes.stop();
    }
    this._requestedGroups = next;
    const purged = await this.enqueue(async () => {
      const host = await this._deps.ready();
      const held = this._heldGroups ?? (this.replicaRestored(host) ? host.syncGroups : null);
      this._heldGroups = held?.filter(g => next.includes(g)) ?? [];
      host.setSyncGroups(this._heldGroups);
      this._basesAsked.clear();
      if (!this.purgePending && (!revoking || (prev && prev.every(g => next.includes(g))))) return 0;
      this.purgePending = true;
      const n = host.purge(next);
      this.scopes.parentsChanged(host);
      this._deps.flushLive();
      for (const w of this._windows.values()) w.facts.clear();
      this.saveSlices(host);
      this._deps.batchApplied?.(null);
      if (this.hasProvisionalState()) {
        await this.rebootstrap(this._auth.signal);
        await this.replayProvisional(host);
      }
      await host.flushL0(true);
      this.purgePending = false;
      return n;
    });
    return { epoch, purged };
  }

  private disconnectUpstream(): void {
    this._attempt.abort();
    this._socketSignal = undefined;
    this._repair = undefined;
    this._upstream = { status: "idle" };
    this._deps.transport()?.disconnect();
  }

  private maybeGoIdle(): void {
    if (this.wantsOnline()) return;
    if (this._retry) clearTimeout(this._retry);
    this._retry = null;
    if (this._upstream.status !== "idle") this.disconnectUpstream();
  }

  /** Bootstrap or catch up, then open the connection (shared by concurrent callers). */
  private goOnline(): Promise<void> {
    const cur = this._upstream;
    if (cur.status === "online") return Promise.resolve();
    if (cur.status === "connecting") return cur.promise;
    const transport = this._deps.transport();
    if (!transport) return Promise.resolve();
    this._attempt = new AbortController();
    const { signal } = this._attempt;
    const promise = (async () => {
      const host = await this._deps.ready();
      try {
        await this.enqueue(async () => {
          if (!signal.aborted) await this.ensureBootstrapped(host, signal);
        });
      } finally {
        // A failed bootstrap answers waiting queries from what the replica has.
        this.releaseAll();
      }
      if (signal.aborted) return;
      await this.openConnection(host, transport, signal);
      // Caught up: the bootstrap or catch-up gave the server's head, and what the connection
      // delivered from there on (its backlog) is applied.
      await this.idle();
      if (!signal.aborted) {
        this._deps.caughtUp?.();
        this.scopes.resume(host);
      }
    })().then(
      () => {
        if (signal.aborted) return;
        this._upstream = { status: "online" };
        this._retryAttempt = 0;
        this._error = null;
        this.pushStatus();
        void this._deps.sendLiveWrites();
      },
      (err: unknown) => {
        if (signal.aborted) return;
        this._upstream = { status: "idle" };
        this.fail(err);
        if (!(err instanceof UpgradeRequiredError)) this.scheduleRetry();
        throw err;
      },
    );
    this._upstream = { status: "connecting", promise };
    return promise;
  }

  private async openConnection(host: OpfsWorkerHost, transport: SyncTransport, attempt: AbortSignal): Promise<void> {
    // A tab may have disposed the host while its bootstrap was in flight.
    if (this._disposed) return;
    const p = this.defaultParams();
    const pSeqs = host.partitionSeqs;
    const groups = this.groups(host);
    await transport.connect({
      repair: async (target, socketSignal) => {
        attempt.throwIfAborted();
        const signal = socketSignal ? AbortSignal.any([attempt, socketSignal]) : attempt;
        this._socketSignal = signal;
        this._repair = {};
        await this.enqueue(async () => {
          signal.throwIfAborted();
          if (this.hasProvisionalState()) {
            // The transport owns retries and cancellation for this attempt.
            await this.rebootstrap(signal);
            await this.replayProvisional(host);
          } else if (target?.partitionSeqs && Object.keys(host.partitionSeqs).some(pid => !(pid in target.partitionSeqs!))) {
            await this.rebootstrap(signal);
          }
          await this.reconcileSlices(host, signal);
          await this.catchUp(host, target, signal);
        });
      },
      drained: async signal => {
        const repair = this._repair;
        await this._chain;
        attempt.throwIfAborted();
        signal?.throwIfAborted();
        if (repair && "error" in repair) throw repair.error;
      },
      clientId: p.clientId,
      userId: p.userId,
      syncGroups: groups,
      lastSeq: host.workspaceCursor,
      ...(Object.keys(pSeqs).length > 0 ? { partitionSeqs: { ...pSeqs } } : {}),
      subscriptions: this.subscriptionsForConnect(host),
      schemaVersion: p.schemaVersion,
    });
    if (!attempt.aborted) this._deps.opened(transport);
  }

  private subscriptionsForConnect(host: OpfsWorkerHost): number[] {
    const set = this.sliceHashes(host);
    this._followedAnew = false;
    this._sentSubs = set.join(",");
    return set;
  }

  /** Reconnect backoff while a tab wants to be online (the transport's own retries cover a socket that drops). */
  private scheduleRetry(): void {
    if (this._disposed || this._retry || !this.wantsOnline()) return;
    const delay = Math.min(30_000, this._retryBaseMs * 2 ** this._retryAttempt++);
    const t = setTimeout(() => {
      this._retry = null;
      if (this.wantsOnline()) void this.goOnline().catch(() => {});
    }, delay);
    if (typeof t === "object" && "unref" in t && typeof t.unref === "function") t.unref();
    this._retry = t;
  }

  private async ensureBootstrapped(host: OpfsWorkerHost, signal: AbortSignal): Promise<void> {
    const transport = this._deps.transport();
    if (!transport) return;
    // Whether the replica had the server's state when the host opened it: slices loaded since
    // (before this bootstrap) move the engine's head but do not make it a synced replica.
    const hasCursor = this.replicaRestored(host) || this._bootstrapped;
    if (hasCursor && this.groupsBehind) await this.rebootstrap(signal);
    else if (hasCursor && transport.fetchDelta && !transport.repairsOnConnect) await this.catchUp(host, undefined, signal);
    // Slices loaded before the first bootstrap (offline, or while it failed) hold their rows as
    // of their fetch: the snapshot's cursor would skip every event of them in between, so their
    // rows are fetched again with it (`sync loop, regression seed 1981513777`).
    else if (!hasCursor && (this._slices.size > 0 || host.workspaceCursor > 0 || Object.keys(host.partitionSeqs).length)) await this.rebootstrap(signal);
    else if (!hasCursor) await this.bootstrap(host, signal);
    await this.reconcileSlices(host, signal);
    signal.throwIfAborted();
    this._bootstrapped = true;
    host.markSynced();
    this.pushStatus();
  }

  /**
   * First bootstrap of an empty replica: the rows go into the engine model by model, smallest
   * model first, in chunks of `BOOTSTRAP_CHUNK` rows (each a queue task; the engine slices
   * further). Live queries of a model wait until its rows are all in (`holdModels`), so their
   * first answer is final: no result shows half a bootstrap (RFC 0004 section 6.8). Queries of
   * models that are in answer at once.
   */
  private async bootstrap(host: OpfsWorkerHost, signal: AbortSignal): Promise<void> {
    const transport = this._deps.transport()!;
    const p = this.defaultParams();
    this._syncing = { phase: "bootstrap", rows: 0 };
    this.pushStatus();
    try {
      const trace = this._deps.trace;
      const t0 = trace?.now() ?? 0;
      const groups = this.groups(host);
      const request = this.fetchSignal(signal, false);
      const boot = await readUntilAbort(transport.fetchBootstrap(groups, p.schemaVersion, request), request);
      request.throwIfAborted();
      trace?.add("bootstrap.fetch", t0, { n: boot.rows.length });
      const t1 = trace?.now() ?? 0;
      await this.ingestBootstrap(host, boot, true);
      signal.throwIfAborted();
      this._heldGroups = groups;
      host.setSyncGroups(groups);
      trace?.add("bootstrap.ingest", t1, { n: boot.rows.length });
    } finally {
      this._syncing = null;
      this.pushStatus();
    }
  }

  private async ingestBootstrap(host: OpfsWorkerHost, boot: BootstrapResult, holdModels: boolean): Promise<void> {
    const byModel = new Map<string, Array<{ key: RowKey; row: RowState }>>();
    for (const r of boot.rows) {
      let list = byModel.get(r.key.model);
      if (!list) byModel.set(r.key.model, (list = []));
      list.push(r);
    }
    const order = [...byModel.entries()].sort((a, b) => a[1].length - b[1].length || (a[0] < b[0] ? -1 : 1));
    if (this._syncing) this._syncing = { ...this._syncing, totalRows: boot.rows.length };
    if (holdModels) {
      this.hold(new Set(byModel.keys()));
      // Held models the bootstrap has no rows of are complete already.
      for (const m of [...this._held]) if (!byModel.has(m)) this.release(m);
    }
    try {
      for (const [model, rows] of order) {
        for (let i = 0; i < rows.length; i += this._chunk) {
          const chunk = rows.slice(i, i + this._chunk);
          await yieldMacrotask();
          const bytes = await this._deps.run(1, async () => encodeRows(chunk));
          await this.write(() => host.hydrateRows(bytes));
          if (this._syncing) this._syncing = { ...this._syncing, rows: this._syncing.rows + chunk.length };
          this.pushStatus();
        }
        if (holdModels) this.release(model);
      }
    } finally {
      if (holdModels) this.releaseAll();
    }
    await this.setCursor(host, boot.headSeq, boot.partitionSeqs);
  }

  /** Raise the engine's head (and the partition cursors) once a snapshot's rows are in. */
  private async setCursor(host: OpfsWorkerHost, headSeq: number, partitionSeqs?: PartitionCursorMap): Promise<void> {
    let head = headSeq;
    if (partitionSeqs && Object.keys(partitionSeqs).length > 0) {
      const next = { ...host.partitionSeqs };
      for (const [pid, seq] of Object.entries(partitionSeqs)) {
        if (seq > (next[pid] ?? 0)) next[pid] = seq;
        head = Math.max(head, seq);
      }
      if (head > Number(host.engine!.headSeq())) await this.write(() => host.hydrateRows(encodeRows([]), head));
      host.setPartitionSeqs(next);
    } else {
      if (head > Number(host.engine!.headSeq())) await this.write(() => host.hydrateRows(encodeRows([]), head));
      host.advanceSource(head);
    }
    this._deps.flushLive();
  }

  /** One write to the host's engine; its live updates go out after it. */
  private async write<T>(op: () => Promise<T>): Promise<T> {
    const result = await op();
    this._deps.flushLive();
    return result;
  }

  /**
   * Catch-up deltas after the replica's cursor (pages of `DELTA_PAGE` events), or a rebootstrap
   * when the server's log no longer reaches back to it (a WAL trim, a schema change). Stops at
   * `through`; with `exact`, a server whose log ends before it is an error.
   */
  private async catchUp(host: OpfsWorkerHost, through?: import("./types.ts").SyncHead, signal?: AbortSignal, exact = !!through): Promise<void> {
    const transport = this._deps.transport();
    if (!transport?.fetchDelta && !through) return;
    const p = this.defaultParams();
    const authorization = this._auth.signal;
    const prev = this._syncing;
    this._syncing = { phase: "catchUp", rows: 0 };
    this.pushStatus();
    try {
      const reached = () => through && (through.partitionSeqs
        ? Object.entries(through.partitionSeqs).every(([pid, seq]) => (host.partitionSeqs[pid] ?? 0) >= seq)
        : host.workspaceCursor >= through.headSeq);
      let replaced = false;
      while (!reached()) {
        signal?.throwIfAborted();
        authorization.throwIfAborted();
        if (!transport?.fetchDelta) throw new Error("cannot repair hello target without delta reads");
        const cursor = host.workspaceCursor;
        const pSeqs = { ...host.partitionSeqs };
        const hasPartitions = !!through?.partitionSeqs || Object.keys(pSeqs).length > 0;
        const request = this.fetchSignal(signal);
        const delta = await readUntilAbort(transport.fetchDelta(cursor, this.groups(host), {
          limit: DELTA_PAGE, signal: request,
          subscriptions: this.sliceHashes(host), through,
          ...(hasPartitions ? { partitionSeqs: pSeqs } : {}),
          schemaVersion: p.schemaVersion,
        }), request);
        request.throwIfAborted();
        // Without a target, the answer covers every partition the caller may read.
        const lostPartition = !through && delta.partitionSeqs && Object.keys(pSeqs).some(pid => !(pid in delta.partitionSeqs!));
        if (lostPartition || delta.rebootstrapRequired || (delta.rebootstrapPartitions?.length ?? 0) > 0 || (!hasPartitions && delta.headSeq < cursor)) {
          if (replaced) throw new Error("repeated snapshot behind hello target");
          replaced = true;
          await this.rebootstrap(signal);
          // The server's log is shorter than what was applied here: provisional events went with
          // it, so this host's writes in them are sent again.
          await this.replayProvisional(host);
          if (!exact) return;
        } else {
          const progress = delta.partitionSeqs
            ? Object.entries(delta.partitionSeqs).some(([pid, n]) => n > (pSeqs[pid] ?? 0))
            : delta.headSeq > cursor;
          if (progress || delta.events.length || delta.evictedKeys?.length || delta.rejected.length) await this.applyBatch(host, delta, undefined, signal);
          if (this._syncing) this._syncing = { ...this._syncing, rows: this._syncing.rows + delta.events.length };
          if (!exact && !delta.hasMore) return;
        }
        // A page, like a snapshot, must advance a cursor still below its target.
        const advanced = hasPartitions || delta.partitionSeqs
          ? Object.entries(through?.partitionSeqs ?? host.partitionSeqs).some(([pid, end]) =>
              Math.min(end, host.partitionSeqs[pid] ?? 0) > (pSeqs[pid] ?? 0))
          : host.workspaceCursor > cursor;
        if (!advanced) throw new Error("delta made no cursor progress");
      }
    } finally {
      this._syncing = prev;
      this.pushStatus();
    }
  }

  /**
   * Replace the confirmed state with a fresh bootstrap (pending writes kept). Fetched first;
   * then cleared and ingested while live updates wait (`beginReplace`), so every tab goes from
   * the old state to the new one in one update (RFC 0004 section 6.8). Slices loaded before are
   * fetched again after it.
   */
  private async rebootstrap(signal?: AbortSignal): Promise<void> {
    const transport = this._deps.transport();
    if (!transport) return;
    const host = await this._deps.ready();
    const prev = this._syncing;
    this._syncing = { phase: "rebootstrap", rows: 0 };
    this.pushStatus();
    try {
      const groups = this.groups(host);
      await this.whileLoading(() => this.replaceSnapshot(host, transport, groups, signal));
      await this.reconcileSlices(host, signal);
      this.saveSlices(host);
      // Restored slices no tab keeps went with the clear.
      await this.syncSubscriptions();
      if (this._requestedGroups === groups) {
        this._heldGroups = groups;
        host.setSyncGroups(groups);
      }
    } finally {
      this._syncing = prev;
      this.pushStatus();
    }
  }

  private async replaceSnapshot(host: OpfsWorkerHost, transport: SyncTransport, groups: string[], signal?: AbortSignal): Promise<void> {
    const request = this.fetchSignal(signal, false);
    const boot = await readUntilAbort(transport.fetchBootstrap(groups, this.defaultParams().schemaVersion, request), request);
    request.throwIfAborted();
    const slices = this.slices();
    // Slices loaded before, fetched again for the tabs that keep them (the others' rows went
    // with the clear: they are not loaded any more). Live queries of every cleared slice are
    // held with what they show until their slice is back, so the update that ends the
    // replace does not show them without it.
    // The rows of windows went as well: queries of them are held, and asked of the server again.
    const windows = [...this._windows.values()].map((w) => w.slice);
    this._basesAsked.clear();
    host.beginReplace();
    try {
      this.scopes.stop();
      await this.write(() => host.clearOpfs(true));
      this.invalidateReads();
      this._slices.clear();
      this._windows.clear();
      this._deps.slicesDropped?.(
        [...slices, ...windows],
        new Set([...slices.map(sliceKey).filter(k => !this._desiredSlices.has(k)), ...windows.map(sliceKey)]),
        true,
      );
      await this.ingestBootstrap(host, boot, false);
      this.scopes.resume(host);
    } finally {
      host.endReplace();
      this._deps.flushLive();
    }
  }

  private hasGap(host: OpfsWorkerHost, b: ServerBatch): boolean {
    if (b.prevPartitionSeqs) {
      const local = host.partitionSeqs;
      for (const [pid, prev] of Object.entries(b.prevPartitionSeqs)) if (prev > (local[pid] ?? 0)) return true;
      return false;
    }
    return !b.partitionId && !b.partitionSeqs && b.prevSeq !== undefined && b.prevSeq > host.workspaceCursor;
  }

  /** Publish source-clocked events and evictions together before advancing their cursors. */
  private async applyBatch(host: OpfsWorkerHost, b: ServerBatch, scope?: string, signal?: AbortSignal): Promise<void> {
    const tracks = !scope && b.durableSeq !== undefined && !b.partitionId && !b.partitionSeqs;
    const { batchJson, fresh, advance } = this.engineBatch(host, b, scope);
    const authorization = this._auth.signal;
    const completions = scope ? undefined : await this.enteringRows(host, b, fresh, signal);
    await this.write(() => host.applySyncPage(engine => {
      // A purge or socket replacement may have canceled the page while it
      // waited behind a flush. Check inside the same turn as publication.
      authorization.throwIfAborted();
      signal?.throwIfAborted();
      if (tracks) {
        this.retainProvisional(host, b, b.durableSeq!);
        if (b.headSeq > b.durableSeq!) host.setProvisional(true, [...this._provisional.values()].map(v => v.mutation));
      }
      if (batchJson) engine.applyServerBatch(batchJson, completions);
      advance();
    }));
    if (scope) return;
    this.scopes.parentsChanged(host, [...b.events.flatMap(({ op }) => op.op === "batch" ? op.ops : [op]), ...b.evictedKeys ?? []]);
    if (tracks) this.advanceDurable(b.durableSeq!);
    else if (this._durableSeq !== null && !b.partitionId && !b.partitionSeqs && b.headSeq > 0) this.advanceDurable(b.headSeq);
    if (this._durableSeq !== null) host.setProvisional(this.hasProvisionalState(), [...this._provisional.values()].map(v => v.mutation));
    this._deps.batchApplied?.(b);
    this.pushStatus();
  }

  /** Fold the page's writes before writing anything. Two kinds of row need a point read:
   * a missing one whose final indexed value enters a loaded slice, and one a put may show
   * instead of another partition's row with its ID, as a put can name only some of the fields.
   * A row that is already gone stays incomplete, so hidden, until the log says how it left. */
  private async enteringRows(host: OpfsWorkerHost, b: ServerBatch, fresh: CommittedEvent[], signal?: AbortSignal): Promise<Uint8Array | undefined> {
    const transport = this._deps.transport();
    if (!transport || !this._slices.size && !fresh.some(ev => ev.partitionId ?? b.partitionId)) return;
    const slices = this.slices().map(s => ({ s, matches: this.sliceFilter(host, s) }));
    const instant = new Set(this.instantModels(host));
    const patches = new Map<string, { model: string; id: string; seq: number; pid?: string; put?: boolean; fields: Record<string, unknown> } | null>();
    const keyOf = ({ model, id }: RowKey, pid = "") => `${model}\0${id}\0${pid}`;
    const visit = (op: MutationOp, seq: number, pid?: string) => {
      if (op.op === "batch") return op.ops.forEach(child => visit(child, seq, pid));
      const { model, id } = op;
      const key = keyOf(op, pid);
      if (op.op === "put" || op.op === "delete") patches.set(key, op.op === "put" && pid !== undefined ? { model, id, seq, pid, put: true, fields: {} } : null);
      const held = patches.get(key);
      if (op.op !== "patch" || held === null || (instant.has(model) && !held)) return;
      const patch = held ?? { model, id, seq, pid, fields: {} };
      patch.seq = seq;
      Object.assign(patch.fields, op.fields);
      patches.set(key, patch);
    };
    for (const ev of fresh) visit(ev.op, ev.seq, ev.partitionId ?? b.partitionId);
    for (const k of b.evictedKeys ?? []) {
      const key = keyOf(k, k.partitionId ?? b.partitionId);
      const patch = patches.get(key);
      if (patch && patch.seq <= (k.seq ?? Infinity)) patches.set(key, null);
    }
    const entering = [...patches.values()].flatMap(patch => {
      if (!patch || !patch.put && !slices.some(({ s, matches }) => s.model === patch.model && matches(f => patch.fields[f], true))) return [];
      const raw = host.engine!.getRawConfirmed?.(patch.model, patch.id);
      const held = raw && decodeRow(raw);
      const foreign = held && patch.pid !== undefined && held.partition !== undefined && held.partition !== patch.pid;
      if (patch.put) return foreign || host.idClashes.has(`${patch.model}\0${patch.id}`) ? [patch] : [];
      return held && !held.incomplete && !(foreign && isRowDeleted(held)) ? [] : [patch];
    });
    if (!entering.length) return;
    const reqs: PartialLoadRequest[] = entering.map(({ model, id }) => (
      { model, indexName: "id", keyValue: id, syncGroups: this.sliceGroups(), schemaVersion: this.defaultParams().schemaVersion }));
    const request = this.fetchSignal(signal);
    const results = await readPartials(transport, reqs, request);
    request.throwIfAborted();
    if (results.length !== reqs.length) throw new Error("missing entering-row response");
    return encodeRows(results.flatMap(({ rows, firstSeq, partitionSeqs }, i) => {
      const { model, id, seq, pid } = entering[i]!;
      if (!rows.length && (pid ? partitionSeqs?.[pid] ?? 0 : firstSeq) >= seq) return [];
      const match = rows[0];
      // Another partition's row with this ID, which the engine will show, is as new as that
      // partition's cursor.
      const owner = match?.row.partition;
      const current = pid && owner && owner !== pid
        ? (partitionSeqs?.[owner] ?? 0) >= Math.max(host.partitionSeqs[owner] ?? 0, b.partitionSeqs?.[owner] ?? 0)
        : match && match.row.updatedSeq >= seq;
      if (rows.length !== 1 || !match || match.key.model !== model || match.key.id !== id ||
          isRowDeleted(match.row) || !current) {
        throw new Error("missing or stale entering-row response");
      }
      return match;
    }));
  }

  /** The engine's batch JSON for `b` (null: nothing for the engine). */
  private engineBatch(host: OpfsWorkerHost, b: ServerBatch, scope?: string) {
    const engine = host.engine!;
    // Writes the server answered as already committed, or folded into another event, leave the
    // pending queue like rejected ones.
    const rejected = [...b.rejected];
    for (const cid of b.ackedClientEventIds ?? []) rejected.push({ clientEventId: cid, reason: "already_committed" });
    const head = Number(engine.headSeq());
    let cursor = scope ? host.scopeSeqs[scope] ?? 0 : host.workspaceCursor;
    let max = head;
    const pSeqs = { ...host.partitionSeqs };
    let pChanged = false;
    const events: Array<Record<string, unknown>> = [];
    const fresh: CommittedEvent[] = [];
    // An event the replica already holds (a snapshot taken after the commit, a catch-up that
    // overlapped the live stream) still settles this host's write it carries: the engine drops a
    // pending write only for an id it is told about.
    const held = (ev: CommittedEvent) => {
      if (ev.clientEventId) rejected.push({ clientEventId: ev.clientEventId, reason: "already_committed" });
    };
    for (const ev of b.events) {
      for (const cid of ev.coalescedClientEventIds ?? []) {
        if (cid !== ev.clientEventId) rejected.push({ clientEventId: cid, reason: "coalesced" });
      }
      const pid = scope ? undefined : ev.partitionId ?? b.partitionId;
      if (pid) {
        // Per partition, events arrive in order: one at or below the cursor was applied.
        if (ev.seq <= (pSeqs[pid] ?? 0)) {
          held(ev);
          continue;
        }
        pSeqs[pid] = ev.seq;
        pChanged = true;
      } else if (ev.seq <= cursor) {
        held(ev);
        continue;
      } else cursor = ev.seq;
      // Hydration and deltas must compare in the same source clock. The
      // aggregate engine head is only a high-water mark for local writes.
      max = Math.max(max, ev.seq);
      // A put without groups keeps the row's (the engine's rule), so on a replica without the
      // row it would make an ungrouped one: the event's effective groups say what the row has.
      const op =
        ev.op.op === "put" && (ev.op.syncGroups?.length ?? 0) === 0 && (ev.syncGroups?.length ?? 0) > 0
          ? { ...ev.op, syncGroups: [...ev.syncGroups!] }
          : ev.op;
      // An expanded command (one `batch` event, delivered by its own row's groups) can change
      // other rows, some outside this host's groups: a patch of a row the replica lacks makes an
      // incomplete row the engine shows no read (`sync loop, regression seed 1300514237`; RFC
      // 0004 10.9), so the event goes to the engine whole.
      fresh.push(ev);
      events.push({
        seq: ev.seq,
        clientEventId: ev.clientEventId,
        op: opToRustJson(op),
        ...(pid ? { partitionId: pid } : {}),
        ...(ev.coalescedClientEventIds ? { coalescedClientEventIds: ev.coalescedClientEventIds } : {}),
      });
    }
    if (!scope && b.partitionSeqs) {
      for (const [pid, seq] of Object.entries(b.partitionSeqs)) {
        if (seq > (pSeqs[pid] ?? 0)) {
          pSeqs[pid] = seq;
          pChanged = true;
        }
      }
    } else if (!scope && b.partitionId && b.headSeq > (pSeqs[b.partitionId] ?? 0)) {
      pSeqs[b.partitionId] = b.headSeq;
      pChanged = true;
    }
    const partitioned = !scope && Boolean(b.partitionId || b.partitionSeqs || b.events.some((e) => e.partitionId));
    if (!partitioned) cursor = Math.max(cursor, b.headSeq);
    const headSeq = partitioned || scope ? max : Math.max(cursor, max);
    const evictedKeys = this.newEvictions(host, b);
    const batchJson = events.length || rejected.length || headSeq > head || evictedKeys.length
      ? JSON.stringify({ events, rejected, headSeq, evictedKeys, sourceFiltered: true }) : null;
    return { batchJson, fresh, advance: () => {
      if (evictedKeys.length) this.invalidateReads();
      if (pChanged) host.setPartitionSeqs(pSeqs);
      if (!partitioned && cursor > 0) host.advanceSource(cursor, scope);
    } };
  }

  private newEvictions(host: OpfsWorkerHost, b: ServerBatch) {
    if (!b.evictedKeys?.length) return [];
    const vector = b.partitionSeqs ?? (b.partitionId ? { [b.partitionId]: b.headSeq } : undefined);
    if (!vector) return b.headSeq <= host.workspaceCursor ? [] : b.evictedKeys.map(k => ({ ...k, seq: b.headSeq }));
    const local = host.partitionSeqs;
    const advanced = Object.keys(vector).filter(pid => vector[pid]! > (local[pid] ?? 0));
    if (!advanced.length) return [];
    return b.evictedKeys.flatMap(k => {
      const partitionId = k.partitionId ?? b.partitionId ?? (advanced.length === 1 ? advanced[0] : undefined);
      if (!partitionId || vector[partitionId] === undefined) throw new Error("missing eviction partition");
      const seq = k.seq ?? vector[partitionId];
      if (seq > vector[partitionId]) throw new Error("eviction outside covered prefix");
      return seq > (local[partitionId] ?? 0) ? [{ ...k, partitionId, seq }] : [];
    });
  }

  private invalidateReads(): void {
    // The row may only exist in an outstanding HTTP answer. Even a no-op
    // eviction must fence that answer before it can enter the replica.
    this._readEpoch++;
  }

  evictRows(keys: RowKey[], atSeq?: number): Promise<number> {
    return this.enqueue(async () => this.evict(await this._deps.ready(), keys, atSeq));
  }

  private async evict(host: OpfsWorkerHost, keys: RowKey[], atSeq?: number): Promise<number> {
    this.invalidateReads();
    return this.write(() => host.evictRows(keys, atSeq));
  }

  /** After a reconnect: roll back provisional events when there are any, else catch up. */
  private async resync(): Promise<void> {
    if (!this._active) return;
    const host = await this._deps.ready();
    if (this.hasProvisionalState()) {
      await this.rollbackProvisional();
      await this.enqueue(() => this.catchUp(host));
    }
    else if (this.groupsBehind && this._bootstrapped) await this.enqueue(() => this.rebootstrap());
    else await this.enqueue(() => this.catchUp(host));
    await this.enqueue(() => this.reconcileSlices(host));
    // The pending writes again, on the new connection (the server acknowledges committed ones).
    await this._deps.sendLiveWrites();
  }

  private async reconcileSlices(host: OpfsWorkerHost, signal?: AbortSignal): Promise<void> {
    const missing = [...this._desiredSlices.values()].filter(s => s.loaded).map(s => s.slice)
      .filter(s => !this._slices.has(sliceKey(s)) && !this._fetching.has(sliceKey(s)));
    if (!missing.length) return;
    await this.fetchSlices(host, missing, true, signal);
    this._deps.slicesReady?.(missing.filter(s => this._slices.has(sliceKey(s))));
  }

  private async fetchSlices(host: OpfsWorkerHost, slices: SliceKey[], inChain = false, signal?: AbortSignal): Promise<void> {
    const generations = new Map(slices.map(s => [sliceKey(s), this._desiredSlices.get(sliceKey(s))!.gen]));
    const current = (s: SliceKey) => this._desiredSlices.get(sliceKey(s))?.gen === generations.get(sliceKey(s));
    for (;;) {
      slices = slices.filter(current);
      if (!slices.length) return;
      const epoch = this.readEpoch;
      const socket = inChain ? signal : this._socketSignal?.aborted ? undefined : this._socketSignal;
      try {
        return await this.fetchSlicesNow(host, slices, current, inChain, socket);
      } catch (err) {
        // A shared load outlives the socket and its authorization.
        if (this._disposed || (inChain && socket?.aborted) || (epoch === this.readEpoch && !socket?.aborted)) throw err;
      }
    }
  }

  /** Fetch slices from the server (one batch round trip), hydrate them in order with server batches, mark them loaded. */
  private async fetchSlicesNow(host: OpfsWorkerHost, slices: SliceKey[], current: (s: SliceKey) => boolean, inChain: boolean, signal?: AbortSignal): Promise<void> {
    const transport = this._deps.transport();
    const mark = () => {
      for (const s of slices) {
        if (!current(s)) continue;
        this._desiredSlices.get(sliceKey(s))!.loaded = true;
        this._windows.delete(sliceKey(s));
        this._slices.set(sliceKey(s), s);
      }
      this.saveSlices(host);
    };
    if (!transport) {
      mark();
      return;
    }
    // Subscribed first: an event of the slice committed after its rows were read reaches this
    // host live (one committed before is in the rows; one that arrives before the rows merges
    // with them field by field, the newer value winning).
    for (const s of slices) {
      const e = this._fetching.get(sliceKey(s));
      if (e) e.n++;
      else this._fetching.set(sliceKey(s), { slice: s, n: 1 });
    }
    const epoch = this.readEpoch;
    const trace = this._deps.trace;
    try {
      let t = trace?.now() ?? 0;
      await this.syncSubscriptions();
      trace?.add("slice.subscribe", t, { n: slices.length });
      t = trace?.now() ?? 0;
      // A window's answer needs the same publication queue we already hold
      // when restoring slices inside a rebootstrap.
      if (!inChain) await this._deps.beforeSliceFetch?.(slices);
      trace?.add("slice.awaitRemote", t);
      t = trace?.now() ?? 0;
      signal?.throwIfAborted();
      if (epoch !== this.readEpoch) throw new Error("slice invalidated");
      const request = this.fetchSignal(signal, false);
      const p = this.defaultParams();
      const reqs: PartialLoadRequest[] = slices.map((s) => ({ ...s, syncGroups: this.sliceGroups(), schemaVersion: p.schemaVersion }));
      const read = async () => {
        const results = await readPartials(transport, reqs, request);
        trace?.add("slice.fetch", t, { n: results.reduce((a, r) => a + r.rows.length, 0) });
        return results;
      };
      const apply = async (results: PartialLoadResult[]) => {
        request.throwIfAborted();
        await this.hydrateResults(host, results, epoch, current, slices, request);
        if (epoch !== this.readEpoch) throw new Error("slice invalidated");
        mark();
      };
      if (inChain) await apply(await this.whileLoading(read));
      else {
        const results = await read();
        await this.enqueue(() => apply(results));
      }
    } finally {
      this.doneFetching(slices);
      if (slices.some(s => !this._slices.has(sliceKey(s)))) void this.syncSubscriptions();
    }
  }

  /**
   * Hydrate fetched rows (inside the chain). The engine's head follows the rows it hydrates
   * (their newest seq), so rows newer than the replica's cursor would make it skip the events in
   * between: the host catches up first. Partition cursors never move with a slice (it covers
   * that slice only). A load that first catches up (the replica missed events) reaches the tabs
   * as one change.
   */
  private async hydrateResults(
    host: OpfsWorkerHost, results: PartialLoadResult[], epoch: number,
    current: (s: SliceKey) => boolean, slices: SliceKey[], signal: AbortSignal,
  ): Promise<void> {
    const trace = this._deps.trace;
    const ingested: number[] = [];
    host.beginReplace();
    try {
      for (const [i, r] of results.entries()) {
        if (epoch !== this.readEpoch) return;
        if (!current(slices[i]!) || r.rows.length === 0) continue;
        if (this.behind(host, r)) {
          // Only as far as the answer: a busy source never runs out of pages.
          await this.catchUp(host, { headSeq: r.firstSeq, partitionSeqs: r.partitionSeqs }, signal, false);
          if (epoch !== this.readEpoch) return;
          if (!current(slices[i]!)) continue;
        }
        signal.throwIfAborted();
        let t = trace?.now() ?? 0;
        // In parts of a bootstrap chunk: the host's engine holds one at a time (one ingest).
        const bytes: Uint8Array[] = [];
        for (let i = 0; i < r.rows.length; i += this._chunk) bytes.push(encodeRows(r.rows.slice(i, i + this._chunk)));
        trace?.add("slice.encode", t, { n: r.rows.length, bytes: bytes.reduce((n, b) => n + b.byteLength, 0) });
        t = trace?.now() ?? 0;
        ingested.push(i);
        await this.whileLoading(() => host.hydrateRows(bytes));
        trace?.add("slice.hydrate", t, { n: r.rows.length });
      }
    } finally {
      try {
        // A stepped WASM ingest cannot be interrupted. Before releasing live
        // updates, drop rows whose last interested tab left during any step.
        const stale = ingested.filter(i => !current(slices[i]!) && !this._deps.sliceBound?.(slices[i]!));
        if (stale.length) {
          const covered = this.covering(host, slices.filter(current));
          const keys = [];
          for (const i of stale) {
            for (const { key, row } of results[i]!.rows) if (!covered(key, row)) keys.push({ ...key, seq: row.updatedSeq, partitionId: row.partition });
          }
          if (keys.length) await this.evict(host, keys);
        }
      } finally {
        host.endReplace();
        this._deps.flushLive();
      }
    }
  }

  private doneFetching(slices: SliceKey[]): void {
    for (const s of slices) {
      const e = this._fetching.get(sliceKey(s));
      if (e && --e.n === 0) this._fetching.delete(sliceKey(s));
    }
  }

  /** Whether the replica is behind a partial result's snapshot, so it catches up first (see `fetchSlicesNow`). */
  private behind(host: OpfsWorkerHost, r: PartialLoadResult): boolean {
    if (!(this._bootstrapped || this.replicaRestored(host)) || !this._deps.transport()?.fetchDelta) return false;
    return r.partitionSeqs
      ? Object.entries(r.partitionSeqs).some(([p, seq]) => seq > (host.partitionSeqs[p] ?? 0))
      : r.firstSeq > host.workspaceCursor;
  }

  // -- speculative relay ------------------------------------------------------------

  private hasProvisionalState(): boolean {
    return this._provisional.size > 0 || (this._durableSeq !== null && this._provisionalHead > this._durableSeq);
  }

  /** Before a batch applies: keep this host's writes it commits above the durable watermark. */
  private retainProvisional(host: OpfsWorkerHost, b: ServerBatch, durableSeq: number): void {
    this._provisionalHead = Math.max(this._provisionalHead, b.headSeq);
    let byId: Map<string, PendingMutation> | null = null;
    for (const ev of b.events) {
      if (ev.seq <= durableSeq) continue;
      if (ev.seq > this._provisionalHead) this._provisionalHead = ev.seq;
      const ids = ev.coalescedClientEventIds?.length ? [ev.clientEventId, ...ev.coalescedClientEventIds] : [ev.clientEventId];
      for (const cid of ids) {
        if (!cid || this._provisional.has(cid)) continue;
        byId ??= new Map(host.liveWrites().map((m) => [m.clientEventId, m]));
        const m = byId.get(cid);
        if (m) this._provisional.set(cid, { seq: ev.seq, mutation: m });
      }
    }
  }

  private advanceDurable(durableSeq: number): void {
    if (this._durableSeq === null || durableSeq > this._durableSeq) this._durableSeq = durableSeq;
    for (const [cid, held] of this._provisional) if (held.seq <= this._durableSeq) this._provisional.delete(cid);
  }

  /**
   * Put the held writes back into the engine's pending queue (and the host's, so they are saved
   * and sent again). Same client event ids: a server that did make them durable acknowledges the
   * resend instead of applying it twice.
   */
  private async replayProvisional(host: OpfsWorkerHost): Promise<void> {
    this._durableSeq = null;
    this._provisionalHead = 0;
    if (this._provisional.size === 0) return host.setProvisional(false, []);
    const held = [...this._provisional.values()].sort((a, b) => a.mutation.localSeq - b.mutation.localSeq);
    this._provisional.clear();
    const pending = new Set(JSON.parse(host.engine!.pendingClientEventIds?.() ?? "[]") as string[]);
    const dropped: DroppedWrite[] = [];
    for (const { mutation } of held) {
      if (pending.has(mutation.clientEventId)) continue;
      let refused: DroppedWrite | undefined;
      await this._deps.run(0, async () => {
        refused = host.restoreWrite(host.engine!, mutation);
      });
      if (refused) dropped.push(refused);
      else await host.trackLiveWrite(mutation);
    }
    this._deps.flushLive();
    host.setProvisional(false, []);
    if (dropped.length) {
      await host.liveDurable();
      host.reportDropped(dropped);
      this.pushStatus();
    }
    await this._deps.sendLiveWrites();
  }

  /**
   * The connection dropped while events above the durable watermark were applied: replace the
   * confirmed state with a fresh bootstrap (only durable state), replay the held writes, catch up.
   * The bootstrap is retried while a new owner takes over.
   */
  private rollbackProvisional(): Promise<void> {
    this._rollback ??= (async () => {
      const host = await this._deps.ready();
      await this.enqueue(async () => {
        let lastErr: unknown = null;
        for (let attempt = 0; attempt < 8 && !this._disposed; attempt++) {
          try {
            await this.rebootstrap();
            lastErr = null;
            break;
          } catch (err) {
            if (err instanceof UpgradeRequiredError) throw err;
            lastErr = err;
            await new Promise<void>((r) => setTimeout(r, Math.min(1_000, 100 * 2 ** attempt)));
          }
        }
        if (lastErr) throw lastErr;
        await this.replayProvisional(host);
      });
    })().finally(() => {
      this._rollback = null;
    });
    return this._rollback;
  }
}

/**
 * What only the server knows of a query of a window, as of its last answer: fields of the
 * engine's `SubResult` (wire form).
 */
export interface WindowFacts {
  count?: number;
  total?: number;
  hasNext?: boolean;
  nextCursor?: unknown;
  aggregate?: unknown;
}

/** A slice the replica holds a part of, and what the server last said of each query of it. */
interface Window {
  slice: SliceKey;
  /** By query (a hash, `windowQueryKey` in the host). */
  facts: Map<string, WindowFacts>;
}

/** Rows in no loaded slice that stay in the replica, and followed, because this host wrote them. */
const WRITTEN_ROWS_KEPT = 200;

/** Queries per window whose facts are kept. */
const WINDOW_FACTS_KEPT = 32;

/** A slice as saved with the replica: loaded whole, or (`window`) held in part. */
type SavedSlice = SliceKey & { window?: boolean; facts?: Record<string, WindowFacts> };

export function sliceKey(s: SliceKey): string {
  return `${s.model}\x1f${s.indexName}\x1f${s.keyValue}`;
}
