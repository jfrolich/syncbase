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
 * the union of the sync groups of its tabs, and stays online while any tab
 * wants to be. The lists and rows they read stay in the replica, and
 * followed, while the host runs (`Kept`).
 *
 * All sync work that changes the engine runs on one chain, in order: the
 * bootstrap or catch-up, server batches (a batch committed while a catch-up
 * is fetched applies after it), partial loads, purges, rebootstraps and
 * rollbacks. Engine writes go through `OpfsWorkerHost` (sliced through the
 * host's queue when large), so queries are answered between slices.
 */

import { encodeRows, decodeRow, decodeRows } from "./row-codec.ts";
import { parseScopeKey } from "./decorators.ts";
import { ScopeSources, type ScopeSyncStatus } from "./scope-sources.ts";
import type { StreamRelayFrame } from "./types.ts";
import type { DroppedWrite, HostAddress, OpfsWorkerHost, SavedSlice } from "./opfs-worker.ts";
import { SavedDataError, yieldMacrotask } from "./opfs-worker.ts";
import {
  type BootstrapResult,
  checkedSyncGroups,
  type ConnectionState,
  type PartialLoadRequest,
  type PartialLoadResult,
  syncFetchSignal,
  type SyncGroups,
  type SyncTransport,
  UpgradeRequiredError,
  type UpgradeRequiredInfo,
} from "./transport.ts";
import { RETRY_RESET_MS, passing, retried, retryDelay } from "./retry.ts";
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
import { opToRustJson, rustJsonToOp, type RustWasmEngineInstance } from "./engine-binding.ts";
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
  /** Names the last clear of the saved data (`OpfsWorkerHost.clearId`; absent until the host opened it). */
  clearId?: string;
  /** The sync groups whose rows the replica holds (before the first bootstrap: the ones its tabs ask for). */
  syncGroups: SyncGroups;
  /** The last sync error (cleared by the next success). */
  error: string | null;
  upgradeRequired: UpgradeRequiredInfo | null;
  /** IDs that live rows of two partitions share (up to 100): the app reused an ID. */
  idClashes?: IdClash[];
  /** Writes that will not reach the server, or that it refused when their tab was closed (up to 100). */
  droppedWrites?: DroppedWrite[];
  /**
   * Why the browser's storage did not take the last save (it is full): the waiting writes, or the
   * replica, are in memory only and lost when the app closes. Saved again with the next change.
   */
  storageError?: string;
  /**
   * The host of another build of the app (an older worker whose tabs are still open) keeps the
   * local database and did not hand it over (`OpfsWorkerHostOptions.onDatabaseUnavailable`):
   * this host runs without it. It loaded from the server and saves nothing, and
   * `clearPersistence()` rejects.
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
  syncGroups: SyncGroups;
  schemaVersion: number;
  /** The last clear this tab knew of when the app called `connect` (`OpfsWorkerHost.clearId`). */
  clearId?: string;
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
  /** The replica is this tab's user's from now on; throws `SavedDataError` when it is not theirs to take. */
  claim(tabId: string, params: HostSyncTabParams): void;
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
  /** The slices the tabs' live queries bind (`sliceKey`): in use now. */
  boundSlices?(): ReadonlySet<string>;
  /**
   * Slices left the replica (a rebootstrap replaced it): live queries that bind one are held
   * with the result they show until it is back (RFC 0004 section 6.8). Every row left, so every
   * query the server answers is held, also one whose window the host does not follow yet (it
   * runs on the replica's rows until it could ask the server).
   */
  slicesDropped?(slices: SliceKey[]): void;
  /** Slices are in again: the queries held for them run on the replica. */
  slicesReady?(slices: SliceKey[]): void;
  /**
   * A server batch (or a catch-up page) was applied: queries the server answers for a slice
   * the replica holds only a part of are asked again when it can change their answer (RFC 0004
   * section 6.8, "windows"). Without a batch: every such query (rows left with their sync group).
   */
  batchApplied?(batch: ServerBatch | null, scope?: string): void;
  /** `ScopeSources`: the rows of a scope are about to be replaced, and the server can answer its queries. */
  scopeReplacing?(key: string): void;
  scopeLive?(key: string): void;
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
  /** The tab wants the host online (`connect` without a later `offline` or `clear`). */
  online: boolean;
}

/**
 * The server answered for fewer sync groups than the replica holds, so rows are missing and it
 * does not say which: the answer stays out, and the next hello says which groups the user has.
 * The app sees it only where no connection follows.
 */
class ShortAnswerError extends Error {
  constructor() {
    super("the user's access changed since the last connection: connect to load these rows");
  }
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
    replacing: key => { this.forgetScope(key); this._deps.scopeReplacing?.(key); },
    removed: key => this.forgetScope(key),
    live: key => this._deps.scopeLive?.(key),
  });
  private _upstream: UpstreamState = { status: "idle" };
  private _bootstrapped = false;
  /** Which data the replica's rows are of (`SyncHead.dataIds`), saved with them. */
  private _dataIds: Record<string, string> = {};
  /** The engine host once it opened the replica (`restoreSlices`). */
  private _host: OpfsWorkerHost | null = null;
  /** The groups asked of the server: the tabs', and the replica's (`applyGroups`). Which ones the replica holds, the engine says. */
  private _requestedGroups: SyncGroups | null = null;
  private _connection: ConnectionState = "disconnected";
  private _syncing: HostSyncStatus["syncing"] = null;
  private _error: string | null = null;
  private _upgradeRequired: UpgradeRequiredInfo | null = null;
  /** The lists and rows of partial models the server is asked to follow, by `sliceKey`, used longest ago first. Which lists the replica holds whole, the engine says. */
  private readonly _kept = new Map<string, Kept>();
  /** `followWrite` added rows since the connection was last given the set. */
  private _followedAnew = false;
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
  private _retry: ReturnType<typeof setTimeout> | null = null;
  private _retryAttempt = 0;
  /** Why the last open connection ended, until a later one has proven itself (`proven`). */
  private _ended: string | null = null;
  /** Runs while a connection is open that has not proven itself yet. */
  private _proving: ReturnType<typeof setTimeout> | null = null;
  /** What waits for the scheduled retry (`fetchSlices`). */
  private _afterRetry: Array<() => void> = [];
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
  prepareConnect(tabId: string, host: OpfsWorkerHost | null): void {
    this.tab(tabId).online = true;
    this._connectRequested = true;
    this.preparePending(host);
  }

  /**
   * The decision of `prepareConnect` once the engine is open (a connect can arrive while it
   * opens): called again before a live message of any tab runs. A replica saved by a build of the
   * app without one of the instant models answers the queries of the others.
   */
  preparePending(host: OpfsWorkerHost | null): void {
    if (!this._connectRequested || !host?.engine) return;
    this._connectRequested = false;
    if (!this.wantsOnline() || !this._deps.transport() || this._upstream.status !== "idle") return;
    this.hold(new Set(JSON.parse(host.engine.missingModels()) as string[]));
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
  /** Taken before rows are fetched: another one when they arrive says that they may not go in. */
  get readToken(): bigint | undefined { return this._host?.engine?.readToken(); }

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
    const tab = this.tab(tabId);
    tab.online = true;
    let host: OpfsWorkerHost;
    // A tab of another version of the app than the host's (RFC 0004 section 8.9): its queries
    // and writes name another schema, so it does not sync through this host. An older tab
    // reloads; a newer one waits for the old host to go (the app's other tabs reload).
    const tabVersion = params.schemaVersion ?? 1;
    try {
      host = await this._deps.ready();
      if (tabVersion !== host.schemaVersion) {
        throw new UpgradeRequiredError({
          serverSchemaVersion: host.schemaVersion,
          minClientSchemaVersion: host.schemaVersion,
          reason: tabVersion < host.schemaVersion ? "the engine host runs a newer schema: reload this tab" : "the engine host runs an older schema: reload the app's other tabs",
        });
      }
      this._deps.claim(tabId, params);
    } catch (err) {
      tab.online = false;
      if (!this.wantsOnline()) this.releaseAll();
      throw err;
    }
    this._active = true;
    tab.params = { ...params, syncGroups: checkedSyncGroups(params.syncGroups) };
    this.restoreSlices(host);
    const { clearId } = host;
    // A restored replica is usable at once; the catch-up follows.
    if (host.syncGroups) this._bootstrapped = true;
    const cleared = () => clearId !== host.clearId;
    try {
      await this.applyGroups();
      if (!cleared()) await this.renew().catch((err: unknown) => {
        // An upgrade block is final; any other error leaves the host usable offline from a restored
        // replica (a retry follows), so only a host with nothing to show reports it to the tab.
        if (err instanceof UpgradeRequiredError || !this._bootstrapped) throw err;
      });
    } catch (err) {
      if (!cleared()) throw err;
    }
    // The app says who connects now.
    if (cleared()) throw new SavedDataError("cleared");
  }

  /**
   * Go online. From an open connection too when the app asks for `groups` and the replica lacks one
   * (of all, only the server knows): a new hello may name it now.
   */
  private async renew(groups?: SyncGroups): Promise<void> {
    const host = this._host;
    const lacks = (asked: SyncGroups | null) => !!host && host.engine!.lacksGroups(JSON.stringify(named(asked)));
    if (this.wantsOnline()) {
      if (groups && this._upstream.status === "online" && (groups === "all" || lacks(groups))) this.disconnectUpstream();
      await this.goOnline();
    } else if (host?.syncGroups && lacks(this._requestedGroups)) {
      const signal = this._auth.signal;
      await this.enqueue(() => this.rebootstrap(signal, this._requestedGroups!));
    }
    this.pushStatus();
  }

  /**
   * Forget everything saved: the rows, the drafts, the unsent writes and whose they were. No tab is
   * online after it, so nothing loads until the app connects one; a `connect` that waits for its load
   * fails. The other tabs may still show the user who signed out, so they take the data for them
   * only once the app connects them again (`OpfsWorkerHost.clearId`, which becomes `clearId`).
   */
  async clear(clearId: string): Promise<void> {
    this.clears++;
    // In the turn the request arrived in, before any later message of its tab.
    const host = this._host ?? await this._deps.ready();
    for (const t of this._tabs.values()) {
      t.online = false;
      t.params = null;
    }
    this._auth.abort();
    this._auth = new AbortController();
    this.scopes.clear();
    this.cancelRetry();
    this.disconnectUpstream();
    // Its queries ask the server once a tab is online again; what they show goes with the rows.
    this._deps.slicesDropped?.([...this._kept.values()].map((k) => k.slice));
    this._kept.clear();
    this._provisional.clear();
    this._durableSeq = null;
    this._provisionalHead = 0;
    this._requestedGroups = null;
    this.purgePending = false;
    this._bootstrapped = false;
    this._dataIds = {};
    this._ended = null;
    const cleared = host.clear(clearId);
    this._deps.flushLive();
    this.pushStatus();
    await cleared;
    this.pushStatus();
  }

  /** How often `clear` ran. */
  clears = 0;

  /** Whether the host may use a tab's token: with tabs online only theirs. */
  mayGiveToken(tabId: string): boolean {
    return this._tabs.get(tabId)?.online || !this.wantsOnline();
  }

  /** Rows belong to a user: nothing loads until a tab connects, as after a clear. */
  private checkOwned(): void {
    if (this._host?.userId == null) throw new Error("the local data is nobody's yet: connect before loading rows");
  }

  /** A tab goes offline (`store.disconnect()`); the connection closes once no tab wants it. */
  offline(tabId: string): void {
    const tab = this._tabs.get(tabId);
    if (tab) tab.online = false;
    if (!this.wantsOnline()) this.scopes.stop();
    this.maybeGoIdle();
  }

  /** A tab went away: its sync groups leave the union. */
  detach(tabId: string): void {
    this.scopes.releaseTab(tabId);
    if (!this._tabs.delete(tabId)) return;
    if (!this.wantsOnline()) this.scopes.stop();
    this.maybeGoIdle();
  }

  /**
   * A tab's sync groups change (`store.setSyncGroups`): rows outside the new union are purged
   * at once; when the union grew, the host bootstraps the new groups' rows (and reconnects so the
   * server sends their changes). Resolves with the number of rows purged.
   */
  setSyncGroups(tabId: string, groups: SyncGroups): Promise<number> {
    const tab = this.tab(tabId);
    return this.changeGroups(() => {
      tab.params = { ...(tab.params ?? this.defaultParams()), syncGroups: checkedSyncGroups(groups) };
    }, { asked: groups });
  }

  /**
   * `removed`: only those leave the replica; with `"all"` the rows of every group do, and the tabs go
   * on asking for them. Without it, every group outside the tabs' union leaves. `asked`: see `renew`.
   */
  private changeGroups(update: () => void, { asked, removed }: { asked?: SyncGroups; removed?: Set<string> | "all" }): Promise<number> {
    const { clears } = this;
    const run = this.groupTransition.then(() => {
      if (clears !== this.clears) return null;
      update();
      return this.applyGroups(true, removed);
    });
    // Serialize local purges, not network repair. A later revoke must be
    // able to cancel a growth bootstrap or handshake that is still waiting.
    this.groupTransition = run.catch(() => {});
    return run.then(async change => {
      if (change === null) return 0;
      if (change ? change.epoch === this.authEpoch : this.wantsOnline()) await this.renew(asked);
      return change?.purged ?? 0;
    });
  }

  /**
   * The server revoked groups: they leave every tab's set, and the replica of tabs that ask for all.
   * `"all"`: it ended the user's connections. The rows go, and the next hello names the groups the
   * user still has. The open scopes stay closed, also when this comes before their own `scope_revoked`.
   */
  private async revoke(removed: SyncGroups): Promise<void> {
    if (removed === "all") {
      this.scopes.revokeOpen();
      await this.changeGroups(() => {}, { removed });
      return;
    }
    const gone = new Set(removed);
    await this.changeGroups(() => {
      for (const t of this._tabs.values()) {
        const groups = t.params?.syncGroups;
        if (groups && groups !== "all") t.params = { ...t.params!, syncGroups: groups.filter((g) => !gone.has(g)) };
      }
    }, { removed: gone });
  }

  /**
   * Fetch partial slices this host has not loaded (one `fetchPartialBatch` round trip for the
   * ones a tab asked for in one tick) into the engine.
   */
  async loadPartial(slices: SliceKey[]): Promise<void> {
    const host = await this._deps.ready();
    this.restoreSlices(host);
    const waits: Promise<void>[] = [];
    const todo: SliceKey[] = [];
    for (const s of slices) {
      const key = sliceKey(s);
      this.used(s);
      if (this.isWhole(s)) continue;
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

  /** Follow a slice, of which the replica holds the rows that answers and writes name, or all (`cover`). The most recently used goes last. */
  private keep(host: OpfsWorkerHost, s: SliceKey): void {
    const key = sliceKey(s);
    const known = this._kept.get(key);
    this._kept.delete(key);
    this._kept.set(key, known ?? { slice: { model: s.model, indexName: s.indexName, keyValue: s.keyValue }, hash: this.hashOf(host, s), facts: new Map() });
    if (!known) host.noteChanged();
  }

  /** Every row of the slice is in the replica. */
  private cover(host: OpfsWorkerHost, s: SliceKey): void {
    this.keep(host, s);
    this._kept.get(sliceKey(s))!.facts.clear();
    host.engine!.coverSlice(s.model, s.indexName, s.keyValue);
    host.noteChanged();
  }

  /** A tab reads a slice now, or stopped (saved with the next flush). */
  used(s: SliceKey): void {
    const key = sliceKey(s);
    const known = this._kept.get(key);
    if (!known) return;
    this._kept.delete(key);
    this._kept.set(key, known);
  }

  private isWhole(s: SliceKey, engine = this._host?.engine): boolean {
    return engine?.holdsSlice(s.model, s.indexName, s.keyValue) ?? false;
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
    return this.isWhole(slice);
  }

  /**
   * Follow a slice the replica will hold a part of (a window): subscribed before the server is
   * asked for rows of it, so a change committed after the server read them reaches this host
   * (one committed before is in the rows). Resolves once the server filters by it.
   */
  async trackWindow(slice: SliceKey): Promise<void> {
    const host = await this._deps.ready();
    this.restoreSlices(host);
    this.keep(host, slice);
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
   * It catches up as far as the answer and no further: past it, the events of a list that another
   * query asked for meanwhile would be skipped (`catchUp`).
   *
   * `counts`: the answer carries a count or a total of `counts` rows. The engine adds what
   * this host's pending writes change in it, which it can tell only for rows whose confirmed
   * version the replica holds, so those are fetched first (`fetchPendingBases`).
   */
  async hydrateAnswer(token: bigint | undefined, { rows, headSeq, partitionSeqs }: { rows: Array<{ key: RowKey; row: RowState }> } & import("./types.ts").SyncHead, counts?: string): Promise<void> {
    const host = await this._deps.ready();
    await this.enqueue(async () => {
      if (token !== this.readToken) return;
      if (counts !== undefined) await this.fetchPendingBases(host, counts);
      if (token !== this.readToken) return;
      const partitioned = Object.keys(host.partitionSeqs).length > 0;
      const synced = host.syncGroups !== null && Boolean(this._deps.transport()?.fetchDelta);
      const head = host.workspaceCursor;
      const newest = rows.reduce((n, r) => Math.max(n, r.row.updatedSeq ?? 0), 0);
      const behind = synced && (partitioned ? rows.length > 0 : newest > head || (headSeq > head && host.liveWrites().length > 0));
      if (!behind && rows.length === 0) return;
      // Also an answer alone: a large one goes in in several steps, and a view that runs on the replica would show each.
      await this.oneChange(host, async () => {
        if (behind) await this.catchUp(host, partitioned && !partitionSeqs ? undefined : { headSeq: Math.max(headSeq, newest), partitionSeqs }, undefined, false);
        if (token !== this.readToken) return;
        if (rows.length > 0) await this.write(() => host.hydrateRows(this.encodeParts(rows)));
      });
    });
  }

  /** What the server said of a scope's queries goes with the rows it was about. */
  private forgetScope(key: string): void {
    const { kind, id } = parseScopeKey(key);
    for (const [k, { slice }] of this._kept) {
      const scope = this._schema?.models[slice.model]?.scope;
      if (scope?.kind === kind && slice.indexName === scope.foreignKey && slice.keyValue === id) this._kept.delete(k);
    }
  }

  /** `hydrateAnswer` for a query of a scope, which has a log of its own. `slice`: the scope, under which `saveWindowFacts` files it. */
  async hydrateScopeAnswer(key: string, slice: SliceKey, token: bigint | undefined, { rows, headSeq }: { rows: Array<{ key: RowKey; row: RowState }>; headSeq: number }): Promise<void> {
    const host = await this._deps.ready();
    await this.scopes.hydrate(key, headSeq, async () => {
      if (token !== this.readToken) return;
      this.restoreSlices(host);
      this.keep(host, slice);
      if (rows.length > 0) await this.oneChange(host, async () => { await this.write(() => host.hydrateRows(this.encodeParts(rows))); });
    });
  }

  /** Rows for `hydrateRows` in parts of a bootstrap chunk: one ingest, of which the engine holds a part at a time. */
  private encodeParts(rows: Array<{ key: RowKey; row: RowState }>): Uint8Array[] {
    const parts: Uint8Array[] = [];
    for (let i = 0; i < rows.length; i += this._chunk) parts.push(encodeRows(rows.slice(i, i + this._chunk)));
    return parts;
  }

  /** The tabs see what several steps change as one change. */
  private async oneChange(host: OpfsWorkerHost, work: () => Promise<void>): Promise<void> {
    try {
      await host.asOneChange(work);
    } finally {
      this._deps.flushLive();
    }
  }

  /** Pending writes (by client event id) whose row's confirmed version was asked of the server. */
  private readonly _basesAsked = new Set<string>();

  /**
   * The confirmed rows of this host's pending writes to `model` (every model without one) that
   * the replica lacks (it holds a part of a partial model's rows; a rebootstrap, or a host that
   * went before it saved them, lost them): fetched by id. A write that moves a row out of a list
   * is then counted as one row less, not as none (with `model`: asked once per write), and a row
   * whose edit waits shows (without: a put brings its own row). A command's writes to rows other
   * than its own are not covered.
   */
  private async fetchPendingBases(host: OpfsWorkerHost, model?: string): Promise<void> {
    const transport = this._deps.transport();
    const pending = host.liveWrites();
    if (this._basesAsked.size > 0) {
      const live = new Set(pending.map((m) => m.clientEventId));
      for (const cid of this._basesAsked) if (!live.has(cid)) this._basesAsked.delete(cid);
    }
    if (!transport || pending.length === 0) return;
    const asked = model === undefined ? pending : pending.filter((m) => !this._basesAsked.has(m.clientEventId));
    const rows = this.lackingBases(host, asked, model);
    if (model !== undefined) for (const m of asked) this._basesAsked.add(m.clientEventId);
    if (rows.size === 0) return;
    const p = this.defaultParams();
    const reqs: PartialLoadRequest[] = [...rows.values()].map((k) => ({ model: k.model, indexName: "id", keyValue: k.id, syncGroups: this.sliceGroups(), schemaVersion: p.schemaVersion }));
    const token = this.readToken!;
    const results: PartialLoadResult[] = [];
    const signal = this.fetchSignal();
    try {
      for (let i = 0; i < reqs.length; i += REFETCH_BATCH) results.push(...await this.partials(transport, reqs.slice(i, i + REFETCH_BATCH), signal));
      signal.throwIfAborted();
    } catch {
      // Asked again with the next answer.
      for (const m of pending) this._basesAsked.delete(m.clientEventId);
      return;
    }
    await this.hydrateResults(host, results, token, signal);
  }

  /** `readPartials`, refused when an answer lacks a group. */
  private async partials(transport: SyncTransport, reqs: PartialLoadRequest[], signal: AbortSignal, into?: RustWasmEngineInstance): Promise<PartialLoadResult[]> {
    const token = this.readToken;
    const results = await readPartials(transport, reqs, signal);
    signal.throwIfAborted();
    return results.map((r) => this.checked(r, into, into ? undefined : token));
  }

  /**
   * An answer that covers the groups the replica (or `into`, the copy a rebootstrap fills) holds.
   * One that covers fewer throws, and the host connects again: only a hello changes what the
   * replica holds. With the `token` the answer was asked with, one that is too old to go in
   * passes: the replica may hold more groups since.
   */
  checked<T extends { syncGroups?: string[] }>(answer: T, into = this._host?.engine, token = into?.readToken()): T {
    if (!answer.syncGroups || !into || token !== into.readToken() || into.coversGroups(JSON.stringify(answer.syncGroups))) return answer;
    return this.short();
  }

  private short(): never {
    if (this._upstream.status === "online") {
      this.disconnectUpstream();
      this.scheduleRetry();
    }
    throw new ShortAnswerError();
  }

  /** The rows of partial models that `writes` change, those of `model` or else the ones not put whole, and the replica lacks. */
  private lackingBases(host: OpfsWorkerHost, writes: PendingMutation[], model?: string): Map<string, RowKey> {
    const models = this.schema(host)?.models;
    const rows = new Map<string, RowKey>();
    const visit = (op: MutationOp): void => {
      if (op.op === "batch") for (const o of op.ops) visit(o);
      else if ((model === undefined ? op.op !== "put" : op.model === model) && models?.[op.model]?.loadStrategy === "partial" && !host.engine!.getRawConfirmed?.(op.model, op.id)) {
        rows.set(rowKey(op), { model: op.model, id: op.id });
      }
    };
    for (const m of writes) if (!m.scopeKey) visit(m.op);
    return rows;
  }

  /**
   * The server's answer to a query was every row of the slice (hydrated, `hydrateAnswer`), and
   * the host follows the slice: it is loaded, like one fetched whole.
   */
  windowIsWhole(host: OpfsWorkerHost, slice: SliceKey): void {
    if (this._kept.has(sliceKey(slice))) this.cover(host, slice);
  }

  /**
   * What the server alone knows of a window's query (its count, total, and where more rows
   * follow), as of its last answer: saved with the replica, so the query is answered at once
   * the next time, also offline, from the rows the replica holds.
   */
  windowFacts(host: OpfsWorkerHost, slice: SliceKey, query: string): WindowFacts | null {
    if (host.engine) this.restoreSlices(host);
    return this._kept.get(sliceKey(slice))?.facts.get(query) ?? null;
  }

  saveWindowFacts(host: OpfsWorkerHost, slice: SliceKey, query: string, facts: WindowFacts): void {
    const w = this._kept.get(sliceKey(slice));
    if (!w || this.isWhole(slice) || JSON.stringify(w.facts.get(query)) === JSON.stringify(facts)) return;
    // Most recently answered last; the oldest go (a search box asks a query per keystroke).
    w.facts.delete(query);
    w.facts.set(query, facts);
    for (const k of w.facts.keys()) {
      if (w.facts.size <= WINDOW_FACTS_KEPT) break;
      w.facts.delete(k);
    }
    host.noteChanged();
  }

  /** The groups a slice is fetched for (a server answer of a held query covers the same rows). */
  sliceGroups(): SyncGroups {
    return this.groups();
  }

  /**
   * The groups rows are fetched for: those the replica (or the copy a rebootstrap fills) holds, so
   * that it never holds rows of a group it does not name. Until a bootstrap finished, the ones
   * asked for. A host that asks for all always does: the held ones would leave out a group that got
   * its first row since.
   */
  private groups(into = this._host?.engine): SyncGroups {
    if (this._requestedGroups === "all") return "all";
    const held = into?.groups();
    return held === undefined ? this._requestedGroups ?? this.unionGroups() : JSON.parse(held) as string[];
  }

  /** Slices the replica (or `engine`) holds whole. */
  slices(engine = this._host?.engine): SliceKey[] {
    return (JSON.parse(engine?.slices() ?? "[]") as SavedSlice[]).map(([model, indexName, keyValue]) => ({ model, indexName, keyValue }));
  }

  /** Replace the confirmed state with a fresh bootstrap (`store.performRebootstrap()`). */
  rebootstrapNow(): Promise<void> {
    // A clear, or lost groups, cancel it while it waits.
    const signal = this._auth.signal;
    return this.enqueue(async () => {
      signal.throwIfAborted();
      this.checkOwned();
      await this.rebootstrap(signal);
    });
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
      await this.oneChange(host, async () => {
        await this.catchUp(host, batch.prevPartitionSeqs
          ? { partitionSeqs: batch.prevPartitionSeqs, headSeq: Math.max(0, ...Object.values(batch.prevPartitionSeqs)) }
          : { headSeq: batch.prevSeq! }, signal);
        if (signal.aborted) return;
        await this.applyBatch(host, batch, undefined, signal);
      });
    }).catch((err: unknown) => {
      if (signal.aborted) return;
      if (repair) repair.error = err;
      else {
        // Discard queued successors. A new hello repairs from the last applied
        // prefix even when all subsequent broadcasts were filtered out.
        this.disconnectUpstream();
        if (!(err instanceof UpgradeRequiredError)) this.scheduleRetry();
        this._ended = err instanceof Error ? err.message : String(err);
      }
      this.fail(err);
    });
  }

  onConnectionState(state: ConnectionState, reason?: string): void {
    this._connection = state;
    this.stopProving();
    if (reason) this._ended = reason;
    if (state === "connected") {
      this._repair = undefined;
      this._error = null;
      this._proving = setTimeout(() => this.proven(), RETRY_RESET_MS);
      if (typeof this._proving === "object") this._proving.unref?.();
    }
    if (state !== "connected" && this._upstream.status === "online" && !this.wantsOnline()) this._upstream = { status: "idle" };
    this.pushStatus();
  }

  private stopProving(): void {
    if (this._proving) clearTimeout(this._proving);
    this._proving = null;
  }

  /**
   * The server confirmed a write on this connection, or it lasted `RETRY_RESET_MS`. Opening is no
   * proof: a write the server cannot commit ends every connection right after it opened.
   */
  private proven(): void {
    this.stopProving();
    this._ended = null;
    this._retryAttempt = 0;
    this._deps.transport()?.connectionProven?.();
    this.pushStatus();
  }

  onRevoke(groups: SyncGroups): void {
    void this.revoke(groups).catch((err: unknown) => this.fail(err));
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
      ...(host?.engine ? { clearId: host.clearId } : {}),
      syncGroups: host?.syncGroups ?? this.groups(),
      error: this._error ?? this._ended,
      upgradeRequired: this._upgradeRequired,
      ...(host?.idClashes.size ? { idClashes: [...host.idClashes.values()] } : {}),
      ...(host?.droppedWrites.length ? { droppedWrites: [...host.droppedWrites] } : {}),
      ...(host?.storageError ? { storageError: host.storageError } : {}),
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
    this.cancelRetry();
    this.stopProving();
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
    return { clientId: "host", userId: "", syncGroups: [], schemaVersion: 1 };
  }

  private unionGroups(): SyncGroups {
    const union = new Set<string>();
    for (const { params } of this._tabs.values()) {
      if (params?.syncGroups === "all") return "all";
      for (const g of params?.syncGroups ?? []) union.add(g);
    }
    return [...union].sort();
  }

  /** A tab asked to connect and not to go offline since. */
  wantsOnline(): boolean {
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
        (err: unknown) => this._deps.status({ ...this.status(null), error: err instanceof Error ? err.message : String(err) }),
      );
    });
  }

  /**
   * Take over what the replica was saved with, once: right after the host opened it, before a tab
   * is answered. `trim`: no tab shows rows of it yet, so the ones used longest ago may go.
   */
  restoreSlices(host: OpfsWorkerHost, trim = false): void {
    if (this._host) return;
    this._host = host;
    const { note, slices } = JSON.parse(host.engine!.coverage()) as { note?: string; slices: SavedSlice[] };
    const { followed = [], rooms = {}, dataIds = {}, roomDataIds = {} } = JSON.parse(note || "{}") as Partial<Note>;
    this._dataIds = dataIds;
    this.scopes.left = rooms;
    this.scopes.dataIds = roomDataIds;
    for (const { facts, ...slice } of [...slices.map(([model, indexName, keyValue]): Followed => ({ model, indexName, keyValue })), ...followed]) {
      // Of a schema that had it: the server would refuse to fetch it again.
      if (!this.inSchema(host, slice)) continue;
      // In the order of the note, which names the lists held whole too.
      this._kept.delete(sliceKey(slice));
      this._kept.set(sliceKey(slice), { slice, hash: this.hashOf(host, slice), facts: new Map(Object.entries(facts ?? {})) });
    }
    host.saveNoteFrom(() => JSON.stringify({
      followed: this.followed(), rooms: this.scopes.left, dataIds: this._dataIds, roomDataIds: this.scopes.dataIds,
    } satisfies Note));
    for (const p of pendingInEngine(host)) this.followWrite(host, p.op, p.rows);
    if (trim) this.trim(host);
  }

  private inSchema(host: OpfsWorkerHost, s: SliceKey): boolean {
    const m = this.schema(host)?.models[s.model];
    return m?.loadStrategy === "partial" && (s.indexName === "id" || isModelSlice(s) ||
      [...m.fields, ...m.indexes ?? []].some((x) => x.name === s.indexName));
  }

  /** What is followed, as saved with the replica, in order of use: the ones on screen are in use. */
  private followed(): Followed[] {
    const bound = this._deps.boundSlices?.() ?? new Set<string>();
    const saved = (inUse: boolean) => [...this._kept].flatMap(([key, { slice, facts }]): Followed[] =>
      bound.has(key) !== inUse ? [] : [{ ...slice, ...(facts.size > 0 && { facts: Object.fromEntries(facts) }) }]);
    return [...saved(false), ...saved(true)];
  }

  /**
   * The only cleanup of the replica, as the app starts: the lists and rows used longest ago leave
   * it, past `LISTS_KEPT` and `ROWS_KEPT`, and so does every row that nothing kept holds. Of the
   * rows only queries that name no list brought in, the `ROWS_KEPT` changed last stay, so those
   * queries still show something offline. A row with a waiting write, which is followed, stays: an
   * eviction drops the write. While the app runs a row goes only when the server says so or the
   * app asks (`evictRows`).
   */
  private trim(host: OpfsWorkerHost): void {
    const engine = host.engine!;
    const models = Object.entries(this.schema(host)?.models ?? {}).flatMap(([name, m]) => m.loadStrategy === "partial" && !m.scope ? [name] : []);
    if (models.length === 0 || !host.syncGroups) return;
    const kept = [...this._kept.values()];
    const waiting = new Set<string>();
    for (const p of pendingInEngine(host)) for (const key of rowsOf(p.op, p.rows)) waiting.add(rowKey(key));
    const ids = kept.filter(({ slice: s }) => s.indexName === "id" && !waiting.has(rowKey({ model: s.model, id: s.keyValue })));
    const lists = kept.filter(({ slice: s }) => s.indexName !== "id");
    const old = [...ids.slice(0, -ROWS_KEPT), ...lists.slice(0, -LISTS_KEPT)].map(({ slice }) => slice);
    for (const slice of old) this._kept.delete(sliceKey(slice));
    if (old.length > 0) engine.dropSlices(JSON.stringify(old.map((s): SavedSlice => [s.model, s.indexName, s.keyValue])));
    const slices = [...this._kept.values()].flatMap(({ slice: s }) => isModelSlice(s) ? [] : [[s.model, s.indexName, s.keyValue]]);
    const spare = new Map<string, number>([...this._kept.values()].flatMap(({ slice: s }) => isModelSlice(s) ? [[s.model, ROWS_KEPT]] : []));
    const gone = (JSON.parse(engine.uncoveredRows(JSON.stringify(models), JSON.stringify(slices))) as RowKey[]).filter(({ model }) => {
      const left = spare.get(model) ?? 0;
      spare.set(model, left - 1);
      return left <= 0;
    });
    if (gone.length === 0) return;
    // A query of the whole model that is kept may have shown some of them.
    const changed = new Set(gone.map((k) => k.model));
    for (const k of this._kept.values()) if (isModelSlice(k.slice) && changed.has(k.slice.model)) k.facts.clear();
    host.evictAtOpen(gone);
  }

  /** Servers hash a row's typed values, so a key is written as they write it (`"0"` names `false` too). */
  private hashOf(host: OpfsWorkerHost, s: SliceKey): number {
    return subscriptionHash(s.model, s.indexName, encodeCompositeIndexKey(indexKeyFields(this.schema(host)!, s.model, s.indexName, s.keyValue).map(([, value]) => value)));
  }

  /**
   * The complete subscription set (RFC 0004 section 8.9): the model hash of every model held
   * whole (the instant ones, which the bootstrap carries), and the hash of everything kept
   * (`Kept`), being fetched, or watched by a tab. The fan-out sends a connection with a set only
   * the events carrying one of its hashes.
   */
  private sliceHashes(host: OpfsWorkerHost): number[] {
    this.restoreSlices(host);
    const hashes = new Set<number>(this._deps.subscriptions());
    for (const m of this.instantModels(host)) hashes.add(modelSubscriptionHash(m));
    // A scope sends all its changes, over its own connection.
    for (const { slice, hash } of this._kept.values()) if (!this.schema(host)?.models[slice.model]?.scope) hashes.add(hash);
    for (const { slice } of this._fetching.values()) hashes.add(this.hashOf(host, slice));
    return [...hashes].sort((a, b) => a - b);
  }

  /**
   * Follow the rows a write of this host changes by their ids: those `op` names, and those a
   * command in it changed (`rows`, as the engine reports them). The server sends a connection
   * only the events it subscribes to, its own included, and a row of a partial model may be in
   * no slice kept here (or another client moves it out of one before the write commits). It
   * stays followed once the write settled, so it does not go stale.
   */
  followWrite(host: OpfsWorkerHost, op: MutationOp, rows?: RowKey[]): void {
    this.restoreSlices(host);
    for (const { model, id } of rowsOf(op, rows)) {
      const m = this.schema(host)?.models[model];
      if (m?.loadStrategy !== "partial" || m.scope) continue;
      const s = { model, indexName: "id", keyValue: id };
      if (!this._kept.has(sliceKey(s))) this._followedAnew = true;
      this.keep(host, s);
    }
  }

  /** The connection was not told yet of rows this host wrote (`followWrite`). */
  get followedAnew(): boolean {
    return this._followedAnew;
  }

  /** The app's schema, once the engine is open with it (a host never changes it). */
  private schema(host: OpfsWorkerHost): SchemaDescriptor | null {
    return this._schema ??= host.schemaJson ? JSON.parse(host.schemaJson) as SchemaDescriptor : null;
  }

  private instantModels(host: OpfsWorkerHost): string[] {
    return this._instant ??= JSON.parse(host.engine!.instantModels()) as string[];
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
   * `revoking`: groups were taken away, by a tab (`setSyncGroups`: rows outside the new union go,
   * even when the replica's groups are unknown) or by the server (`removed`). A connect never
   * purges: it only adds groups (tabs reconnect one by one after a reload, so the first one's
   * groups are not the union yet; dropping the others' rows would drop their pending writes with
   * them). The groups the replica was saved with are asked for too, and the server's answer says
   * which of them the user still has (`confirmGroups`).
   */
  private async applyGroups(revoking = false, removed?: Set<string> | "all") {
    const stays = (g: string) => !(removed instanceof Set && removed.has(g));
    const prev = this._requestedGroups ?? this._host?.syncGroups ?? null;
    const union = this.unionGroups();
    const next = union === "all" || prev === null || (revoking && !removed) ? union
      : prev === "all" ? prev
      : [...new Set([...prev, ...union])].filter(stays).sort();
    // Of all groups, only those the server took away go.
    const keeps = removed !== "all" && (next === "all" ? !removed : prev !== null && prev !== "all" && prev.every(g => next.includes(g)));
    if (!this.purgePending && this._requestedGroups && keeps && JSON.stringify(next) === JSON.stringify(prev)) return;
    // Invalidate reads before yielding. Even a superseded transition must run
    // its purge: the successor only knows which groups it removed itself.
    const epoch = ++this._authEpoch;
    this._auth.abort();
    this._auth = new AbortController();
    if (this._requestedGroups) {
      this.disconnectUpstream();
      this.scopes.stop();
    }
    this._requestedGroups = next;
    const purged = await this.enqueue(async () => {
      const host = await this._deps.ready();
      this._basesAsked.clear();
      if (!this.purgePending && (!revoking || keeps)) return 0;
      this.purgePending = true;
      let n = 0;
      await this.dropping(host, () => { n = host.purge(removed === "all" ? [] : next === "all" ? (host.syncGroups ?? []).filter(stays) : next); });
      // The server may refuse the user now: the next hello repairs those rows (`confirmGroups`).
      if (removed !== "all" && this.hasProvisionalState()) {
        await this.rebootstrap(this._auth.signal, next);
        await this.replayProvisional(host);
      }
      this.purgePending = false;
      return n;
    });
    return { epoch, purged };
  }

  /** `drop` takes out the rows of the groups that were lost, if any, and the unsent writes on them (`droppedWrites`). */
  private async dropping(host: OpfsWorkerHost, drop: () => void): Promise<void> {
    const token = this.readToken;
    drop();
    if (token === this.readToken) return;
    this.scopes.parentsChanged(host);
    // Rows of scopes may have gone too: the engine makes each start from a snapshot again.
    this.scopes.stop();
    this.scopes.resume(host);
    this._deps.flushLive();
    for (const k of this._kept.values()) k.facts.clear();
    this._deps.batchApplied?.(null);
    await host.flushL0();
  }

  /** A hello said once which groups the user has. */
  private _confirmed = false;

  /**
   * The server said which of the groups asked for the user has (`given`): the rows of all others
   * go, and the replica is fetched again when it is not whole or lacks the rows of one.
   */
  private async confirmGroups(host: OpfsWorkerHost, given: string[], signal: AbortSignal, replace = false): Promise<void> {
    let lacks = false;
    await this.dropping(host, () => { lacks = host.engine!.confirmGroups(JSON.stringify(given)); });
    this._confirmed = true;
    // The last connection may have delivered events that its owner lost before they were durable: only
    // a fresh bootstrap is without them, and this host's writes in them are sent again.
    const provisional = this.hasProvisionalState();
    if (provisional || replace || lacks) await this.rebootstrap(signal, given, true);
    if (provisional || replace) await this.replayProvisional(host);
  }

  private disconnectUpstream(): void {
    this._attempt.abort();
    this._socketSignal = undefined;
    this._repair = undefined;
    this._upstream = { status: "idle" };
    this.stopProving();
    this._deps.transport()?.disconnect();
  }

  private maybeGoIdle(): void {
    if (this.wantsOnline()) return;
    this.cancelRetry();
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
    const groups = this._requestedGroups ?? this.groups();
    await transport.connect({
      repair: async (given, target, socketSignal) => {
        attempt.throwIfAborted();
        const signal = socketSignal ? AbortSignal.any([attempt, socketSignal]) : attempt;
        this._socketSignal = signal;
        this._repair = {};
        await this.enqueue(async () => {
          signal.throwIfAborted();
          // The transport owns retries and cancellation for this attempt.
          const otherData = this.isOfOtherData(host, target);
          const lostPartition = target?.partitionSeqs && Object.keys(host.partitionSeqs).some(pid => !(pid in target.partitionSeqs!));
          await this.confirmGroups(host, given, signal, otherData || lostPartition);
          // The rows are of that data now, also where a bootstrap does not say of which it is.
          if (target?.dataIds && JSON.stringify(target.dataIds) !== JSON.stringify(this._dataIds)) {
            this._dataIds = target.dataIds;
            host.noteChanged();
          }
          // A server that is behind this replica lost its newest events: only an answer without a target says so.
          const startedOver = target && !target.partitionSeqs && target.headSeq < host.workspaceCursor;
          await this.catchUp(host, startedOver ? undefined : target, signal);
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

  /** Whether the replica has rows of data that the server no longer has: it lost it, and started anew. */
  private isOfOtherData(host: OpfsWorkerHost, target?: import("./types.ts").SyncHead): boolean {
    if (!target?.dataIds) return false;
    const { workspace, partitions } = host.cursors();
    return Object.entries(target.dataIds).some(([pid, id]) => id !== this._dataIds[pid] && (pid ? partitions[pid] ?? 0 : workspace) > 0);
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
    const delay = retryDelay(this._retryAttempt++, this._retryBaseMs, 30_000);
    const t = setTimeout(() => {
      this._retry = null;
      const waiting = this._afterRetry.splice(0);
      void this.goOnline().catch(() => {}).then(() => waiting.forEach((go) => go()));
    }, delay);
    if (typeof t === "object" && "unref" in t && typeof t.unref === "function") t.unref();
    this._retry = t;
  }

  private cancelRetry(): void {
    if (this._retry) clearTimeout(this._retry);
    this._retry = null;
    for (const go of this._afterRetry.splice(0)) go();
  }

  private async ensureBootstrapped(host: OpfsWorkerHost, signal: AbortSignal): Promise<void> {
    const transport = this._deps.transport();
    if (!transport) return;
    // A whole replica catches up when the connection opens, for the groups the server confirms.
    // Rows of a bootstrap that failed, or slices loaded before the first one (offline, or while it
    // failed), are as of their fetch: the snapshot's cursor would skip every event of them in
    // between, so they are replaced with it (`sync loop, regression seed 1981513777`).
    // One saved by a build of the app without an instant model stays on screen until then.
    if (!host.complete) {
      if (this._kept.size > 0 || Number(host.engine!.headSeq()) > 0) await this.rebootstrap(signal, this._requestedGroups!);
      else await this.bootstrap(host, signal);
    }
    signal.throwIfAborted();
    this._bootstrapped = true;
    await this.fetchPendingBases(host);
    signal.throwIfAborted();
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
      const groups = this.groups();
      const request = this.fetchSignal(signal, false);
      const boot = await readUntilAbort(transport.fetchBootstrap(groups, p.schemaVersion, request), request);
      request.throwIfAborted();
      trace?.add("bootstrap.fetch", t0, { n: boot.rows.length });
      const t1 = trace?.now() ?? 0;
      await this.ingestBootstrap(host, boot, true, request);
      request.throwIfAborted();
      host.engine!.complete(JSON.stringify(boot.syncGroups ?? named(groups)));
      this._dataIds = boot.dataIds ?? {};
      host.noteChanged();
      trace?.add("bootstrap.ingest", t1, { n: boot.rows.length });
    } finally {
      this._syncing = null;
      this.pushStatus();
    }
  }

  private async ingestBootstrap(host: OpfsWorkerHost, boot: BootstrapResult, holdModels: boolean, signal: AbortSignal, into = host.engine!): Promise<void> {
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
          signal.throwIfAborted();
          await this.write(() => host.hydrateRows(bytes, undefined, into));
          if (this._syncing) this._syncing = { ...this._syncing, rows: this._syncing.rows + chunk.length };
          this.pushStatus();
        }
        if (holdModels) this.release(model);
      }
    } finally {
      if (holdModels) this.releaseAll();
    }
    // The engine's head, and the cursors, once the snapshot's rows are in.
    const partitions = boot.partitionSeqs ?? {};
    const partitioned = Object.keys(partitions).length > 0;
    const head = Math.max(boot.headSeq, ...Object.values(partitions));
    signal.throwIfAborted();
    if (head > Number(into.headSeq())) await this.write(() => host.hydrateRows(encodeRows([]), head, into));
    signal.throwIfAborted();
    host.setCursors((c) => {
      if (!partitioned) c.workspace = head;
      for (const [pid, seq] of Object.entries(partitions)) if (seq > (c.partitions[pid] ?? 0)) c.partitions[pid] = seq;
    }, into);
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
   * `through`; with `exact`, a server whose log ends before it is an error. `into`: the copy a
   * rebootstrap fills, which starts over instead.
   *
   * A page has only the events of the lists asked for with it, and moves the cursor past all others.
   * Those of a list asked for since must not be among them. With `through` they are not: that list
   * is read after the server was at `through`. Without it (a server that does not say where it is),
   * such a page is asked for again.
   */
  private async catchUp(host: OpfsWorkerHost, through?: import("./types.ts").SyncHead, signal?: AbortSignal, exact = !!through, into = host.engine!): Promise<void> {
    const transport = this._deps.transport();
    if (!transport?.fetchDelta && !through) return;
    const p = this.defaultParams();
    const authorization = this._auth.signal;
    const prev = this._syncing;
    this._syncing = { phase: "catchUp", rows: 0 };
    this.pushStatus();
    try {
      const reached = () => {
        if (!through) return false;
        const { workspace, partitions } = host.cursors(into);
        return through.partitionSeqs ? Object.entries(through.partitionSeqs).every(([pid, seq]) => (partitions[pid] ?? 0) >= seq) : workspace >= through.headSeq;
      };
      let replaced = false;
      while (!reached()) {
        signal?.throwIfAborted();
        authorization.throwIfAborted();
        if (!transport?.fetchDelta) throw new Error("cannot repair hello target without delta reads");
        const { workspace: cursor, partitions: pSeqs } = host.cursors(into);
        const hasPartitions = !!through?.partitionSeqs || Object.keys(pSeqs).length > 0;
        const request = this.fetchSignal(signal);
        const subscriptions = this.sliceHashes(host);
        const delta = await readUntilAbort(transport.fetchDelta(cursor, this.groups(into), {
          limit: DELTA_PAGE, signal: request,
          subscriptions, through,
          ...(hasPartitions ? { partitionSeqs: pSeqs } : {}),
          schemaVersion: p.schemaVersion,
        }), request);
        request.throwIfAborted();
        if (!through && this.sliceHashes(host).join() !== subscriptions.join()) continue;
        this.checked(delta, into);
        // Without a target, the answer covers every partition the caller may read.
        const lostPartition = !through && delta.partitionSeqs && Object.keys(pSeqs).some(pid => !(pid in delta.partitionSeqs!));
        if (lostPartition || delta.rebootstrapRequired || (delta.rebootstrapPartitions?.length ?? 0) > 0 || (!hasPartitions && delta.headSeq < cursor)) {
          if (replaced || into !== host.engine) throw new Error("repeated snapshot behind hello target");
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
          if (progress || delta.events.length || delta.evictedKeys?.length || delta.rejected.length) await this.applyBatch(host, delta, undefined, signal, into);
          if (this._syncing) this._syncing = { ...this._syncing, rows: this._syncing.rows + delta.events.length };
          if (!exact && !delta.hasMore) return;
        }
        // A page, like a snapshot, must advance a cursor still below its target.
        const now = host.cursors(into);
        const advanced = hasPartitions || delta.partitionSeqs
          ? Object.entries(through?.partitionSeqs ?? now.partitions).some(([pid, end]) =>
              Math.min(end, now.partitions[pid] ?? 0) > (pSeqs[pid] ?? 0))
          : now.workspace > cursor;
        if (!advanced) throw new Error("delta made no cursor progress");
      }
    } finally {
      this._syncing = prev;
      this.pushStatus();
    }
  }

  /**
   * Replace the confirmed state with a fresh bootstrap (pending writes kept). It fills a copy
   * beside the replica, with the slices held whole and the rows followed by id, and catches it up
   * with the newest of them; then every tab goes from the old state to the new one in one update
   * (RFC 0007). A failure, a clear or a lost group before that changes nothing. `asked`: groups
   * the server may refuse. It must cover those the replica holds, or a hello named (`given`).
   */
  private async rebootstrap(signal?: AbortSignal, asked?: SyncGroups, given = !asked): Promise<void> {
    const transport = this._deps.transport();
    if (!transport) return;
    const host = await this._deps.ready();
    const groups = this._requestedGroups === "all" ? "all" : asked ?? this.groups();
    const prev = this._syncing;
    this._syncing = { phase: "rebootstrap", rows: 0 };
    this.pushStatus();
    try {
      let dataIds: BootstrapResult["dataIds"];
      await this.whileLoading(() => host.load(async (copy) => {
        const request = this.fetchSignal(signal, false);
        const boot = await readUntilAbort(transport.fetchBootstrap(groups, this.defaultParams().schemaVersion, request), request);
        request.throwIfAborted();
        dataIds = boot.dataIds;
        await this.ingestBootstrap(host, boot, false, request, copy);
        // The connection may send no event of a group the user got since its hello: the replica does
        // not cover it, so the next hello, which names it, loads it again.
        const covers = given ? asked ?? host.syncGroups : undefined;
        copy.complete(JSON.stringify(covers ?? boot.syncGroups ?? named(groups)));
        if (boot.syncGroups && !copy.coversGroups(JSON.stringify(boot.syncGroups))) this.short();
        await this.loadKept(host, transport, request, copy);
      }, () => {
        this._dataIds = dataIds ?? {};
        this.scopes.stop();
        for (const k of this._kept.values()) k.facts.clear();
        // What a query of a list held in part showed is asked of the server again.
        this._deps.slicesDropped?.([...this._kept.values()].flatMap((k) => this.isWhole(k.slice) ? [] : [k.slice]));
        this._deps.slicesReady?.(this.slices());
        // Before the first hello, a reload may be for the groups of older saved data only. Views kept from
        // the last host may show rows of others the user has: they stay until those are here.
        const wanted = this._requestedGroups ?? [];
        if (this._confirmed || wanted === "all" || wanted.every((g) => groups.includes(g))) this._deps.caughtUp?.();
        this.scopes.resume(host);
        this._deps.flushLive();
      }));
      if (this._refused.length) await this.reportRefused(host, this._refused.splice(0));
      await this.syncSubscriptions();
    } finally {
      this._refused.length = 0;
      this._syncing = prev;
      this.pushStatus();
    }
  }

  /** Fetch into `copy` the slices the replica holds whole and the rows it follows by id, also those a waiting write changes and it lacks. */
  private async loadKept(host: OpfsWorkerHost, transport: SyncTransport, signal: AbortSignal, copy: RustWasmEngineInstance): Promise<void> {
    const asked = new Set<Kept>();
    // Again until nothing is left: a write made meanwhile may follow another row.
    for (;;) {
      const bases = this.lackingBases(host, host.liveWrites());
      const todo = [...this._kept.values()].filter((k) => {
        const { model, indexName, keyValue: id } = k.slice;
        return !asked.has(k) && !this.isWhole(k.slice, copy) &&
          (this.isWhole(k.slice) || (indexName === "id" && (host.engine!.getRawConfirmed?.(model, id) || bases.has(rowKey({ model, id })))));
      }).slice(0, REFETCH_BATCH);
      if (todo.length === 0) return;
      const results = await this.partials(transport, todo.map((k) => ({ ...k.slice, syncGroups: this.groups(copy), schemaVersion: this.defaultParams().schemaVersion })), signal, copy);
      // Nobody sees the copy yet, so the rows go in first and the changes up to them after: a row
      // that left meanwhile goes with those, however many leave (one more fetch per row that left
      // would never end on a busy server).
      const rows = results.flatMap((r) => r.rows);
      if (rows.length > 0) await host.hydrateRows(this.encodeParts(rows), undefined, copy);
      for (const k of todo) {
        asked.add(k);
        if (this.isWhole(k.slice)) copy.coverSlice(k.slice.model, k.slice.indexName, k.slice.keyValue);
      }
      for (const r of results) if (this.behind(host, r, copy)) await this.catchUp(host, { headSeq: r.firstSeq, partitionSeqs: r.partitionSeqs }, signal, false, copy);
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
  private async applyBatch(host: OpfsWorkerHost, b: ServerBatch, scope?: string, signal?: AbortSignal, into = host.engine!): Promise<void> {
    const tracks = !scope && b.durableSeq !== undefined && !b.partitionId && !b.partitionSeqs;
    const { batchJson, fresh, advance } = this.engineBatch(host, b, scope, into);
    const authorization = this._auth.signal;
    const completions = scope ? undefined : await this.enteringRows(host, b, fresh, into, signal);
    const refused = host.refusedWrites(b.rejected);
    // An event sent before it is durable may still be taken back.
    const waiting = this._proving && !scope && into === host.engine && !(tracks && b.headSeq > b.durableSeq!) ? host.livePendingCount : 0;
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
      // In the same turn: no update goes out before the lists it changes are asked for.
      if (into === host.engine) this._deps.batchApplied?.(b, scope);
    }, into));
    if (into !== host.engine) return void this._refused.push(...refused);
    if (this._proving && host.livePendingCount < waiting) this.proven();
    if (refused.length) await this.reportRefused(host, refused);
    if (scope) return;
    this.scopes.parentsChanged(host, [...b.events.flatMap(({ op }) => op.op === "batch" ? op.ops : [op]), ...b.evictedKeys ?? []]);
    if (tracks) this.advanceDurable(b.durableSeq!);
    else if (this._durableSeq !== null && !b.partitionId && !b.partitionSeqs && b.headSeq > 0) this.advanceDurable(b.headSeq);
    if (this._durableSeq !== null) host.setProvisional(this.hasProvisionalState(), [...this._provisional.values()].map(v => v.mutation));
    this.pushStatus();
  }

  /** Writes the server refused in a page of the copy a rebootstrap fills. */
  private readonly _refused: DroppedWrite[] = [];

  /** Report writes that are no longer pending, once a restart would not send them. */
  private async reportRefused(host: OpfsWorkerHost, refused: DroppedWrite[]): Promise<void> {
    await host.savePending();
    host.reportDropped(refused);
    this.pushStatus();
  }

  /** Fold the page's writes before writing anything. Two kinds of row need a point read:
   * a missing one that is followed by id or whose final indexed value enters a loaded slice, and
   * one a put may show instead of another partition's row with its ID, as a put can name only
   * some of the fields.
   * A row that is already gone stays incomplete, so hidden, until the log says how it left. */
  private async enteringRows(host: OpfsWorkerHost, b: ServerBatch, fresh: CommittedEvent[], into: RustWasmEngineInstance, signal?: AbortSignal): Promise<Uint8Array | undefined> {
    const transport = this._deps.transport();
    if (!transport || !this._kept.size && !this._fetching.size && !fresh.some(ev => ev.partitionId ?? b.partitionId)) return;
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
    if (![...patches.values()].some(Boolean)) return;
    // Also one being fetched: its rows may have been read before this change.
    const slices = [...this.slices(into), ...Array.from(this._fetching.values(), f => f.slice)].map(s => ({ s, matches: this.sliceFilter(host, s) }));
    const entering = [...patches.values()].flatMap(patch => {
      if (!patch || !patch.put && !this._kept.has(sliceKey({ model: patch.model, indexName: "id", keyValue: patch.id })) && !slices.some(({ s, matches }) => s.model === patch.model && matches(f => patch.fields[f], true))) return [];
      const raw = into.getRawConfirmed?.(patch.model, patch.id);
      const held = raw && decodeRow(raw);
      const foreign = held && patch.pid !== undefined && held.partition !== undefined && held.partition !== patch.pid;
      if (patch.put) return foreign || host.idClashes.has(`${patch.model}\0${patch.id}`) ? [patch] : [];
      return held && !held.incomplete && !(foreign && isRowDeleted(held)) ? [] : [patch];
    });
    if (!entering.length) return;
    const reqs: PartialLoadRequest[] = entering.map(({ model, id }) => (
      { model, indexName: "id", keyValue: id, syncGroups: this.groups(into), schemaVersion: this.defaultParams().schemaVersion }));
    const results = await this.partials(transport, reqs, this.fetchSignal(signal), into);
    const local = host.cursors(into).partitions;
    if (results.length !== reqs.length) throw new Error("missing entering-row response");
    return encodeRows(results.flatMap(({ rows, firstSeq, partitionSeqs }, i) => {
      const { model, id, seq, pid } = entering[i]!;
      if (!rows.length && (pid ? partitionSeqs?.[pid] ?? 0 : firstSeq) >= seq) return [];
      const match = rows[0];
      // Another partition's row with this ID, which the engine will show, is as new as that
      // partition's cursor.
      const owner = match?.row.partition;
      const current = pid && owner && owner !== pid
        ? (partitionSeqs?.[owner] ?? 0) >= Math.max(local[owner] ?? 0, b.partitionSeqs?.[owner] ?? 0)
        : match && match.row.updatedSeq >= seq;
      if (rows.length !== 1 || !match || match.key.model !== model || match.key.id !== id ||
          isRowDeleted(match.row) || !current) {
        throw new Error("missing or stale entering-row response");
      }
      return match;
    }));
  }

  /** The engine's batch JSON for `b` (null: nothing for the engine). */
  private engineBatch(host: OpfsWorkerHost, b: ServerBatch, scope: string | undefined, engine: RustWasmEngineInstance) {
    const cursors = host.cursors(engine);
    // Writes the server answered as already committed, or folded into another event, leave the
    // pending queue like rejected ones.
    const rejected = [...b.rejected];
    for (const cid of b.ackedClientEventIds ?? []) rejected.push({ clientEventId: cid, reason: "already_committed" });
    const head = Number(engine.headSeq());
    let cursor = scope ? cursors.scopes[scope] ?? 0 : cursors.workspace;
    let max = head;
    const pSeqs = { ...cursors.partitions };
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
          : scope ? this.inScope(host, scope, ev.op, engine) : ev.op;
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
    // The engine takes out the rows whose eviction is after its cursor of the source that says so.
    const evictions = b.evictedKeys?.length && {
      evictedKeys: b.evictedKeys, partitionSeqs: b.partitionSeqs ?? (b.partitionId ? { [b.partitionId]: b.headSeq } : undefined),
    };
    const batchJson = events.length || rejected.length || headSeq > head || evictions
      ? JSON.stringify({ events, rejected, headSeq, ...evictions, sourceFiltered: true }) : null;
    return { batchJson, fresh, advance: () => {
      host.setCursors((c) => {
        if (pChanged) c.partitions = pSeqs;
        if (partitioned || cursor === 0) return;
        if (scope) c.scopes[scope] = cursor;
        else c.workspace = cursor;
      }, engine);
    } };
  }

  /**
   * A scope sends every change, also of rows that were not loaded, of which the replica then holds
   * the changed fields alone. Those get the field that names the scope, so that they leave with it.
   */
  private inScope(host: OpfsWorkerHost, scope: string, op: MutationOp, engine: RustWasmEngineInstance): MutationOp {
    if (op.op === "batch") return { ...op, ops: op.ops.map((o) => this.inScope(host, scope, o, engine)) };
    const source = this.schema(host)?.models[op.model]?.scope;
    if (source?.load !== "partial" || op.op === "put" || op.op === "delete" || engine.getRawConfirmed?.(op.model, op.id)) return op;
    const fields = { [source.foreignKey]: parseScopeKey(scope).id };
    if (op.op === "patch") return { ...op, fields: { ...op.fields, ...fields } };
    return { op: "batch", model: op.model, id: op.id, ops: [{ op: "patch", model: op.model, id: op.id, fields }, op] };
  }

  evictRows(keys: RowKey[], atSeq?: number): Promise<number> {
    return this.enqueue(async () => {
      const host = await this._deps.ready();
      return this.write(() => host.evictRows(keys, atSeq));
    });
  }

  private async fetchSlices(host: OpfsWorkerHost, slices: SliceKey[]): Promise<void> {
    const { clearId } = host;
    for (;;) {
      const token = this.readToken;
      const authorization = this._auth.signal;
      const socket = this._socketSignal?.aborted ? undefined : this._socketSignal;
      try {
        return await this.fetchSlicesNow(host, slices, socket);
      } catch (err) {
        if (err instanceof ShortAnswerError) {
          if (this._upstream.status === "connecting") await this._upstream.promise.catch(() => {});
          else if (this._retry) await new Promise<void>((go) => this._afterRetry.push(go));
          else throw err;
          if (this.wantsOnline()) continue;
        }
        // A shared load outlives the socket and its authorization.
        if (this._disposed || clearId !== host.clearId || (token === this.readToken && !socket?.aborted && !authorization.aborted)) throw err;
      }
    }
  }

  /** Fetch slices from the server (one batch round trip), hydrate them in order with server batches, mark them loaded. */
  private async fetchSlicesNow(host: OpfsWorkerHost, slices: SliceKey[], signal?: AbortSignal): Promise<void> {
    const transport = this._deps.transport();
    const mark = () => {
      for (const s of slices) this.cover(host, s);
    };
    if (!transport) {
      mark();
      return;
    }
    this.checkOwned();
    // Subscribed first: an event of the slice committed after its rows were read reaches this
    // host live (one committed before is in the rows; one that arrives before the rows merges
    // with them field by field, the newer value winning).
    for (const s of slices) {
      const e = this._fetching.get(sliceKey(s));
      if (e) e.n++;
      else this._fetching.set(sliceKey(s), { slice: s, n: 1 });
    }
    const token = this.readToken!;
    const trace = this._deps.trace;
    try {
      let t = trace?.now() ?? 0;
      await this.syncSubscriptions();
      trace?.add("slice.subscribe", t, { n: slices.length });
      t = trace?.now() ?? 0;
      await this._deps.beforeSliceFetch?.(slices);
      trace?.add("slice.awaitRemote", t);
      t = trace?.now() ?? 0;
      signal?.throwIfAborted();
      if (token !== this.readToken) throw new Error("slice invalidated");
      const request = this.fetchSignal(signal, false);
      const p = this.defaultParams();
      const reqs: PartialLoadRequest[] = slices.map((s) => ({ ...s, syncGroups: this.sliceGroups(), schemaVersion: p.schemaVersion }));
      const results = await retried(() => this.partials(transport, reqs, request), passing, request);
      trace?.add("slice.fetch", t, { n: results.reduce((a, r) => a + r.rows.length, 0) });
      await this.enqueue(async () => {
        request.throwIfAborted();
        if (!await this.hydrateResults(host, results, token, request)) throw new Error("slice invalidated");
        mark();
      });
    } finally {
      this.doneFetching(slices);
      if (slices.some(s => !this.isWhole(s))) void this.syncSubscriptions();
    }
  }

  /**
   * Hydrate fetched rows (inside the chain). The engine's head follows the rows it hydrates
   * (their newest seq), so rows newer than the replica's cursor would make it skip the events in
   * between: the host catches up first. Partition cursors never move with a slice (it covers
   * that slice only). A load that first catches up (the replica missed events) reaches the tabs
   * as one change. `false`: the `token` they were fetched with is too old, so these stay out.
   */
  private async hydrateResults(host: OpfsWorkerHost, results: PartialLoadResult[], token: bigint, signal: AbortSignal): Promise<boolean> {
    const engine = host.engine!;
    const trace = this._deps.trace;
    const merge = async () => {
      for (const r of results) {
        if (!engine.checkRead(token)) return;
        if (r.rows.length === 0 || !this.behind(host, r, engine)) continue;
        // Only as far as the answer: a busy source never runs out of pages.
        await this.catchUp(host, { headSeq: r.firstSeq, partitionSeqs: r.partitionSeqs }, signal, false);
      }
      signal.throwIfAborted();
      if (!engine.checkRead(token)) return;
      const rows = results.flatMap((r) => r.rows);
      if (rows.length === 0) return;
      let t = trace?.now() ?? 0;
      const bytes = this.encodeParts(rows);
      trace?.add("slice.encode", t, { n: rows.length, bytes: bytes.reduce((n, b) => n + b.byteLength, 0) });
      t = trace?.now() ?? 0;
      await this.whileLoading(() => host.hydrateRows(bytes));
      trace?.add("slice.hydrate", t, { n: rows.length });
    };
    await this.oneChange(host, merge);
    return engine.checkRead(token);
  }

  private doneFetching(slices: SliceKey[]): void {
    for (const s of slices) {
      const e = this._fetching.get(sliceKey(s));
      if (e && --e.n === 0) this._fetching.delete(sliceKey(s));
    }
  }

  /** Whether the replica is behind a partial result's snapshot, so it catches up first (see `fetchSlicesNow`). */
  private behind(host: OpfsWorkerHost, r: PartialLoadResult, into: RustWasmEngineInstance): boolean {
    // Lists loaded before the first bootstrap have no cursor to compare with.
    if ((into === host.engine && !host.syncGroups) || !this._deps.transport()?.fetchDelta) return false;
    const { workspace, partitions } = host.cursors(into);
    return r.partitionSeqs ? Object.entries(r.partitionSeqs).some(([p, seq]) => seq > (partitions[p] ?? 0)) : r.firstSeq > workspace;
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
      const cid = ev.clientEventId;
      if (!cid || this._provisional.has(cid)) continue;
      byId ??= new Map(host.liveWrites().map((m) => [m.clientEventId, m]));
      const m = byId.get(cid);
      if (m) this._provisional.set(cid, { seq: ev.seq, mutation: m });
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
    }
    this._deps.flushLive();
    host.setProvisional(false, []);
    await host.savePending();
    if (dropped.length) await this.reportRefused(host, dropped);
    await this._deps.sendLiveWrites();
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

/**
 * A list of a partial model (a slice), or one row of it by id, that the server is asked to follow.
 * It stays while the host runs, whatever the tabs close: `trim` drops the ones used longest ago
 * when the app starts. Of one the engine does not hold whole (`holdsSlice`; RFC 0004 section 6.8,
 * "windows"), the replica has the rows that the server's answers to queries of it named, or a row
 * this host wrote; a query of it is asked of the server.
 */
interface Kept {
  slice: SliceKey;
  /** Its subscription hash. */
  hash: number;
  /** What the server last said of each query of a part, by query (a hash, `windowQueryKey` in the host). */
  facts: Map<string, WindowFacts>;
}

/** Lists and rows by id that stay in the replica when the app starts (`trim`). */
const LISTS_KEPT = 200;
const ROWS_KEPT = 1_000;

/** Slices asked for at once after a rebootstrap. */
const REFETCH_BATCH = 100;

/** Queries per window whose facts are kept. */
const WINDOW_FACTS_KEPT = 32;

/** `Kept` as saved with the replica. */
type Followed = SliceKey & { facts?: Record<string, WindowFacts> };

/** What the sync loop saves beside the rows (`Coverage::note`). */
interface Note {
  followed: Followed[];
  /** When the last tab left each scope (ms). Saved copies have this name, from when scopes were called rooms. */
  rooms: Record<string, number>;
  /** Which data the rows are of: the workspace's by partition, and each scope's. */
  dataIds: Record<string, string>;
  roomDataIds: Record<string, string>;
}

/** The groups that `groups` names. */
function named(groups: SyncGroups | null): string[] {
  return groups === "all" ? [] : groups ?? [];
}

function rowKey({ model, id }: { model: string; id: string }): string {
  return `${model}\0${id}`;
}

/** The rows a write changes: those `op` names, and those a command in it changed (`rows`). */
function rowsOf(op: MutationOp, rows: RowKey[] = []): RowKey[] {
  return op.op === "batch" ? [...op.ops.flatMap((child) => rowsOf(child)), ...rows] : [op, ...rows];
}

/** The unconfirmed writes of the default view, as the engine reports them. */
function pendingInEngine(host: OpfsWorkerHost): Array<{ op: MutationOp; rows?: RowKey[] }> {
  return (JSON.parse(host.engine!.pendingMutations!()) as Array<{ op: Record<string, any>; rows?: RowKey[] }>)
    .map((p) => ({ op: rustJsonToOp(p.op), rows: p.rows }));
}

export function sliceKey(s: SliceKey): string {
  return `${s.model}\x1f${s.indexName}\x1f${s.keyValue}`;
}
