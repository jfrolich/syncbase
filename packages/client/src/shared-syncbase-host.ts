/**
 * The engine host (`SharedSyncbaseHost`, RFC 0004) serving every tab of an app, owning:
 * 1. **ONE** Rust `syncbase-wasm` engine with its OPFS replica (`OpfsWorkerHost`), on which
 *    the tabs' live queries and writes run (`host.ts`).
 * 2. **ONE** upstream `SyncTransport` (one WebSocket per browser) and the sync loop
 *    (`host-sync.ts`); presence, CRDT relays and connection state are fanned out to tabs.
 *
 * Runs in a browser `SharedWorker`, in the Web-Locks leader tab's dedicated worker (no
 * SharedWorker), or in-process (`createInProcessHost`).
 */

import { parseScopeKey } from "./decorators.ts";
import type { AwarenessFrame, CrdtRelayFrame, MutationOp, PendingMutation, RowKey, RowState, SchemaDescriptor, ServerBatch } from "./types.ts";
import type { StreamRelayFrame, SyncHead } from "./types.ts";
import type { WebSocketSyncTransportOptions } from "./transport.ts";
import {
  type AuthToken,
  type ConnectionState,
  type SyncTransport,
  type AnswerHead,
  RemoteQueryError,
  SyncHttpError,
  type SyncGroups,
  UpgradeRequiredError,
  type UpgradeRequiredInfo,
  WebSocketSyncTransport,
} from "./transport.ts";
import { passing, retried } from "./retry.ts";
import { OpfsWorkerHost, SavedDataError, yieldMacrotask, type HostAddress, type OpfsWorkerHostOptions } from "./opfs-worker.ts";
import { rustJsonToOp, type RustWasmEngineInstance, type RustWasmModule } from "./engine-binding.ts";
import { DEFAULT_QUERY_LIMITS, jsValueToWireValue, toWireCursor, toWireQuerySpec, type FilterExpr, type QueryCursor, type QuerySpec } from "./query-types.ts";
import { encodeRows } from "./row-codec.ts";
import { decodeWire, encodeWire, isSyncbaseBinary } from "./wire.ts";
import type { LiveSubscribeRequest, LiveTabMessage } from "./host.ts";
import { HostTrace } from "./host-trace.ts";
import { HostSync, type HostSyncStatus, type HostSyncTabParams, type SliceKey, type WindowFacts, isModelSlice, sliceKey } from "./host-sync.ts";

/**
 * A tab's request to the host's sync loop (RFC 0004 section 8.1; `host-sync.ts`): small explicit
 * messages, never rows.
 */
export type HostSyncRequest =
  /** `scopeAnswers` resolves once the server answered the queries of a scope that are being asked. */
  | { kind: "attachScope" | "detachScope" | "scopeAnswers"; scopeKey: string }
  | { kind: "connect"; params: HostSyncTabParams }
  | { kind: "setSyncGroups"; syncGroups: SyncGroups }
  | { kind: "loadPartial"; slices: SliceKey[] }
  | { kind: "rebootstrap" }
  | { kind: "status" };

/**
 * A tab's request to the host's engine (`SyncedStore`): open it (`init`), its cursor and
 * slices, evictions, a flush, clearing the replica, and a planner report. Rows reach tabs
 * only through live queries.
 */
export type HostEngineRequest =
  /**
   * `resumed`: this tab shows rows of the host before this one. `clearId`: `LiveHostClient.clearId`. Fails
   * with `SavedDataError` when the replica is not `userId`'s to use.
   */
  | { type: "init"; schemaJson: string; dbName: string; userId: string; clearId?: string | null; resumed?: boolean }
  /** The host's sync cursor, pending writes and loaded-slice markers. */
  | { type: "syncState" }
  /** Evict rows (a stepped job); with `atSeq`, rows whose confirmed state is newer stay. Answers with how many changed. */
  | { type: "evictRows"; keys: RowKey[]; atSeq?: number }
  | { type: "flushL0" }
  /** Clear the replica, the drafts and the pending writes, whoever's they are; `clearId` names this clear from then on. */
  | { type: "clearOpfs"; clearId: string; schemaJson: string; dbName: string }
  /** Planner report (`ExplainReport` in wire form) for a wire `QuerySpec` (`toWireQuerySpec`). */
  | { type: "explain"; specJson: string; overlay?: string; analyze: boolean };

/** A server-side query a tab runs over the host's upstream. */
export type RemoteMethod = "remoteQuery" | "remoteAggregate" | "remoteExplain";

/**
 * The version of what a tab and its host say to each other (`SharedTabMessage`,
 * `SharedHostMessage`, the live messages and the engine requests on the same port). A tab keeps
 * running when the host of a newer build takes over only if both builds have the same number
 * (and the same schema); otherwise the tab reloads. Raise it with every change a tab or a host
 * of the build before could not take: a message removed or renamed, a field whose meaning
 * changed, a new message the other side must answer.
 */
export const HOST_PROTOCOL = 4;

/** Minimal MessagePort abstraction (native `MessagePort`, `SharedWorker.port`, or test double). */
export interface SharedPortLike {
  postMessage(data: unknown, transfer?: unknown[]): void;
  addEventListener(type: "message", listener: (ev: { data: unknown }) => void): void;
  removeEventListener?(type: "message", listener: (ev: { data: unknown }) => void): void;
  start?(): void;
  close?(): void;
}

/** Minimal `BroadcastChannel` abstraction (native browser or deterministic in-memory test double). */
export interface BroadcastChannelLike {
  readonly name: string;
  postMessage(data: unknown): void;
  addEventListener(type: "message", listener: (ev: { data: unknown }) => void): void;
  removeEventListener(type: "message", listener: (ev: { data: unknown }) => void): void;
  close(): void;
}

/** Minimal Web Locks API abstraction (`navigator.locks` or in-memory test double). */
export interface WebLocksLike {
  request<T>(
    name: string,
    optionsOrCallback:
      | ((lock: { name: string } | null) => Promise<T> | T)
      | { ifAvailable?: boolean; mode?: "exclusive" | "shared"; signal?: AbortSignal },
    callback?: (lock: { name: string } | null) => Promise<T> | T,
  ): Promise<T>;
}

/** Tab -> host messages (engine requests, the sync loop, presence and live queries share one port). */
export type SharedTabMessage =
  | {
      type: "configure";
      rpcId: number;
      baseUrl: string;
      token?: string;
      /** The tab answers `tokenRequest`: the app gave it a function instead of a token. */
      renewsToken?: boolean;
      binary?: boolean;
      autoReconnect?: boolean;
    }
  | ({ type: "token"; id: number } & ({ token: string } | { error: string }))
  | { type: "engine"; rpcId: number; req: HostEngineRequest }
  /** The partial slices a tab watches (subscription hashes). */
  | { type: "subscribe"; rpcId: number; subscriptions: number[] }
  /** A server-side query of a tab (`SyncedStore.remoteQuery` and friends) over the host's upstream. */
  | { type: "remote"; rpcId: number; method: RemoteMethod; spec: QuerySpec; schemaVersion?: number; analyze?: boolean }
  | { type: "awareness"; frame: AwarenessFrame }
  /** Live queries (RFC 0004 section 6.1, `host.ts`). */
  | { type: "live"; userId: string; msgs: LiveTabMessage[] }
  /** The host's sync loop (`HostSyncRequest`); answered with `rpcResult`. */
  | { type: "sync"; rpcId: number; req: HostSyncRequest }
  /** The tab goes offline (`SyncedStore.disconnect`): the upstream closes once no tab is connected. */
  | { type: "offline" }
  | { type: "bye" };

/** Host -> tab messages (live updates travel on the same port, `host.ts`). */
export type SharedHostMessage =
  | { type: "rpcResult"; rpcId: number; ok: true; result: unknown }
  | {
      type: "rpcResult";
      rpcId: number;
      ok: false;
      error: string;
      upgradeRequired?: UpgradeRequiredInfo;
      /** The upstream refused a remote query (`RemoteQueryError`): its HTTP status. */
      remoteQueryStatus?: number;
      /** `SavedDataError`. */
      savedData?: SavedDataError["code"];
    }
  | { type: "awareness"; frame: AwarenessFrame }
  | { type: "crdtRelay"; frame: CrdtRelayFrame }
  | { type: "connectionState"; state: ConnectionState }
  /** The host's sync loop status (connection, bootstrap, cursors, pending writes), pushed on change. */
  | { type: "syncStatus"; status: HostSyncStatus }
  | { type: "streamRelay"; frame: StreamRelayFrame }
  | { type: "clearStream"; scopeKey: string; rows?: RowKey[]; seq?: number }
  /** Local to a tab: the host it talks to was replaced by a new one (leader failover). */
  | { type: "hostReplaced" }
  | { type: "upgradeRequired"; info: UpgradeRequiredInfo }
  /** Sent only to tabs that said `renewsToken`. */
  | { type: "tokenRequest"; id: number };

export interface SharedSyncbaseHostOptions {
  /** Lazy or eager Rust `syncbase-wasm` module loader (loaded once across all tabs!). */
  loadWasm: () => Promise<RustWasmModule> | RustWasmModule;
  /** Optional OPFS host tuning / test root directory. */
  opfsOptions?: OpfsWorkerHostOptions;
  /** Optional pre-created upstream transport (for tests or LeaderElected fallback). */
  transport?: SyncTransport;
  createScopeTransport?(config: WebSocketSyncTransportOptions, scopeKey: string): SyncTransport;
  scopeDetachMs?: number;
  maxCachedScopes?: number;
  /** Factory creating the single upstream transport once configured by the first tab. */
  createTransport?: (config: {
    baseUrl: string;
    token?: AuthToken;
    binary?: boolean;
    autoReconnect?: boolean;
  }) => SyncTransport;
  /**
   * Schema to open the engine with when a live tab arrives before any tab
   * sent `init` (`serveSyncbaseHost` passes the app's models).
   */
  schema?: SchemaDescriptor;
  /** Local database name for such an engine (default `"syncbase"`). */
  dbName?: string;
  /**
   * The worker this host runs in (`serveSyncbaseHost` passes it). `close` ends it (`close()` of
   * its global scope), called after the host handed the replica to another build's host
   * (`handOver`). `address`: where a tab connects to it, for a SharedWorker.
   */
  worker?: { close: () => void; address?: HostAddress };
  /** Rows per queue task of a first bootstrap (default 512, `host-sync.ts`). */
  bootstrapChunkRows?: number;
  /** Base delay (ms) for reconnect and resync retry backoff (default 500). */
  retryBaseDelayMs?: number;
  /**
   * Re-runs of one live update task, in ms (RFC 0004 section 10.3; default 3): a tab's update
   * that takes longer goes out in parts, one queue task each. At least one subscription runs.
   */
  liveUpdateBudgetMs?: number;
}

/**
 * The host's queue (RFC 0004 section 10.3): tasks run one at a time, live
 * `subscribe` / `read` / `mutate` (priority 0) ahead of engine requests and
 * server batches (1) and steps of background jobs (flushes, compactions,
 * index merges, checkpoints, evictions: 2; 1 under back-pressure); FIFO
 * within a priority. Engine calls are synchronous, so a task never starts
 * while another runs. The queue drains in microtasks: a message arriving
 * while it is busy waits until it empties. So work longer than one step is
 * never one task, and never queues its next part without a macrotask
 * yield: each step of a job, slice of a large server batch or hydration,
 * and part of a tab's live update (a 3 ms budget, about 4 ms each) is its
 * own task, so a query that arrives meanwhile waits for about one of them.
 */
class HostQueue {
  private readonly _tasks: Array<Array<() => Promise<void>>> = [[], [], []];
  private _running: Promise<void> | null = null;

  run<T>(priority: 0 | 1 | 2, task: () => Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      this._tasks[priority]!.push(() => task().then(resolve, reject));
      this._running ??= this.drain();
    });
  }

  private async drain(): Promise<void> {
    try {
      for (;;) {
        const next = this._tasks.find((q) => q.length > 0)?.shift();
        if (!next) return;
        await next();
      }
    } finally {
      this._running = null;
    }
  }

  idle(): Promise<void> {
    return this._running ?? Promise.resolve();
  }
}

/**
 * Server queries of windows in flight at once. A grouped view asks a page and a count per group
 * (ten for five groups): with fewer at once its last answers waited a round trip for its first.
 * Few enough that the newest query (the view just opened, the text just typed) is asked soon.
 */
const MAX_WINDOW_ASKS = 12;
/** A window query whose request failed is asked again after this long, doubled per failure up to `WINDOW_RETRY_MAX_MS`. */
const WINDOW_RETRY_MS = 300;
const WINDOW_RETRY_MAX_MS = 15_000;
/** How long a view waits for the server's answer before it shows what the replica gives. */
const ANSWER_WAIT_MS = 2_000;

/**
 * A live query of a slice the replica does not hold whole (RFC 0004 section 6.8): waiting for a
 * slice that is loading, or a query of a window, which the server answers again whenever a
 * change may move its answer.
 */
interface WaitingSub {
  req: LiveSubscribeRequest;
  slice: SliceKey;
  /** The engine took the server's answer. */
  answered: boolean;
  /** The server's answer is being fetched. */
  asking: Promise<void> | null;
  /** A change that may move the answer arrived while it was fetched: asked again after it. */
  again?: boolean;
  /** The server was not asked when it should have been (offline, or the request failed): asked on the next connect. */
  due?: boolean;
  /** Runs `ANSWER_WAIT_MS` after a change no answer has shown yet. */
  late?: ReturnType<typeof setTimeout>;
  /** Requests of this query that failed in a row: the next one waits longer (`WINDOW_RETRY_MS`). */
  failures?: number;
  /** The transport has no server queries: the host loads the slice. */
  loads?: boolean;
  /**
   * The server's last answer to a page that more rows follow: where they follow (`next`), and
   * how many rows the server sent up to there (`rows`). The replica holds those, so a larger
   * page of the same query asks only for the rows after the cursor (`pageBase`).
   */
  page?: PageEnd;
  /**
   * A view a tab showed before this host started (a rebind): it keeps that result until this
   * host caught up with the server once, not only until its slice is in (a restored replica is
   * behind the server: going local on it would show an older state, then the newer one).
   */
  catchUp?: boolean;
}

interface PageEnd {
  next: QueryCursor;
  rows: number;
}

interface TabSession {
  readonly id: string;
  /** Whose tab it is, once it said so. */
  userId?: string;
  /** The saved data was cleared since the app last connected this tab. */
  cleared?: boolean;
  /** Number of this port in the engine's live table, once it sent a live message. */
  liveTab?: number;
  /** The last update part sent said `more`: the tab waits for the end of that update. */
  liveMidUpdate?: boolean;
  /** The tab asked for something (a query, a read, a write) its next update answers: it goes first. */
  liveAsked?: boolean;
  /** `localSeq` of the last write this tab sent that the engine processed. */
  lastMutateSeq?: number;
  /** The highest `localSeq` this tab was told it may treat as acknowledged (`ackCap`, `liveAck`). */
  ackedSeq?: number;
  /** Live subscriptions the engine runs for this tab. */
  readonly liveSubs: Map<number, LiveSubscribeRequest>;
  /** The tab gets new tokens from the app (`configure`), or it was given one. */
  renewsToken?: boolean;
  token?: string;
  /** Subscriptions and reads that wait: of models a first bootstrap is still loading, or of a tab that is refused (`refusal`). */
  readonly heldSubs: Map<number, LiveSubscribeRequest>;
  /**
   * Subscriptions whose slice is not loaded yet (RFC 0004 section 6.8): the engine holds them
   * (`liveHoldRemote`) until the server answers them (`answered`) or the slice is in.
   */
  readonly remoteSubs: Map<number, WaitingSub>;
  heldReads: Array<{ reqId: number; keys: RowKey[]; view?: string }>;
  /** Live messages that wait until the browser can read the saved data (`_unreadable`). */
  waiting: LiveTabMessage[];
  readonly port: SharedPortLike;
  subscriptions: number[];
  /** Channels this tab has awareness state on, so peers can be told when the tab goes away. */
  presence: Map<string, { clientId: string; userId: string }>;
  unsubscribePort: () => void;
}

export class SharedSyncbaseHost {
  private readonly _loadWasm: () => Promise<RustWasmModule> | RustWasmModule;
  private readonly _opfsOptions?: OpfsWorkerHostOptions;
  private readonly _createTransport: (config: {
    baseUrl: string;
    token?: AuthToken;
    binary?: boolean;
    autoReconnect?: boolean;
  }) => SyncTransport;

  private _opfsHost: OpfsWorkerHost | null = null;
  private _opfsHostPromise: Promise<OpfsWorkerHost> | null = null;
  private _transport: SyncTransport | null;
  private _connectionState: ConnectionState = "disconnected";
  /** Live writes sent on the current upstream connection (each goes once per connection). */
  private readonly _sentLive = new Set<string>();
  private _unsubTransport: Array<() => void> = [];
  private readonly _tabs = new Map<string, TabSession>();
  private _nextTabId = 1;
  private _lastUnionSubs: number[] = [];
  private readonly _schema?: SchemaDescriptor;
  /** What the engine is opened with: from the options, else from the first tab's `init`. */
  private _opensWith?: { schemaJson: string; dbName: string };
  private readonly _queue = new HostQueue();
  /** Set once a live tab connected: engine requests then go through the queue. */
  private _liveTabs = 0;
  private _nextLiveTab = 1;
  private _liveFlush: Promise<void> | null = null;
  private _liveFlushAgain = false;

  private readonly _liveUpdateBudgetMs: number;
  private readonly _windowRetryMs: number;
  private _withoutDb = false;
  private _handedOver: { to: HostAddress | null } | null = null;
  private readonly _worker?: { close: () => void; address?: HostAddress };
  /** The sync loop (RFC 0004 section 8.1), active once a tab asks it to connect. */
  private readonly _sync: HostSync;
  /** Models a first bootstrap is loading: their live queries wait (section 6.8). */
  private readonly _loadingModels = new Set<string>();
  /** Phases of loads (benchmarks, `host-trace.ts`). */
  readonly trace = new HostTrace();

  private config: WebSocketSyncTransportOptions = { baseUrl: "" };
  private _tokenRequest: { id: number; left: number; answer: Promise<string>; resolve(token: string): void; reject(err: Error): void } | null = null;
  private _nextTokenRequest = 1;

  constructor(options: SharedSyncbaseHostOptions) {
    this._loadWasm = options.loadWasm;
    this._opfsOptions = options.opfsOptions;
    this._createTransport =
      options.createTransport ??
      ((cfg) =>
        new WebSocketSyncTransport({
          baseUrl: cfg.baseUrl,
          token: cfg.token,
          binary: cfg.binary,
          autoReconnect: cfg.autoReconnect,
        }));
    this._schema = options.schema;
    if (options.schema) this._opensWith = { schemaJson: JSON.stringify(options.schema), dbName: options.dbName ?? "syncbase" };
    this._worker = options.worker;
    this._liveUpdateBudgetMs = options.liveUpdateBudgetMs ?? 3;
    this._windowRetryMs = Math.max(1, options.retryBaseDelayMs ?? WINDOW_RETRY_MS);
    this._transport = options.transport ?? null;
    this._sync = new HostSync({
      scopeTransport: key => {
        const config = { ...this.config, userId: this._opfsHost?.userId ?? undefined, autoReconnect: false, syncPathPrefix: `/sync/scopes/${encodeURIComponent(key)}` };
        return options.createScopeTransport?.(config, key) ?? new WebSocketSyncTransport(config);
      },
      scopeDetachMs: options.scopeDetachMs,
      maxCachedScopes: options.maxCachedScopes,
      relay: frame => this.broadcast({ type: "streamRelay", frame }),
      clearStream: (scopeKey, rows, seq) => this.broadcast({ type: "clearStream", scopeKey, rows, seq }),
      transport: () => this._transport,
      ready: async () => {
        await this.liveEngine();
        return this._opfsHost!;
      },
      claim: (tabId, { userId, clearId }) => {
        const tab = this._tabs.get(tabId);
        if (tab) this.claim(tab, clearId);
        else this._opfsHost!.claim(userId);
      },
      run: (priority, task) => this._queue.run(priority, task),
      flushLive: () => this.scheduleLiveFlush(),
      sendLiveWrites: () => this.sendLiveWrites(),
      subscriptions: () => this.computeUnionSubscriptions(),
      holdModels: (models) => this.holdModels(models),
      beforeSliceFetch: (slices) => this.remoteAnswersFor(slices),
      boundSlices: () => this.boundSlices(),
      slicesDropped: (slices) => this.slicesDropped(slices),
      slicesReady: (slices) => this.slicesReady(slices),
      batchApplied: (batch, scope) => this.refreshWindows(batch, scope),
      scopeReplacing: (key) => this.holdScope(key),
      scopeLive: (key) => {
        for (const [tab, w] of this.scopeSubs(key)) if (w.due || !w.answered) this.askWindow(tab, w);
      },
      trace: this.trace,
      releaseModel: (model) => {
        this._loadingModels.delete(model);
        this.releaseHeld();
      },
      caughtUp: () => this.markCaughtUp(),
      status: (status) => {
        this.broadcastStatus(status);
      },
      opened: (transport) => {
        if (!transport.onConnectionState) this.upstreamState("connected");
      },
    }, {
      ...(options.bootstrapChunkRows !== undefined ? { bootstrapChunkRows: options.bootstrapChunkRows } : {}),
      ...(options.retryBaseDelayMs !== undefined ? { retryBaseDelayMs: options.retryBaseDelayMs } : {}),
    });
    if (this._transport) {
      this.attachTransportListeners(this._transport);
    }
  }

  private upstreamState(state: ConnectionState, reason?: string): void {
    this._connectionState = state;
    if (state === "connected") {
      void this.sendLiveWrites();
      // Queries the server could not be asked (offline, or the request failed): asked now. The
      // others follow the changes the catch-up delivers (`refreshWindows`).
      for (const tab of this._tabs.values()) {
        for (const w of tab.remoteSubs.values()) if (w.due || !w.answered) this.askWindow(tab, w);
      }
    } else {
      this._sentLive.clear();
      this._following = null;
    }
    this._sync.onConnectionState(state, reason);
    this.broadcast({ type: "connectionState", state });
  }

  /** A token from the first tab that answers: a tab in the background can be frozen. */
  private askToken(): string | Promise<string> {
    // The workspace's connection and the scopes' can ask at the same time.
    if (this._tokenRequest) return this._tokenRequest.answer;
    const owner = this._opfsHost?.userId ?? undefined;
    const known = [...this._tabs.values()].filter((t) => owner !== undefined && !this.refusal(t) && this._sync.mayGiveToken(t.id));
    const tabs = known.filter((t) => t.renewsToken);
    if (tabs.length === 0) return known.filter((t) => t.token).at(-1)?.token ?? Promise.reject(new Error("no open tab can get a token"));
    const { promise, resolve, reject } = Promise.withResolvers<string>();
    // Every tab can be frozen or closed: the next connection asks again.
    const timer = setTimeout(() => reject(new Error("no tab answered with a token")), 9_000);
    const id = this._nextTokenRequest++;
    const answer = promise.finally(() => {
      clearTimeout(timer);
      if (this._tokenRequest?.id === id) this._tokenRequest = null;
    });
    this._tokenRequest = { id, left: tabs.length, answer, resolve, reject };
    for (const tab of tabs) this.sendToTab(tab, { type: "tokenRequest", id });
    return answer;
  }

  /** The host's sync loop (tests, tools). */
  get sync(): HostSync {
    return this._sync;
  }

  get tabCount(): number {
    return this._tabs.size;
  }

  get connectionState(): ConnectionState {
    return this._connectionState;
  }

  get unionSubscriptions(): number[] {
    return [...this._lastUnionSubs];
  }

  get opfsHost(): OpfsWorkerHost | null {
    return this._opfsHost;
  }

  private async ensureOpfsHost(): Promise<OpfsWorkerHost> {
    if (this._opfsHost) return this._opfsHost;
    if (!this._opfsHostPromise) {
      this._opfsHostPromise = Promise.resolve(this._loadWasm()).then((wasm) => {
        const host = new OpfsWorkerHost(wasm, {
          ...this._opfsOptions,
          trace: this.trace,
          onDatabaseUnavailable: () => {
            this._withoutDb = true;
            this._opfsOptions?.onDatabaseUnavailable?.();
            this.broadcastStatus(this._sync.status(null));
          },
          onNotice: () => this._sync.pushStatus(),
          onDatabaseTakeover: (from) => this.handOver(from),
          ...(this._worker?.address ? { address: this._worker.address } : {}),
          scheduleStep: async (step, priority) => {
            await yieldMacrotask();
            await this._queue.run(priority, async () => {
              const t0 = this.trace.now();
              step();
              this.trace.add(`step.p${priority}`, t0);
            });
            // A query that arrived during the step is read before the step's live update (an
            // eviction's held-row backlog, 3 ms), so its answer goes first (RFC 0004 10.13).
            this.scheduleLiveFlush(true);
          },
        });
        this._opfsHost = host;
        return host;
      });
    }
    return this._opfsHostPromise;
  }

  attachPort(port: SharedPortLike): string {
    const tabId = `tab-${this._nextTabId++}`;
    const listener = (ev: { data: unknown }) => {
      const msg = decodeTabMsg(ev.data);
      if (msg) void this.handleTabMessage(tabId, msg);
    };
    port.addEventListener("message", listener);
    port.start?.();

    const session: TabSession = {
      id: tabId,
      port,
      subscriptions: [],
      presence: new Map(),
      liveSubs: new Map(),
      heldSubs: new Map(),
      remoteSubs: new Map(),
      heldReads: [],
      waiting: [],
      unsubscribePort: () => port.removeEventListener?.("message", listener),
    };
    this._tabs.set(tabId, session);
    return tabId;
  }

  detachTab(tabId: string): void {
    const tab = this._tabs.get(tabId);
    if (!tab) return;
    this._tabs.delete(tabId);
    this._sync.detach(tabId);
    this._opfsHost?.forgetWriter(tabId);
    if (tab.liveTab !== undefined) {
      this._opfsHost?.engine?.liveDisconnect?.(tab.liveTab);
      this._liveTabs--;
    }
    tab.unsubscribePort();
    try {
      tab.port.close?.();
    } catch {}

    // The connection stays open for the other tabs, so the server cannot report this one gone.
    for (const [channel, from] of this.refusal(tab) ? [] : tab.presence) {
      const leave: AwarenessFrame = { channel, ...from, payload: new Uint8Array(0), timestampMs: Date.now() };
      this.broadcast({ type: "awareness", frame: leave });
      this._transport?.sendAwareness(leave);
    }

    void this.syncUnionSubscriptions();

    // The last tab closed: the memtable goes to the replica (the sync loop closed the connection).
    if (this._tabs.size === 0 && this._opfsHost?.isReady) void this._opfsHost.flushL0().catch(() => {});
  }

  /**
   * Why the tab may not use the saved data (`null`: it may): it is another user's, or it was cleared
   * since the app last connected the tab, which may still show the user who signed out. Such a tab
   * says who it is, connects, clears and leaves. Nothing else it sends counts, and it gets no rows.
   */
  private refusal(tab: TabSession): SavedDataError["code"] | null {
    const owner = this._opfsHost?.userId ?? null;
    if (owner !== null && tab.userId !== owner) return "other-user";
    return tab.cleared ? "cleared" : null;
  }

  /**
   * The app connects the tab, or it writes: the replica is its user's from now on, if it was nobody's.
   * `clearId`: the last clear the tab knew of.
   */
  private claim(tab: TabSession, clearId?: string | null): void {
    const host = this._opfsHost!;
    if (this.refusal(tab) === "other-user") throw new SavedDataError("other-user");
    if (this.isBefore(clearId) ?? tab.cleared) throw new SavedDataError("cleared");
    if (!tab.cleared && host.userId !== null) return;
    tab.cleared = false;
    host.claim(tab.userId!);
    this.speakForOwner();
    this.sendToTab(tab, { type: "connectionState", state: this._connectionState });
    this.holdRefused();
    this.releaseHeld();
  }

  /** Whether the replica was cleared after the clear a tab names (`undefined`: it names none). */
  private isBefore(clearId: string | null | undefined): boolean | undefined {
    const last = this._opfsHost!.clearId;
    return clearId === undefined ? undefined : clearId === null || (last !== "" && clearId !== last);
  }

  /**
   * The queries of the tabs that may no longer use the saved data find nothing until they may. Those
   * tabs hear at once that the rows are gone: later, one of them can be back, as a row of the next user.
   */
  private holdRefused(): void {
    const engine = this._opfsHost!.engine!;
    for (const tab of this._tabs.values()) {
      if (tab.liveTab === undefined || !this.refusal(tab)) continue;
      this.holdSubs(tab, () => true);
      for (const req of tab.heldSubs.values()) this.showNothing(tab, engine, req);
      this.sendUpdate(tab, engine);
    }
  }

  /** The tab says whose it is: only then it is told of the connection. */
  private identify(tab: TabSession, userId: string): void {
    if (tab.userId === userId) return;
    tab.userId = userId;
    if (!this.refusal(tab)) this.sendToTab(tab, { type: "connectionState", state: this._connectionState });
  }

  /** The server hears whose data this is, whichever tab opened the connection: it refuses a token of someone else. */
  private speakForOwner(): void {
    const owner = this._opfsHost?.userId;
    if (this._transport && owner != null) this._transport.userId = owner;
  }

  private broadcastStatus(status: HostSyncStatus): void {
    for (const tab of this._tabs.values()) this.sendToTab(tab, { type: "syncStatus", status: this.statusFor(tab, status) });
  }

  /** A refused tab hears of a clear and of a new host, and nothing of the data but its own user's dropped writes. */
  private statusFor(tab: TabSession, status = this._sync.status(this._opfsHost)): HostSyncStatus {
    const mine = status.droppedWrites && { droppedWrites: status.droppedWrites.filter((d) => d.userId === tab.userId) };
    if (!this.refusal(tab)) return this.withDatabaseState({ ...status, ...mine });
    return this.withDatabaseState({
      ...mine,
      scopes: {}, connection: "disconnected", bootstrapped: false, syncing: null, headSeq: 0, partitionSeqs: {}, durableSeq: null,
      provisional: 0, pending: 0, syncGroups: [], error: null, upgradeRequired: status.upgradeRequired, clearId: this._opfsHost!.clearId,
    });
  }

  private withDatabaseState(status: HostSyncStatus): HostSyncStatus {
    if (!this._withoutDb && !this._handedOver) return status;
    return { ...status, ...(this._withoutDb ? { localDatabaseUnavailable: true } : {}), ...(this._handedOver ? { databaseHandedOver: this._handedOver } : {}) };
  }

  /**
   * The host of another build of the app asked for the replica (a tab was opened or reloaded on
   * that build; `OpfsWorkerHostOptions.onDatabaseTakeover`). One host opens the replica at a
   * time, and the build asking is the newest, so this one lets go: what the replica lacks is
   * written (the memtable, and the writes the server has not taken yet), the tabs are told
   * where the replica went (`HostSyncStatus.databaseHandedOver`: they connect to that host, or
   * reload when they cannot talk to it), and this host and its worker end. The replica's lock
   * is released when this resolves.
   */
  private async handOver(to: HostAddress | null): Promise<void> {
    const host = this._opfsHost;
    try {
      if (host?.isReady) {
        await host.flushL0();
        // After the flush: a write a tab made while it ran.
        await host.savePending();
      }
    } catch {
      // The new host catches up from the server what this one could not write.
    }
    this._handedOver = { to };
    this._opfsOptions?.onDatabaseTakeover?.(to);
    this.broadcastStatus(this._sync.status(null));
    this.dispose();
    this._worker?.close();
  }

  dispose(): void {
    for (const tab of Array.from(this._tabs.values())) {
      tab.unsubscribePort();
      try {
        tab.port.close?.();
      } catch {}
    }
    this._tabs.clear();
    this._sync.dispose();
    for (const u of this._unsubTransport) u();
    this._unsubTransport = [];
    this._transport?.disconnect();
    this._transport = null;
  }

  private attachTransportListeners(transport: SyncTransport): void {
    for (const u of this._unsubTransport) u();
    this._unsubTransport = [];

    this._unsubTransport.push(
      transport.onServerBatch((batch) => {
        // Batches go into the engine; tabs get live updates, never the rows.
        if (this._sync.active) this._sync.onServerBatch(batch);
      }),
    );
    this._unsubTransport.push(
      transport.onAwareness((frame) => {
        this.broadcast({ type: "awareness", frame });
      }),
    );
    if (transport.onCrdtRelay) {
      this._unsubTransport.push(
        transport.onCrdtRelay((frame) => {
          this.broadcast({ type: "crdtRelay", frame });
        }),
      );
    }
    if (transport.onConnectionState) {
      this._unsubTransport.push(
        transport.onConnectionState((state, reason) => this.upstreamState(state, reason)),
      );
    }
    if (transport.onRevoke) {
      this._unsubTransport.push(
        transport.onRevoke((removedGroups) => {
          if (this._sync.active) this._sync.onRevoke(removedGroups);
        }),
      );
    }
    if (transport.onUpgradeRequired) {
      this._unsubTransport.push(
        transport.onUpgradeRequired((info) => {
          this._sync.onUpgradeRequired(info);
          this.broadcast({ type: "upgradeRequired", info });
        }),
      );
    }
  }

  /** The engine opens for a clear: what tabs send after the clear waits for it. */
  private _openingToClear: Promise<unknown> | null = null;

  private async handleTabMessage(tabId: string, msg: SharedTabMessage): Promise<void> {
    if (this._openingToClear) await this._openingToClear;
    const tab = this._tabs.get(tabId);
    if (!tab) return;
    if (msg.type === "engine" && msg.req.type === "init") this.identify(tab, msg.req.userId);
    if (msg.type === "engine" && "schemaJson" in msg.req) this._opensWith ??= { schemaJson: msg.req.schemaJson, dbName: msg.req.dbName };
    if (msg.type === "live") this.identify(tab, msg.userId);
    if (msg.type === "engine" && msg.req.type === "clearOpfs" && !this._opfsHost?.isReady) {
      const opening = this.openToClear(msg.req).then(() => null, (err: unknown) => ({ err }));
      this._openingToClear = opening;
      const failed = await opening;
      this._openingToClear = null;
      if (failed) return this.sendRpcError(tab, msg.rpcId, failed.err);
    }

    if (msg.type === "bye") {
      this.detachTab(tabId);
      return;
    }

    if (msg.type === "offline") {
      this._sync.offline(tabId);
      return;
    }

    // The gate. Live messages wait in the queue, so they pass it one by one as they run.
    const opens = msg.type === "configure" || (msg.type === "engine" && (msg.req.type === "init" || msg.req.type === "clearOpfs")) || (msg.type === "sync" && msg.req.kind === "connect");
    const refused = opens || msg.type === "live" ? null : this.refusal(tab);
    if (refused) {
      if ("rpcId" in msg) this.sendRpcError(tab, msg.rpcId, new SavedDataError(refused));
      return;
    }
    const answer = async (rpcId: number, run: () => Promise<unknown>) => {
      const { clears } = this._sync;
      const [ok, value] = await run().then((result) => [true, result] as const, (err: unknown) => [false, err] as const);
      // What comes back after a clear may be of the next user.
      const late = opens ? null : this.refusal(tab) ?? (clears !== this._sync.clears ? "cleared" : null);
      if (late) this.sendRpcError(tab, rpcId, new SavedDataError(late));
      else if (ok) this.sendToTab(tab, { type: "rpcResult", rpcId, ok, result: value });
      else this.sendRpcError(tab, rpcId, value);
    };

    if (msg.type === "awareness") {
      const { frame } = msg;
      if ((frame.kind ?? "state") === "state") {
        if (frame.payload.byteLength === 0) tab.presence.delete(frame.channel);
        else tab.presence.set(frame.channel, { clientId: frame.clientId, userId: frame.userId });
      }
      for (const peer of this._tabs.values()) {
        if (peer.id !== tabId && !this.refusal(peer)) {
          this.sendToTab(peer, { type: "awareness", frame: msg.frame });
        }
      }
      this._transport?.sendAwareness(msg.frame);
      return;
    }

    if (msg.type === "live") {
      // A turn's messages (`LiveHostClient.send`): the urgent ones (subscriptions, reads, writes,
      // overlay actions, in their order) in one queue task, then one live update for them all.
      // Releases wait behind queries and writes, as they always did (priority 1).
      const urgent = msg.msgs.filter((m) => m.kind !== "release");
      if (urgent.length > 0) tab.liveAsked = true;
      const releases = msg.msgs.filter((m) => m.kind === "release");
      await Promise.all([this.runLive(tab, 0, urgent), this.runLive(tab, 1, releases)]);
      this.scheduleLiveFlush();
      return;
    }

    if (msg.type === "engine") {
      return answer(msg.rpcId, async () => {
        // A clear takes effect before the next message of its tab.
        const host = this._opfsHost ?? await this.ensureOpfsHost();
        // Jobs (flushes, evictions) queue their steps themselves: one awaited inside a queued
        // task would hold the queue. Without live tabs other requests run unqueued.
        const background = msg.req.type !== "init" && msg.req.type !== "syncState" && msg.req.type !== "explain";
        const result =
          this._liveTabs > 0 && !background ? await this._queue.run(1, () => this.engineRequest(tab, host, msg.req)) : await this.engineRequest(tab, host, msg.req);
        if (this._liveTabs > 0) this.scheduleLiveFlush();
        return result;
      });
    }

    if (msg.type === "sync") {
      // Before any later message of this tab runs (its subscriptions after a failover).
      if (msg.req.kind === "connect") this.identify(tab, msg.req.params.userId);
      if (msg.req.kind === "connect" && this.refusal(tab) !== "other-user") {
        this._sync.prepareConnect(tab.id, this._opfsHost);
        // Queries this tab subscribed before it asked to connect: the server can answer them now.
        for (const w of tab.remoteSubs.values()) if (w.due || !w.answered) this.askWindow(tab, w);
      }
      return answer(msg.rpcId, () => this.handleSync(tab, msg.req));
    }

    if (msg.type === "token") {
      const request = this._tokenRequest;
      if (!request || msg.id !== request.id) return;
      if ("token" in msg) request.resolve(msg.token);
      else if (--request.left === 0) request.reject(new Error(msg.error));
      return;
    }

    if (msg.type === "configure") {
      try {
        tab.renewsToken = msg.renewsToken;
        tab.token = msg.token;
        const token = msg.token || msg.renewsToken ? () => this.askToken() : undefined;
        this.config = { baseUrl: msg.baseUrl, token, binary: msg.binary };
        if (!this._transport) {
          this._transport = this._createTransport({
            baseUrl: msg.baseUrl,
            token,
            binary: msg.binary,
            autoReconnect: msg.autoReconnect,
          });
          this.attachTransportListeners(this._transport);
          this.speakForOwner();
        }
        this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: null });
      } catch (err) {
        this.sendRpcError(tab, msg.rpcId, err);
      }
      return;
    }

    return answer(msg.rpcId, async () => {
      const transport = this._transport;
      if (!transport) throw new Error("SharedSyncbaseHost transport not configured");
      if (msg.type === "subscribe") {
        tab.subscriptions = [...msg.subscriptions];
        await this.syncUnionSubscriptions();
        return null;
      }
      const call = transport[msg.method];
      if (!call) throw new Error(`Upstream transport does not support ${msg.method}`);
      return retried(() => msg.method === "remoteExplain"
        ? transport.remoteExplain!(msg.spec, { analyze: msg.analyze ?? false, ...(msg.schemaVersion !== undefined ? { schemaVersion: msg.schemaVersion } : {}) })
        : (call as (spec: QuerySpec, v?: number) => Promise<unknown>).call(transport, msg.spec, msg.schemaVersion));
    });
  }

  /** Run a tab's live messages in one queue task, after those that waited for the saved data. */
  private async runLive(tab: TabSession, priority: 0 | 1, msgs: LiveTabMessage[]): Promise<void> {
    if (msgs.length === 0 && tab.waiting.length === 0) return;
    await this._queue.run(priority, async () => {
      for (const m of [...tab.waiting.splice(0), ...msgs]) {
        const arrived = this.trace.now();
        try {
          await this.handleLive(tab, m);
        } catch (err) {
          if (isUnreadable(err)) {
            tab.waiting.push(m);
            continue;
          }
          const subId = m.kind === "subscribe" ? m.req.subId : undefined;
          tab.port.postMessage({ type: "liveError", ...(subId !== undefined ? { subId } : {}), error: err instanceof Error ? err.message : String(err) });
        }
        this.trace.add(`live.${m.kind}`, arrived);
      }
    });
  }

  /** A tab's engine request (`HostEngineRequest`), run on the host's engine. */
  private async engineRequest(tab: TabSession, host: OpfsWorkerHost, req: HostEngineRequest): Promise<unknown> {
    switch (req.type) {
      case "init": {
        this._unreadable = null;
        const opened = await this.openReplica(host, req);
        // Of a tab that goes on with a new host the app asked nothing: it only checks.
        if (!req.resumed) this.claim(tab, req.clearId);
        else {
          tab.cleared ||= this.isBefore(req.clearId);
          const refused = this.refusal(tab);
          if (refused) throw new SavedDataError(refused);
        }
        return opened;
      }
      case "syncState":
        return host.syncState();
      case "evictRows":
        return this._sync.evictRows(req.keys, req.atSeq);
      case "flushL0": {
        const flushed = await host.flushL0();
        if (host.storageError) throw new Error(host.storageError);
        return flushed;
      }
      case "clearOpfs": {
        const cleared = this._sync.clear(req.clearId);
        for (const t of this._tabs.values()) t.cleared = true;
        this.holdRefused();
        // At once: a tab the app connects next must know of it.
        this.broadcastStatus(this._sync.status(host));
        // A tab may still answer it for the user who signed out.
        this._tokenRequest?.reject(new Error("the saved data was cleared"));
        this._tokenRequest = null;
        return cleared;
      }
      case "explain":
        return host.explain(req.specJson, req.analyze, req.overlay);
    }
  }

  /** A tab shows rows of the host before this one. */
  private _resumed = false;

  /** Open the replica, once, and clean it up unless a tab shows rows of it, before any request reads it. */
  private async openReplica(host: OpfsWorkerHost, { schemaJson, dbName, resumed }: { schemaJson: string; dbName: string; resumed?: boolean }) {
    if (resumed) this._resumed = true;
    try {
      const opened = await host.init(schemaJson, dbName);
      this._sync.restoreSlices(host, !this._resumed && !host.tookOver);
      for (const tab of this._tabs.values()) void this.runLive(tab, 0, []);
      return opened;
    } catch (err) {
      if (isUnreadable(err)) {
        this._unreadable = err;
        // Its `error` says why nothing opens.
        this._sync.pushStatus();
      }
      throw err;
    }
  }

  /** The last open failed: the browser cannot read the saved data. Tried again when the app connects a tab, or a tab finds this host. */
  private _unreadable: SavedDataError | null = null;

  /** Open the replica for a clear, which also deletes one that the browser cannot read. */
  private async openToClear({ dbName, clearId }: { dbName: string; clearId: string }): Promise<void> {
    await this.liveEngine().catch(async (err: unknown) => {
      if (!isUnreadable(err)) throw err;
      await this._opfsHost!.clearUnread(dbName, clearId);
      this._unreadable = null;
      await this.liveEngine();
    });
  }

  /** The engine for live tabs, opened with the host's schema if no tab sent `init` yet. */
  private async liveEngine(): Promise<RustWasmEngineInstance> {
    const host = await this.ensureOpfsHost();
    if (!host.engine) {
      if (this._unreadable) throw this._unreadable;
      if (!this._opensWith) throw new Error("SharedSyncbaseHost: no engine yet and no schema (pass models to serveSyncbaseHost)");
      await this.openReplica(host, this._opensWith);
    }
    this._sync.restoreSlices(host, !this._resumed && !host.tookOver);
    const engine = host.engine!;
    if (typeof engine.liveSubscribe !== "function") throw new Error("syncbase-wasm bundle has no live queries (rebuild it)");
    return engine;
  }

  private async handleLive(tab: TabSession, msg: LiveTabMessage): Promise<void> {
    const engine = await this.liveEngine();
    // A connect that arrived while the engine opened decides now whether a bootstrap holds queries.
    this._sync.preparePending(this._opfsHost);
    if (tab.liveTab === undefined) {
      tab.liveTab = this._nextLiveTab++;
      this._liveTabs++;
      engine.liveConnect!(tab.liveTab);
      // Before any update: whether acknowledged writes survive this host (RFC 0004 section 6.7).
      tab.port.postMessage({ type: "liveHost", durable: this._opfsHost!.durable, clearId: this._opfsHost!.clearId });
    }
    const t = tab.liveTab;
    const refused = this.refusal(tab);
    switch (msg.kind) {
      case "subscribe":
        if (refused || this._loadingModels.has(msg.req.spec.model)) {
          tab.heldSubs.set(msg.req.subId, msg.req);
          if (refused && msg.req.shown) this.showNothing(tab, engine, msg.req);
          return;
        }
        this.subscribeLive(tab, engine, msg.req);
        return;
      case "unsubscribe":
        if (tab.heldSubs.delete(msg.subId)) {
          engine.liveUnsubscribe!(t, msg.subId);
          return;
        }
        for (const s of slicesOf(tab.liveSubs.get(msg.subId))) this._sync.used(s);
        tab.liveSubs.delete(msg.subId);
        tab.remoteSubs.delete(msg.subId);
        engine.liveUnsubscribe!(t, msg.subId);
        return;
      case "read":
        if (refused ? msg.keys.length > 0 : msg.keys.some((k) => this._loadingModels.has(k.model))) {
          tab.heldReads.push({ reqId: msg.reqId, keys: msg.keys, ...(msg.view !== undefined ? { view: msg.view } : {}) });
          return;
        }
        engine.liveRead!(t, msg.reqId, msg.view ?? null, JSON.stringify(msg.keys));
        return;
      case "release":
        engine.liveRelease!(t, msg.view ?? null, JSON.stringify(msg.keys));
        // Answered with the next update the engine takes for this tab (`LiveHostClient.release`).
        if (msg.reqId !== undefined) engine.liveRead!(t, msg.reqId, msg.view ?? null, "[]");
        return;
      case "mutate": {
        tab.lastMutateSeq = Math.max(tab.lastMutateSeq ?? 0, msg.localSeq);
        try {
          this.claim(tab, msg.clearId);
        } catch (err) {
          engine.liveReject!(t, BigInt(msg.localSeq), msg.clientEventId, (err as Error).message);
          return;
        }
        const pendingJson = engine.liveMutate!(
          t,
          BigInt(msg.localSeq),
          msg.clientEventId,
          this._opfsHost!.engineOp(engine, msg.op, this._opfsHost!.syncGroups ?? [], msg),
          msg.overlay ?? null,
        );
        // A write of the default view is the host's until the server settles it: saved in
        // `pending.sbw1` (an update acknowledges it only once it is there) and sent upstream once
        // per connection, as the tab wrote it.
        if (pendingJson && msg.overlay === undefined) {
          this._sync.followWrite(this._opfsHost!, msg.op, (JSON.parse(pendingJson) as { rows?: RowKey[] }).rows);
          this._opfsHost!.wrote([msg.clientEventId], tab.id);
          void this._opfsHost!.savePending();
          // Not awaited: the queue would wait for the network (queries behind it).
          void this.sendLiveWrites();
        }
        return;
      }
      case "overlay":
        this.claim(tab, msg.clearId);
        if (msg.action === "create") engine.createOverlay!(msg.name, msg.fromOptimistic ?? false);
        else if (msg.action === "discard") engine.discardOverlay!(msg.name);
        else {
          const promoted = JSON.parse(engine.promoteOverlay!(msg.name)) as { pending: Array<{ clientEventId: string; op: Record<string, any>; rows?: RowKey[] }> };
          // The draft's writes joined the default view's queue: the host's to save and send.
          for (const p of promoted.pending) this._sync.followWrite(this._opfsHost!, rustJsonToOp(p.op), p.rows);
          this._opfsHost!.wrote(promoted.pending.map((p) => p.clientEventId), tab.id);
          void this._opfsHost!.savePending();
          void this.sendLiveWrites();
        }
        return;
    }
  }

  /**
   * Subscribe a tab's live query in the engine. A query of a partial model never makes the host
   * download a slice (RFC 0004 section 6.8, "windows"): the server answers the query
   * (`askWindow`), the rows it names join the replica, and the engine runs the query over the
   * part of the slice the replica holds, with what only the server knows (the count, the total,
   * where more rows follow) from the answer. Until the first answer the query is held (the tab
   * shows pending, never the replica's part alone); a query answered before (this session or an
   * earlier one: the facts are saved with the replica) runs at once from the replica's rows and
   * is asked again.
   *
   * Two kinds of query are not held (`localFirst`, `liveLocalFirst`): the engine runs them on
   * what the replica holds until the server's first answer, so the rows it finds show at once,
   * also offline, and the list fills in; when it finds none, the query stays pending until the
   * answer. One is a query that names no slice: it binds the model (`modelSlice`) and is a
   * window of it. The other is a search (`searches`), on a slice or not: every text typed is a
   * query no answer was saved for, so held, a search box would show nothing new until the
   * server answered each one. A count, a total, an aggregate and a page ranked by score are
   * held in either case: over a part of the rows the number or the ranking would be wrong.
   *
   * Only a transport without server queries makes the host load a slice; a loaded slice is the
   * engine's alone. Without them a query of the model runs on the rows the replica holds.
   */
  private subscribeLive(tab: TabSession, engine: RustWasmEngineInstance, req: LiveSubscribeRequest): void {
    const { slice, ...rest } = req;
    tab.liveSubs.set(req.subId, req);
    for (const s of slicesOf(req)) this._sync.used(s);
    engine.liveSubscribe!(tab.liveTab!, JSON.stringify({ ...rest, spec: toWireQuerySpec(req.spec) }));
    if (!slice || !this._transport || !this._opfsHost) return;
    const loaded = this._sync.sliceLoaded(this._opfsHost, slice);
    // A view that shows a result already (a resubscribe after its host changed) keeps it until
    // this host has one at least as new: it caught up once, and the slice is in or the server
    // answered.
    const shown = req.shown !== undefined;
    const catchUp = shown && !this._caughtUp;
    if (loaded && !catchUp) return;
    const loads = loadsSlice(req, this._transport);
    // The slice loads whether or not the engine holds the query for it (a named overlay's runs on).
    if (!loaded && loads) this.loadSlice(slice, tab);
    // A query of a named overlay that the server cannot answer runs on the rows the replica holds.
    else if (!loaded && !windowEligible(req, this._transport)) return;
    const tabId = tab.liveTab!;
    const facts = loaded || loads || byScore(req) ? null : this._sync.windowFacts(this._opfsHost, this.factsOf(req) ?? slice, windowQueryKey(req));
    if (facts) {
      if (!engine.liveWindowAnswer?.(tabId, req.subId, JSON.stringify({ ...facts, subId: req.subId }))) return;
    } else if (!loaded) {
      // Held for the server's answer, unless its rows show from the replica until then.
      if (!(localFirst(req) ? engine.liveLocalFirst?.(tabId, req.subId) : engine.liveHoldRemote?.(tabId, req.subId))) return;
    }
    if (shown && !engine.liveKeep?.(tabId, req.subId)) return;
    const w: WaitingSub = { req, slice, answered: shown || facts !== null, asking: null, catchUp, loads };
    tab.remoteSubs.set(req.subId, w);
    if (!loaded && !catchUp) this.askWindow(tab, w, true);
  }

  /**
   * The page a larger page of the same query continues from: a list grows by raising its limit,
   * and the server answers a page from its first row, so row 300 cost 300 row reads again. A
   * query subscribed now, answered, and not due to be asked again (no change that may move its
   * answer arrived since) holds its rows in the replica up to its cursor: the larger page asks
   * for the rows after it. Only for a page's first request: when a change arrives, both are
   * asked again, from their first row.
   */
  private pageBase(w: WaitingSub): PageEnd | null {
    const { spec, mode } = w.req;
    if ((mode !== "rows" && mode !== "ids") || spec.limit == null || spec.after || spec.offset || spec.includeTotal || byScore(w.req)) return null;
    const rest = (r: LiveSubscribeRequest) => JSON.stringify({ ...r.spec, limit: null, mode: r.mode, confirmed: r.confirmed === true, overlay: r.overlay ?? null });
    const same = rest(w.req);
    const slice = sliceKey(w.slice);
    let best: PageEnd | null = null;
    for (const tab of this._tabs.values()) {
      for (const b of tab.remoteSubs.values()) {
        if (b === w || !b.page || !b.answered || b.asking || b.again || b.due || b.catchUp || b.loads) continue;
        if (b.page.rows >= spec.limit || sliceKey(b.slice) !== slice || rest(b.req) !== same) continue;
        if (!best || b.page.rows > best.rows) best = b.page;
      }
    }
    return best;
  }

  /** Load a slice whole (the queries held for it run on the replica once it is in). */
  private loadSlice(slice: SliceKey, tab: TabSession): void {
    if (!this._sync.wantsOnline()) return;
    void this._sync.loadPartial([slice]).then(
      () => this.slicesReady([slice]),
      (err) => {
        for (const w of tab.remoteSubs.values()) {
          if (!w.loads || sliceKey(w.slice) !== sliceKey(slice)) continue;
          this.unanswered(tab, w);
          w.due = true;
          if (!(err instanceof SyncHttpError) || passing(err)) this.askLater(tab, w, err);
        }
      },
    );
  }

  /** Ask again for a query whose request failed, later after each failure. */
  private askLater(tab: TabSession, w: WaitingSub, err: unknown): void {
    const transport = this._transport;
    const asked = err instanceof SyncHttpError ? err.retryAfterMs ?? 0 : 0;
    const delay = Math.max(asked, Math.min(WINDOW_RETRY_MAX_MS, this._windowRetryMs * 2 ** (w.failures ?? 0)));
    w.failures = (w.failures ?? 0) + 1;
    setTimeout(() => {
      // Still subscribed, and neither a change nor a reconnect asked meanwhile.
      // The query of a scope goes over a connection of its own.
      if ((this._transport === transport || this.scopeKeyOf(w.req)) && tab.remoteSubs.get(w.req.subId) === w && tab.liveTab !== undefined && w.due && !w.asking) this.askWindow(tab, w);
    }, delay);
  }

  /**
   * Ask the server for a window query's answer (RFC 0004 section 6.8): its rows join the
   * replica, then the engine runs the query with the answer's facts. One request per query at
   * a time; a change that arrives meanwhile asks again after it. A failed request leaves the
   * query as it is (pending, or the last answer) and is sent again with backoff: a server that
   * restarts answers 502 for a moment, and a view that never asked again stayed pending until
   * the page was reloaded. A query the server refuses (400) is not asked again.
   */
  private askWindow(tab: TabSession, w: WaitingSub, first = false): void {
    const host = this._opfsHost;
    const req = w.req;
    if (!this._transport || !host || w.catchUp) return;
    if (this._sync.sliceLoaded(host, w.slice)) return;
    const unanswered = () => this.unanswered(tab, w);
    if (!this._sync.wantsOnline()) {
      w.due = true;
      return unanswered();
    }
    const scoped = this.isScoped(req);
    const scopeKey = scoped ? this.scopeKeyOf(req) : undefined;
    // Only a query that names its scope can be asked: others run on the rows that are here.
    if (scoped && !scopeKey) return unanswered();
    const transport = scopeKey ? this._sync.scopes.live(scopeKey) : this._transport;
    if (!transport) {
      // Asked once the scope is live (`scopeLive`).
      w.due = true;
      if (this._sync.scopes.status()[scopeKey!]?.state === "revoked") return unanswered();
      return this.answerWithin(tab, w);
    }
    if (!w.loads && !transport.remoteQuery) return unanswered();
    host.engine?.liveAsked?.(tab.liveTab!, req.subId);
    this.answerWithin(tab, w);
    if (w.loads) {
      w.due = false;
      return this.loadSlice(w.slice, tab);
    }
    if (w.asking) {
      w.again = true;
      return;
    }
    w.again = false;
    w.due = false;
    const answered = () => {
      clearTimeout(w.late);
      w.late = undefined;
    };
    const t0 = this.trace.now();
    const current = () => tab.remoteSubs.get(req.subId) === w && tab.liveTab !== undefined;
    const token = this._sync.readToken;
    w.asking = (async () => {
      // Subscribed to the slice first: a change committed after the server read is delivered.
      if (!scopeKey) await this._sync.trackWindow(w.slice);
      const done = await this.askSlot();
      let answer: Awaited<ReturnType<typeof remoteAnswer>>;
      try {
        // Unsubscribed while it waited its turn (a search box's earlier keystrokes): not asked.
        if (!current() || token !== this._sync.readToken) return;
        const signal = this._sync.fetchSignal();
        const ask = (base: PageEnd | null) =>
          remoteAnswer(transport, (answer) => this._sync.checked(answer, host.engine, token), req, host.schemaVersion, this._sync.sliceGroups(), signal, pendingRows(host.liveWrites(), req.spec.model), base ?? undefined);
        // Chosen now, not when the query was subscribed: a change may have arrived while it waited.
        const base = first ? this.pageBase(w) : null;
        // A cursor the server refuses (it was built for another index): the page from its first row.
        answer = await (base ? ask(base).catch((err) => (err instanceof RemoteQueryError ? ask(null) : Promise.reject(err))) : ask(null));
        signal.throwIfAborted();
      } finally {
        done();
      }
      this.trace.add("remote.answer", t0, { n: answer.rows.length });
      if (!current()) return;
      const counts = req.mode === "count" || answer.facts.total !== undefined;
      if (scopeKey) await this._sync.hydrateScopeAnswer(scopeKey, this.factsOf(req)!, token, answer);
      else await this._sync.hydrateAnswer(token, answer, counts ? req.spec.model : undefined);
      await this._queue.run(0, async () => {
        const engine = host.engine;
        if (!current() || token !== this._sync.readToken || !engine || this._sync.sliceLoaded(host, w.slice)) return;
        // A change applied here that the answer has not seen (it was asked again for it): the
        // answer would take the view back. The first answer is shown all the same.
        if (w.again && w.answered && answer.headSeq < (scopeKey ? host.scopeSeqs[scopeKey] ?? 0 : Number(engine.headSeq()))) return;
        // A scope's snapshot takes its rows out again, so its lists are never the engine's alone.
        if (answer.whole && !w.again && !scopeKey) {
          // Every row of the slice is in the replica now: its queries are the engine's alone.
          this._sync.windowIsWhole(host, w.slice);
          this.slicesReady([w.slice]);
          return;
        }
        if (answer.resultJson !== undefined) {
          // Ranked by score: the server's page as it is (the replica's statistics are of a part).
          w.answered = engine.liveRemoteAnswer?.(tab.liveTab!, req.subId, answer.resultJson, encodeRows(answer.rows)) ?? false;
          return;
        }
        if (!engine.liveWindowAnswer?.(tab.liveTab!, req.subId, JSON.stringify({ ...answer.facts, subId: req.subId }))) return;
        answered();
        w.answered = true;
        w.failures = 0;
        w.page = answer.page;
        // Not an aggregate's groups: asked again in the next session.
        if (req.mode !== "aggregate") this._sync.saveWindowFacts(host, this.factsOf(req) ?? w.slice, windowQueryKey(req), answer.facts);
      });
    })()
      .then(
        () => this.scheduleLiveFlush(),
        (err) => {
          if (token !== this._sync.readToken) return;
          w.due = true;
          if (!(err instanceof RemoteQueryError)) this.askLater(tab, w, err);
        },
      )
      .finally(() => {
        this._asks.delete(asking);
        w.asking = null;
        if ((w.again || token !== this._sync.readToken) && current()) return this.askWindow(tab, w);
        answered();
        unanswered();
      });
    const asking = w.asking;
    this._asks.add(asking);
  }

  /** `askWindow` for a view that shows a result: offline it keeps that for as long as it waits for an answer. */
  private askAgain(tab: TabSession, w: WaitingSub): void {
    if (this._sync.wantsOnline()) return this.askWindow(tab, w);
    w.due = true;
    this.answerWithin(tab, w);
  }

  /** The view shows what the replica gives instead of waiting for an answer. */
  private unanswered(tab: TabSession, w: WaitingSub): void {
    if (tab.remoteSubs.get(w.req.subId) === w && tab.liveTab !== undefined) this._opfsHost?.engine?.liveUnanswered?.(tab.liveTab, w.req.subId);
    this.scheduleLiveFlush();
  }

  /** At most `ANSWER_WAIT_MS` from the first change an answer has not shown: changes may keep coming. */
  private answerWithin(tab: TabSession, w: WaitingSub): void {
    w.late ??= setTimeout(() => {
      w.late = undefined;
      this.unanswered(tab, w);
    }, ANSWER_WAIT_MS);
  }

  /** Window queries being asked of the server (`settled` waits for the ones the server answers). */
  private readonly _asks = new Set<Promise<void>>();
  private readonly _askWaiting: Array<() => void> = [];
  private _askSlots = MAX_WINDOW_ASKS;

  /**
   * A turn to ask the server (at most `MAX_WINDOW_ASKS` requests at once), the newest query
   * first: the view the user just opened, or the text they just typed, does not wait behind
   * the queries of the ones before. Resolves with the function that gives the turn back.
   */
  private async askSlot(): Promise<() => void> {
    if (this._askSlots > 0) this._askSlots--;
    else await new Promise<void>((r) => this._askWaiting.push(r));
    return () => {
      const next = this._askWaiting.pop();
      if (next) next();
      else this._askSlots++;
    };
  }

  /**
   * A server batch was applied (`null`: rows left with their sync groups): every window query
   * it may change is asked again. A patch of fields a query neither filters nor sorts by
   * cannot move its answer; the rows themselves reach the tab through the engine.
   */
  private refreshWindows(batch: ServerBatch | null, scope?: string): void {
    const touched = batch ? touchedFields(batch) : null;
    if (touched && touched.size === 0) return;
    for (const tab of this._tabs.values()) {
      for (const w of tab.remoteSubs.values()) {
        // A scope has a log of its own.
        if (this.scopeKeyOf(w.req) !== scope) continue;
        if (!batch) w.page = undefined;
        if (!w.loads && (!touched || touches(touched, w.req))) this.askWindow(tab, w);
      }
    }
  }

  private isScoped(req: LiveSubscribeRequest): boolean {
    return this._schema?.models[req.spec.model]?.scope !== undefined;
  }

  /** The scope a query of a scoped model is of: its filter says which. */
  private scopeKeyOf({ spec }: LiveSubscribeRequest): string | undefined {
    const scope = this._schema?.models[spec.model]?.scope;
    if (!scope) return undefined;
    const clauses = spec.filter?.type === "and" ? spec.filter.clauses : spec.filter ? [spec.filter] : [];
    for (const c of clauses) if (c.type === "eq" && c.field === scope.foreignKey && typeof c.value === "string") return `${scope.kind}:${c.value}`;
    return undefined;
  }

  /** Where the facts of a scope's query are kept: with the scope, whichever list the query names first. */
  private factsOf(req: LiveSubscribeRequest): SliceKey | undefined {
    const scopeKey = this.scopeKeyOf(req);
    return scopeKey === undefined ? undefined : { model: req.spec.model, indexName: this._schema!.models[req.spec.model]!.scope!.foreignKey, keyValue: parseScopeKey(scopeKey).id };
  }

  private scopeSubs(key: string): Array<[TabSession, WaitingSub]> {
    return [...this._tabs.values()].flatMap((tab) => [...tab.remoteSubs.values()].flatMap((w): Array<[TabSession, WaitingSub]> => this.scopeKeyOf(w.req) === key ? [[tab, w]] : []));
  }

  /** The rows of a scope are about to leave the replica: its queries keep what they show until they are answered again. */
  private holdScope(key: string): void {
    for (const [tab, w] of this.scopeSubs(key)) {
      w.page = undefined;
      w.due = true;
      if (tab.liveTab !== undefined && w.answered) this._opfsHost?.engine?.liveHoldRemote?.(tab.liveTab, w.req.subId);
      this.answerWithin(tab, w);
    }
  }

  /** This host caught up with the server once: views kept from a previous host run here now. */
  private _caughtUp = false;

  /** Whether this host caught up with the server once since it started (tests). */
  get caughtUp(): boolean {
    return this._caughtUp;
  }

  private markCaughtUp(): void {
    if (this._caughtUp) return;
    this._caughtUp = true;
    const ready: SliceKey[] = [];
    for (const tab of this._tabs.values()) {
      for (const w of tab.remoteSubs.values()) {
        if (!w.catchUp) continue;
        w.catchUp = false;
        if (this._opfsHost && this._sync.sliceLoaded(this._opfsHost, w.slice)) ready.push(w.slice);
        else this.askAgain(tab, w);
      }
    }
    if (ready.length > 0) this.slicesReady(ready);
  }

  /** The slices the tabs' live queries bind, and the rows they read by id. */
  private boundSlices(): Set<string> {
    return new Set([...this._tabs.values()].flatMap((tab) => [...tab.liveSubs.values()].flatMap((req) => slicesOf(req).map(sliceKey))));
  }

  /**
   * Slices (or the rows of windows) left the replica: each live query that binds one is held
   * with the result it shows (the engine keeps the rows that result names in the tab) until its
   * slice is back, then runs on the replica and sends only what changed (RFC 0004 section 6.8).
   * It is asked of the server again, and shows what the replica has when no answer comes within
   * `ANSWER_WAIT_MS`.
   */
  private slicesDropped(slices: SliceKey[]): void {
    const engine = this._opfsHost?.engine;
    if (!engine?.liveHoldRemote) return;
    const keys = new Set(slices.map(sliceKey));
    for (const tab of this._tabs.values()) {
      if (tab.liveTab === undefined) continue;
      for (const [subId, req] of tab.liveSubs) {
        if (!req.slice) continue;
        const known = tab.remoteSubs.get(subId);
        // Also a query that runs on the replica's rows until the server could be asked.
        if (!keys.has(sliceKey(req.slice)) && !known) continue;
        const loads = loadsSlice(req, this._transport);
        if (!known && !loads && !windowEligible(req, this._transport)) continue;
        if (!engine.liveHoldRemote(tab.liveTab, subId)) continue;
        const w: WaitingSub = known ?? { req, slice: req.slice, answered: true, asking: null, loads };
        // Its rows left the replica: no page continues from it until the server answered it again.
        w.page = undefined;
        tab.remoteSubs.set(subId, w);
        this.askAgain(tab, w);
      }
    }
  }

  /** Slices are loaded: the queries that waited for them run in the engine from now on. */
  private slicesReady(slices: SliceKey[]): void {
    const keys = new Set(slices.map(sliceKey));
    void this._queue.run(0, async () => {
      const engine = this._opfsHost?.engine;
      for (const tab of this._tabs.values()) {
        for (const [subId, w] of tab.remoteSubs) {
          if (!keys.has(sliceKey(w.slice)) || (w.catchUp && !this._caughtUp)) continue;
          // A slice that left again before this ran (a rebootstrap cleared it): the query keeps
          // waiting for it (`sync loop, regression seed 2065216702`).
          if (!this._opfsHost || !this._sync.sliceLoaded(this._opfsHost, w.slice)) continue;
          tab.remoteSubs.delete(subId);
          if (tab.liveTab !== undefined) engine?.liveGoLocal?.(tab.liveTab, subId);
        }
      }
    }).then(() => this.scheduleLiveFlush());
  }

  /** The server's answers still due for queries waiting for `slices` (at most `ANSWER_WAIT_MS`). */
  private remoteAnswersFor(slices: SliceKey[]): Promise<void> {
    const keys = new Set(slices.map(sliceKey));
    return this.answersOf((w) => keys.has(sliceKey(w.slice)));
  }

  private async answersOf(waited: (w: WaitingSub) => boolean): Promise<void> {
    const due: Promise<void>[] = [];
    for (const tab of this._tabs.values()) {
      for (const w of tab.remoteSubs.values()) if (w.asking && waited(w)) due.push(w.asking);
    }
    if (due.length === 0) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([Promise.allSettled(due), new Promise<void>((r) => (timer = setTimeout(r, ANSWER_WAIT_MS)))]);
    clearTimeout(timer);
  }

  /** A tab's request to the sync loop. */
  private async handleSync(tab: TabSession, req: HostSyncRequest): Promise<HostSyncStatus | number | null> {
    switch (req.kind) {
      case "attachScope":
        this._sync.scopes.attach(this._opfsHost!, tab.id, req.scopeKey);
        return null;
      case "detachScope":
        this._sync.scopes.detach(tab.id, req.scopeKey);
        return null;
      case "scopeAnswers":
        await this.answersOf((w) => this.scopeKeyOf(w.req) === req.scopeKey);
        return null;
      case "connect":
        await this._sync.connect(tab.id, req.params);
        return this.statusFor(tab);
      case "setSyncGroups":
        return this._sync.setSyncGroups(tab.id, req.syncGroups);
      case "loadPartial":
        await this._sync.loadPartial(req.slices);
        this.slicesReady(req.slices);
        return null;
      case "rebootstrap":
        await this._sync.rebootstrapNow();
        return null;
      case "status":
        await this.liveEngine();
        return this.statusFor(tab);
    }
  }

  /**
   * A first bootstrap loads `models`: live queries of them wait until each model's rows are in
   * (RFC 0004 section 6.8). Subscriptions already running stop in the engine (the tab keeps the
   * result it has) and are answered again once the model is in.
   */
  private holdModels(models: ReadonlySet<string>): void {
    for (const m of models) this._loadingModels.add(m);
    for (const tab of this._tabs.values()) this.holdSubs(tab, (model) => models.has(model));
  }

  private holdSubs(tab: TabSession, which: (model: string) => boolean): void {
    const engine = this._opfsHost?.engine;
    if (tab.liveTab === undefined || !engine) return;
    for (const [subId, req] of tab.liveSubs) {
      if (!which(req.spec.model)) continue;
      engine.liveUnsubscribe!(tab.liveTab, subId);
      tab.liveSubs.delete(subId);
      tab.remoteSubs.delete(subId);
      tab.heldSubs.set(subId, req);
    }
  }

  /** A held query of a refused tab stops to show what it found before. */
  private showNothing(tab: TabSession, engine: RustWasmEngineInstance, req: LiveSubscribeRequest): void {
    const { slice: _slice, shown: _shown, ...rest } = req;
    const spec = { ...req.spec, filter: { type: "in" as const, field: "_id", values: [] } };
    engine.liveSubscribe!(tab.liveTab!, JSON.stringify({ ...rest, ids: [], spec: toWireQuerySpec(spec) }));
  }

  /** Queries that no longer wait (a model's bootstrap rows are in, a user owns the replica) run now. */
  private releaseHeld(): void {
    const engine = this._opfsHost?.engine;
    if (!engine) return;
    for (const tab of this._tabs.values()) {
      if (tab.liveTab === undefined || this.refusal(tab)) continue;
      for (const [subId, req] of tab.heldSubs) {
        if (this._loadingModels.has(req.spec.model)) continue;
        tab.heldSubs.delete(subId);
        this.subscribeLive(tab, engine, req);
      }
      const reads = tab.heldReads;
      tab.heldReads = [];
      for (const r of reads) {
        if (r.keys.some((k) => this._loadingModels.has(k.model))) tab.heldReads.push(r);
        else engine.liveRead!(tab.liveTab, r.reqId, r.view ?? null, JSON.stringify(r.keys));
      }
    }
    this.scheduleLiveFlush();
  }

  /** The connection is being told of rows this host wrote (`HostSync.followWrite`). */
  private _following: Promise<void> | null = null;

  /**
   * Send the live writes the engine still has pending and this connection has not carried yet
   * (all of them after a reconnect or a restart of the host, which restores them from
   * `pending.sbw1`); the server drops a `clientEventId` it already committed.
   */
  private async sendLiveWrites(): Promise<void> {
    const transport = this._transport;
    const host = this._opfsHost;
    if (!host) return;
    this._sync.scopes.sendPending(host);
    if (!transport || this._connectionState !== "connected" || this._following) return;
    const todo = host.liveWrites().filter((p) => !p.scopeKey && !this._sentLive.has(p.clientEventId));
    if (todo.length === 0) return;
    for (const p of todo) this._sentLive.add(p.clientEventId);
    // Subscribed first, so the server sends this host the events that confirm the writes. Writes
    // made until it answered go together: a bulk edit does not send the whole set per row.
    if (this._sync.followedAnew) {
      const following = this._following = this._sync.syncSubscriptions(host).finally(() => {
        if (this._following !== following) return;
        this._following = null;
        void this.sendLiveWrites();
      });
    }
    if (await transport.sendMutations(todo).catch(() => false) === false) {
      for (const p of todo) this._sentLive.delete(p.clientEventId);
    }
  }

  /**
   * Run `op` on the host's engine (tests and tools: a server batch, a hydration, a flush), as a
   * tab's engine request runs: behind live queries in the queue, unless it queues its own steps
   * (`stepped`: ingest and jobs; one awaited inside a queued task would hold the queue). Tabs get
   * their updates after it.
   */
  async withEngine<T>(op: (host: OpfsWorkerHost) => Promise<T> | T, opts: { stepped?: boolean } = {}): Promise<T> {
    const host = await this.ensureOpfsHost();
    const result = this._liveTabs > 0 && !opts.stepped ? await this._queue.run(1, async () => op(host)) : await op(host);
    if (this._liveTabs > 0) this.scheduleLiveFlush();
    return result;
  }

  /**
   * Run an engine job (`flush`, `compact`, `indexMerge`, `checkpoint`, `evict` with `keys`) in
   * steps through the queue, after the job running now; resolves with its outcome.
   */
  async runJob(kind: "flush" | "compact" | "indexMerge" | "checkpoint" | "evict", opts: { keys?: Array<{ model: string; id: string }>; tombstoneWatermark?: number } = {}): Promise<unknown> {
    const host = await this.ensureOpfsHost();
    if (kind === "flush") return host.flushL0();
    if (kind === "compact") return host.compactAll(opts.tombstoneWatermark ?? 0);
    if (kind === "evict") return host.evictRows(opts.keys ?? []);
    return host.runMaintenance(kind);
  }

  /**
   * After a host turn: every live tab with something new gets an update frame (transferred).
   * Each tab's update is one queue task of about `liveUpdateBudgetMs` of re-runs; a tab
   * with subscriptions left to re-run gets its next part in a later task, so queries and
   * other tabs' updates run in between.
   */
  private scheduleLiveFlush(afterStep = false): void {
    // While the replica changes in several steps that are one for the tabs, they keep the screen
    // they have; the sync loop schedules the flush when it is done.
    if (this._liveTabs === 0 || this._opfsHost?.updatesHeld) return;
    if (this._liveFlush) {
      // Asked again while one runs (it may be returning because such a change began): it runs again.
      this._liveFlushAgain = true;
      return;
    }
    this._liveFlushAgain = false;
    this._liveFlush = Promise.resolve().then(async () => {
      try {
        for (let round = 0, split = afterStep; ; round++) {
          // The next part of a split update (or the update after a job step) after a macrotask:
          // the queue drains in microtasks, so without it a query that arrived meanwhile would
          // wait for every part.
          if (split) await yieldMacrotask();
          split = false;
          // Writes the engine settled since leave `pending.sbw1` (not awaited: only
          // acknowledgements wait for the file, below).
          if (this._opfsHost?.isReady) void this._opfsHost.savePending();
          const engine = this._opfsHost?.engine;
          if (!engine?.liveTakeUpdate) return;
          // Writes that land while a round runs are picked up by the next one: the check and
          // the end of this flush run without an await between them.
          const due = Array.from(this._tabs.values()).filter(
            (t) => t.liveTab !== undefined && (engine.liveHasUpdate ? engine.liveHasUpdate(t.liveTab) : round === 0),
          );
          if (due.length === 0) return;
          // A tab waiting for an answer to its own request first (a view it opens, its write's
          // effect); the others' re-runs after it (RFC 0004 section 10.8).
          if (due.length > 1) due.sort((a, b) => Number(b.liveAsked ?? false) - Number(a.liveAsked ?? false));
          let held = false;
          for (const tab of due) {
            if (held) break;
            await this._queue.run(0, async () => {
              const e = this._opfsHost?.engine;
              // Such a change (a batch behind a gap, with the catch-up that fills it) began while
              // this flush ran: its updates wait for the end of it, which flushes again.
              if (this._opfsHost?.updatesHeld) {
                held = true;
                return;
              }
              if (!e?.liveTakeUpdate) return;
              if (this.sendUpdate(tab, e, this._liveUpdateBudgetMs)) split = true;
            });
          }
          if (held) return;
        }
      } finally {
        this._liveFlush = null;
        if (this._liveFlushAgain) this.scheduleLiveFlush();
      }
    });
  }

  /** What is new for a live tab goes out, or the part of it that `budgetMs` allows. Whether some is left. */
  private sendUpdate(tab: TabSession, e: RustWasmEngineInstance, budgetMs?: number): boolean {
    if (tab.liveTab === undefined) return false;
    // Results go out as soon as they are computed; acknowledgements only cover writes
    // `pending.sbw1` holds (RFC 0004 section 6.5): while a save of it runs, the update
    // caps what the tab may treat as acknowledged (`ackCap`), and `liveAck` follows
    // once the save is done. Waiting for the save before sending results held every
    // tab's results of a write for an OPFS write (about 30 ms in Chrome).
    const host = this._opfsHost;
    const durable = host?.savePending() ?? Promise.resolve();
    const durableNow = host?.liveWritesDurable ?? true;
    const t0 = this.trace.now();
    const frame = e.liveTakeUpdate!(tab.liveTab, budgetMs);
    if (frame) this.trace.add("live.update", t0, { bytes: frame.byteLength });
    // Nothing else runs between the take and this check: what is left belongs to this update.
    const more = e.liveHasUpdate?.(tab.liveTab) ?? false;
    const status = this.refusal(tab) ? { headSeq: 0, pending: 0 } : { headSeq: this._sync.active && host ? host.workspaceCursor : Number(e.headSeq()), pending: host?.livePendingCount ?? 0 };
    // Only a last part carries the acknowledgement (`appliedLocalSeq`): a write is never
    // acknowledged (`liveAck`) before the update that shows its effect is complete, or the
    // tab drops its patch and shows the row without the write in between.
    const target = more ? (tab.ackedSeq ?? 0) : (tab.lastMutateSeq ?? 0);
    const capped = !durableNow && target > (tab.ackedSeq ?? 0);
    const ack = capped ? { ackCap: tab.ackedSeq ?? 0 } : {};
    if (frame) tab.port.postMessage({ type: "liveUpdate", frame, ...(more ? { more } : {}), status, ...ack }, [frame.buffer]);
    // A last part with nothing in it still ends the update the tab holds results for.
    else if (tab.liveMidUpdate && !more) tab.port.postMessage({ type: "liveUpdateEnd", status, ...ack });
    if (frame || !more) tab.liveMidUpdate = more;
    if (!more) tab.liveAsked = false;
    if (!capped) {
      // Nothing went out that carries it: an earlier update capped it, and its save ended since.
      if (!frame && !more && target > (tab.ackedSeq ?? 0)) tab.port.postMessage({ type: "liveAck", appliedLocalSeq: target });
      tab.ackedSeq = Math.max(tab.ackedSeq ?? 0, target);
    }
    else {
      void durable.then(() => {
        if (target <= (tab.ackedSeq ?? 0)) return;
        tab.ackedSeq = target;
        tab.port.postMessage({ type: "liveAck", appliedLocalSeq: target });
      });
    }
    return more;
  }

  /** Resolves once queued tasks and pending live updates ran (tests, in-process hosts). */
  async settled(): Promise<void> {
    // Engine calls made outside a request (tests, tools) reach tabs too.
    this.scheduleLiveFlush();
    for (let i = 0; i < 100; i++) {
      await this._sync.idle();
      await this._opfsHost?.idle();
      await this._queue.idle();
      if (this._liveFlush) await this._liveFlush;
      await new Promise<void>((r) => queueMicrotask(r));
      await this._queue.idle();
      // Answers the server gives now (a server that holds them back does not hold this up).
      const asks = [...this._asks];
      if (asks.length > 0) {
        await Promise.race([Promise.allSettled(asks), yieldMacrotask()]);
        if (asks.some((a) => !this._asks.has(a))) continue;
      }
      if (!this._liveFlush) return;
    }
  }

  private computeUnionSubscriptions(): number[] {
    const union = new Set<number>();
    for (const tab of this._tabs.values()) {
      if (!this.refusal(tab)) for (const h of tab.subscriptions) union.add(h);
    }
    return Array.from(union).sort((a, b) => a - b);
  }

  /** A tab's watched collections changed (or it left): the upstream gets the host's whole set. */
  private async syncUnionSubscriptions(): Promise<void> {
    const next = this.computeUnionSubscriptions();
    if (
      next.length === this._lastUnionSubs.length &&
      next.every((v, i) => v === this._lastUnionSubs[i])
    ) {
      return;
    }
    this._lastUnionSubs = next;
    await this._sync.syncSubscriptions();
  }

  /** To the tabs that may use the saved data. */
  private broadcast(msg: SharedHostMessage): void {
    const encoded = encodeWire(msg);
    for (const tab of this._tabs.values()) {
      if (!this.refusal(tab)) tab.port.postMessage(encoded);
    }
  }

  private sendToTab(tab: TabSession, msg: SharedHostMessage): void {
    tab.port.postMessage(encodeWire(msg));
  }

  private sendRpcError(tab: TabSession, rpcId: number, err: unknown): void {
    // It hears first of the clear it did not know of.
    if (err instanceof SavedDataError && !isUnreadable(err)) this.sendToTab(tab, { type: "syncStatus", status: this.statusFor(tab) });
    if (err instanceof UpgradeRequiredError) {
      this.sendToTab(tab, {
        type: "rpcResult",
        rpcId,
        ok: false,
        error: err.message,
        upgradeRequired: err.info,
      });
      return;
    }
    this.sendToTab(tab, {
      type: "rpcResult",
      rpcId,
      ok: false,
      error: err instanceof Error ? err.message : String(err),
      ...(err instanceof RemoteQueryError ? { remoteQueryStatus: err.status } : {}),
      ...(err instanceof SavedDataError ? { savedData: err.code } : {}),
    });
  }
}

function isUnreadable(err: unknown): err is SavedDataError {
  return err instanceof SavedDataError && err.code === "unreadable";
}

/**
 * Whether the server can answer a query as the engine would (RFC 0004 section 6.8): rows, ids
 * and counts (aggregates when the transport has them) of the default or the confirmed view. A
 * query of a named overlay or with a sync filter of its own runs on the rows the replica holds.
 */
function windowEligible(req: LiveSubscribeRequest, transport: SyncTransport | null): boolean {
  if (!transport?.remoteQuery) return false;
  if (req.overlay !== undefined || req.syncFilter) return false;
  if (req.mode === "aggregate") return Boolean(transport.remoteAggregate);
  return req.mode === "rows" || req.mode === "ids" || req.mode === "count";
}

/**
 * Whether a query's slice is loaded whole for it: only when the transport cannot ask the server
 * the query. A model (`modelSlice`) is never loaded.
 */
function loadsSlice(req: LiveSubscribeRequest, transport: SyncTransport | null): boolean {
  if (!req.slice || isModelSlice(req.slice)) return false;
  return !transport?.remoteQuery || (req.mode === "aggregate" && !transport.remoteAggregate);
}

/**
 * Whether a query shows the replica's rows until the server's first answer: the rows of a query
 * of the model or of a search, unless only the server knows what it shows (a total, a ranking
 * by score).
 */
function localFirst(req: LiveSubscribeRequest): boolean {
  if (!req.slice || byScore(req) || req.spec.includeTotal) return false;
  if (!isModelSlice(req.slice) && !searches(req.spec.filter)) return false;
  return req.mode === "rows" || req.mode === "ids";
}

/** Whether a filter searches text: a `text` clause anywhere in it (a search box's query). */
function searches(filter: FilterExpr | null | undefined): boolean {
  if (!filter) return false;
  if (filter.type === "text") return true;
  if (filter.type === "and" || filter.type === "or") return filter.clauses.some(searches);
  return filter.type === "not" && searches(filter.clause);
}

/** A page ranked by full-text score: the server's BM25 statistics cover rows the replica lacks. */
function byScore(req: LiveSubscribeRequest): boolean {
  return (req.mode === "rows" || req.mode === "ids") && Boolean(req.spec.sort?.some((s) => s.field === "_score"));
}

/** What a live query reads of the slices the host keeps: the one it binds, or rows by id. */
function slicesOf(req: LiveSubscribeRequest | undefined): SliceKey[] {
  if (req?.slice) return [req.slice];
  return req?.mode === "get" ? (req.ids ?? []).map((id) => ({ model: req.spec.model, indexName: "id", keyValue: id })) : [];
}

/** A window query as its saved facts are filed: a hash of the query without its subscription. */
function windowQueryKey(req: LiveSubscribeRequest): string {
  const text = JSON.stringify({ spec: req.spec, mode: req.mode, ...(req.confirmed ? { confirmed: true } : {}) });
  // Two 32-bit FNV-1a hashes (different offsets): 64 bits, among the few queries of one slice.
  let a = 0x811c9dc5;
  let b = 0x01000193;
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i);
    a = Math.imul(a ^ c, 0x01000193);
    b = Math.imul(b ^ c, 0x85ebca6b);
  }
  return (a >>> 0).toString(36) + (b >>> 0).toString(36);
}

/** Fields a batch's events write, by model (`null`: any field, or the row itself). */
function touchedFields(batch: ServerBatch): Map<string, Set<string> | null> {
  const out = new Map<string, Set<string> | null>();
  const visit = (op: MutationOp): void => {
    if (op.op === "batch") {
      for (const o of op.ops) visit(o);
      return;
    }
    const model = (op as { model?: string }).model;
    if (!model) return;
    const fields = op.op === "patch" ? Object.keys(op.fields) : op.op === "crdtUpdate" || op.op === "crdtCheckpoint" ? [op.field] : null;
    const known = out.get(model);
    if (fields === null || known === null) out.set(model, null);
    else out.set(model, new Set([...(known ?? []), ...fields]));
  };
  for (const ev of batch.events) visit(ev.op);
  // A row that left this host's sync groups (one that enters them arrives whole, as a put).
  for (const k of batch.evictedKeys ?? []) out.set(k.model, null);
  return out;
}

/** Whether writes to `touched` fields can change a query's answer (its rows aside). */
function touches(touched: Map<string, Set<string> | null>, req: LiveSubscribeRequest): boolean {
  if (!touched.has(req.spec.model)) return false;
  const fields = touched.get(req.spec.model)!;
  if (fields === null || req.mode === "aggregate") return true;
  const reads = new Set<string>(req.spec.sort?.map((s) => s.field) ?? []);
  const walk = (f: FilterExpr | null | undefined): boolean => {
    if (!f) return true;
    if (f.type === "and" || f.type === "or") return f.clauses.every(walk);
    if (f.type === "not") return walk(f.clause);
    const field = (f as { field?: string }).field;
    // A clause over no one field (text over every full-text field): any field may matter.
    if (!field) return false;
    reads.add(field);
    return true;
  };
  if (!walk(req.spec.filter)) return true;
  for (const f of fields) if (reads.has(f)) return true;
  return false;
}

/** Rows a page asks the server for on top of its limit (`remoteAnswer`): always, and for the rows of pending writes, at most. */
const SPARE_ROWS = 5;
const MAX_PENDING_ROWS = 100;

/** How many rows of `model` this host's pending writes name (a command: its own row). */
function pendingRows(pending: PendingMutation[], model: string): number {
  const ids = new Set<string>();
  const visit = (op: MutationOp): void => {
    if (op.op === "batch") for (const o of op.ops) visit(o);
    else if ((op as { model?: string }).model === model && typeof (op as { id?: unknown }).id === "string") ids.add((op as { id: string }).id);
  };
  for (const m of pending) visit(m.op);
  return ids.size;
}

/**
 * Ask the server for a window query's answer: the rows it names (all fields of every row) and
 * what only the server knows of it (`facts`: fields of the engine's `SubResult`, wire form). For
 * a page ranked by score, the whole result (`resultJson`).
 *
 * `pending`: rows of the model this host has unsent or unconfirmed writes to. The server has
 * not seen those writes, and the engine shows no held row after the last row of the server's
 * page (rows may be missing in between). So a write that deletes a row of the page, or moves
 * it down, would leave the page short, or empty, until the server took the write. The page is
 * asked for with that many rows more: the engine then has the rows that move up.
 *
 * `base`: the replica holds the query's first `base.rows` rows, up to the cursor `base.next` (a
 * smaller page of it was answered, `pageBase`). Only the rows after it are asked for; the
 * answer's facts are the larger page's all the same (where the rows it did not send follow).
 */
async function remoteAnswer(
  transport: SyncTransport,
  covering: <T extends { syncGroups?: string[] }>(answer: T) => T,
  req: LiveSubscribeRequest,
  schemaVersion: number | undefined,
  syncGroups: SyncGroups,
  signal: AbortSignal,
  pending = 0,
  base?: PageEnd,
): Promise<{ facts: WindowFacts; page?: PageEnd; resultJson?: string; rows: Array<{ key: RowKey; row: RowState }>; whole?: boolean } & SyncHead> {
  const { select: _select, ...spec } = req.spec;
  const checked = <T extends { syncGroups?: string[] }>(answer: T): T => {
    signal.throwIfAborted();
    return covering(answer);
  };
  const head = ({ headSeq, partitionSeqs }: AnswerHead): SyncHead => ({ headSeq, partitionSeqs });
  // The rows of the replica's groups: the answer the replica would give if it held them all.
  const opts = { syncGroups, signal };
  if (req.mode === "count") {
    // The server refuses `limit: 0`: one row, and its total.
    const r = checked(await transport.remoteQuery!({ ...spec, limit: 1, includeTotal: true }, schemaVersion, opts));
    return { facts: { count: r.total ?? 0 }, rows: [], ...head(r) };
  }
  if (req.mode === "aggregate") {
    const r = checked(await transport.remoteAggregate!(spec, schemaVersion, opts));
    const aggregate = {
      groups: r.groups.map((g) => ({ columns: Object.fromEntries(Object.entries(g.columns).map(([k, v]) => [k, jsValueToWireValue(v)])) })),
      totalGroups: r.totalGroups,
      hasNext: r.hasNext,
    };
    return { facts: { aggregate }, rows: [], ...head(r) };
  }
  // Spare rows move up when rows leave the page, before the server was asked for the next ones.
  const wanted = spec.limit == null || byScore(req) ? spec.limit
    : Math.min(spec.limit + Math.min(spec.limit, SPARE_ROWS) + Math.min(pending, MAX_PENDING_ROWS), DEFAULT_QUERY_LIMITS.maxLimit);
  const asked = base ? { ...spec, after: base.next, limit: Math.max(1, wanted! - base.rows) } : { ...spec, limit: wanted };
  const r = checked(await transport.remoteQuery!(asked, schemaVersion, opts));
  const rows = r.hits.flatMap((h) => (h.row ? [{ key: { model: spec.model, id: h.id }, row: h.row }] : []));
  const facts: WindowFacts = {
    ...(r.total !== undefined ? { total: r.total } : {}),
    ...(r.hasNext ? { hasNext: true } : {}),
    ...(r.nextCursor ? { nextCursor: toWireCursor(r.nextCursor) } : {}),
  };
  // No row follows and the query filters by the slice alone: these are all rows of the slice.
  const f = spec.filter;
  const whole =
    !spec.distinctBy && !r.hasNext && !asked.after && !spec.offset && req.slice !== undefined && f?.type === "eq" && f.field === req.slice.indexName && String(f.value) === req.slice.keyValue;
  const page = r.hasNext && r.nextCursor ? { next: r.nextCursor, rows: (base?.rows ?? 0) + r.hits.length } : undefined;
  if (!byScore(req)) return { facts, ...(page ? { page } : {}), rows, ...head(r), whole };
  const scores = r.hits.map((h) => h.score ?? null);
  const result = { ...facts, subId: req.subId, ids: r.hits.map((h) => h.id), ...(scores.some((x) => x !== null) ? { scores } : {}) };
  return { facts, resultJson: JSON.stringify(result), rows, ...head(r) };
}

function decodeTabMsg(data: unknown): SharedTabMessage | null {
  if (data instanceof Uint8Array && isSyncbaseBinary(data)) {
    return decodeWire<SharedTabMessage>(data);
  }
  if (data instanceof ArrayBuffer) {
    const u8 = new Uint8Array(data);
    if (isSyncbaseBinary(u8)) return decodeWire<SharedTabMessage>(u8);
  }
  if (data && typeof data === "object" && "type" in data) {
    return data as SharedTabMessage;
  }
  return null;
}
