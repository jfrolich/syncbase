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

import type { AwarenessFrame, CrdtRelayFrame, RowKey, SchemaDescriptor } from "./types.ts";
import {
  type ConnectionState,
  type SyncTransport,
  RemoteQueryError,
  UpgradeRequiredError,
  type UpgradeRequiredInfo,
  WebSocketSyncTransport,
} from "./transport.ts";
import { OpfsWorkerHost, yieldMacrotask, type OpfsWorkerHostOptions } from "./opfs-worker.ts";
import { opToRustJson, type RustWasmEngineInstance, type RustWasmModule } from "./engine-binding.ts";
import { toWireCursor, toWireQuerySpec, type FilterExpr, type QuerySpec } from "./query-types.ts";
import { encodeRows } from "./row-codec.ts";
import { decodeWire, encodeWire, isSyncbaseBinary } from "./wire.ts";
import type { LiveSubscribeRequest, LiveTabMessage } from "./host.ts";
import { HostTrace } from "./host-trace.ts";
import { HostSync, type HostSyncStatus, type HostSyncTabParams, type SliceKey, sliceKey } from "./host-sync.ts";

/**
 * A tab's request to the host's sync loop (RFC 0004 section 8.1; `host-sync.ts`): small explicit
 * messages, never rows.
 */
export type HostSyncRequest =
  | { kind: "connect"; params: HostSyncTabParams }
  | { kind: "setSyncGroups"; syncGroups: string[] }
  | { kind: "loadPartial"; slices: SliceKey[] }
  | { kind: "unloadSlices"; slices: SliceKey[]; keys: RowKey[] }
  | { kind: "rebootstrap" }
  | { kind: "status" };

/**
 * A tab's request to the host's engine (`SyncedStore`): open it (`init`), its cursor and
 * slices, evictions, a flush, clearing the replica, and a planner report. Rows reach tabs
 * only through live queries.
 */
export type HostEngineRequest =
  | { type: "init"; schemaJson: string; dbName: string }
  /** The host's sync cursor, pending writes and loaded-slice markers. */
  | { type: "syncState" }
  /** Evict rows (a stepped job); with `atSeq`, rows whose confirmed state is newer stay. Answers with how many changed. */
  | { type: "evictRows"; keys: RowKey[]; atSeq?: number }
  | { type: "flushL0" }
  /** Clear the replica and the pending writes. */
  | { type: "clearOpfs" }
  /** Planner report (`ExplainReport` in wire form) for a wire `QuerySpec` (`toWireQuerySpec`). */
  | { type: "explain"; specJson: string; overlay?: string; analyze: boolean };

/** A server-side query a tab runs over the host's upstream. */
export type RemoteMethod = "remoteQuery" | "remoteAggregate" | "remoteExplain";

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
      | { ifAvailable?: boolean; mode?: "exclusive" | "shared" },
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
      userId?: string;
      binary?: boolean;
      autoReconnect?: boolean;
    }
  | { type: "engine"; rpcId: number; req: HostEngineRequest }
  /** The partial slices a tab watches (subscription hashes). */
  | { type: "subscribe"; rpcId: number; subscriptions: number[] }
  /** A server-side query of a tab (`SyncedStore.remoteQuery` and friends) over the host's upstream. */
  | { type: "remote"; rpcId: number; method: RemoteMethod; spec: QuerySpec; schemaVersion?: number; analyze?: boolean }
  | { type: "awareness"; frame: AwarenessFrame }
  /** Live queries (RFC 0004 section 6.1, `host.ts`). */
  | { type: "live"; msgs: LiveTabMessage[] }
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
    }
  | { type: "awareness"; frame: AwarenessFrame }
  | { type: "crdtRelay"; frame: CrdtRelayFrame }
  | { type: "connectionState"; state: ConnectionState }
  /** The host's sync loop status (connection, bootstrap, cursors, pending writes), pushed on change. */
  | { type: "syncStatus"; status: HostSyncStatus }
  /** Local to a tab: the host it talks to was replaced by a new one (leader failover). */
  | { type: "hostReplaced" }
  | { type: "upgradeRequired"; info: UpgradeRequiredInfo };

export interface SharedSyncbaseHostOptions {
  /** Lazy or eager Rust `syncbase-wasm` module loader (loaded once across all tabs!). */
  loadWasm: () => Promise<RustWasmModule> | RustWasmModule;
  /** Optional OPFS host tuning / test root directory. */
  opfsOptions?: OpfsWorkerHostOptions;
  /** Optional pre-created upstream transport (for tests or LeaderElected fallback). */
  transport?: SyncTransport;
  /** Factory creating the single upstream transport once configured by the first tab. */
  createTransport?: (config: {
    baseUrl: string;
    token?: string;
    userId?: string;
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
  /** Rows per queue task of a first bootstrap (default 512, `host-sync.ts`). */
  bootstrapChunkRows?: number;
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

/** A live query waiting for its slice (RFC 0004 section 6.8). */
interface WaitingSub {
  req: LiveSubscribeRequest;
  slice: SliceKey;
  /** The engine took the server's answer. */
  answered: boolean;
  /** The server's answer is being fetched. */
  asking: Promise<void> | null;
  /**
   * A view a tab showed before this host started (a rebind): it keeps that result until this
   * host caught up with the server once, not only until its slice is in (a restored replica is
   * behind the server: going local on it would show an older state, then the newer one).
   */
  catchUp?: boolean;
}

interface TabSession {
  readonly id: string;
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
  /** The tab asked to connect (`sync connect`) and not to go offline since. */
  online?: boolean;
  /** Subscriptions and reads of models a first bootstrap is still loading (`HostSync.holdModels`). */
  readonly heldSubs: Map<number, LiveSubscribeRequest>;
  /**
   * Subscriptions whose slice is not loaded yet (RFC 0004 section 6.8): the engine holds them
   * (`liveHoldRemote`) until the server answers them (`answered`) or the slice is in.
   */
  readonly remoteSubs: Map<number, WaitingSub>;
  heldReads: Array<{ reqId: number; keys: RowKey[]; view?: string }>;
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
    token?: string;
    userId?: string;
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
  private readonly _dbName: string;
  private readonly _queue = new HostQueue();
  /** Set once a live tab connected: engine requests then go through the queue. */
  private _liveTabs = 0;
  private _nextLiveTab = 1;
  private _liveFlush: Promise<void> | null = null;
  private _liveFlushAgain = false;

  private readonly _liveUpdateBudgetMs: number;
  private _waitingForDb = false;
  /** The sync loop (RFC 0004 section 8.1), active once a tab asks it to connect. */
  private readonly _sync: HostSync;
  /** Models a first bootstrap is loading: their live queries wait (section 6.8). */
  private readonly _loadingModels = new Set<string>();
  /** Phases of loads (benchmarks, `host-trace.ts`). */
  readonly trace = new HostTrace();

  constructor(options: SharedSyncbaseHostOptions) {
    this._loadWasm = options.loadWasm;
    this._opfsOptions = options.opfsOptions;
    this._createTransport =
      options.createTransport ??
      ((cfg) =>
        new WebSocketSyncTransport({
          baseUrl: cfg.baseUrl,
          token: cfg.token,
          userId: cfg.userId,
          binary: cfg.binary,
          autoReconnect: cfg.autoReconnect,
        }));
    this._schema = options.schema;
    this._dbName = options.dbName ?? "syncbase";
    this._liveUpdateBudgetMs = options.liveUpdateBudgetMs ?? 3;
    this._transport = options.transport ?? null;
    this._sync = new HostSync({
      transport: () => this._transport,
      ready: async () => {
        await this.liveEngine();
        return this._opfsHost!;
      },
      run: (priority, task) => this._queue.run(priority, task),
      flushLive: () => this.scheduleLiveFlush(),
      sendLiveWrites: () => this.sendLiveWrites(),
      subscriptions: () => this.computeUnionSubscriptions(),
      holdModels: (models) => this.holdModels(models),
      beforeSliceFetch: (slices) => this.remoteAnswersFor(slices),
      sliceBound: (slice) => this.sliceBound(slice),
      slicesDropped: (slices, reload) => this.slicesDropped(slices, reload),
      slicesReady: (slices) => this.slicesReady(slices),
      trace: this.trace,
      releaseModel: (model) => this.releaseModel(model),
      caughtUp: () => this.markCaughtUp(),
      status: (status) => {
        this.broadcast({ type: "syncStatus", status: this._waitingForDb ? { ...status, waitingForDatabase: true } : status });
      },
      opened: (transport) => {
        if (!transport.onConnectionState) this.upstreamState("connected");
      },
    }, { ...(options.bootstrapChunkRows !== undefined ? { bootstrapChunkRows: options.bootstrapChunkRows } : {}) });
    if (this._transport) {
      this.attachTransportListeners(this._transport);
    }
  }

  private upstreamState(state: ConnectionState): void {
    this._connectionState = state;
    if (state === "connected") {
      void this.sendLiveWrites();
      // Queries still waiting for their slice (the fetch failed offline): asked again.
      for (const tab of this._tabs.values()) {
        for (const w of tab.remoteSubs.values()) this.fetchForWaiting(tab, w);
      }
    } else this._sentLive.clear();
    this._sync.onConnectionState(state);
    this.broadcast({ type: "connectionState", state });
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
          onDatabaseWait: (waiting) => {
            this._waitingForDb = waiting;
            this._opfsOptions?.onDatabaseWait?.(waiting);
            this.broadcast({ type: "syncStatus", status: { ...this._sync.status(null), waitingForDatabase: waiting } });
          },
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
      unsubscribePort: () => port.removeEventListener?.("message", listener),
    };
    this._tabs.set(tabId, session);
    this.sendToTab(session, { type: "connectionState", state: this._connectionState });
    return tabId;
  }

  detachTab(tabId: string): void {
    const tab = this._tabs.get(tabId);
    if (!tab) return;
    this._tabs.delete(tabId);
    this._sync.detach(tabId);
    if (tab.liveTab !== undefined) {
      this._opfsHost?.engine?.liveDisconnect?.(tab.liveTab);
      this._liveTabs--;
    }
    tab.unsubscribePort();
    try {
      tab.port.close?.();
    } catch {}

    // The connection stays open for the other tabs, so the server cannot report this one gone.
    for (const [channel, from] of tab.presence) {
      const leave: AwarenessFrame = { channel, ...from, payload: new Uint8Array(0), timestampMs: Date.now() };
      this.broadcast({ type: "awareness", frame: leave });
      this._transport?.sendAwareness(leave);
    }

    void this.syncUnionSubscriptions();

    // The last tab closed: the memtable goes to the replica (the sync loop closed the connection).
    if (this._tabs.size === 0 && this._opfsHost?.isReady) void this._opfsHost.flushL0().catch(() => {});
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
        transport.onConnectionState((state) => this.upstreamState(state)),
      );
    }
    if (transport.onReconnect) {
      this._unsubTransport.push(
        transport.onReconnect(() => {
          // A new connection carries none of the writes the last one did: all are sent again
          // (after the resync; the server acknowledges the ones it committed).
          this._sentLive.clear();
          if (this._sync.active) this._sync.onReconnect();
        }),
      );
    }
    if (transport.onRevoke) {
      this._unsubTransport.push(
        transport.onRevoke((removedGroups) => {
          if (this._sync.active) this._sync.onRevoke(removedGroups);
        }),
      );
    }
    if (transport.onEvict) {
      this._unsubTransport.push(
        transport.onEvict((keys, seq) => {
          if (this._sync.active) this._sync.onEvict(keys, seq);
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

  private async handleTabMessage(tabId: string, msg: SharedTabMessage): Promise<void> {
    const tab = this._tabs.get(tabId);
    if (!tab) return;

    if (msg.type === "bye") {
      this.detachTab(tabId);
      return;
    }

    if (msg.type === "offline") {
      tab.online = false;
      this._sync.offline(tabId);
      return;
    }

    if (msg.type === "awareness") {
      const { frame } = msg;
      if ((frame.kind ?? "state") === "state") {
        if (frame.payload.byteLength === 0) tab.presence.delete(frame.channel);
        else tab.presence.set(frame.channel, { clientId: frame.clientId, userId: frame.userId });
      }
      for (const peer of this._tabs.values()) {
        if (peer.id !== tabId) {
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
      const run = (priority: 0 | 1, msgs: LiveTabMessage[]) =>
        msgs.length === 0
          ? Promise.resolve()
          : this._queue.run(priority, async () => {
              for (const m of msgs) {
                const arrived = this.trace.now();
                try {
                  await this.handleLive(tab, m);
                } catch (err) {
                  const subId = m.kind === "subscribe" ? m.req.subId : undefined;
                  tab.port.postMessage({ type: "liveError", ...(subId !== undefined ? { subId } : {}), error: err instanceof Error ? err.message : String(err) });
                }
                this.trace.add(`live.${m.kind}`, arrived);
              }
            });
      await Promise.all([run(0, urgent), run(1, releases)]);
      this.scheduleLiveFlush();
      return;
    }

    if (msg.type === "engine") {
      try {
        const host = await this.ensureOpfsHost();
        // Jobs (flushes, evictions) queue their steps themselves: one awaited inside a queued
        // task would hold the queue. Without live tabs other requests run unqueued.
        const background = msg.req.type === "flushL0" || msg.req.type === "evictRows";
        const result =
          this._liveTabs > 0 && !background ? await this._queue.run(1, () => this.engineRequest(host, msg.req)) : await this.engineRequest(host, msg.req);
        if (this._liveTabs > 0) this.scheduleLiveFlush();
        this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result });
      } catch (err) {
        this.sendRpcError(tab, msg.rpcId, err);
      }
      return;
    }

    if (msg.type === "sync") {
      // Before any later message of this tab runs (its subscriptions after a failover).
      if (msg.req.kind === "connect") {
        this._sync.prepareConnect(this._opfsHost);
        tab.online = true;
        // Queries this tab subscribed before it asked to connect: the server can answer them now.
        for (const w of tab.remoteSubs.values()) this.fetchForWaiting(tab, w);
      }
      try {
        const result = await this.handleSync(tab, msg.req);
        this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result });
      } catch (err) {
        this.sendRpcError(tab, msg.rpcId, err);
      }
      return;
    }

    if (msg.type === "configure") {
      try {
        if (!this._transport) {
          this._transport = this._createTransport({
            baseUrl: msg.baseUrl,
            token: msg.token,
            userId: msg.userId,
            binary: msg.binary,
            autoReconnect: msg.autoReconnect,
          });
          this.attachTransportListeners(this._transport);
        }
        this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: null });
      } catch (err) {
        this.sendRpcError(tab, msg.rpcId, err);
      }
      return;
    }

    const transport = this._transport;
    if (!transport) {
      this.sendRpcError(tab, msg.rpcId, new Error("SharedSyncbaseHost transport not configured"));
      return;
    }

    try {
      switch (msg.type) {
        case "subscribe": {
          tab.subscriptions = [...msg.subscriptions];
          await this.syncUnionSubscriptions();
          this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: null });
          break;
        }
        case "remote": {
          const call = transport[msg.method];
          if (!call) throw new Error(`Upstream transport does not support ${msg.method}`);
          const result =
            msg.method === "remoteExplain"
              ? await transport.remoteExplain!(msg.spec, { analyze: msg.analyze ?? false, ...(msg.schemaVersion !== undefined ? { schemaVersion: msg.schemaVersion } : {}) })
              : await (call as (spec: QuerySpec, v?: number) => Promise<unknown>).call(transport, msg.spec, msg.schemaVersion);
          this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result });
          break;
        }
      }
    } catch (err) {
      this.sendRpcError(tab, msg.rpcId, err);
    }
  }

  /** A tab's engine request (`HostEngineRequest`), run on the host's engine. */
  private async engineRequest(host: OpfsWorkerHost, req: HostEngineRequest): Promise<unknown> {
    switch (req.type) {
      case "init":
        return host.init(req.schemaJson, req.dbName);
      case "syncState":
        return host.syncState();
      case "evictRows":
        return host.evictRows(req.keys, req.atSeq);
      case "flushL0":
        return host.flushL0();
      case "clearOpfs":
        return host.clearOpfs();
      case "explain":
        return host.explain(req.specJson, req.analyze, req.overlay);
    }
  }

  /** The engine for live tabs, opened with the host's schema if no tab sent `init` yet. */
  private async liveEngine(): Promise<RustWasmEngineInstance> {
    const host = await this.ensureOpfsHost();
    if (!host.engine) {
      if (!this._schema) throw new Error("SharedSyncbaseHost: no engine yet and no schema (pass models to serveSyncbaseHost)");
      await host.init(JSON.stringify(this._schema), this._dbName);
    }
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
      tab.port.postMessage({ type: "liveHost", durable: this._opfsHost?.durable ?? false });
    }
    const t = tab.liveTab;
    switch (msg.kind) {
      case "subscribe":
        if (this._loadingModels.has(msg.req.spec.model)) {
          tab.heldSubs.set(msg.req.subId, msg.req);
          return;
        }
        this.subscribeLive(tab, engine, msg.req);
        return;
      case "unsubscribe":
        if (tab.heldSubs.delete(msg.subId)) return;
        tab.liveSubs.delete(msg.subId);
        tab.remoteSubs.delete(msg.subId);
        engine.liveUnsubscribe!(t, msg.subId);
        return;
      case "read":
        if (msg.keys.some((k) => this._loadingModels.has(k.model))) {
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
        const pendingJson = engine.liveMutate!(
          t,
          BigInt(msg.localSeq),
          msg.clientEventId,
          JSON.stringify(opToRustJson(msg.op)),
          msg.overlay ?? null,
        );
        // A write of the default view is the host's until the server settles it: saved in
        // `pending.sbw1` (an update acknowledges it only once it is there) and sent upstream once
        // per connection, as the tab wrote it.
        if (pendingJson && msg.overlay === undefined) {
          const { localSeq } = JSON.parse(pendingJson) as { localSeq: number };
          void this._opfsHost!.trackLiveWrite({ localSeq, clientEventId: msg.clientEventId, op: msg.op });
          // Not awaited: the queue would wait for the network (queries behind it).
          void this.sendLiveWrites();
        }
        return;
      }
      case "overlay":
        if (msg.action === "create") engine.createOverlay!(msg.name, msg.fromOptimistic ?? false);
        else if (msg.action === "discard") engine.discardOverlay!(msg.name);
        else {
          const promoted = JSON.parse(engine.promoteOverlay!(msg.name)) as { pending?: Array<{ localSeq: number; clientEventId: string; op: Record<string, any> }> };
          // The draft's writes joined the default view's queue: the host's to save and send.
          void this._opfsHost!.adoptLiveWrites(promoted.pending ?? []);
          void this.sendLiveWrites();
        }
        return;
    }
  }

  /**
   * Subscribe a tab's live query in the engine. A query of a partial slice the host has not
   * loaded is held (RFC 0004 section 6.8): its first answer is the server's (`remoteQuery` on
   * the upstream, `askRemote`) while the slice loads, or the replica's once it is in, never the
   * replica's half of it. The host loads the slice itself, so the query does not depend on the
   * tab asking for it.
   */
  private subscribeLive(tab: TabSession, engine: RustWasmEngineInstance, req: LiveSubscribeRequest): void {
    const { slice, shown, ...rest } = req;
    tab.liveSubs.set(req.subId, req);
    engine.liveSubscribe!(tab.liveTab!, JSON.stringify({ ...rest, spec: toWireQuerySpec(req.spec) }));
    if (!slice || !this._transport || !this._opfsHost) return;
    const loaded = this._sync.sliceLoaded(this._opfsHost, slice);
    // A view that shows a result already (a resubscribe after its host changed) keeps it, until
    // its slice is in and, while online, this host caught up once.
    const catchUp = shown === true && !this._caughtUp && this.wantsOnline();
    if (loaded && !catchUp) return;
    if (!engine.liveHoldRemote?.(tab.liveTab!, req.subId)) return;
    const w: WaitingSub = { req, slice, answered: shown === true, asking: null, catchUp };
    tab.remoteSubs.set(req.subId, w);
    if (!loaded) this.fetchForWaiting(tab, w);
  }

  /** Load a waiting query's slice (released once in) and ask the server for its answer meanwhile. */
  private fetchForWaiting(tab: TabSession, w: WaitingSub): void {
    if (!this.wantsOnline()) return;
    void this._sync.loadPartial(tab.id, [w.slice]).then(
      () => this.slicesReady([w.slice]),
      () => {},
    );
    if (!w.answered && !w.asking) this.askRemote(tab, w);
  }

  /** A tab asked to connect and not to go offline since. */
  private wantsOnline(): boolean {
    for (const t of this._tabs.values()) if (t.online) return true;
    return false;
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
      }
    }
    if (ready.length > 0) this.slicesReady(ready);
  }

  /** Whether a tab's live query binds `slice`. */
  private sliceBound(slice: SliceKey): boolean {
    const k = sliceKey(slice);
    for (const tab of this._tabs.values()) for (const req of tab.liveSubs.values()) if (req.slice && sliceKey(req.slice) === k) return true;
    return false;
  }

  /**
   * Slices left the replica: each live query that binds one is held with the result it shows
   * (the engine keeps the rows that result names in the tab) until its slice is back, then
   * runs on the replica and sends only what changed (RFC 0004 section 6.8). The server is not
   * asked meanwhile: its answer would be a second change. `reload` slices are loaded again.
   */
  private slicesDropped(slices: SliceKey[], reload: ReadonlySet<string>): void {
    const engine = this._opfsHost?.engine;
    if (!engine?.liveHoldRemote) return;
    const keys = new Set(slices.map(sliceKey));
    for (const tab of this._tabs.values()) {
      if (tab.liveTab === undefined) continue;
      for (const [subId, req] of tab.liveSubs) {
        if (!req.slice || !keys.has(sliceKey(req.slice)) || tab.remoteSubs.has(subId)) continue;
        if (!engine.liveHoldRemote(tab.liveTab, subId)) continue;
        const w: WaitingSub = { req, slice: req.slice, answered: true, asking: null };
        tab.remoteSubs.set(subId, w);
        if (reload.has(sliceKey(req.slice))) this.fetchForWaiting(tab, w);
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

  /**
   * The server's answer for a query waiting for its slice (RFC 0004 section 6.8). Queries that
   * rank full-text matches wait for the replica instead (the server's BM25 statistics cover
   * other rows, so its scores and order differ), as do aggregates, queries of a named overlay
   * or with a sync filter of their own. A failed request leaves the query waiting for its slice.
   */
  private askRemote(tab: TabSession, w: WaitingSub): void {
    const transport = this._transport;
    const req = w.req;
    if (!transport?.remoteQuery || !this.wantsOnline() || !remoteEligible(req)) return;
    const version = this._opfsHost?.schemaVersion;
    const t0 = this.trace.now();
    w.asking = remoteAnswer(transport, req, version, this._sync.sliceGroups())
      .then((answer) =>
        this._queue.run(0, async () => {
          this.trace.add("remote.answer", t0, { bytes: answer.rows.byteLength });
          const engine = this._opfsHost?.engine;
          if (tab.remoteSubs.get(req.subId) !== w || tab.liveTab === undefined || !engine?.liveRemoteAnswer) return;
          w.answered = engine.liveRemoteAnswer(tab.liveTab, req.subId, answer.resultJson, answer.rows);
        }),
      )
      .then(
        () => this.scheduleLiveFlush(),
        // A failed answer leaves the view pending until its slice is local (RFC 0004 section 6.8).
        () => {},
      )
      .finally(() => {
        w.asking = null;
      });
  }

  /** The server's answers still due for queries waiting for `slices` (at most 2 s). */
  private async remoteAnswersFor(slices: SliceKey[]): Promise<void> {
    const keys = new Set(slices.map(sliceKey));
    const due: Promise<void>[] = [];
    for (const tab of this._tabs.values()) {
      for (const w of tab.remoteSubs.values()) if (w.asking && keys.has(sliceKey(w.slice))) due.push(w.asking);
    }
    if (due.length === 0) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([Promise.allSettled(due), new Promise<void>((r) => (timer = setTimeout(r, 2_000)))]);
    clearTimeout(timer);
  }

  /** A tab's request to the sync loop. */
  private async handleSync(tab: TabSession, req: HostSyncRequest): Promise<HostSyncStatus | number | null> {
    switch (req.kind) {
      case "connect":
        await this._sync.connect(tab.id, req.params);
        return this._sync.status(this._opfsHost);
      case "setSyncGroups":
        return this._sync.setSyncGroups(tab.id, req.syncGroups);
      case "loadPartial":
        await this._sync.loadPartial(tab.id, req.slices);
        this.slicesReady(req.slices);
        return null;
      case "unloadSlices":
        return this._sync.unloadSlices(tab.id, req.slices, req.keys);
      case "rebootstrap":
        await this._sync.rebootstrapNow();
        return null;
      case "status":
        await this.liveEngine();
        return this._sync.status(this._opfsHost);
    }
  }

  /**
   * A first bootstrap loads `models`: live queries of them wait until each model's rows are in
   * (RFC 0004 section 6.8). Subscriptions already running stop in the engine (the tab keeps the
   * result it has) and are answered again once the model is in.
   */
  private holdModels(models: ReadonlySet<string>): void {
    const engine = this._opfsHost?.engine;
    for (const m of models) this._loadingModels.add(m);
    for (const tab of this._tabs.values()) {
      if (tab.liveTab === undefined || !engine) continue;
      for (const [subId, req] of tab.liveSubs) {
        if (!models.has(req.spec.model)) continue;
        engine.liveUnsubscribe!(tab.liveTab, subId);
        tab.liveSubs.delete(subId);
        tab.heldSubs.set(subId, req);
      }
    }
  }

  /** A model's bootstrap rows are in: its waiting queries run now. */
  private releaseModel(model: string): void {
    if (!this._loadingModels.delete(model)) return;
    const engine = this._opfsHost?.engine;
    if (!engine) return;
    for (const tab of this._tabs.values()) {
      if (tab.liveTab === undefined) continue;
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

  /**
   * Send the live writes the engine still has pending and this connection has not carried yet
   * (all of them after a reconnect or a restart of the host, which restores them from
   * `pending.sbw1`); the server drops a `clientEventId` it already committed.
   */
  private async sendLiveWrites(): Promise<void> {
    const transport = this._transport;
    const host = this._opfsHost;
    if (!transport || !host || this._connectionState !== "connected") return;
    const todo = host.liveWrites().filter((p) => !this._sentLive.has(p.clientEventId));
    if (todo.length === 0) return;
    for (const p of todo) this._sentLive.add(p.clientEventId);
    await transport.sendMutations(todo).catch(() => {
      for (const p of todo) this._sentLive.delete(p.clientEventId);
    });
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
    // While a rebootstrap replaces the rows, tabs keep the screen they have (RFC 0004 section 6.8);
    // the request schedules the flush when it is done.
    if (this._liveTabs === 0 || this._opfsHost?.replacing) return;
    if (this._liveFlush) {
      // Asked again while one runs (it may be returning because a replace began): it runs again.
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
          void this._opfsHost?.liveDurable();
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
              // A replace (a rebootstrap, a batch with its evictions) began while this flush ran:
              // its updates wait for the end of it, which flushes again.
              if (this._opfsHost?.replacing) {
                held = true;
                return;
              }
              if (!e?.liveTakeUpdate || tab.liveTab === undefined) return;
              // Results go out as soon as they are computed; acknowledgements only cover writes
              // `pending.sbw1` holds (RFC 0004 section 6.5): while a save of it runs, the update
              // caps what the tab may treat as acknowledged (`ackCap`), and `liveAck` follows
              // once the save is done. Waiting for the save before sending results held every
              // tab's results of a write for an OPFS write (about 30 ms in Chrome).
              const host = this._opfsHost;
              const durable = host?.liveDurable() ?? Promise.resolve();
              const durableNow = host?.liveWritesDurable ?? true;
              const t0 = this.trace.now();
              const frame = e.liveTakeUpdate(tab.liveTab, this._liveUpdateBudgetMs);
              if (frame) this.trace.add("live.update", t0, { bytes: frame.byteLength });
              // Nothing else runs between the take and this check: what is left belongs to this update.
              const more = e.liveHasUpdate?.(tab.liveTab) ?? false;
              if (more) split = true;
              const status = { headSeq: Number(e.headSeq()), pending: host?.livePendingCount ?? 0 };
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
              if (!capped) tab.ackedSeq = Math.max(tab.ackedSeq ?? 0, target);
              else {
                void durable.then(() => {
                  if (target <= (tab.ackedSeq ?? 0)) return;
                  tab.ackedSeq = target;
                  tab.port.postMessage({ type: "liveAck", appliedLocalSeq: target });
                });
              }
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
      if (!this._liveFlush) return;
    }
  }

  private computeUnionSubscriptions(): number[] {
    const union = new Set<number>();
    for (const tab of this._tabs.values()) {
      for (const h of tab.subscriptions) union.add(h);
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

  private broadcast(msg: SharedHostMessage): void {
    const encoded = encodeWire(msg);
    for (const tab of this._tabs.values()) {
      tab.port.postMessage(encoded);
    }
  }

  private sendToTab(tab: TabSession, msg: SharedHostMessage): void {
    tab.port.postMessage(encodeWire(msg));
  }

  private sendRpcError(tab: TabSession, rpcId: number, err: unknown): void {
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
    });
  }
}

/** Whether the server can answer a held query as the replica will (RFC 0004 section 6.8). */
function remoteEligible(req: LiveSubscribeRequest): boolean {
  if (req.mode !== "rows" && req.mode !== "ids" && req.mode !== "count") return false;
  if (req.overlay !== undefined || req.confirmed || req.syncFilter) return false;
  if (req.spec.sort?.some((s) => s.field === "_score")) return false;
  return !hasText(req.spec.filter);
}

function hasText(f: FilterExpr | null | undefined): boolean {
  if (!f) return false;
  if (f.type === "text") return true;
  if (f.type === "and" || f.type === "or") return f.clauses.some(hasText);
  if (f.type === "not") return hasText(f.clause);
  return false;
}

/**
 * Ask the server for a held query's answer: the `SubResult` the engine would give (wire JSON)
 * and the rows it names (a rows frame), all fields of every row.
 */
async function remoteAnswer(
  transport: SyncTransport,
  req: LiveSubscribeRequest,
  schemaVersion: number | undefined,
  syncGroups: string[],
): Promise<{ resultJson: string; rows: Uint8Array }> {
  const { select: _select, ...spec } = req.spec;
  // The rows of the groups the slice is fetched for: the answer the replica gives once it is in.
  const opts = { syncGroups };
  if (req.mode === "count") {
    // The server refuses `limit: 0`: one row, and its total.
    const r = await transport.remoteQuery!({ ...spec, limit: 1, includeTotal: true }, schemaVersion, opts);
    return { resultJson: JSON.stringify({ subId: req.subId, count: r.total ?? 0 }), rows: encodeRows([]) };
  }
  const r = await transport.remoteQuery!(spec, schemaVersion, opts);
  const result = {
    subId: req.subId,
    ids: r.hits.map((h) => h.id),
    ...(r.total !== undefined ? { total: r.total } : {}),
    ...(r.hasNext ? { hasNext: true } : {}),
    ...(r.nextCursor ? { nextCursor: toWireCursor(r.nextCursor) } : {}),
  };
  const rows = req.mode === "rows" ? r.hits.flatMap((h) => (h.row ? [{ key: { model: spec.model, id: h.id }, row: h.row }] : [])) : [];
  return { resultJson: JSON.stringify(result), rows: encodeRows(rows) };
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
