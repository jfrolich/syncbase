/**
 * Unified multi-tab Syncbase host (`SharedSyncbaseHost`) owning:
 * 1. **ONE** Rust `syncbase-wasm` + OPFS `SBSEG001` engine (`OpfsWorkerHost`) — so
 *    multi-tab workspaces with 100k+ rows share one WASM memory image & one OPFS owner.
 * 2. **ONE** upstream `SyncTransport` (1 WebSocket per browser!) — computing the
 *    union of all connected tabs' subscriptions and fanning out deltas, awareness,
 *    CRDT relays, revocations, and connection state.
 *
 * Runs either inside a browser `SharedWorker` (desktop Chrome/Firefox/Safari) or
 * inside the Web-Locks elected leader tab (Android Chrome / mobile Safari fallback).
 */

import type {
  AwarenessFrame,
  CrdtRelayFrame,
  MutationOp,
  PartitionCursorMap,
  PendingMutation,
  RowKey,
  SchemaDescriptor,
  ServerBatch,
} from "./types.ts";
import {
  type BootstrapResult,
  type ConnectionState,
  type PartialLoadResult,
  type SyncTransport,
  UpgradeRequiredError,
  type UpgradeRequiredInfo,
  WebSocketSyncTransport,
} from "./transport.ts";
import type { OpfsWorkerRequest, OpfsWorkerResponse } from "./storage.ts";
import { OpfsWorkerHost, yieldMacrotask, type OpfsWorkerHostOptions } from "./opfs-worker.ts";
import { opToRustJson, type RustWasmEngineInstance, type RustWasmModule } from "./wasm-engine.ts";
import { toWireQuerySpec } from "./query-types.ts";
import { decodeWire, encodeWire, isSyncbaseBinary } from "./wire.ts";
import type { LiveTabMessage } from "./host.ts";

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

/** Tab -> SharedSyncbaseHost messages (multiplexes engine + transport on one port). */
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
  | { type: "engine"; rpcId: number; req: OpfsWorkerRequest; localOp?: { clientEventId: string; op: MutationOp } }
  | {
      type: "connect";
      rpcId: number;
      params: {
        clientId: string;
        userId: string;
        syncGroups: string[];
        lastSeq: number;
        partitionSeqs?: PartitionCursorMap;
        subscriptions: number[];
        schemaVersion?: number;
      };
    }
  | { type: "mutate"; rpcId: number; mutations: PendingMutation[] }
  | { type: "subscribe"; rpcId: number; subscriptions: number[] }
  | { type: "fetchBootstrap"; rpcId: number; syncGroups: string[]; schemaVersion?: number }
  | {
      type: "fetchPartial";
      rpcId: number;
      params: {
        model: string;
        indexName: string;
        keyValue: string;
        syncGroups: string[];
        schemaVersion?: number;
      };
    }
  | {
      type: "fetchPartialBatch";
      rpcId: number;
      requests: Array<{ model: string; indexName: string; keyValue: string; syncGroups: string[]; schemaVersion?: number }>;
    }
  | {
      type: "fetchDelta";
      rpcId: number;
      lastSeq: number;
      syncGroups: string[];
      options?: { limit?: number; partitionSeqs?: PartitionCursorMap; schemaVersion?: number };
    }
  | { type: "awareness"; frame: AwarenessFrame }
  /** Live queries (RFC 0004 section 6.1, `host.ts`). */
  | { type: "live"; msg: LiveTabMessage }
  /** The tab goes offline (`SyncedStore.disconnect` on a host): the upstream closes once no tab is connected. */
  | { type: "offline" }
  | { type: "bye" };

/** SharedSyncbaseHost -> Tab messages. */
export type SharedHostMessage =
  | { type: "engineResult"; rpcId: number; response: OpfsWorkerResponse }
  | {
      type: "rpcResult";
      rpcId: number;
      ok: true;
      result: BootstrapResult | PartialLoadResult | PartialLoadResult[] | ServerBatch | null;
    }
  | {
      type: "rpcResult";
      rpcId: number;
      ok: false;
      error: string;
      upgradeRequired?: UpgradeRequiredInfo;
    }
  | { type: "peerLocal"; originTabId: string; clientEventId: string; op: MutationOp }
  | { type: "delta"; batch: ServerBatch }
  | { type: "awareness"; frame: AwarenessFrame }
  | { type: "crdtRelay"; frame: CrdtRelayFrame }
  | { type: "connectionState"; state: ConnectionState }
  | { type: "reconnect" }
  /** Local to a tab: the shared host it talks to was replaced by a new one (leader failover). */
  | { type: "hostReplaced" }
  | { type: "revoke"; removedGroups: string[] }
  | { type: "evict"; keys: RowKey[] }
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

interface TabSession {
  readonly id: string;
  /** Number of this port in the engine's live table, once it sent a live message. */
  liveTab?: number;
  /** The last update part sent said `more`: the tab waits for the end of that update. */
  liveMidUpdate?: boolean;
  readonly port: SharedPortLike;
  subscriptions: number[];
  connected: boolean;
  /** Channels this tab has awareness state on, so peers can be told when the tab goes away. */
  presence: Map<string, { clientId: string; userId: string }>;
  unsubscribePort: () => void;
}

type UpstreamState =
  | { status: "idle" }
  | { status: "connecting"; promise: Promise<void> }
  | { status: "connected" };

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
  private _upstream: UpstreamState = { status: "idle" };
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

  private readonly _liveUpdateBudgetMs: number;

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
    if (this._transport) {
      this.attachTransportListeners(this._transport);
    }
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
          scheduleStep: async (step, priority) => {
            await yieldMacrotask();
            await this._queue.run(priority, async () => step());
            this.scheduleLiveFlush();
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
      connected: false,
      presence: new Map(),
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

    if (this._tabs.size === 0) {
      // Last tab closed: flush dirty L0 SBSEG001 segment to OPFS and close the single WebSocket!
      if (this._opfsHost?.isReady) {
        void this._opfsHost.handle({ id: 0, type: "flushL0" }).catch(() => {});
      }
      if (this._transport && this._upstream.status !== "idle") {
        this._upstream = { status: "idle" };
        this._transport.disconnect();
      }
    }
  }

  dispose(): void {
    for (const tab of Array.from(this._tabs.values())) {
      tab.unsubscribePort();
      try {
        tab.port.close?.();
      } catch {}
    }
    this._tabs.clear();
    for (const u of this._unsubTransport) u();
    this._unsubTransport = [];
    this._transport?.disconnect();
    this._transport = null;
    this._upstream = { status: "idle" };
  }

  private attachTransportListeners(transport: SyncTransport): void {
    for (const u of this._unsubTransport) u();
    this._unsubTransport = [];

    this._unsubTransport.push(
      transport.onServerBatch((batch) => {
        this.broadcast({ type: "delta", batch });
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
        transport.onConnectionState((state) => {
          this._connectionState = state;
          if (state === "connected") void this.sendLiveWrites();
          else this._sentLive.clear();
          this.broadcast({ type: "connectionState", state });
        }),
      );
    }
    if (transport.onReconnect) {
      this._unsubTransport.push(
        transport.onReconnect(() => {
          this.broadcast({ type: "reconnect" });
        }),
      );
    }
    if (transport.onRevoke) {
      this._unsubTransport.push(
        transport.onRevoke((removedGroups) => {
          this.broadcast({ type: "revoke", removedGroups });
        }),
      );
    }
    if (transport.onEvict) {
      this._unsubTransport.push(
        transport.onEvict((keys) => {
          this.broadcast({ type: "evict", keys });
        }),
      );
    }
    if (transport.onUpgradeRequired) {
      this._unsubTransport.push(
        transport.onUpgradeRequired((info) => {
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
      tab.connected = false;
      if (![...this._tabs.values()].some((t) => t.connected) && this._transport && this._upstream.status !== "idle") {
        this._upstream = { status: "idle" };
        this._transport.disconnect();
      }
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
      // Overlay actions keep their order with the writes and subscriptions around them.
      const urgent = msg.msg.kind !== "release";
      await this._queue
        .run(urgent ? 0 : 1, () => this.handleLive(tab, msg.msg))
        .catch((err: unknown) => {
          const subId = msg.msg.kind === "subscribe" ? msg.msg.req.subId : undefined;
          tab.port.postMessage({ type: "liveError", ...(subId !== undefined ? { subId } : {}), error: err instanceof Error ? err.message : String(err) });
        });
      this.scheduleLiveFlush();
      return;
    }

    if (msg.type === "engine") {
      try {
        const host = await this.ensureOpfsHost();
        // Jobs (flushes, compactions, evictions) and server batches and hydrations queue their
        // steps themselves: one awaited inside a queued task would hold the queue. Without live
        // tabs other requests run unqueued as before.
        const t = msg.req.type;
        const background =
          t === "flushL0" || t === "compactAll" || t === "evictRows" || t === "checkpoint" || t === "indexMerge" || t === "applyServerBatch" || t === "hydrateRows";
        const response =
          this._liveTabs > 0 && !background ? await this._queue.run(1, () => host.handle(msg.req)) : await host.handle(msg.req);
        if (this._liveTabs > 0) this.scheduleLiveFlush();
        this.sendToTab(tab, { type: "engineResult", rpcId: msg.rpcId, response });

        // Instant 0ms offline cross-tab optimistic sync: echo local writes to sibling tabs!
        if (msg.localOp && response.ok) {
          const peerMsg: SharedHostMessage = {
            type: "peerLocal",
            originTabId: tabId,
            clientEventId: msg.localOp.clientEventId,
            op: msg.localOp.op,
          };
          const encoded = encodeWire(peerMsg);
          for (const peer of this._tabs.values()) {
            if (peer.id !== tabId) peer.port.postMessage(encoded);
          }
        }
      } catch (err) {
        this.sendToTab(tab, {
          type: "engineResult",
          rpcId: msg.rpcId,
          response: {
            id: msg.req.id,
            ok: false,
            error: err instanceof Error ? err.message : String(err),
          },
        });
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
        case "connect": {
          tab.subscriptions = [...msg.params.subscriptions];
          tab.connected = true;
          const unionSubs = this.computeUnionSubscriptions();
          this._lastUnionSubs = unionSubs;

          if (this._upstream.status === "idle") {
            const p = transport
              .connect({ ...msg.params, subscriptions: unionSubs })
              .then(() => {
                this._upstream = { status: "connected" };
                void this.sendLiveWrites();
              })
              .catch((err) => {
                this._upstream = { status: "idle" };
                throw err;
              });
            this._upstream = { status: "connecting", promise: p };
            await p;
          } else if (this._upstream.status === "connecting") {
            await this._upstream.promise;
            await this.syncUnionSubscriptions();
          } else {
            await this.syncUnionSubscriptions();
          }
          this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: null });
          break;
        }
        case "mutate": {
          await transport.sendMutations(msg.mutations);
          this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: null });
          break;
        }
        case "subscribe": {
          tab.subscriptions = [...msg.subscriptions];
          await this.syncUnionSubscriptions();
          this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: null });
          break;
        }
        case "fetchBootstrap": {
          const boot = await transport.fetchBootstrap(msg.syncGroups, msg.schemaVersion);
          this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: boot });
          break;
        }
        case "fetchPartial": {
          const partial = await transport.fetchPartial(msg.params);
          this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: partial });
          break;
        }
        case "fetchPartialBatch": {
          const results = transport.fetchPartialBatch
            ? await transport.fetchPartialBatch(msg.requests)
            : await Promise.all(msg.requests.map((r) => transport.fetchPartial(r)));
          this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: results });
          break;
        }
        case "fetchDelta": {
          if (!transport.fetchDelta) {
            throw new Error("Upstream transport does not support fetchDelta");
          }
          const delta = await transport.fetchDelta(msg.lastSeq, msg.syncGroups, msg.options);
          this.sendToTab(tab, { type: "rpcResult", rpcId: msg.rpcId, ok: true, result: delta });
          break;
        }
      }
    } catch (err) {
      this.sendRpcError(tab, msg.rpcId, err);
    }
  }

  /** The engine for live tabs, opened with the host's schema if no tab sent `init` yet. */
  private async liveEngine(): Promise<RustWasmEngineInstance> {
    const host = await this.ensureOpfsHost();
    if (!host.engine) {
      if (!this._schema) throw new Error("SharedSyncbaseHost: no engine yet and no schema (pass models to serveSyncbaseHost)");
      const res = await host.handle({ id: 0, type: "init", schemaJson: JSON.stringify(this._schema), dbName: this._dbName });
      if (!res.ok) throw new Error(res.error);
    }
    const engine = host.engine!;
    if (typeof engine.liveSubscribe !== "function") throw new Error("syncbase-wasm bundle has no live queries (rebuild it)");
    return engine;
  }

  private async handleLive(tab: TabSession, msg: LiveTabMessage): Promise<void> {
    const engine = await this.liveEngine();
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
        engine.liveSubscribe!(t, JSON.stringify({ ...msg.req, spec: toWireQuerySpec(msg.req.spec) }));
        return;
      case "unsubscribe":
        engine.liveUnsubscribe!(t, msg.subId);
        return;
      case "read":
        engine.liveRead!(t, msg.reqId, msg.view ?? null, JSON.stringify(msg.keys));
        return;
      case "release":
        engine.liveRelease!(t, msg.view ?? null, JSON.stringify(msg.keys));
        return;
      case "mutate": {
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
   * Run an engine job (`flush`, `compact`, `indexMerge`, `checkpoint`, `evict` with `keys`) in
   * steps through the queue, after the job running now; resolves with its outcome.
   */
  async runJob(kind: "flush" | "compact" | "indexMerge" | "checkpoint" | "evict", opts: { keys?: Array<{ model: string; id: string }>; tombstoneWatermark?: number } = {}): Promise<unknown> {
    const host = await this.ensureOpfsHost();
    let res;
    if (kind === "flush") res = await host.handle({ id: 0, type: "flushL0" });
    else if (kind === "compact") res = await host.handle({ id: 0, type: "compactAll", tombstoneWatermark: opts.tombstoneWatermark ?? 0 });
    else if (kind === "evict") res = await host.handle({ id: 0, type: "evictRows", keys: opts.keys ?? [] });
    else res = await host.handle({ id: 0, type: kind === "checkpoint" ? "checkpoint" : "indexMerge" });
    if (!res.ok) throw new Error(res.error);
    return res.result;
  }

  /**
   * After a host turn: every live tab with something new gets an update frame (transferred).
   * Each tab's update is one queue task of about `liveUpdateBudgetMs` of re-runs; a tab
   * with subscriptions left to re-run gets its next part in a later task, so queries and
   * other tabs' updates run in between.
   */
  private scheduleLiveFlush(): void {
    // While a rebootstrap replaces the rows, tabs keep the screen they have (RFC 0004 section 6.8);
    // the request schedules the flush when it is done.
    if (this._liveTabs === 0 || this._liveFlush || this._opfsHost?.replacing) return;
    this._liveFlush = Promise.resolve().then(async () => {
      try {
        for (let round = 0, split = false; ; round++) {
          // The next part of a split update after a macrotask: the queue drains in
          // microtasks, so without it a query that arrived meanwhile would wait for every part.
          if (split) await yieldMacrotask();
          split = false;
          // Acknowledgements only for writes `pending.sbw1` holds (RFC 0004 section 6.5).
          await this._opfsHost?.liveDurable();
          if (this._opfsHost?.replacing) return;
          const engine = this._opfsHost?.engine;
          if (!engine?.liveTakeUpdate) return;
          // Writes that land while a round runs are picked up by the next one: the check and
          // the end of this flush run without an await between them.
          const due = Array.from(this._tabs.values()).filter(
            (t) => t.liveTab !== undefined && (engine.liveHasUpdate ? engine.liveHasUpdate(t.liveTab) : round === 0),
          );
          if (due.length === 0) return;
          for (const tab of due) {
            await this._queue.run(0, async () => {
              const e = this._opfsHost?.engine;
              if (!e?.liveTakeUpdate || tab.liveTab === undefined) return;
              const frame = e.liveTakeUpdate(tab.liveTab, this._liveUpdateBudgetMs);
              // Nothing else runs between the take and this check: what is left belongs to this update.
              const more = e.liveHasUpdate?.(tab.liveTab) ?? false;
              if (more) split = true;
              const status = { headSeq: Number(e.headSeq()), pending: this._opfsHost?.livePendingCount ?? 0 };
              if (frame) tab.port.postMessage({ type: "liveUpdate", frame, ...(more ? { more } : {}), status }, [frame.buffer]);
              // A last part with nothing in it still ends the update the tab holds results for.
              else if (tab.liveMidUpdate && !more) tab.port.postMessage({ type: "liveUpdateEnd", status });
              if (frame || !more) tab.liveMidUpdate = more;
            });
          }
        }
      } finally {
        this._liveFlush = null;
      }
    });
  }

  /** Resolves once queued tasks and pending live updates ran (tests, in-process hosts). */
  async settled(): Promise<void> {
    // Engine calls made outside a request (tests, tools) reach tabs too.
    this.scheduleLiveFlush();
    for (let i = 0; i < 100; i++) {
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

  private async syncUnionSubscriptions(): Promise<void> {
    const next = this.computeUnionSubscriptions();
    if (
      next.length === this._lastUnionSubs.length &&
      next.every((v, i) => v === this._lastUnionSubs[i])
    ) {
      return;
    }
    this._lastUnionSubs = next;
    if (this._transport && this._upstream.status === "connected") {
      await this._transport.updateSubscriptions(next);
    }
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
    });
  }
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
