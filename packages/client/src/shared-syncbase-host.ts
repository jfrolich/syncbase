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
import { OpfsWorkerHost, type OpfsWorkerHostOptions } from "./opfs-worker.ts";
import type { RustWasmModule } from "./wasm-engine.ts";
import { decodeWire, encodeWire, isSyncbaseBinary } from "./wire.ts";

/** Minimal MessagePort abstraction (native `MessagePort`, `SharedWorker.port`, or test double). */
export interface SharedPortLike {
  postMessage(data: unknown): void;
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
      type: "fetchDelta";
      rpcId: number;
      lastSeq: number;
      syncGroups: string[];
      options?: { limit?: number; partitionSeqs?: PartitionCursorMap; schemaVersion?: number };
    }
  | { type: "awareness"; frame: AwarenessFrame }
  | { type: "bye" };

/** SharedSyncbaseHost -> Tab messages. */
export type SharedHostMessage =
  | { type: "engineResult"; rpcId: number; response: OpfsWorkerResponse }
  | {
      type: "rpcResult";
      rpcId: number;
      ok: true;
      result: BootstrapResult | PartialLoadResult | ServerBatch | null;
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
}

interface TabSession {
  readonly id: string;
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
  private _unsubTransport: Array<() => void> = [];
  private readonly _tabs = new Map<string, TabSession>();
  private _nextTabId = 1;
  private _lastUnionSubs: number[] = [];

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
        const host = new OpfsWorkerHost(wasm, this._opfsOptions);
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

    if (msg.type === "engine") {
      try {
        const host = await this.ensureOpfsHost();
        const response = await host.handle(msg.req);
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
