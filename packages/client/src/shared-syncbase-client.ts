/**
 * Tab side of the engine host (RFC 0004 section 11): a browser tab reaches ONE Rust WASM +
 * OPFS engine and ONE upstream WebSocket shared by every tab of the app:
 *
 * 1. **`SharedWorker` available (desktop):** the app's worker entry (`serveSyncbaseHost`)
 *    runs in a SharedWorker; each tab talks to it on its port.
 * 2. **No `SharedWorker` (Android Chrome):** Web Locks elect ONE leader tab, which runs the
 *    worker entry in a dedicated worker; follower tabs relay over `BroadcastChannel`, and a
 *    follower takes over when the leader tab closes (`LeaderElectedPort`).
 *
 * `createBrowserSyncbase` builds the store on either. `SharedPortClient` is the tab's end of
 * the port (engine requests, transport and sync requests; live queries share the port).
 */

import type { CommandDefinition } from "./command.ts";
import { type ModelClass, buildSchemaDescriptor } from "./decorators.ts";
import type { DeclarativeMigration, MigrationRegistry, SchemaMigration } from "./migration.ts";
import type { OpfsWorkerHostOptions } from "./opfs-worker.ts";
import type { HostSyncStatus } from "./host-sync.ts";
import {
  type BroadcastChannelLike,
  type HostSyncRequest,
  type SharedHostMessage,
  type SharedPortLike,
  SharedSyncbaseHost,
  type SharedTabMessage,
  type WebLocksLike,
} from "./shared-syncbase-host.ts";
import type { OpfsWorkerRequest, OpfsWorkerResponse } from "./storage.ts";
import { SyncedStore, type SyncedStoreOptions } from "./store.ts";
import { ATTACH_PORT_MESSAGE } from "./host.ts";
import {
  type BootstrapResult,
  type ConnectionState,
  type PartialLoadResult,
  type SyncTransport,
  RemoteQueryError,
  UpgradeRequiredError,
  type UpgradeRequiredInfo,
  WebSocketSyncTransport,
} from "./transport.ts";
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
import type { RustWasmModule } from "./wasm-engine.ts";
import { decodeWire, encodeWire, isSyncbaseBinary } from "./wire.ts";
import { OpfsWorkerClient } from "./worker-engine.ts";

export type MultiTabMode = "shared-worker" | "leader-tab" | "follower-tab" | "direct";

export interface SharedPortClientOptions {
  port: SharedPortLike;
  schema: SchemaDescriptor;
  dbName: string;
  baseUrl?: string;
  token?: string;
  userId?: string;
  binary?: boolean;
  autoReconnect?: boolean;
  backendLabel?: string;
}

/**
 * Multiplexed tab-side client over ONE `SharedPortLike` exposing both:
 * - `engine`: `OpfsWorkerClient` (talking to the single shared Rust WASM + OPFS host)
 * - `transport`: `SyncTransport` (talking to the single shared WebSocket host)
 */
export class SharedPortClient {
  private _engine: OpfsWorkerClient | null = null;
  private readonly _engineOptions: { schema: SchemaDescriptor; dbName: string; backendLabel: string };
  readonly transport: SyncTransport;
  private readonly _hostReplacedListeners = new Set<() => void>();

  private _port: SharedPortLike;
  private readonly _config?: {
    baseUrl: string;
    token?: string;
    userId?: string;
    binary?: boolean;
    autoReconnect?: boolean;
  };
  private _configured: Promise<void> | null = null;
  private _nextRpcId = 1;
  private readonly _pendingTransport = new Map<
    number,
    { resolve: (v: any) => void; reject: (e: Error) => void }
  >();
  private readonly _pendingEngine = new Map<
    number,
    { resolve: (v: OpfsWorkerResponse) => void; reject: (e: Error) => void }
  >();

  private readonly _batchListeners = new Set<(b: ServerBatch) => void>();
  private readonly _awarenessListeners = new Set<(f: AwarenessFrame) => void>();
  private readonly _crdtRelayListeners = new Set<(f: CrdtRelayFrame) => void>();
  private readonly _connListeners = new Set<(s: ConnectionState) => void>();
  private readonly _reconnectListeners = new Set<() => void>();
  private readonly _revokeListeners = new Set<(g: string[]) => void>();
  private readonly _evictListeners = new Set<(k: RowKey[]) => void>();
  private readonly _upgradeListeners = new Set<(i: UpgradeRequiredInfo) => void>();
  private readonly _syncStatusListeners = new Set<(s: HostSyncStatus) => void>();
  private readonly _onMessage: (ev: { data: unknown }) => void;

  constructor(options: SharedPortClientOptions) {
    this._port = options.port;
    if (options.baseUrl) {
      this._config = {
        baseUrl: options.baseUrl,
        token: options.token,
        userId: options.userId,
        binary: options.binary,
        autoReconnect: options.autoReconnect,
      };
    }

    this._engineOptions = {
      schema: options.schema,
      dbName: options.dbName,
      backendLabel: options.backendLabel ?? "shared-worker:opfs",
    };

    this.transport = {
      connect: async (params) => {
        await this.ensureConfigured();
        await this.sendTransportRpc<null>({ type: "connect", rpcId: 0, params });
      },
      disconnect: () => this.disconnect(),
      sendMutations: async (mutations) => {
        await this.ensureConfigured();
        await this.sendTransportRpc<null>({ type: "mutate", rpcId: 0, mutations });
      },
      updateSubscriptions: async (subscriptions) => {
        await this.ensureConfigured();
        await this.sendTransportRpc<null>({ type: "subscribe", rpcId: 0, subscriptions });
      },
      fetchBootstrap: async (syncGroups, schemaVersion) => {
        await this.ensureConfigured();
        return this.sendTransportRpc<BootstrapResult>({
          type: "fetchBootstrap",
          rpcId: 0,
          syncGroups,
          schemaVersion,
        });
      },
      fetchPartial: async (params) => {
        await this.ensureConfigured();
        return this.sendTransportRpc<PartialLoadResult>({ type: "fetchPartial", rpcId: 0, params });
      },
      fetchPartialBatch: async (requests) => {
        await this.ensureConfigured();
        return this.sendTransportRpc<PartialLoadResult[]>({ type: "fetchPartialBatch", rpcId: 0, requests });
      },
      fetchDelta: async (lastSeq, syncGroups, opts) => {
        await this.ensureConfigured();
        return this.sendTransportRpc<ServerBatch>({
          type: "fetchDelta",
          rpcId: 0,
          lastSeq,
          syncGroups,
          options: opts,
        });
      },
      // Server-side queries go over the host's upstream connection.
      remoteQuery: async (spec, schemaVersion) => {
        await this.ensureConfigured();
        return this.sendTransportRpc({ type: "remote", rpcId: 0, method: "remoteQuery", spec, ...(schemaVersion !== undefined ? { schemaVersion } : {}) });
      },
      remoteAggregate: async (spec, schemaVersion) => {
        await this.ensureConfigured();
        return this.sendTransportRpc({ type: "remote", rpcId: 0, method: "remoteAggregate", spec, ...(schemaVersion !== undefined ? { schemaVersion } : {}) });
      },
      remoteExplain: async (spec, opts) => {
        await this.ensureConfigured();
        return this.sendTransportRpc({
          type: "remote",
          rpcId: 0,
          method: "remoteExplain",
          spec,
          analyze: opts?.analyze ?? false,
          ...(opts?.schemaVersion !== undefined ? { schemaVersion: opts.schemaVersion } : {}),
        });
      },
      sendAwareness: (frame) => {
        this._port.postMessage(encodeWire({ type: "awareness", frame } satisfies SharedTabMessage));
      },
      onServerBatch: (l) => {
        this._batchListeners.add(l);
        return () => this._batchListeners.delete(l);
      },
      onAwareness: (l) => {
        this._awarenessListeners.add(l);
        return () => this._awarenessListeners.delete(l);
      },
      onCrdtRelay: (l) => {
        this._crdtRelayListeners.add(l);
        return () => this._crdtRelayListeners.delete(l);
      },
      onConnectionState: (l) => {
        this._connListeners.add(l);
        return () => this._connListeners.delete(l);
      },
      onReconnect: (l) => {
        this._reconnectListeners.add(l);
        return () => this._reconnectListeners.delete(l);
      },
      onRevoke: (l) => {
        this._revokeListeners.add(l);
        return () => this._revokeListeners.delete(l);
      },
      onEvict: (l) => {
        this._evictListeners.add(l);
        return () => this._evictListeners.delete(l);
      },
      onUpgradeRequired: (l) => {
        this._upgradeListeners.add(l);
        return () => this._upgradeListeners.delete(l);
      },
    };

    this._onMessage = (ev) => {
      const msg = decodeHostMsg(ev.data);
      if (msg) this.handleHostMessage(msg);
    };
    this._port.addEventListener("message", this._onMessage);
    this._port.start?.();
  }

  /**
   * The mirror engine of a tab on today's path (a `LocalEngineAdapter`), created on first
   * use. A store built on the host's cache (RFC 0004) never creates it: it sends engine
   * requests with `request` and reads live queries on the same port.
   */
  get engine(): OpfsWorkerClient {
    this._engine ??= new OpfsWorkerClient({
      ...this._engineOptions,
      sendRpc: (req, localOp) => this.sendEngineRpc(req, localOp),
    });
    return this._engine;
  }

  /**
   * Talk to a host on another port (leader failover, a tab that reached the host again).
   * Requests in flight on the old port fail.
   */
  rebind(port: SharedPortLike): void {
    if (port === this._port) return;
    this._port.removeEventListener?.("message", this._onMessage);
    this._port = port;
    port.addEventListener("message", this._onMessage);
    port.start?.();
    for (const p of this._pendingEngine.values()) p.reject(new Error("host replaced"));
    this._pendingEngine.clear();
    for (const p of this._pendingTransport.values()) p.reject(new Error("host replaced"));
    this._pendingTransport.clear();
  }

  /** The port this client talks on (live messages share it). */
  get port(): SharedPortLike {
    return this._port;
  }

  /** One engine request to the host (`OpfsWorkerHost.handle`). */
  request(req: OpfsWorkerRequest): Promise<OpfsWorkerResponse> {
    return this.sendEngineRpc(req);
  }

  /** A request to the host's sync loop (RFC 0004 section 8.1): its answer, or the host's error. */
  sync(req: HostSyncRequest): Promise<unknown> {
    // Posted at once when there is nothing to configure: it keeps its place among the tab's
    // messages (a `connect` before the live queries mounted right after it).
    if (!this._config) return this.sendTransportRpc<unknown>({ type: "sync", rpcId: 0, req });
    return this.ensureConfigured().then(() => this.sendTransportRpc<unknown>({ type: "sync", rpcId: 0, req }));
  }

  /** The host's sync status, pushed on change. */
  onSyncStatus(listener: (status: HostSyncStatus) => void): () => void {
    this._syncStatusListeners.add(listener);
    return () => this._syncStatusListeners.delete(listener);
  }

  /** This tab goes offline; the host closes its upstream once no tab is connected. */
  goOffline(): void {
    this._port.postMessage(encodeWire({ type: "offline" } satisfies SharedTabMessage));
  }

  /** The host behind the port was replaced (leader failover): live tabs rebind. */
  onHostReplaced(listener: () => void): () => void {
    this._hostReplacedListeners.add(listener);
    return () => this._hostReplacedListeners.delete(listener);
  }

  disconnect(): void {
    try {
      this._port.postMessage(encodeWire({ type: "bye" } satisfies SharedTabMessage));
    } catch {}
    this._port.removeEventListener?.("message", this._onMessage);
    try {
      this._port.close?.();
    } catch {}
    for (const p of this._pendingTransport.values()) {
      p.reject(new Error("SharedPortClient disconnected"));
    }
    this._pendingTransport.clear();
    for (const p of this._pendingEngine.values()) {
      p.reject(new Error("SharedPortClient disconnected"));
    }
    this._pendingEngine.clear();
  }

  private async ensureConfigured(): Promise<void> {
    if (!this._config) return;
    if (!this._configured) {
      const cfg = this._config;
      this._configured = this.sendTransportRpc<null>({
        type: "configure",
        rpcId: 0,
        baseUrl: cfg.baseUrl,
        token: cfg.token,
        userId: cfg.userId,
        binary: cfg.binary,
        autoReconnect: cfg.autoReconnect,
      })
        .then(() => undefined)
        .catch((err) => {
          this._configured = null;
          throw err;
        });
    }
    return this._configured;
  }

  private sendEngineRpc(
    req: OpfsWorkerRequest,
    localOp?: { clientEventId: string; op: MutationOp },
  ): Promise<OpfsWorkerResponse> {
    const rpcId = this._nextRpcId++;
    const msg: SharedTabMessage = { type: "engine", rpcId, req, localOp };
    return new Promise((resolve, reject) => {
      this._pendingEngine.set(rpcId, { resolve, reject });
      this._port.postMessage(encodeWire(msg));
    });
  }

  private sendTransportRpc<T>(msg: Extract<SharedTabMessage, { rpcId: number }>): Promise<T> {
    const rpcId = this._nextRpcId++;
    const packet = { ...msg, rpcId };
    return new Promise<T>((resolve, reject) => {
      this._pendingTransport.set(rpcId, { resolve, reject });
      this._port.postMessage(encodeWire(packet));
    });
  }

  private handleHostMessage(msg: SharedHostMessage): void {
    switch (msg.type) {
      case "engineResult": {
        const pending = this._pendingEngine.get(msg.rpcId);
        if (!pending) return;
        this._pendingEngine.delete(msg.rpcId);
        pending.resolve(msg.response);
        break;
      }
      case "rpcResult": {
        const pending = this._pendingTransport.get(msg.rpcId);
        if (!pending) return;
        this._pendingTransport.delete(msg.rpcId);
        if (msg.ok) pending.resolve(msg.result);
        else if (msg.upgradeRequired) pending.reject(new UpgradeRequiredError(msg.upgradeRequired));
        else if (msg.remoteQueryStatus !== undefined) pending.reject(new RemoteQueryError(msg.error, msg.remoteQueryStatus));
        else pending.reject(new Error(msg.error));
        break;
      }
      case "peerLocal":
        if (this._engine) void this._engine.receivePeerLocal(msg.clientEventId, msg.op);
        break;
      case "delta":
        for (const l of this._batchListeners) l(msg.batch);
        break;
      case "awareness":
        for (const l of this._awarenessListeners) l(msg.frame);
        break;
      case "crdtRelay":
        for (const l of this._crdtRelayListeners) l(msg.frame);
        break;
      case "connectionState":
        for (const l of this._connListeners) l(msg.state);
        break;
      case "syncStatus":
        for (const l of this._syncStatusListeners) l(msg.status);
        break;
      case "hostReplaced":
        // The new host rebuilt its engine from OPFS, which may be behind this tab or empty.
        if (this._engine) void this._engine.reseedHost();
        for (const l of this._hostReplacedListeners) l();
        break;
      case "reconnect":
        for (const l of this._reconnectListeners) l();
        break;
      case "revoke":
        for (const l of this._revokeListeners) l(msg.removedGroups);
        break;
      case "evict":
        for (const l of this._evictListeners) l(msg.keys);
        break;
      case "upgradeRequired":
        for (const l of this._upgradeListeners) l(msg.info);
        break;
    }
  }
}

// ──────────────────── Web-Locks Leader Election + BroadcastChannel Fallback ────────────────────

type LeaderEnvelope =
  | { kind: "leader-up"; leaderId: string }
  | { kind: "tab-to-leader"; tabId: string; payload: Uint8Array }
  | { kind: "leader-to-tab"; targetTabId: string; payload: Uint8Array };

class InProcessPortPair {
  readonly a: SharedPortLike;
  readonly b: SharedPortLike;
  private readonly _aListeners = new Set<(ev: { data: unknown }) => void>();
  private readonly _bListeners = new Set<(ev: { data: unknown }) => void>();

  constructor() {
    this.a = {
      postMessage: (data) => {
        for (const l of this._bListeners) l({ data });
      },
      addEventListener: (_t, l) => this._aListeners.add(l),
      removeEventListener: (_t, l) => this._aListeners.delete(l),
    };
    this.b = {
      postMessage: (data) => {
        for (const l of this._aListeners) l({ data });
      },
      addEventListener: (_t, l) => this._bListeners.add(l),
      removeEventListener: (_t, l) => this._bListeners.delete(l),
    };
  }
}

/** The leader tab's way to reach its host: a port per tab it serves. */
export interface LeaderHostLink {
  connect(): SharedPortLike;
  dispose(): void;
}

export interface LeaderElectedPortOptions {
  channelName: string;
  /**
   * The host the leader runs: the app's worker entry in a dedicated worker
   * (`createBrowserSyncbase`). Without it the leader runs a `SharedSyncbaseHost` in the tab
   * (`loadWasm`), the classic path kept until RFC 0004 Phase 4.
   */
  openHost?: () => LeaderHostLink;
  loadWasm?: () => Promise<RustWasmModule> | RustWasmModule;
  opfsOptions?: OpfsWorkerHostOptions;
  createUpstream?: () => SyncTransport;
  createChannel?: (name: string) => BroadcastChannelLike;
  locks?: WebLocksLike;
}

/**
 * Virtual `SharedPortLike` backed by **Web Locks leader election + BroadcastChannel**
 * for browsers without `SharedWorker` (Android Chrome / mobile Safari).
 *
 * The elected leader tab runs ONE `SharedSyncbaseHost` (1 Rust WASM + OPFS + 1 WS);
 * follower tabs proxy every engine & transport message over `BroadcastChannel`.
 * When the leader tab closes, a waiting follower immediately acquires the Web Lock,
 * boots the single `SharedSyncbaseHost`, and triggers seamless reconnect!
 */
export class LeaderElectedPort implements SharedPortLike {
  readonly tabId = `tab-${Math.random().toString(36).slice(2, 10)}`;
  private readonly _channelName: string;
  private readonly _openHost: () => LeaderHostLink;
  private readonly _opfsOptions?: OpfsWorkerHostOptions;
  private readonly _createUpstream?: () => SyncTransport;
  private readonly _channel: BroadcastChannelLike;
  private readonly _locks?: WebLocksLike;
  private readonly _listeners = new Set<(ev: { data: unknown }) => void>();
  private readonly _outboundQueue: unknown[] = [];

  private _role:
    | { status: "electing" }
    | {
        status: "leader";
        link: LeaderHostLink;
        local: SharedPortLike;
        followers: Map<string, SharedPortLike>;
        releaseLock: () => void;
      }
    | { status: "follower"; leaderId: string }
    | { status: "closed" } = { status: "electing" };

  private _lastConfigMsg: unknown = null;
  private _lastInitMsg: unknown = null;
  private _lastConnectMsg: unknown = null;
  private readonly _onChannelMsg: (ev: { data: unknown }) => void;

  constructor(options: LeaderElectedPortOptions) {
    this._channelName = options.channelName;
    this._opfsOptions = options.opfsOptions;
    this._createUpstream = options.createUpstream;
    this._openHost =
      options.openHost ??
      (() => {
        if (!options.loadWasm) throw new Error("LeaderElectedPort needs openHost or loadWasm");
        const host = new SharedSyncbaseHost({
          loadWasm: options.loadWasm,
          opfsOptions: this._opfsOptions,
          transport: this._createUpstream?.(),
        });
        return {
          connect: () => {
            const pair = new InProcessPortPair();
            host.attachPort(pair.b);
            return pair.a;
          },
          dispose: () => host.dispose(),
        };
      });
    const createChannel = options.createChannel ?? ((n) => new BroadcastChannel(n));
    this._channel = createChannel(`syncbase-leader:${this._channelName}`);
    this._locks =
      options.locks ??
      (typeof navigator !== "undefined"
        ? ((navigator as { locks?: WebLocksLike }).locks ?? undefined)
        : undefined);

    this._onChannelMsg = (ev) => {
      const env = decodeEnvelope(ev.data);
      if (env) this.handleEnvelope(env);
    };
    this._channel.addEventListener("message", this._onChannelMsg);
    this.startElection();
  }

  get role(): "electing" | "leader" | "follower" | "closed" {
    return this._role.status;
  }

  postMessage(data: unknown): void {
    const decoded = decodeTabMsg(data);
    if (decoded?.type === "configure") this._lastConfigMsg = data;
    if (decoded?.type === "engine" && decoded.req.type === "init") this._lastInitMsg = data;
    if (decoded?.type === "connect") this._lastConnectMsg = data;

    if (this._role.status === "electing") {
      this._outboundQueue.push(data);
      return;
    }
    this.dispatchOutbound(data);
  }

  addEventListener(_type: "message", listener: (ev: { data: unknown }) => void): void {
    this._listeners.add(listener);
  }

  removeEventListener(_type: "message", listener: (ev: { data: unknown }) => void): void {
    this._listeners.delete(listener);
  }

  close(): void {
    if (this._role.status === "closed") return;
    const prev = this._role;
    this._role = { status: "closed" };
    if (prev.status === "leader") {
      prev.link.dispose();
      prev.releaseLock();
    }
    this._channel.removeEventListener("message", this._onChannelMsg);
    this._channel.close();
    this._listeners.clear();
  }

  private startElection(): void {
    const promoteToLeader = (releaseLock: () => void) => {
      if (this._role.status === "closed") {
        releaseLock();
        return;
      }
      const wasFollower = this._role.status === "follower";
      const link = this._openHost();
      const local = link.connect();
      local.addEventListener("message", (ev) => {
        for (const l of this._listeners) l(ev);
      });
      local.start?.();

      this._role = {
        status: "leader",
        link,
        local,
        followers: new Map(),
        releaseLock,
      };

      this._channel.postMessage(
        encodeWire({ kind: "leader-up", leaderId: this.tabId } satisfies LeaderEnvelope),
      );

      // Flush queued messages from election window.
      while (this._outboundQueue.length > 0) {
        this.dispatchOutbound(this._outboundQueue.shift()!);
      }

      // If promoted after a previous leader closed, re-initialize & reconnect seamlessly!
      if (wasFollower) {
        if (this._lastConfigMsg) local.postMessage(this._lastConfigMsg);
        if (this._lastInitMsg) local.postMessage(this._lastInitMsg);
        if (this._lastConnectMsg) local.postMessage(this._lastConnectMsg);
        const replaced = encodeWire({ type: "hostReplaced" } satisfies SharedHostMessage);
        for (const l of this._listeners) l({ data: replaced });
        const recon = encodeWire({ type: "reconnect" } satisfies SharedHostMessage);
        for (const l of this._listeners) l({ data: recon });
      }
    };

    if (!this._locks) {
      promoteToLeader(() => {});
      return;
    }

    const lockName = `syncbase-shared-leader:${this._channelName}`;
    const waitForFailover = () => {
      void this._locks!.request(lockName, async () => {
        if (this._role.status === "closed") return;
        await new Promise<void>((release) => promoteToLeader(release));
      });
    };

    void this._locks.request(lockName, { ifAvailable: true, mode: "exclusive" }, async (lock) => {
      if (this._role.status === "closed") return;
      if (lock) {
        await new Promise<void>((release) => promoteToLeader(release));
      } else {
        this._role = { status: "follower", leaderId: "active" };
        while (this._outboundQueue.length > 0) {
          this.dispatchOutbound(this._outboundQueue.shift()!);
        }
        waitForFailover();
      }
    });
  }

  private dispatchOutbound(data: unknown): void {
    const bytes = data instanceof Uint8Array ? data : encodeWire(data);
    if (this._role.status === "leader") {
      this._role.local.postMessage(bytes);
    } else if (this._role.status === "follower") {
      this._channel.postMessage(
        encodeWire({
          kind: "tab-to-leader",
          tabId: this.tabId,
          payload: bytes,
        } satisfies LeaderEnvelope),
      );
    }
  }

  private handleEnvelope(env: LeaderEnvelope): void {
    if (env.kind === "leader-up") {
      if (this._role.status === "follower") {
        this._role = { status: "follower", leaderId: env.leaderId };
        if (this._lastConfigMsg) this.dispatchOutbound(this._lastConfigMsg);
        if (this._lastInitMsg) this.dispatchOutbound(this._lastInitMsg);
        if (this._lastConnectMsg) this.dispatchOutbound(this._lastConnectMsg);
        const replaced = encodeWire({ type: "hostReplaced" } satisfies SharedHostMessage);
        for (const l of this._listeners) l({ data: replaced });
        const recon = encodeWire({ type: "reconnect" } satisfies SharedHostMessage);
        for (const l of this._listeners) l({ data: recon });
      }
      return;
    }

    if (env.kind === "tab-to-leader") {
      if (this._role.status !== "leader") return;
      const leader = this._role;
      let follower = leader.followers.get(env.tabId);
      if (!follower) {
        follower = leader.link.connect();
        follower.addEventListener("message", (ev) => {
          const payload = ev.data instanceof Uint8Array ? ev.data : encodeWire(ev.data);
          this._channel.postMessage(
            encodeWire({
              kind: "leader-to-tab",
              targetTabId: env.tabId,
              payload,
            } satisfies LeaderEnvelope),
          );
        });
        follower.start?.();
        leader.followers.set(env.tabId, follower);
      }
      follower.postMessage(env.payload);
      const decoded = decodeTabMsg(env.payload);
      if (decoded?.type === "bye") {
        leader.followers.delete(env.tabId);
      }
      return;
    }

    if (env.kind === "leader-to-tab") {
      if (env.targetTabId !== this.tabId) return;
      for (const l of this._listeners) l({ data: env.payload });
    }
  }
}

// ──────────────────── Default Browser Backend Factory ────────────────────

/** A browser worker running the app's worker entry (`serveSyncbaseHost`). */
export interface SyncbaseWorkerLike {
  /** A SharedWorker's port. */
  port?: SharedPortLike;
  /** A dedicated worker. */
  postMessage?(data: unknown, transfer?: unknown[]): void;
  terminate?(): void;
}

export interface BrowserSyncbaseOptions {
  models: ModelClass[];
  /**
   * The app's worker entry, a module that calls `serveSyncbaseHost({ models, commands, ... })`
   * (RFC 0004 section 8.1). Construct it with the URL inline so the bundler emits the worker:
   *
   * ```ts
   * worker: (kind, name) =>
   *   kind === "shared"
   *     ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
   *     : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
   * ```
   *
   * `"shared"` where the browser has SharedWorker (one host for every tab); otherwise the tab
   * elected leader through Web Locks runs a `"dedicated"` one and relays the other tabs to it
   * (section 11). `name` keys the host by database and schema, so a build with other models
   * never talks to a host still running the old ones.
   */
  worker: (kind: "shared" | "dedicated", name: string) => SyncbaseWorkerLike;
  baseUrl: string;
  userId?: string;
  token?: string;
  syncGroups?: string[];
  /** Database & SharedWorker/lock namespace (default: `syncbase-<userId>`). */
  dbName?: string;
  /** Must equal the worker entry's `schemaVersion` (default 1). */
  schemaVersion?: number;
  onUpgradeRequired?: (info: UpgradeRequiredInfo) => void;
  onReject?: SyncedStoreOptions["onReject"];
  maxCachedModels?: number;
  dehydrateAfterMs?: number;
}

/**
 * The browser store (RFC 0004): a `SyncedStore` whose engine host runs in the app's worker,
 * a SharedWorker where the browser has one, else the dedicated worker of the tab elected
 * leader through Web Locks, which the other tabs reach over `BroadcastChannel`. The host owns
 * the engine, the OPFS replica and the one upstream connection; the tab keeps a cache.
 */
export function createBrowserSyncbase(options: BrowserSyncbaseOptions): {
  store: SyncedStore;
  mode: MultiTabMode;
  dispose: () => void;
} {
  if (typeof window === "undefined") {
    throw new Error("createBrowserSyncbase runs in a browser tab; elsewhere use new SyncedStore({ models, host: createInProcessHost(...) })");
  }
  const dbName = options.dbName ?? `syncbase-${options.userId ?? "default"}`;
  const name = `syncbase:${dbName}:${schemaFingerprint(buildSchemaDescriptor(options.models), options.schemaVersion ?? 1)}`;
  let port: SharedPortLike;
  let mode: MultiTabMode;
  let close: () => void;
  if (typeof SharedWorker !== "undefined") {
    const worker = options.worker("shared", name);
    if (!worker.port) throw new Error("createBrowserSyncbase: worker(\"shared\") must return a SharedWorker");
    port = worker.port;
    mode = "shared-worker";
    close = () => {};
  } else {
    const leader = new LeaderElectedPort({
      channelName: name,
      openHost: () => {
        const worker = options.worker("dedicated", name);
        if (!worker.postMessage) throw new Error("createBrowserSyncbase: worker(\"dedicated\") must return a Worker");
        return {
          connect: () => {
            const channel = new MessageChannel();
            worker.postMessage!({ type: ATTACH_PORT_MESSAGE }, [channel.port2]);
            return channel.port1 as unknown as SharedPortLike;
          },
          dispose: () => worker.terminate?.(),
        };
      },
    });
    port = leader;
    mode = leader.role === "follower" ? "follower-tab" : "leader-tab";
    close = () => leader.close();
  }
  const store = new SyncedStore({
    models: options.models,
    host: {
      connect: () => port,
      dbName,
      upstream: true,
      transport: { baseUrl: options.baseUrl, ...(options.token ? { token: options.token } : {}), ...(options.userId ? { userId: options.userId } : {}) },
    },
    ...(options.userId ? { userId: options.userId } : {}),
    ...(options.syncGroups ? { syncGroups: options.syncGroups } : {}),
    ...(options.schemaVersion !== undefined ? { schemaVersion: options.schemaVersion } : {}),
    ...(options.onUpgradeRequired ? { onUpgradeRequired: options.onUpgradeRequired } : {}),
    ...(options.onReject ? { onReject: options.onReject } : {}),
    ...(options.maxCachedModels !== undefined ? { maxCachedModels: options.maxCachedModels } : {}),
    ...(options.dehydrateAfterMs !== undefined ? { dehydrateAfterMs: options.dehydrateAfterMs } : {}),
  });
  const unbindPage = pauseAwarenessWhilePageHidden(store);
  return {
    store,
    mode,
    dispose: () => {
      unbindPage();
      store.dispose();
      close();
    },
  };
}

/** A short hash of the schema and its version: the host's name part (FNV-1a). */
function schemaFingerprint(schema: SchemaDescriptor, version: number): string {
  const text = `${version}:${JSON.stringify(schema)}`;
  let h = 0x811c9dc5;
  for (let i = 0; i < text.length; i++) {
    h ^= text.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h.toString(36);
}

/**
 * A tab that is closed or navigated away says so itself: its browser's other tabs can keep
 * the shared connection open, so the server would not notice. `pageshow` covers a page that
 * comes back from the back/forward cache.
 */
function pauseAwarenessWhilePageHidden(store: SyncedStore): () => void {
  if (typeof window === "undefined" || typeof window.addEventListener !== "function") return () => {};
  const hide = () => store.pauseAwareness();
  const show = () => store.resumeAwareness();
  window.addEventListener("pagehide", hide);
  window.addEventListener("pageshow", show);
  return () => {
    window.removeEventListener("pagehide", hide);
    window.removeEventListener("pageshow", show);
  };
}

function decodeEnvelope(data: unknown): LeaderEnvelope | null {
  if (data instanceof Uint8Array && isSyncbaseBinary(data)) {
    return decodeWire<LeaderEnvelope>(data);
  }
  if (data instanceof ArrayBuffer) {
    const u8 = new Uint8Array(data);
    if (isSyncbaseBinary(u8)) return decodeWire<LeaderEnvelope>(u8);
  }
  return null;
}

function decodeTabMsg(data: unknown): SharedTabMessage | null {
  if (data instanceof Uint8Array && isSyncbaseBinary(data)) {
    return decodeWire<SharedTabMessage>(data);
  }
  if (data instanceof ArrayBuffer) {
    const u8 = new Uint8Array(data);
    if (isSyncbaseBinary(u8)) return decodeWire<SharedTabMessage>(u8);
  }
  return null;
}

function decodeHostMsg(data: unknown): SharedHostMessage | null {
  if (data instanceof Uint8Array && isSyncbaseBinary(data)) {
    return decodeWire<SharedHostMessage>(data);
  }
  if (data instanceof ArrayBuffer) {
    const u8 = new Uint8Array(data);
    if (isSyncbaseBinary(u8)) return decodeWire<SharedHostMessage>(u8);
  }
  if (data && typeof data === "object" && "type" in data) {
    return data as SharedHostMessage;
  }
  return null;
}
