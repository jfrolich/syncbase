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

import type { ModelClass } from "./decorators.ts";
import type { CommandDefinition } from "./command.ts";
import { type SchemaLockfileLike, hostCompatKey, resolveSchema } from "./schema.ts";
import type { HostSyncStatus } from "./host-sync.ts";
type StreamMessage = Extract<SharedHostMessage, { type: "streamRelay" | "clearStream" }>;
import type {
  BroadcastChannelLike,
  HostEngineRequest,
  HostSyncRequest,
  RemoteMethod,
  SharedHostMessage,
  SharedPortLike,
  SharedTabMessage,
  WebLocksLike,
} from "./shared-syncbase-host.ts";
import { HOST_PROTOCOL } from "./shared-syncbase-host.ts";
import type { HostAddress } from "./opfs-worker.ts";
import { SyncedStore, type SyncedStoreOptions } from "./store.ts";
import { ATTACH_PORT_MESSAGE } from "./host.ts";
import { type AuthToken, type ConnectionState, RemoteQueryError, UpgradeRequiredError, type UpgradeRequiredInfo } from "./transport.ts";
import type { AwarenessFrame, CrdtRelayFrame, QuerySpec, SchemaDescriptor } from "./types.ts";
import { decodeWire, encodeWire, isSyncbaseBinary } from "./wire.ts";

export type MultiTabMode = "shared-worker" | "leader-tab" | "follower-tab" | "direct";

export interface SharedPortClientOptions {
  port: SharedPortLike;
  /** The upstream the host opens when it has none yet (sent once, as `configure`). */
  baseUrl?: string;
  token?: AuthToken;
  userId?: string;
  binary?: boolean;
  autoReconnect?: boolean;
}

/**
 * A tab's end of its port to the engine host, next to the live queries (`LiveHostClient`) on
 * the same port: engine requests, requests to the host's sync loop, server queries over the
 * host's upstream, presence, and what the host pushes (connection state, sync status, presence,
 * CRDT relays, upgrade notices).
 */
export class SharedPortClient {
  private readonly _hostReplacedListeners = new Set<() => void>();
  private _port: SharedPortLike;
  private readonly _config?: {
    baseUrl: string;
    token?: AuthToken;
    userId?: string;
    binary?: boolean;
    autoReconnect?: boolean;
  };
  private _configured: Promise<void> | null = null;
  private _nextRpcId = 1;
  private readonly _pending = new Map<number, { resolve: (v: any) => void; reject: (e: Error) => void }>();
  private readonly _awarenessListeners = new Set<(f: AwarenessFrame) => void>();
  private readonly _crdtRelayListeners = new Set<(f: CrdtRelayFrame) => void>();
  private readonly _connListeners = new Set<(s: ConnectionState) => void>();
  private readonly _upgradeListeners = new Set<(i: UpgradeRequiredInfo) => void>();
  private readonly _syncStatusListeners = new Set<(s: HostSyncStatus) => void>();
  private readonly _streams = new Set<(message: StreamMessage) => void>();
  onStream(listener: (message: StreamMessage) => void) { return listen(this._streams, listener); }
  private readonly _onMessage: (ev: { data: unknown }) => void;

  /**
   * Called before this client posts a message: the tab's live client sends what it queued
   * first (`LiveHostClient.flush`), so messages reach the host in the order they were made.
   */
  beforePost: (() => void) | null = null;

  private post(data: unknown): void {
    this.beforePost?.();
    this._port.postMessage(data);
  }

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
    this._onMessage = (ev) => {
      const msg = decodeHostMsg(ev.data);
      if (msg) this.handleHostMessage(msg);
    };
    this._port.addEventListener("message", this._onMessage);
    this._port.start?.();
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
    // Another host: it has not heard where the server is.
    this._configured = null;
    this.failPending("host replaced");
  }

  /** The port this client talks on (live messages share it). */
  get port(): SharedPortLike {
    return this._port;
  }

  /** One engine request to the host: its result, or the host's error. */
  request(req: HostEngineRequest): Promise<unknown> {
    return this.rpc({ type: "engine", rpcId: 0, req });
  }

  /** A request to the host's sync loop (RFC 0004 section 8.1): its answer, or the host's error. */
  sync(req: HostSyncRequest): Promise<unknown> {
    // Posted at once when there is nothing to configure: it keeps its place among the tab's
    // messages (a `connect` before the live queries mounted right after it).
    if (!this._config) return this.rpc({ type: "sync", rpcId: 0, req });
    return this.ensureConfigured().then(() => this.rpc({ type: "sync", rpcId: 0, req }));
  }

  /** A server-side query over the host's upstream (`SyncedStore.remoteQuery` and friends). */
  async remote(method: RemoteMethod, spec: QuerySpec, opts: { schemaVersion?: number; analyze?: boolean } = {}): Promise<unknown> {
    await this.ensureConfigured();
    return this.rpc({
      type: "remote",
      rpcId: 0,
      method,
      spec,
      ...(opts.schemaVersion !== undefined ? { schemaVersion: opts.schemaVersion } : {}),
      ...(opts.analyze !== undefined ? { analyze: opts.analyze } : {}),
    });
  }

  /** The partial slices this tab watches (subscription hashes), for the host's upstream. */
  async updateSubscriptions(subscriptions: number[]): Promise<void> {
    await this.ensureConfigured();
    await this.rpc({ type: "subscribe", rpcId: 0, subscriptions });
  }

  sendAwareness(frame: AwarenessFrame): void {
    this.post(encodeWire({ type: "awareness", frame } satisfies SharedTabMessage));
  }

  onAwareness(listener: (frame: AwarenessFrame) => void): () => void {
    return listen(this._awarenessListeners, listener);
  }

  onCrdtRelay(listener: (frame: CrdtRelayFrame) => void): () => void {
    return listen(this._crdtRelayListeners, listener);
  }

  /** The host's upstream connection state. */
  onConnectionState(listener: (state: ConnectionState) => void): () => void {
    return listen(this._connListeners, listener);
  }

  onUpgradeRequired(listener: (info: UpgradeRequiredInfo) => void): () => void {
    return listen(this._upgradeListeners, listener);
  }

  /** The host's sync status, pushed on change. */
  onSyncStatus(listener: (status: HostSyncStatus) => void): () => void {
    return listen(this._syncStatusListeners, listener);
  }

  /** This tab goes offline; the host closes its upstream once no tab is connected. */
  goOffline(): void {
    this.post(encodeWire({ type: "offline" } satisfies SharedTabMessage));
  }

  /** The host behind the port was replaced (leader failover): live tabs rebind. */
  onHostReplaced(listener: () => void): () => void {
    return listen(this._hostReplacedListeners, listener);
  }

  disconnect(): void {
    try {
      this.post(encodeWire({ type: "bye" } satisfies SharedTabMessage));
    } catch {}
    this._port.removeEventListener?.("message", this._onMessage);
    try {
      this._port.close?.();
    } catch {}
    this.failPending("SharedPortClient disconnected");
  }

  private failPending(reason: string): void {
    for (const p of this._pending.values()) p.reject(new Error(reason));
    this._pending.clear();
  }

  private async ensureConfigured(): Promise<void> {
    if (!this._config) return;
    if (!this._configured) {
      const cfg = this._config;
      this._configured = this.rpc({
        type: "configure",
        rpcId: 0,
        baseUrl: cfg.baseUrl,
        ...(typeof cfg.token === "function" ? { renewsToken: true } : { token: cfg.token }),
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

  private rpc(msg: Extract<SharedTabMessage, { rpcId: number }>): Promise<unknown> {
    const rpcId = this._nextRpcId++;
    return new Promise((resolve, reject) => {
      this._pending.set(rpcId, { resolve, reject });
      this.post(encodeWire({ ...msg, rpcId }));
    });
  }

  private handleHostMessage(msg: SharedHostMessage): void {
    switch (msg.type) {
      case "rpcResult": {
        const pending = this._pending.get(msg.rpcId);
        if (!pending) return;
        this._pending.delete(msg.rpcId);
        if (msg.ok) pending.resolve(msg.result);
        else if (msg.upgradeRequired) pending.reject(new UpgradeRequiredError(msg.upgradeRequired));
        else if (msg.remoteQueryStatus !== undefined) pending.reject(new RemoteQueryError(msg.error, msg.remoteQueryStatus));
        else pending.reject(new Error(msg.error));
        break;
      }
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
      case "streamRelay":
      case "clearStream":
        for (const l of this._streams) l(msg);
        break;
      case "hostReplaced":
        for (const l of this._hostReplacedListeners) l();
        break;
      case "upgradeRequired":
        for (const l of this._upgradeListeners) l(msg.info);
        break;
      case "tokenRequest": {
        const ask = this._config?.token;
        if (typeof ask !== "function") return;
        const answer = (reply: { token: string } | { error: string }) =>
          this.post(encodeWire({ type: "token", id: msg.id, ...reply } satisfies SharedTabMessage));
        void Promise.resolve().then(ask).then((token) => answer({ token }), (err: unknown) => answer({ error: String(err) }));
        break;
      }
    }
  }
}

function listen<T>(set: Set<T>, listener: T): () => void {
  set.add(listener);
  return () => set.delete(listener);
}

// ──────────────────── Web-Locks Leader Election + BroadcastChannel Fallback ────────────────────

type LeaderEnvelope =
  | { kind: "leader-up"; leaderId: string }
  | { kind: "tab-to-leader"; tabId: string; payload: Uint8Array }
  | { kind: "leader-to-tab"; targetTabId: string; payload: Uint8Array };

/** The leader tab's way to reach its host: a port per tab it serves. */
export interface LeaderHostLink {
  connect(): SharedPortLike;
  dispose(): void;
}

export interface LeaderElectedPortOptions {
  channelName: string;
  /**
   * The host the leader runs: the app's worker entry in a dedicated worker
   * (`createBrowserSyncbase`), or an in-process host in tests.
   */
  openHost: () => LeaderHostLink;
  createChannel?: (name: string) => BroadcastChannelLike;
  locks?: WebLocksLike;
}

/**
 * Virtual `SharedPortLike` backed by **Web Locks leader election + BroadcastChannel**
 * for browsers without `SharedWorker` (Android Chrome / mobile Safari).
 *
 * The elected leader tab runs the one engine host (the app's worker entry in a dedicated
 * worker: one Rust WASM engine, the OPFS replica and one WebSocket); follower tabs relay their
 * port's messages over `BroadcastChannel`. When the leader tab closes, a waiting follower
 * acquires the Web Lock and opens a new host, which reopens the replica and `pending.sbw1`;
 * every tab's store then opens it again and rebinds (`hostReplaced`).
 */
export class LeaderElectedPort implements SharedPortLike {
  readonly tabId = `tab-${Math.random().toString(36).slice(2, 10)}`;
  private readonly _channelName: string;
  private readonly _openHost: () => LeaderHostLink;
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
  private readonly _onChannelMsg: (ev: { data: unknown }) => void;

  constructor(options: LeaderElectedPortOptions) {
    this._channelName = options.channelName;
    this._openHost = options.openHost;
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
    if (typeof window !== "undefined") window.addEventListener("pagehide", this.onPageHide);
    this.startElection();
  }

  get role(): "electing" | "leader" | "follower" | "closed" {
    return this._role.status;
  }

  postMessage(data: unknown): void {
    const decoded = decodeTabMsg(data);
    if (decoded?.type === "configure") this._lastConfigMsg = data;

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

  // Unlike a MessagePort, a BroadcastChannel does not notify peers when a tab disappears.
  private onPageHide = (event: PageTransitionEvent) => {
    if (event.persisted || this._role.status !== "follower") return;
    this.dispatchOutbound({ type: "bye" } satisfies SharedTabMessage);
    this.close();
  };

  close(): void {
    if (this._role.status === "closed") return;
    if (typeof window !== "undefined") window.removeEventListener("pagehide", this.onPageHide);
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

      // Promoted after the previous leader closed: the new host gets the upstream's
      // configuration, and the tab's store opens the replica again and rebinds (`hostReplaced`).
      if (wasFollower) {
        if (this._lastConfigMsg) local.postMessage(this._lastConfigMsg);
        const replaced = encodeWire({ type: "hostReplaced" } satisfies SharedHostMessage);
        for (const l of this._listeners) l({ data: replaced });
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
        const replaced = encodeWire({ type: "hostReplaced" } satisfies SharedHostMessage);
        for (const l of this._listeners) l({ data: replaced });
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
      // The host's message as a port to it delivers it (the leader tab's): a structured value,
      // not the bytes it crossed the channel as (a tab's live queries read only the former).
      const data = decodeWire(env.payload);
      for (const l of this._listeners) l({ data });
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
  /** The app's `syncbase.lock.json` (`SyncedStoreOptions.lockfile`); give the worker entry the same one. */
  lockfile?: SchemaLockfileLike;
  /**
   * Optional command definitions when no `lockfile` is passed, so the compatibility check
   * across worker handovers includes command names. With a `lockfile`, command names are read
   * from `lockfile.ir.commands` automatically.
   */
  commands?: ReadonlyArray<CommandDefinition<any>> | Readonly<Record<string, CommandDefinition<any>>>;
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
  token?: AuthToken;
  syncGroups?: string[];
  /** Database & SharedWorker/lock namespace (default: `syncbase-<userId>`). */
  dbName?: string;
  /** Must equal the worker entry's `schemaVersion` (default: the lockfile's, else 1). */
  schemaVersion?: number;
  onUpgradeRequired?: (info: UpgradeRequiredInfo) => void;
  /**
   * The app was opened or reloaded in another tab on another build (after a deploy), and this
   * tab's host handed the local database to that build's host: one host opens it at a time.
   * A tab whose build has the same schema and host protocol (`HOST_PROTOCOL`) connects to that
   * host and keeps running; this is not called. It is called for a tab that cannot talk to that
   * host. Default: reload the page, which loads the new build. The tab's writes are in the
   * database. Give a function to ask the user first; the store answers nothing until the page
   * is reloaded.
   */
  onDatabaseHandedOver?: () => void;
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
  const { schema, schemaVersion } = resolveSchema(options);
  const commandNames = options.commands
    ? (Array.isArray(options.commands) ? options.commands : Object.values(options.commands)).map((c) => c.name)
    : options.lockfile?.ir.commands?.map((c) => c.name) ?? [];
  const compat = hostCompatKey({ schemaVersion, schema, protocol: HOST_PROTOCOL, commands: commandNames });
  const name = `syncbase:${dbName}:${compat}`;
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
  const outdated = options.onDatabaseHandedOver ?? reloadForNewBuild;
  // The host of another build has the local database now. Its worker speaks to this tab as the
  // tab's own did when the compatibility key (schema + protocol + command names) and protocol
  // match: the tab connects to it and goes on, with its views on screen.
  const follow = (to: HostAddress | null) => {
    if (!canRebindToHost(mode, name, compat, to)) return outdated();
    try {
      const next = new SharedWorker(to!.url, { name: to!.name, type: to!.module ? "module" : "classic" });
      next.addEventListener("error", outdated);
      store._rebindHost(next.port as unknown as SharedPortLike);
    } catch {
      outdated();
    }
  };
  const store = new SyncedStore({
    models: options.models,
    ...(options.lockfile ? { lockfile: options.lockfile } : {}),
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
    onDatabaseHandedOver: follow,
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

/**
 * Whether a tab with `(mode, name, compat)` can rebind live to `to` without reloading.
 * Requires a SharedWorker host with the same worker name, matching `HOST_PROTOCOL`, and (when
 * reported by the target host) matching `compat` key (schema + protocol + command names).
 */
export function canRebindToHost(mode: MultiTabMode, name: string, compat: string, to: HostAddress | null): boolean {
  if (mode !== "shared-worker" || !to || to.name !== name || to.protocol !== HOST_PROTOCOL) return false;
  if (to.compat !== undefined && to.compat !== compat) return false;
  return true;
}

/**
 * Reload the page for the build that took the local database, for a tab that cannot talk to
 * that build's host. Not twice within ten seconds: two tabs that keep loading different builds
 * (a cached page) would reload each other forever.
 */
function reloadForNewBuild(): void {
  const key = "syncbase:reloaded-for-new-build";
  const last = Number(window.sessionStorage?.getItem(key) ?? 0);
  if (Date.now() - last < 10_000) {
    console.warn("syncbase: another build of this app took the local database again; reload this tab to continue");
    return;
  }
  window.sessionStorage?.setItem(key, String(Date.now()));
  window.location.reload();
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
