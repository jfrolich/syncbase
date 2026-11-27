import type {
  AwarenessFrame,
  CommittedEvent,
  MutationOp,
  PendingMutation,
  RowKey,
  RowState,
  ServerBatch,
} from "./types.ts";

export type ConnectionState = "disconnected" | "connecting" | "connected";

export interface PartialLoadResult {
  rows: Array<{ key: RowKey; row: RowState }>;
  firstSeq: number;
}

export interface BootstrapResult {
  rows: Array<{ key: RowKey; row: RowState }>;
  headSeq: number;
}

/**
 * Pluggable network transport between `SyncedStore` and the server runtime
 * (Cloudflare Fan-out DO + R2/Edge Worker, or in-memory test hub).
 */
export interface SyncTransport {
  connect(params: {
    clientId: string;
    userId: string;
    syncGroups: string[];
    lastSeq: number;
    subscriptions: number[];
  }): Promise<void>;
  disconnect(): void;
  sendMutations(mutations: PendingMutation[]): Promise<void>;
  updateSubscriptions(subscriptions: number[]): Promise<void>;
  fetchBootstrap(syncGroups: string[]): Promise<BootstrapResult>;
  fetchPartial(params: {
    model: string;
    indexName: string;
    keyValue: string;
    syncGroups: string[];
  }): Promise<PartialLoadResult>;
  sendAwareness(frame: AwarenessFrame): void;
  onServerBatch(listener: (batch: ServerBatch) => void): () => void;
  onAwareness(listener: (frame: AwarenessFrame) => void): () => void;
  onConnectionState?(listener: (state: ConnectionState) => void): () => void;
}

/**
 * Browser/Edge WebSocket + HTTP R2/Cache transport talking to `@syncbase/cf`.
 */
export class WebSocketSyncTransport implements SyncTransport {
  private readonly _baseUrl: string;
  private readonly _token?: string;
  private readonly _userId?: string;
  private _ws: WebSocket | null = null;
  private readonly _batchListeners = new Set<(batch: ServerBatch) => void>();
  private readonly _awarenessListeners = new Set<(frame: AwarenessFrame) => void>();
  private readonly _connListeners = new Set<(state: ConnectionState) => void>();

  constructor(options: { baseUrl: string; token?: string; userId?: string }) {
    this._baseUrl = options.baseUrl.replace(/\/+$/, "");
    this._token = options.token;
    this._userId = options.userId;
  }

  async connect(params: {
    clientId: string;
    userId: string;
    syncGroups: string[];
    lastSeq: number;
    subscriptions: number[];
  }): Promise<void> {
    this.emitConn("connecting");
    const wsUrl = this._baseUrl.replace(/^http/, "ws") + "/sync/ws";
    const url = new URL(wsUrl);
    url.searchParams.set("clientId", params.clientId);
    url.searchParams.set("lastSeq", String(params.lastSeq));
    if (this._userId || params.userId) {
      url.searchParams.set("user", this._userId ?? params.userId);
    }
    if (this._token) {
      url.searchParams.set("token", this._token);
    }

    await new Promise<void>((resolve, reject) => {
      const ws = new WebSocket(url.toString());
      this._ws = ws;
      ws.onopen = () => {
        ws.send(
          JSON.stringify({
            type: "hello",
            clientId: params.clientId,
            userId: params.userId,
            syncGroups: params.syncGroups,
            lastSeq: params.lastSeq,
            subscriptions: params.subscriptions,
          }),
        );
        this.emitConn("connected");
        resolve();
      };
      ws.onerror = (err) => {
        this.emitConn("disconnected");
        reject(err);
      };
      ws.onclose = () => {
        this.emitConn("disconnected");
      };
      ws.onmessage = (ev) => {
        const msg = JSON.parse(String(ev.data), reviveBytes) as
          | { type: "delta"; batch: ServerBatch }
          | { type: "awareness"; frame: AwarenessFrame & { payload: number[] | Uint8Array } };
        if (msg.type === "delta") {
          const normalized: ServerBatch = {
            ...msg.batch,
            events: msg.batch.events.map((e) => ({
              ...e,
              op: normalizeOpBytes(e.op),
            })),
          };
          for (const l of this._batchListeners) l(normalized);
        } else if (msg.type === "awareness") {
          const frame: AwarenessFrame = {
            ...msg.frame,
            payload:
              msg.frame.payload instanceof Uint8Array
                ? msg.frame.payload
                : new Uint8Array(msg.frame.payload),
          };
          for (const l of this._awarenessListeners) l(frame);
        }
      };
    });
  }

  disconnect(): void {
    this._ws?.close();
    this._ws = null;
  }

  async sendMutations(mutations: PendingMutation[]): Promise<void> {
    if (!this._ws || this._ws.readyState !== WebSocket.OPEN) return;
    this._ws.send(JSON.stringify({ type: "mutate", mutations: serializeMutations(mutations) }));
  }

  async updateSubscriptions(subscriptions: number[]): Promise<void> {
    if (!this._ws || this._ws.readyState !== WebSocket.OPEN) return;
    this._ws.send(JSON.stringify({ type: "subscribe", subscriptions }));
  }

  async fetchBootstrap(syncGroups: string[]): Promise<BootstrapResult> {
    const res = await fetch(
      `${this._baseUrl}/sync/bootstrap?syncGroups=${encodeURIComponent(syncGroups.join(","))}`,
      { headers: this.authHeaders() },
    );
    if (!res.ok) throw new Error(`Bootstrap failed (${res.status})`);
    return JSON.parse(await res.text(), reviveBytes) as BootstrapResult;
  }

  async fetchPartial(params: {
    model: string;
    indexName: string;
    keyValue: string;
    syncGroups: string[];
  }): Promise<PartialLoadResult> {
    const qs = new URLSearchParams({
      model: params.model,
      index: params.indexName,
      value: params.keyValue,
      syncGroups: params.syncGroups.join(","),
    });
    const res = await fetch(`${this._baseUrl}/sync/partial?${qs.toString()}`, {
      headers: this.authHeaders(),
    });
    if (!res.ok) throw new Error(`Partial load failed (${res.status})`);
    return JSON.parse(await res.text(), reviveBytes) as PartialLoadResult;
  }

  sendAwareness(frame: AwarenessFrame): void {
    if (!this._ws || this._ws.readyState !== WebSocket.OPEN) return;
    this._ws.send(
      JSON.stringify({
        type: "awareness",
        frame: { ...frame, payload: Array.from(frame.payload) },
      }),
    );
  }

  onServerBatch(listener: (batch: ServerBatch) => void): () => void {
    this._batchListeners.add(listener);
    return () => this._batchListeners.delete(listener);
  }

  onAwareness(listener: (frame: AwarenessFrame) => void): () => void {
    this._awarenessListeners.add(listener);
    return () => this._awarenessListeners.delete(listener);
  }

  onConnectionState(listener: (state: ConnectionState) => void): () => void {
    this._connListeners.add(listener);
    return () => this._connListeners.delete(listener);
  }

  private emitConn(state: ConnectionState): void {
    for (const l of this._connListeners) l(state);
  }

  private authHeaders(): Record<string, string> {
    const h: Record<string, string> = {};
    if (this._token) h.authorization = `Bearer ${this._token}`;
    if (this._userId) h["x-user"] = this._userId;
    return h;
  }
}

function reviveBytes(_key: string, value: unknown): unknown {
  if (
    value &&
    typeof value === "object" &&
    "__u8" in value &&
    Array.isArray((value as { __u8: unknown }).__u8)
  ) {
    return new Uint8Array((value as { __u8: number[] }).__u8);
  }
  return value;
}

function normalizeOpBytes(op: MutationOp): MutationOp {
  if (op.op === "crdtUpdate" && !(op.update instanceof Uint8Array)) {
    return { ...op, update: new Uint8Array(op.update as unknown as number[]) };
  }
  if (op.op === "crdtCheckpoint" && !(op.checkpoint instanceof Uint8Array)) {
    return { ...op, checkpoint: new Uint8Array(op.checkpoint as unknown as number[]) };
  }
  return op;
}

function serializeMutations(mutations: PendingMutation[]): unknown[] {
  return mutations.map((m) => {
    if (m.op.op === "crdtUpdate") {
      return {
        ...m,
        op: { ...m.op, update: Array.from(m.op.update) },
      };
    }
    return m;
  });
}

/**
 * In-memory hub connecting multiple `SyncedStore` clients for deterministic
 * multi-client, offline/reconnect, CRDT, and Suspense tests.
 */
export interface InMemoryServerBackend {
  submitMutations(
    userId: string,
    syncGroups: string[],
    mutations: PendingMutation[],
  ): Promise<ServerBatch>;
  fetchBootstrap(syncGroups: string[]): Promise<BootstrapResult>;
  fetchPartial(params: {
    model: string;
    indexName: string;
    keyValue: string;
    syncGroups: string[];
  }): Promise<PartialLoadResult>;
  fetchDelta(afterSeq: number, syncGroups: string[]): Promise<ServerBatch>;
}

export class InMemorySyncHub {
  private readonly _backend: InMemoryServerBackend;
  private readonly _clients = new Set<InMemorySyncTransport>();

  constructor(backend: InMemoryServerBackend) {
    this._backend = backend;
  }

  createTransport(): InMemorySyncTransport {
    const t = new InMemorySyncTransport(this, this._backend);
    this._clients.add(t);
    return t;
  }

  _broadcast(batch: ServerBatch): void {
    for (const client of this._clients) {
      client._deliverBatch(batch);
    }
  }

  _broadcastAwareness(sender: InMemorySyncTransport, frame: AwarenessFrame): void {
    for (const client of this._clients) {
      if (client !== sender) {
        client._deliverAwareness(frame);
      }
    }
  }

  _remove(t: InMemorySyncTransport): void {
    this._clients.delete(t);
  }
}

export class InMemorySyncTransport implements SyncTransport {
  private readonly _hub: InMemorySyncHub;
  private readonly _backend: InMemoryServerBackend;
  private _connected = false;
  private _userId = "";
  private _syncGroups: string[] = [];
  private readonly _batchListeners = new Set<(batch: ServerBatch) => void>();
  private readonly _awarenessListeners = new Set<(frame: AwarenessFrame) => void>();
  private readonly _connListeners = new Set<(state: ConnectionState) => void>();
  /** Optional artificial delay (ms) for testing Suspense and optimistic overlays. */
  public delayMs = 0;

  constructor(hub: InMemorySyncHub, backend: InMemoryServerBackend) {
    this._hub = hub;
    this._backend = backend;
  }

  async connect(params: {
    clientId: string;
    userId: string;
    syncGroups: string[];
    lastSeq: number;
    subscriptions: number[];
  }): Promise<void> {
    this._userId = params.userId;
    this._syncGroups = [...params.syncGroups];
    this._connected = true;
    for (const l of this._connListeners) l("connected");
    const delta = await this._backend.fetchDelta(params.lastSeq, this._syncGroups);
    if (delta.events.length > 0 || delta.headSeq > params.lastSeq) {
      this._deliverBatch(delta);
    }
  }

  disconnect(): void {
    this._connected = false;
    for (const l of this._connListeners) l("disconnected");
  }

  async sendMutations(mutations: PendingMutation[]): Promise<void> {
    if (!this._connected) return;
    if (this.delayMs > 0) await sleep(this.delayMs);
    const result = await this._backend.submitMutations(
      this._userId,
      this._syncGroups,
      mutations,
    );
    if (result.events.length > 0) {
      this._hub._broadcast({
        events: result.events,
        rejected: [],
        headSeq: result.headSeq,
      });
    }
    if (result.rejected.length > 0) {
      this._deliverBatch({
        events: [],
        rejected: result.rejected,
        headSeq: result.headSeq,
      });
    }
  }

  async updateSubscriptions(_subscriptions: number[]): Promise<void> {
    // Subscription filtering handled by server/FanoutDO.
  }

  async fetchBootstrap(syncGroups: string[]): Promise<BootstrapResult> {
    if (this.delayMs > 0) await sleep(this.delayMs);
    return this._backend.fetchBootstrap(syncGroups);
  }

  async fetchPartial(params: {
    model: string;
    indexName: string;
    keyValue: string;
    syncGroups: string[];
  }): Promise<PartialLoadResult> {
    if (this.delayMs > 0) await sleep(this.delayMs);
    return this._backend.fetchPartial(params);
  }

  sendAwareness(frame: AwarenessFrame): void {
    if (!this._connected) return;
    this._hub._broadcastAwareness(this, frame);
  }

  onServerBatch(listener: (batch: ServerBatch) => void): () => void {
    this._batchListeners.add(listener);
    return () => this._batchListeners.delete(listener);
  }

  onAwareness(listener: (frame: AwarenessFrame) => void): () => void {
    this._awarenessListeners.add(listener);
    return () => this._awarenessListeners.delete(listener);
  }

  onConnectionState(listener: (state: ConnectionState) => void): () => void {
    this._connListeners.add(listener);
    return () => this._connListeners.delete(listener);
  }

  _deliverBatch(batch: ServerBatch): void {
    if (!this._connected) return;
    const allowed = new Set(this._syncGroups);
    const filteredEvents: CommittedEvent[] = batch.events.filter((ev) => {
      const groups = extractOpSyncGroups(ev.op);
      if (groups.length === 0) return true;
      return groups.some((g) => allowed.has(g));
    });
    const delivered: ServerBatch = {
      events: filteredEvents,
      rejected: batch.rejected,
      headSeq: batch.headSeq,
    };
    for (const l of this._batchListeners) l(delivered);
  }

  _deliverAwareness(frame: AwarenessFrame): void {
    if (!this._connected) return;
    for (const l of this._awarenessListeners) l(frame);
  }
}

function extractOpSyncGroups(op: MutationOp): string[] {
  if ("syncGroups" in op && Array.isArray(op.syncGroups)) {
    return op.syncGroups;
  }
  return [];
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
