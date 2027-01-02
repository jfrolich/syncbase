import { notTaken, passing, retried, retryAfterMs, retryDelay } from "./retry.ts";
import type {
  AggregateResult,
  ExplainReport,
  QueryResult,
  QuerySpec,
} from "./query-types.ts";
import type {
  AwarenessFrame,
  CommittedEvent,
  CrdtRelayFrame,
  MutationOp,
  PartitionCursorMap,
  PendingMutation,
  RowKey,
  RowState,
  ServerBatch,
  StreamRelayFrame,
} from "./types.ts";
import {
  SYNCBASE_BINARY_MIME,
  SYNCBASE_BINARY_STREAM_ACCEPT,
  decodeWire,
  encodeWire,
  isSyncbaseBinary,
} from "./wire.ts";

/** Subscription hashes a `/sync/delta` URL carries at most (about 5 KB of them); more go in the body of a `POST`. */
const MAX_URL_SUBSCRIPTIONS = 500;

/** Writes in one `mutate` message: servers reject the ones after the 500th (`maxMutationsPerBatch`). */
const MAX_MESSAGE_MUTATIONS = 500;

export type ConnectionState = "disconnected" | "connecting" | "connected";

/** URLs use commas as separators and the empty string denotes public access. */
export function validSyncGroups(groups: unknown): groups is string[] {
  return Array.isArray(groups) && groups.every(g => typeof g === "string" && g.length > 0 && !g.includes(","));
}

/** The sync groups a client asks for: these, or `"all"` its user may read. */
export type SyncGroups = string[] | "all";

export function checkedSyncGroups<T extends readonly string[] | "all">(groups: T): T {
  if (groups !== "all" && !validSyncGroups(groups)) throw new Error("Sync group names must be non-empty and cannot contain commas");
  return groups;
}

export interface UpgradeRequiredInfo {
  serverSchemaVersion: number;
  minClientSchemaVersion: number;
  reason: string;
}

export class UpgradeRequiredError extends Error {
  readonly info: UpgradeRequiredInfo;
  constructor(info: UpgradeRequiredInfo) {
    super(info.reason);
    this.name = "UpgradeRequiredError";
    this.info = info;
  }
}

/** HTTP 400 from a remote declarative query (invalid spec, limits, unknown model, bad cursor). */
export class RemoteQueryError extends Error {
  readonly status: number;
  constructor(message: string, status = 400) {
    super(message);
    this.name = "RemoteQueryError";
    this.status = status;
  }
}

/** What names `groups` to a server, which gives every group the user has to a request without it. */
function askedGroups(groups: SyncGroups | undefined): { syncGroups?: string[] } {
  return groups === undefined || checkedSyncGroups(groups) === "all" ? {} : { syncGroups: groups as string[] };
}

function groupsParam(groups: SyncGroups): { syncGroups?: string } {
  const { syncGroups } = askedGroups(groups);
  return syncGroups ? { syncGroups: syncGroups.join(",") } : {};
}

/** What every remote query answers besides its result: the server's head, and the sync groups it read. */
export interface AnswerHead {
  headSeq: number;
  partitionSeqs?: PartitionCursorMap;
  syncGroups?: string[];
}

export interface PartialLoadRequest {
  model: string;
  indexName: string;
  keyValue: string;
  syncGroups: SyncGroups;
  schemaVersion?: number;
}

export interface PartialLoadResult {
  rows: Array<{ key: RowKey; row: RowState }>;
  firstSeq: number;
  /** The sync groups the rows are of. */
  syncGroups?: string[];
  partitionSeqs?: PartitionCursorMap;
  schemaVersion?: number;
}

export interface BootstrapResult {
  rows: Array<{ key: RowKey; row: RowState }>;
  headSeq: number;
  /**
   * Those of the groups asked for that the rows are of: the ones the user has. With a transport
   * that does not repair on connect, fewer than asked for makes every connect bootstrap again.
   */
  syncGroups?: string[];
  partitionSeqs?: PartitionCursorMap;
  /** Which data the rows are of (`SyncHead.dataIds`). Without it, the first connect loads them again. */
  dataIds?: Record<string, string>;
  schemaVersion?: number;
}

export interface SyncbaseFile {
  id: string;
  name: string;
  contentType: string;
  size: number;
  /** Empty for a private upload. Otherwise readers must hold at least one of these groups. */
  syncGroups: string[];
}

export class FileTransferError extends Error {
  constructor(readonly status: number, message: string, readonly retryAfterMs?: number) {
    super(`${message} (${status})`);
    this.name = "FileTransferError";
  }
}

/**
 * A token, or a function that gets one from the app's backend. The function is called when a
 * connection opens (unless a request just got one) and when the server refuses the token it gave last (HTTP 401).
 */
export type AuthToken = string | (() => string | Promise<string>);

const TOKEN_TIMEOUT_MS = 10_000;

/** @internal */
export class TokenSource {
  private current?: string;
  private asking?: Promise<string>;
  /** A connection opened with `current`: the next one needs a new token. */
  private spent = false;

  constructor(private readonly source?: AuthToken) {
    if (typeof source === "string") this.current = source;
  }

  /** The token for a new connection: a promise when the app must be asked. */
  forConnection(): string | undefined | Promise<string> {
    if (typeof this.source !== "function") return this.current;
    const token = this.current !== undefined && !this.spent ? this.current : this.renew(this.source);
    if (token instanceof Promise) return token.then((t) => { this.spent = true; return t; });
    this.spent = true;
    return token;
  }

  private renew(ask: () => string | Promise<string>): Promise<string> {
    if (this.asking) return this.asking;
    const asking: Promise<string> = new Promise<string>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("token function timed out")), TOKEN_TIMEOUT_MS);
      Promise.resolve().then(ask).then(resolve, reject).finally(() => clearTimeout(timer));
    }).then((token) => {
      if (this.asking === asking) {
        this.spent = false;
        this.current = token;
      }
      return token;
    }).finally(() => { if (this.asking === asking) this.asking = undefined; });
    return this.asking = asking;
  }

  /** The next request asks the function again: another user may have signed in. */
  forget(): void {
    if (typeof this.source === "function") this.current = this.asking = undefined;
  }

  /** `send` with the token, and once more with a new one if the server refuses it. */
  async request(send: (token?: string) => Promise<Response>): Promise<Response> {
    if (typeof this.source !== "function") return send(this.current);
    const token = this.current ?? await this.renew(this.source);
    const res = await send(token);
    if (res.status !== 401) return res;
    const next = this.current && this.current !== token ? this.current : await this.renew(this.source);
    return next === token ? res : send(next);
  }
}

/** @internal */
export function httpAuthHeaders(token?: string, userId?: string): Record<string, string> {
  const headers: Record<string, string> = {};
  if (token) headers.authorization = `Bearer ${token}`;
  if (userId) headers["x-user"] = encodeURIComponent(userId);
  return headers;
}

/** A file larger than this goes in parts. */
const FILE_PART_BYTES = 16 * 1024 * 1024;

/** Parts one file can have: what the address of the request that joins them has room for. */
export const MAX_FILE_PARTS = 256;

function* slices(body: Blob | ArrayBuffer | Uint8Array<ArrayBuffer>, size: number): Generator<{ bytes: Blob; last: boolean }> {
  const whole = body instanceof Blob ? body : new Blob([body]);
  for (let at = 0; at < whole.size; at += size) yield { bytes: whole.slice(at, at + size), last: at + size >= whole.size };
}

/**
 * A stream in pieces of `size` bytes, of which only the last is smaller. Holds one at a time. Fails if there are not `total` bytes.
 * @internal
 */
export async function* streamParts(body: ReadableStream<Uint8Array>, size: number, total?: number): AsyncGenerator<{ bytes: Uint8Array<ArrayBuffer>; last: boolean }> {
  const reader = body.getReader();
  let left = total ?? Infinity, part = new Uint8Array(Math.min(size, left)), at = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value.byteLength > left) throw new Error(`The stream has more than ${total} bytes`);
      for (let from = 0; from < value.byteLength;) {
        // Only now is it sure that a full one is not the last.
        if (at === part.length) {
          yield { bytes: part, last: false };
          part = new Uint8Array(Math.min(size, left));
          at = 0;
        }
        const some = value.subarray(from, from + part.length - at);
        part.set(some, at);
        from += some.byteLength;
        at += some.byteLength;
        left -= some.byteLength;
      }
    }
    if (total !== undefined && left) throw new Error(`The stream has fewer than ${total} bytes`);
    yield { bytes: part.subarray(0, at), last: true };
  } finally {
    await reader.cancel().catch(() => {});
  }
}

/** Direct HTTP transfers: only the id or metadata an app saves on a row goes through sync. */
export class SyncbaseFiles {
  private readonly url: string;
  private readonly token: TokenSource;
  /** Whose transfers these are. */
  userId?: string;

  constructor(options: { baseUrl: string; token?: AuthToken; userId?: string }) {
    this.url = `${options.baseUrl.replace(/\/+$/, "")}/sync/files`;
    this.token = new TokenSource(options.token);
    this.userId = options.userId;
  }

  /** Another user may have signed in: the next transfer asks for a token again. */
  forgetToken(): void {
    this.token.forget();
  }

  /**
   * Upload a File, Blob, raw bytes, or a stream. Private to the uploader unless given sync groups.
   * A large one goes in parts, because a proxy such as Cloudflare refuses a large request. A stream is
   * read a part at a time. One without its `size` can have 4 GiB.
   */
  async upload(
    body: Blob | ArrayBuffer | Uint8Array<ArrayBuffer> | ReadableStream<Uint8Array>,
    options: { name?: string; contentType?: string; syncGroups?: readonly string[]; signal?: AbortSignal; size?: number } = {},
  ): Promise<SyncbaseFile> {
    const name = options.name ?? ("name" in body && typeof body.name === "string" ? body.name : "file");
    const params = new URLSearchParams({ name });
    for (const group of checkedSyncGroups(options.syncGroups ?? [])) params.append("syncGroup", group);
    const contentType = options.contentType || (body instanceof Blob && body.type) || "application/octet-stream";
    const { signal } = options;
    const post = async (query: URLSearchParams, body: Blob | ArrayBuffer | Uint8Array<ArrayBuffer> | string) =>
      (await this.request(`?${query}`, { method: "POST", headers: { "content-type": contentType }, body, signal }, notTaken)).json() as Promise<SyncbaseFile>;
    const size = body instanceof ReadableStream ? options.size : body instanceof Blob ? body.size : body.byteLength;
    const partSize = Math.max(FILE_PART_BYTES, Math.ceil((size ?? 0) / MAX_FILE_PARTS));
    if (!(body instanceof ReadableStream) && size! <= partSize) return post(params, body);
    const parts: string[] = [];
    try {
      for await (const { bytes, last } of body instanceof ReadableStream ? streamParts(body, partSize, size) : slices(body, partSize)) {
        if (last && !parts.length) return await post(params, bytes);
        if (parts.length === MAX_FILE_PARTS) throw new Error("This stream is too long to upload without its size");
        parts.push((await post(new URLSearchParams({ name }), bytes)).id);
      }
      for (const part of parts) params.append("part", part);
      return await post(params, "");
    } catch (err) {
      // Without the whole they are of no use.
      await Promise.all(parts.map((part) => this.delete(part).catch(() => {})));
      throw err;
    }
  }

  async download(id: string, signal?: AbortSignal): Promise<Blob> {
    const response = await this.request(`/${encodeURIComponent(id)}`, { method: "GET", signal });
    return response.blob();
  }

  /** Anyone with this URL can read the file for 5 minutes by default (1 hour maximum). */
  async signedUrl(id: string, options: { expiresInSeconds?: number; signal?: AbortSignal } = {}): Promise<string> {
    const path = `/${encodeURIComponent(id)}`;
    const query = new URLSearchParams();
    if (options.expiresInSeconds !== undefined) query.set("expiresInSeconds", String(options.expiresInSeconds));
    const response = await this.request(`${path}/sign?${query}`, { method: "POST", signal: options.signal });
    const { link } = await response.json() as { link: string };
    return `${this.url}${path}?link=${encodeURIComponent(link)}`;
  }

  async delete(id: string, signal?: AbortSignal): Promise<void> {
    await this.request(`/${encodeURIComponent(id)}`, { method: "DELETE", signal });
  }

  /** `again`: when a failed one is sent again. An upload that may have arrived is not: it would be there twice. */
  private request(path: string, init: RequestInit, again = passing): Promise<Response> {
    return retried(async () => {
      const res = await this.token.request((token) =>
        fetch(this.url + path, { ...init, headers: { ...httpAuthHeaders(token, this.userId), ...init.headers } }));
      if (res.ok) return res;
      const body = await res.json().catch(() => null) as { error?: string } | null;
      throw new FileTransferError(res.status, body?.error ?? `File ${init.method} failed`, retryAfterMs(res));
    }, again, init.signal);
  }
}

/** A stalled read must release its source's repair queue even if the socket stays open.
 * A delta or point read is small and gets a fixed deadline. The transport ends a snapshot
 * or slice load (`bounded: false`) once its bytes stop arriving. */
export function syncFetchSignal(socket?: AbortSignal, authorization?: AbortSignal, bounded = true): AbortSignal {
  const signals = bounded ? [AbortSignal.timeout(10_000)] : [];
  if (socket) signals.push(socket);
  if (authorization) signals.push(authorization);
  return AbortSignal.any(signals);
}

/** A `fetch` that fails when no bytes arrive for `idleMs`, however long the whole answer takes. */
async function fetchWhileReceiving(url: string, init: RequestInit, idleMs: number): Promise<Response> {
  const until = (signal: AbortSignal) => ({ ...init, signal: init.signal ? AbortSignal.any([init.signal, signal]) : signal });
  // React Native's `fetch` settles once the whole answer is in. It cannot tell slow from stalled.
  if (!("body" in Response.prototype) || typeof TransformStream === "undefined") return fetch(url, until(AbortSignal.timeout(6 * idleMs)));
  const idle = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const received = () => {
    clearTimeout(timer);
    timer = setTimeout(() => idle.abort(new DOMException("The server stopped sending data", "TimeoutError")), idleMs);
  };
  received();
  try {
    const res = await fetch(url, until(idle.signal));
    received();
    const body = res.body?.pipeThrough(new TransformStream<Uint8Array<ArrayBuffer>, Uint8Array<ArrayBuffer>>({
      transform(chunk, out) { received(); out.enqueue(chunk); },
      flush() { clearTimeout(timer); },
    }));
    if (!body) clearTimeout(timer);
    return new Response(body, { status: res.status, headers: res.headers });
  } catch (err) {
    clearTimeout(timer);
    throw err;
  }
}

/**
 * Pluggable network transport between `SyncedStore` and the server runtime
 * (Cloudflare Fan-out DO + R2/Edge Worker, or in-memory test hub).
 */
export interface SyncTransport {
  readonly files?: SyncbaseFiles;
  /** Whose saved data it fills: set by the host before it loads anything. The server refuses the token of another user. */
  userId?: string;
  connect(params: {
    /**
     * Brings the replica up to date. Every connection must run it before live traffic and writes,
     * also one that the transport reopens by itself: it is open once this resolves, and closes when
     * it rejects. `syncGroups`: those of the groups asked for that the user has, as the server says:
     * the rows of the others leave the replica. `target`: the server's head as this connection
     * starts to deliver. The signal lasts until this socket closes or is replaced.
     */
    repair?(syncGroups: string[], target?: import("./types.ts").SyncHead, signal?: AbortSignal): Promise<void>;
    drained?(signal?: AbortSignal): Promise<void>;
    clientId: string;
    userId: string;
    syncGroups: SyncGroups;
    lastSeq: number;
    partitionSeqs?: PartitionCursorMap;
    subscriptions: number[];
    schemaVersion?: number;
  }): Promise<void>;
  disconnect(): void;
  /** Load a snapshot or slices and put them in the replica. The deadline for connecting does not
   * run meanwhile. Loads get no other deadline, so `fetchBootstrap` and `fetchPartial` must fail
   * when the server stops answering. */
  whileLoading?<T>(load: () => Promise<T>): Promise<T>;
  /**
   * Resolve `false` (or reject) only when the connection is gone: the host sends every waiting
   * write again after the next `connect`, not before.
   */
  sendMutations(mutations: PendingMutation[]): Promise<boolean | void>;
  onStreamRelay?(listener: (frame: StreamRelayFrame) => void): () => void;
  onScopeRevoked?(listener: (scopeKey: string, reason: string) => void): () => void;
  /**
   * Replace the connection's subscription set (the complete set: RFC 0004 section 8.9). Resolves
   * once the server filters by it, or once the connection is gone (the next `connect` carries it).
   */
  updateSubscriptions(subscriptions: number[]): Promise<void>;
  /** `partial`: of a scope, without the rows of models with `scope.load: "partial"`. A server from before that sends them all. */
  fetchBootstrap(syncGroups: SyncGroups, schemaVersion?: number, signal?: AbortSignal, partial?: boolean): Promise<BootstrapResult>;
  fetchPartial(params: PartialLoadRequest, signal?: AbortSignal): Promise<PartialLoadResult>;
  /**
   * Optional per-tick batched partial load (`POST /sync/partial-batch`) collapsing
   * N horizontal Suspense reads in the same microtask into a single round trip.
   */
  fetchPartialBatch?(requests: PartialLoadRequest[], signal?: AbortSignal): Promise<PartialLoadResult[]>;
  fetchDelta?(
    lastSeq: number,
    syncGroups: SyncGroups,
    options?: import("./types.ts").DeltaOptions & { schemaVersion?: number; signal?: AbortSignal },
  ): Promise<ServerBatch>;
  /**
   * Run a declarative `QuerySpec` on the server (`POST /sync/query`), over the caller's groups
   * or, with `opts.syncGroups`, the ones of them it names.
   */
  remoteQuery?(
    spec: QuerySpec,
    schemaVersion?: number,
    opts?: { syncGroups?: SyncGroups; signal?: AbortSignal },
  ): Promise<QueryResult & AnswerHead>;
  /** Run a grouped aggregate (`spec.aggregate`) on the server (`POST /sync/aggregate`); `opts` as for `remoteQuery`. */
  remoteAggregate?(
    spec: QuerySpec,
    schemaVersion?: number,
    opts?: { syncGroups?: SyncGroups; signal?: AbortSignal },
  ): Promise<AggregateResult & AnswerHead>;
  /** Server `EXPLAIN` / `EXPLAIN ANALYZE` (`POST /sync/explain`). */
  remoteExplain?(
    spec: QuerySpec,
    opts?: { analyze?: boolean; schemaVersion?: number },
  ): Promise<ExplainReport & { headSeq: number }>;
  sendAwareness(frame: AwarenessFrame): void;
  onServerBatch(listener: (batch: ServerBatch) => void): () => void;
  onAwareness(listener: (frame: AwarenessFrame) => void): () => void;
  onCrdtRelay?(listener: (frame: CrdtRelayFrame) => void): () => void;
  /**
   * Needed by a transport that reopens its connection: the host sends waiting writes again after
   * each `connected`. `reason`: why the server closed the connection, when it said so.
   */
  onConnectionState?(listener: (state: ConnectionState, reason?: string) => void): () => void;
  /** The server confirmed a write on this connection, or it lasted: the next reconnect waits the shortest time again. */
  connectionProven?(): void;
  /** `"all"`: the server ended this connection, and the next one tells what the user still has. */
  onRevoke?(listener: (removedGroups: SyncGroups) => void): () => void;
  onUpgradeRequired?(listener: (info: UpgradeRequiredInfo) => void): () => void;
}

type ConnectParams = Parameters<SyncTransport["connect"]>[0];

/**
 * WebSocket lifecycle of `WebSocketSyncTransport`:
 *
 * ```
 * idle --connect()--> connecting --open--> open
 * connecting|open --close/error--> backoff --timer | online--> connecting
 *                                 (idle when auto-reconnect is off)
 * (with a token function, `authorizing` comes before `connecting`)
 * any --close 4426 | upgrade_required | HTTP 426--> upgradeBlocked
 * any --disconnect()--> idle          any --connect()--> connecting
 * ```
 * `attempt` sets the backoff delay. It counts the sockets in a row that did not open, or closed
 * before the host called `connectionProven`.
 */
type SocketState =
  | { status: "idle" }
  | { status: "authorizing"; cancel(): void }
  | { status: "connecting"; ws: WebSocket; attempt: number; cancel(): void }
  | { status: "open"; ws: WebSocket; attempt: number; cancel(): void }
  | { status: "backoff"; timer: ReturnType<typeof setTimeout>; attempt: number }
  | { status: "upgradeBlocked" };

/**
 * Browser/Edge WebSocket + HTTP R2/Cache transport talking to `@syncbase/cf`.
 *
 * Features:
 * - Compact `SBW1` binary wire framing on WebSockets & HTTP (with transparent JSON fallback)
 * - Automatic exponential-backoff reconnect + browser `online` event recovery
 */
export interface WebSocketSyncTransportOptions {
  baseUrl: string;
  syncPathPrefix?: string;
  token?: AuthToken;
  userId?: string;
  schemaVersion?: number;
  binary?: boolean;
  autoReconnect?: boolean;
  reconnectBaseDelayMs?: number;
  /** From opening a socket to the end of its repair, without snapshot and slice loads (10 seconds).
   * Also the longest silence allowed within a load. */
  handshakeTimeoutMs?: number;
  maxHandshakeBytes?: number;
}

export class SyncHttpError extends Error {
  /** `retryAfterMs`: the wait the server asked for. */
  constructor(readonly status: number, message: string, readonly retryAfterMs?: number) { super(message); }
}

export class WebSocketSyncTransport implements SyncTransport {
  readonly files: SyncbaseFiles;
  private readonly _baseUrl: string;
  private readonly _token: TokenSource;
  private readonly _useBinary: boolean;
  private readonly _autoReconnect: boolean;
  private readonly _reconnectBaseDelayMs: number;
  private readonly handshakeTimeoutMs: number;
  private readonly maxHandshakeBytes: number;
  private _socket: SocketState = { status: "idle" };
  private _schemaVersion = 1;
  /** Set by `connect()`; reused for every reconnect. */
  private _lastConnectParams: ConnectParams | null = null;
  /** `subscribe` frames the server has not answered yet (`ackId` -> resolve). */
  private readonly _subAcks = new Map<number, () => void>();
  private _nextSubAck = 1;
  private _onlineHandler: (() => void) | null = null;
  /** The connecting socket's deadline: `left` is what remained when its clock last started. */
  private _deadline?: { left: number; started: number; timer?: ReturnType<typeof setTimeout>; expire(): void };
  private _loads = 0;

  private readonly _batchListeners = new Set<(batch: ServerBatch) => void>();
  private readonly _awarenessListeners = new Set<(frame: AwarenessFrame) => void>();
  private readonly _crdtRelayListeners = new Set<(frame: CrdtRelayFrame) => void>();
  private readonly _connListeners = new Set<(state: ConnectionState, reason?: string) => void>();
  private readonly _revokeListeners = new Set<(removedGroups: SyncGroups) => void>();
  private readonly _upgradeListeners = new Set<(info: UpgradeRequiredInfo) => void>();

  private readonly streams = new Set<(frame: StreamRelayFrame) => void>();
  private readonly revoked = new Set<(key: string, reason: string) => void>();
  private readonly scopeKey: string;

  onStreamRelay(listener: (frame: StreamRelayFrame) => void) {
    this.streams.add(listener);
    return () => this.streams.delete(listener);
  }

  onScopeRevoked(listener: (key: string, reason: string) => void) {
    this.revoked.add(listener);
    return () => this.revoked.delete(listener);
  }

  private endScope(key: string, reason: string) {
    this.disconnect();
    for (const listener of this.revoked) listener(key, reason);
  }

  constructor(options: WebSocketSyncTransportOptions) {
    this.files = new SyncbaseFiles(options);
    const prefix = options.syncPathPrefix ?? "/sync";
    this._baseUrl = options.baseUrl.replace(/\/+$/, "") + prefix;
    this.scopeKey = decodeURIComponent(prefix.split("/").pop()!);
    this._token = new TokenSource(options.token);
    this._schemaVersion = options.schemaVersion ?? 1;
    this._useBinary = options.binary ?? true;
    this._autoReconnect = options.autoReconnect ?? true;
    this._reconnectBaseDelayMs = options.reconnectBaseDelayMs ?? 250;
    this.handshakeTimeoutMs = options.handshakeTimeoutMs ?? 10_000;
    this.maxHandshakeBytes = options.maxHandshakeBytes ?? 1024 * 1024;
  }

  get userId(): string | undefined {
    return this.files.userId;
  }

  set userId(userId: string | undefined) {
    this.files.userId = userId;
  }

  private runDeadline(): void {
    const d = this._deadline;
    if (!d || this._loads) return;
    d.started = performance.now();
    d.timer = setTimeout(d.expire, d.left);
  }

  async whileLoading<T>(load: () => Promise<T>): Promise<T> {
    const d = this._deadline;
    if (!this._loads++ && d) {
      clearTimeout(d.timer);
      d.left -= performance.now() - d.started;
    }
    try { return await load(); } finally {
      this._loads--;
      this.runDeadline();
    }
  }

  async connect(params: ConnectParams): Promise<void> {
    if (params.schemaVersion !== undefined) {
      this._schemaVersion = params.schemaVersion;
    }
    this._lastConnectParams = {
      ...params,
      syncGroups: checkedSyncGroups(params.syncGroups),
      schemaVersion: this._schemaVersion,
      partitionSeqs: params.partitionSeqs ? { ...params.partitionSeqs } : undefined,
      subscriptions: [...params.subscriptions],
    };
    this.installOnlineListener();
    // A fresh connect supersedes any socket, pending retry or upgrade block.
    this.teardownSocket();
    await this.openSocket(this._lastConnectParams, 0);
  }

  /** Current socket lifecycle state (for diagnostics and tests). */
  get socketStatus(): SocketState["status"] {
    return this._socket.status;
  }

  private installOnlineListener(): void {
    if (this._onlineHandler || typeof window === "undefined") return;
    this._onlineHandler = () => {
      // Only a socket waiting out a backoff retries early; an open or opening
      // socket, a user disconnect or an upgrade block are left alone.
      if (this._socket.status === "backoff") {
        this.scheduleReconnect(50, 0);
      }
    };
    window.addEventListener("online", this._onlineHandler);
  }

  private openSocket(params: ConnectParams, attempt: number): Promise<void> {
    this.emitConn("connecting");
    const token = this._token.forConnection();
    if (!(token instanceof Promise)) return this.openSocketWith(token, params, attempt);
    return new Promise<void>((resolve, reject) => {
      const authorizing: SocketState = { status: "authorizing", cancel: () => reject(new Error("connection cancelled")) };
      this._socket = authorizing;
      token.then(
        (t) => { if (this._socket === authorizing) this.openSocketWith(t, params, attempt).then(resolve, reject); },
        (err) => {
          if (this._socket !== authorizing) return;
          this.socketGone(attempt);
          reject(err);
        },
      );
    });
  }

  private openSocketWith(token: string | undefined, params: ConnectParams, attempt: number): Promise<void> {
    const wsUrl = this._baseUrl.replace(/^http/, "ws") + "/ws";
    const url = new URL(wsUrl);
    const schemaVer = params.schemaVersion ?? this._schemaVersion;
    url.searchParams.set("clientId", params.clientId);
    if (params.syncGroups !== "all") url.searchParams.set("syncGroups", params.syncGroups.join(","));
    url.searchParams.set("lastSeq", String(params.lastSeq));
    url.searchParams.set("schemaVersion", String(schemaVer));
    if (params.partitionSeqs && Object.keys(params.partitionSeqs).length > 0) {
      url.searchParams.set("partitionSeqs", JSON.stringify(params.partitionSeqs));
    }
    const userId = this.userId ?? params.userId;
    if (userId) url.searchParams.set("user", userId);
    if (token) {
      url.searchParams.set("token", token);
    }

    return new Promise<void>((resolve, reject) => {
      let settled = false;
      const socket = new AbortController();
      const settle = (err?: unknown) => {
        // A successful hello settles connect(), but live repairs still belong
        // to this socket, even on a transport-managed reconnect.
        if (err !== undefined) socket.abort();
        if (settled) return;
        settled = true;
        clearTimeout(this._deadline?.timer);
        this._deadline = undefined;
        if (err === undefined) resolve();
        else reject(err);
      };
      const cancel = () => settle(new Error("connection cancelled"));

      let ws: WebSocket;
      try {
        ws = new WebSocket(url.toString());
      } catch (err) {
        this.socketGone(attempt);
        settle(err);
        return;
      }
      ws.binaryType = "arraybuffer";
      this._socket = { status: "connecting", ws, attempt, cancel };
      // Events from a socket that `connect()`, `disconnect()` or an upgrade
      // block already replaced must not touch the current state.
      const isCurrent = () =>
        (this._socket.status === "connecting" || this._socket.status === "open") &&
        this._socket.ws === ws;

      let waiting = !!params.repair;
      let repairing = false;
      let bytes = 0;
      const buffer: MessageEvent[] = [];
      const restart = (reason: string, error: unknown = new Error(reason)) => {
        if (!isCurrent() || settled) return;
        buffer.length = 0;
        settle(error);
        this.settleSubAcks();
        this.socketGone(attempt);
        ws.close(4000, reason);
      };
      this._deadline = { left: this.handshakeTimeoutMs, started: 0, expire: () => restart("hello timeout") };
      this.runDeadline();
      const complete = async (syncGroups: string[], target?: import("./types.ts").SyncHead) => {
        if (repairing || settled) return;
        repairing = true;
        if (params.repair) await params.repair(syncGroups, target, socket.signal);
        do {
          if (!isCurrent() || settled) return;
          for (const frame of buffer) {
            if (!isCurrent() || settled) return;
            this.handleMessage(frame);
          }
          buffer.length = 0;
          if (params.drained) await params.drained(socket.signal);
        } while (buffer.length);
        if (!isCurrent() || settled) return;
        waiting = false;
        this._socket = { status: "open", ws, attempt, cancel };
        this.emitConn("connected");
        settle();
      };
      ws.onopen = () => {
        if (!isCurrent()) return;
        const hello = {
          type: "hello",
          capabilities: ["stream_relay"],
          clientId: params.clientId,
          userId: params.userId,
          ...askedGroups(params.syncGroups),
          lastSeq: params.lastSeq,
          partitionSeqs: params.partitionSeqs,
          subscriptions: params.subscriptions,
          schemaVersion: schemaVer,
        };
        this.sendFrame(ws, hello);
        if (!waiting) void complete([]);
        else {
          // A server that cannot read the head (Syncbase Cloud) answers this without the hello_ack capability.
          this.sendFrame(ws, { type: "subscribe", subscriptions: params.subscriptions, ackId: 0 });
        }
      };

      ws.onerror = (err) => {
        // `onclose` always follows and drives the state change.
        settle(err);
      };

      ws.onclose = (ev) => {
        const why = `WebSocket closed (${ev.code}${ev.reason ? `: ${ev.reason}` : ""})`;
        settle(new Error(why));
        if (!isCurrent()) return;
        this.settleSubAcks();
        if (ev.code === 4403 || ev.code === 4410) {
          this.endScope(this.scopeKey, ev.code === 4410 ? "scope_deleted" : "scope_revoked");
          return;
        }
        if (ev.code === 4426) {
          this.blockForUpgrade();
          return;
        }
        this.socketGone(this._socket.status === "open" ? this._socket.attempt : attempt, ev.reason ? why : undefined);
      };

      ws.onmessage = (ev) => {
        if (!isCurrent()) return;
        if (!waiting) return this.handleMessage(ev);
        const data = ev.data;
        const raw = typeof data === "string" ? new TextEncoder().encode(data) : new Uint8Array(data);
        if (raw.length + bytes > this.maxHandshakeBytes) return restart("hello buffer overflow");
        const msg = isSyncbaseBinary(raw) ? decodeWire<any>(raw) : JSON.parse(new TextDecoder().decode(raw));
        if (msg.type === "hello_ack" || (msg.type === "subscribed" && msg.ackId === 0 && !msg.capabilities?.includes("hello_ack"))) {
          void complete(msg.syncGroups, msg.type === "hello_ack" ? msg : undefined).catch(err => restart("repair failed", err));
        } else if (["subscribed", "upgrade_required", "scope_revoked", "revoke"].includes(msg.type)) this.handleMessage(ev);
        else {
          bytes += raw.length;
          buffer.push(ev);
        }
      };
    });
  }

  private handleMessage(ev: MessageEvent): void {
    let msg:
      | { type: "scope_revoked"; scopeKey: string; reason: string }
      | { type: "streamRelay"; frame: StreamRelayFrame }
      | { type: "delta"; batch: ServerBatch }
      | { type: "awareness"; frame: AwarenessFrame & { payload: number[] | Uint8Array } }
      | { type: "crdtRelay"; frame: CrdtRelayFrame & { update: number[] | Uint8Array } }
      | { type: "revoke"; removedGroups: SyncGroups }
      | { type: "subscribed"; ackId: number }
      | ({ type: "upgrade_required" } & UpgradeRequiredInfo);
    if (ev.data instanceof ArrayBuffer) {
      const u8 = new Uint8Array(ev.data);
      msg = isSyncbaseBinary(u8)
        ? decodeWire(u8)
        : JSON.parse(new TextDecoder().decode(u8), reviveBytes);
    } else if (ev.data instanceof Uint8Array) {
      msg = isSyncbaseBinary(ev.data)
        ? decodeWire(ev.data)
        : JSON.parse(new TextDecoder().decode(ev.data), reviveBytes);
    } else {
      msg = JSON.parse(String(ev.data), reviveBytes);
    }

    if (msg.type === "scope_revoked") return this.endScope(msg.scopeKey, msg.reason);
    if (msg.type === "streamRelay") {
      for (const listener of this.streams) listener(msg.frame);
      return;
    }
    if (msg.type === "subscribed") {
      const done = this._subAcks.get(msg.ackId);
      this._subAcks.delete(msg.ackId);
      done?.();
      return;
    }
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
    } else if (msg.type === "crdtRelay") {
      const frame: CrdtRelayFrame = {
        ...msg.frame,
        update:
          msg.frame.update instanceof Uint8Array
            ? msg.frame.update
            : new Uint8Array(msg.frame.update),
      };
      for (const l of this._crdtRelayListeners) l(frame);
    } else if (msg.type === "revoke" && (msg.removedGroups === "all" || Array.isArray(msg.removedGroups))) {
      for (const l of this._revokeListeners) l(msg.removedGroups);
    } else if (msg.type === "upgrade_required") {
      const info: UpgradeRequiredInfo = {
        serverSchemaVersion: msg.serverSchemaVersion,
        minClientSchemaVersion: msg.minClientSchemaVersion,
        reason: msg.reason,
      };
      this.blockForUpgrade();
      for (const l of this._upgradeListeners) l(info);
    }
  }

  connectionProven(): void {
    if (this._socket.status === "open") this._socket.attempt = 0;
  }

  /** The current socket closed or failed: back off and retry, or go idle. */
  private socketGone(attempt: number, reason?: string): void {
    this.emitConn("disconnected", reason);
    if (this._autoReconnect && this._lastConnectParams) {
      this.scheduleReconnect(retryDelay(attempt, this._reconnectBaseDelayMs, 5_000), attempt + 1);
    } else {
      this._socket = { status: "idle" };
    }
  }

  private scheduleReconnect(delayMs: number, attempt: number): void {
    if (this._socket.status === "backoff") clearTimeout(this._socket.timer);
    const timer = setTimeout(() => {
      if (this._socket.status !== "backoff" || this._socket.timer !== timer) return;
      const params = this._lastConnectParams;
      if (!params) {
        this._socket = { status: "idle" };
        return;
      }
      // Failures land in `onclose`/`socketGone`, which schedules the next retry.
      void this.openSocket(params, attempt).catch(() => {});
    }, delayMs);
    this._socket = { status: "backoff", timer, attempt };
  }

  /** The server requires a newer client schema: stop and never auto-reconnect. */
  private blockForUpgrade(): void {
    const wasLive = ["authorizing", "connecting", "open"].includes(this._socket.status);
    this.teardownSocket();
    this._socket = { status: "upgradeBlocked" };
    if (wasLive) this.emitConn("disconnected");
  }

  /** Drop the current socket or retry timer and return to `idle`. */
  /**
   * The socket went: unanswered `subscribe` frames resolve (the next connection's `hello`
   * carries the set, and its catch-up is not filtered by it).
   */
  private settleSubAcks(): void {
    const pending = [...this._subAcks.values()];
    this._subAcks.clear();
    for (const done of pending) done();
  }

  private teardownSocket(): void {
    this.settleSubAcks();
    const cur = this._socket;
    this._socket = { status: "idle" };
    if (cur.status === "backoff") clearTimeout(cur.timer);
    if (cur.status === "authorizing") cur.cancel();
    if (cur.status === "connecting" || cur.status === "open") {
      cur.cancel();
      cur.ws.close();
    }
  }

  private openWs(): WebSocket | null {
    return this._socket.status === "open" && this._socket.ws.readyState === WebSocket.OPEN
      ? this._socket.ws
      : null;
  }

  private sendFrame(ws: WebSocket, payload: unknown): void {
    if (this._useBinary) {
      ws.send(encodeWire(payload));
    } else {
      ws.send(JSON.stringify(payload));
    }
  }

  disconnect(): void {
    const wasLive = ["authorizing", "connecting", "open"].includes(this._socket.status);
    this.teardownSocket();
    this._token.forget();
    this.files.forgetToken();
    if (this._onlineHandler && typeof window !== "undefined") {
      window.removeEventListener("online", this._onlineHandler);
      this._onlineHandler = null;
    }
    if (wasLive) this.emitConn("disconnected");
  }

  async sendMutations(mutations: PendingMutation[]): Promise<boolean> {
    const ws = this.openWs();
    if (!ws) return false;
    for (let i = 0; i < mutations.length; i += MAX_MESSAGE_MUTATIONS) {
      const part = mutations.slice(i, i + MAX_MESSAGE_MUTATIONS);
      if (this._useBinary) {
        ws.send(encodeWire({ type: "mutate", mutations: part }));
      } else {
        ws.send(JSON.stringify({ type: "mutate", mutations: serializeMutations(part) }));
      }
    }
    return true;
  }

  async updateSubscriptions(subscriptions: number[]): Promise<void> {
    if (this._lastConnectParams) {
      this._lastConnectParams.subscriptions = [...subscriptions];
    }
    const ws = this._socket.status === "connecting" && this._socket.ws.readyState === WebSocket.OPEN ? this._socket.ws : this.openWs();
    if (!ws) return;
    // Resolves once the server has the set: every event fanned out after that is filtered by it
    // (a slice fetched after this misses none of its events).
    const ackId = this._nextSubAck++;
    const acked = new Promise<void>((resolve) => this._subAcks.set(ackId, resolve));
    this.sendFrame(ws, { type: "subscribe", subscriptions, ackId });
    await acked;
  }

  async fetchBootstrap(syncGroups: SyncGroups, schemaVersion?: number, signal?: AbortSignal, partial = false): Promise<BootstrapResult> {
    const url = `${this._baseUrl}/bootstrap?${new URLSearchParams({ ...groupsParam(syncGroups), ...(partial && { partial: "1" }) })}`;
    const res = await this._token.request((token) =>
      fetchWhileReceiving(url, { headers: this.authHeaders(token, schemaVersion), signal }, this.handshakeTimeoutMs));
    signal?.throwIfAborted();
    await this.checkHttpOk(res, "Bootstrap");
    return this.decodeResponse<BootstrapResult>(res);
  }

  async fetchPartial(params: PartialLoadRequest, signal?: AbortSignal): Promise<PartialLoadResult> {
    const qs = new URLSearchParams({
      model: params.model,
      index: params.indexName,
      value: params.keyValue,
      ...groupsParam(params.syncGroups),
    });
    const res = await this._token.request((token) => fetchWhileReceiving(`${this._baseUrl}/partial?${qs.toString()}`, {
      headers: this.authHeaders(token, params.schemaVersion), signal,
    }, this.handshakeTimeoutMs));
    signal?.throwIfAborted();
    await this.checkHttpOk(res, "Partial load");
    return this.decodeResponse<PartialLoadResult>(res);
  }

  async fetchPartialBatch(requests: PartialLoadRequest[], signal?: AbortSignal): Promise<PartialLoadResult[]> {
    if (requests.length === 0) return [];
    if (requests.length === 1) return [await this.fetchPartial(requests[0]!, signal)];
    const schemaVersion = requests[0]!.schemaVersion;
    const payload = {
      requests: requests.map((r) => ({
        model: r.model,
        indexName: r.indexName,
        keyValue: r.keyValue,
        ...askedGroups(r.syncGroups),
      })),
    };
    const res = await this._token.request((token) => fetchWhileReceiving(`${this._baseUrl}/partial-batch`, {
      method: "POST",
      headers: { ...this.authHeaders(token, schemaVersion), "content-type": this._useBinary ? SYNCBASE_BINARY_MIME : "application/json" },
      signal,
      body: this._useBinary ? encodeWire(payload) : JSON.stringify(payload),
    }, this.handshakeTimeoutMs));
    signal?.throwIfAborted();
    if (res.status === 404) {
      // Backwards-compatible fallback when talking to an older server without /sync/partial-batch.
      return Promise.all(requests.map((r) => this.fetchPartial(r, signal)));
    }
    await this.checkHttpOk(res, "Partial batch load");
    const body = await this.decodeResponse<{ results: PartialLoadResult[] }>(res);
    return body.results;
  }

  async fetchDelta(
    lastSeq: number,
    syncGroups: SyncGroups,
    options?: import("./types.ts").DeltaOptions & { schemaVersion?: number; signal?: AbortSignal },
  ): Promise<ServerBatch> {
    const qs = new URLSearchParams({
      lastSeq: String(lastSeq),
      ...groupsParam(syncGroups),
    });
    if (options?.limit) qs.set("limit", String(options.limit));
    // Servers refuse a URL over about 16 KB, so a large set goes in the body.
    const { subscriptions = [] } = options ?? {};
    const body = subscriptions.length > MAX_URL_SUBSCRIPTIONS ? { subscriptions } : undefined;
    if (subscriptions.length && !body) qs.set("subscriptions", subscriptions.join(","));
    if (options?.through) qs.set("through", JSON.stringify({ headSeq: options.through.headSeq, partitionSeqs: options.through.partitionSeqs }));
    if (options?.partitionSeqs) {
      qs.set("partitionSeqs", JSON.stringify(options.partitionSeqs));
    }
    const res = await this._token.request((token) => fetch(`${this._baseUrl}/delta?${qs.toString()}`, {
      ...(body && { method: "POST", body: this._useBinary ? encodeWire(body) : JSON.stringify(body) }),
      headers: { ...this.authHeaders(token, options?.schemaVersion), ...(body && { "Content-Type": this._useBinary ? SYNCBASE_BINARY_MIME : "application/json" }) },
      signal: options?.signal,
    }));
    options?.signal?.throwIfAborted();
    await this.checkHttpOk(res, "Delta catchup");
    const batch = await this.decodeResponse<ServerBatch>(res);
    return {
      ...batch,
      events: batch.events.map((e) => ({ ...e, op: normalizeOpBytes(e.op) })),
    };
  }

  async remoteQuery(
    spec: QuerySpec,
    schemaVersion?: number,
    opts?: { syncGroups?: SyncGroups; signal?: AbortSignal },
  ): Promise<QueryResult & AnswerHead> {
    const body = { spec, ...askedGroups(opts?.syncGroups) };
    return this.postDeclarative("/query", body, "Remote query", schemaVersion, opts?.signal);
  }

  async remoteAggregate(
    spec: QuerySpec,
    schemaVersion?: number,
    opts?: { syncGroups?: SyncGroups; signal?: AbortSignal },
  ): Promise<AggregateResult & AnswerHead> {
    const body = { spec, ...askedGroups(opts?.syncGroups) };
    return this.postDeclarative("/aggregate", body, "Remote aggregate", schemaVersion, opts?.signal);
  }

  async remoteExplain(
    spec: QuerySpec,
    opts?: { analyze?: boolean; schemaVersion?: number },
  ): Promise<ExplainReport & { headSeq: number }> {
    return this.postDeclarative(
      "/explain",
      { spec, analyze: opts?.analyze ?? false },
      "Remote explain",
      opts?.schemaVersion,
    );
  }

  private async postDeclarative<T>(
    path: string,
    body: unknown,
    label: string,
    schemaVersion?: number,
    signal?: AbortSignal,
  ): Promise<T> {
    const res = await this._token.request((token) => fetch(`${this._baseUrl}${path}`, {
      signal,
      method: "POST",
      headers: { ...this.authHeaders(token, schemaVersion), "content-type": "application/json" },
      body: JSON.stringify(body),
    }));
    if (res.status === 400) {
      let message = `${label} failed (400)`;
      try {
        const err = await this.decodeResponse<{ error?: string }>(res);
        if (err.error) message = err.error;
      } catch {
        // keep the generic message
      }
      throw new RemoteQueryError(message);
    }
    await this.checkHttpOk(res, label);
    return this.decodeResponse<T>(res);
  }

  sendAwareness(frame: AwarenessFrame): void {
    const ws = this.openWs();
    if (!ws) return;
    if (this._useBinary) {
      ws.send(encodeWire({ type: "awareness", frame }));
    } else {
      ws.send(
        JSON.stringify({
          type: "awareness",
          frame: { ...frame, payload: Array.from(frame.payload) },
        }),
      );
    }
  }

  onServerBatch(listener: (batch: ServerBatch) => void): () => void {
    this._batchListeners.add(listener);
    return () => this._batchListeners.delete(listener);
  }

  onAwareness(listener: (frame: AwarenessFrame) => void): () => void {
    this._awarenessListeners.add(listener);
    return () => this._awarenessListeners.delete(listener);
  }

  onCrdtRelay(listener: (frame: CrdtRelayFrame) => void): () => void {
    this._crdtRelayListeners.add(listener);
    return () => this._crdtRelayListeners.delete(listener);
  }

  onConnectionState(listener: (state: ConnectionState, reason?: string) => void): () => void {
    this._connListeners.add(listener);
    return () => this._connListeners.delete(listener);
  }

  onRevoke(listener: (removedGroups: SyncGroups) => void): () => void {
    this._revokeListeners.add(listener);
    return () => this._revokeListeners.delete(listener);
  }

  onUpgradeRequired(listener: (info: UpgradeRequiredInfo) => void): () => void {
    this._upgradeListeners.add(listener);
    return () => this._upgradeListeners.delete(listener);
  }

  private emitConn(state: ConnectionState, reason?: string): void {
    for (const l of this._connListeners) l(state, reason);
  }

  private async checkHttpOk(res: Response, label: string): Promise<void> {
    if (res.ok) return;
    if (res.status === 426) {
      let body: Partial<UpgradeRequiredInfo> = {};
      try {
        body = await this.decodeResponse<Partial<UpgradeRequiredInfo>>(res);
      } catch {
        // ignore parse failure
      }
      const info: UpgradeRequiredInfo = {
        serverSchemaVersion: body.serverSchemaVersion ?? 0,
        minClientSchemaVersion: body.minClientSchemaVersion ?? 0,
        reason: body.reason ?? `Client schema version is no longer supported`,
      };
      this.blockForUpgrade();
      for (const l of this._upgradeListeners) l(info);
      throw new UpgradeRequiredError(info);
    }
    throw new SyncHttpError(res.status, `${label} failed (${res.status})`, retryAfterMs(res));
  }

  private async decodeResponse<T>(res: Response): Promise<T> {
    const ct = res.headers.get("content-type") ?? "";
    if (ct.includes(SYNCBASE_BINARY_MIME)) {
      return decodeWire<T>(new Uint8Array(await res.arrayBuffer()));
    }
    return JSON.parse(await res.text(), reviveBytes) as T;
  }

  private authHeaders(token?: string, schemaVersion?: number): Record<string, string> {
    const h: Record<string, string> = {
      ...httpAuthHeaders(token, this.userId),
      "x-syncbase-schema-version": String(schemaVersion ?? this._schemaVersion),
    };
    if (this._useBinary) h.accept = `${SYNCBASE_BINARY_STREAM_ACCEPT}, application/json`;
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
  if (op.op === "batch") {
    return { ...op, ops: op.ops.map(normalizeOpBytes) };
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
  fetchBootstrap(syncGroups: SyncGroups): Promise<BootstrapResult>;
  fetchPartial(params: {
    model: string;
    indexName: string;
    keyValue: string;
    syncGroups: SyncGroups;
  }): Promise<PartialLoadResult>;
  fetchPartialBatch?(requests: PartialLoadRequest[]): Promise<PartialLoadResult[]>;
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

  /** Relays like the server does: it sets who the frame is from, and never accepts a client's `gone`. */
  _broadcastAwareness(sender: InMemorySyncTransport, frame: AwarenessFrame): void {
    if (frame.kind === "gone") return;
    const stamped = { ...frame, userId: sender._userId, connectionId: sender._connectionId };
    for (const client of this._clients) {
      if (client !== sender) {
        client._deliverAwareness(stamped);
      }
    }
  }

  _connectionClosed(closed: InMemorySyncTransport): void {
    const gone: AwarenessFrame = {
      kind: "gone",
      channel: "",
      clientId: "",
      userId: closed._userId,
      connectionId: closed._connectionId,
      payload: new Uint8Array(0),
      timestampMs: Date.now(),
    };
    for (const client of this._clients) {
      if (client !== closed) client._deliverAwareness(gone);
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
  /** @internal */
  _userId = "";
  /** @internal One id per connection, as the server assigns. */
  _connectionId = "";
  private _syncGroups: string[] = [];
  private readonly _batchListeners = new Set<(batch: ServerBatch) => void>();
  private readonly _awarenessListeners = new Set<(frame: AwarenessFrame) => void>();
  private readonly _connListeners = new Set<(state: ConnectionState) => void>();
  /** Optional artificial delay (ms) for testing Suspense and optimistic overlays. */
  public delayMs = 0;
  /** Batches held while a connect fetches its catch-up. */
  private _holding: ServerBatch[] | null = null;

  constructor(hub: InMemorySyncHub, backend: InMemoryServerBackend) {
    this._hub = hub;
    this._backend = backend;
  }

  async connect(params: {
    clientId: string;
    userId: string;
    syncGroups: SyncGroups;
    lastSeq: number;
    subscriptions: number[];
    repair?(syncGroups: string[]): Promise<void>;
  }): Promise<void> {
    // It has no users whose groups it could look up.
    if (params.syncGroups === "all") throw new Error("the in-memory hub needs the names of the sync groups");
    this._userId = params.userId;
    this._connectionId = params.clientId;
    this._syncGroups = [...params.syncGroups];
    this._connected = true;
    // Live batches that arrive while the catch-up is fetched go after it, as a server sends
    // them: a client applies a log in order (an engine skips events at or below its head).
    const held: ServerBatch[] = [];
    this._holding = held;
    try {
      await params.repair?.(this._syncGroups);
      const delta = await this._backend.fetchDelta(params.lastSeq, this._syncGroups);
      this._holding = null;
      if (delta.events.length > 0 || delta.headSeq > params.lastSeq) {
        this._deliverBatch(delta);
      }
      for (const b of held) {
        const events = b.events.filter((ev) => ev.seq > delta.headSeq);
        if (events.length > 0 || b.rejected.length > 0) this._deliverBatch({ ...b, events });
      }
    } finally {
      if (this._holding === held) this._holding = null;
    }
    // Connected once caught up: a client that sends its queued writes on "connected" sends them
    // after the catch-up, whose head then never covers a write it has not delivered.
    for (const l of this._connListeners) l("connected");
  }

  disconnect(): void {
    if (this._connected) this._hub._connectionClosed(this);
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

  async fetchBootstrap(syncGroups: SyncGroups): Promise<BootstrapResult> {
    if (this.delayMs > 0) await sleep(this.delayMs);
    return this._backend.fetchBootstrap(syncGroups);
  }

  async fetchPartial(params: PartialLoadRequest): Promise<PartialLoadResult> {
    if (this.delayMs > 0) await sleep(this.delayMs);
    return this._backend.fetchPartial(params);
  }

  async fetchPartialBatch(requests: PartialLoadRequest[]): Promise<PartialLoadResult[]> {
    if (requests.length === 0) return [];
    if (this.delayMs > 0) await sleep(this.delayMs);
    if (this._backend.fetchPartialBatch) {
      return this._backend.fetchPartialBatch(requests);
    }
    return Promise.all(requests.map((r) => this._backend.fetchPartial(r)));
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
    if (this._holding) {
      this._holding.push(batch);
      return;
    }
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
