/**
 * The engine host of RFC 0004 (sections 6, 8.1 and 11): live queries over
 * the Rust engine, for tabs that hold a cache instead of an engine.
 *
 * The host is `SharedSyncbaseHost` (one engine, one transport, many ports);
 * this module adds its entry points and the tab side of the live protocol:
 *
 * - `serveSyncbaseHost` is the worker entry an app bundles (SharedWorker or
 *   dedicated worker), importing its models;
 * - `createInProcessHost` runs the same host in this process (Bun / Node
 *   tests, SSR, tools): same protocol, frames passed by reference and
 *   delivered in a microtask so ordering matches a worker;
 * - `LiveHostClient` is a tab's end of one port: subscriptions, optimistic
 *   writes with `localSeq` / `clientEventId`, rows by view, lazily decoded.
 *
 * Every decision about which subscriptions a change affects, which rows a
 * tab lacks and what to re-run is Rust (`syncbase_core::live`); this module
 * only moves frames.
 */

import { decodeUpdateFrame } from "./row-codec.ts";
import { buildSchemaDescriptor, type ModelClass } from "./decorators.ts";
import { SharedSyncbaseHost, type SharedPortLike, type SharedSyncbaseHostOptions } from "./shared-syncbase-host.ts";
import type { MutationOp, RowKey, RowState, SchemaDescriptor } from "./types.ts";
import type { QuerySpec } from "./query-types.ts";
import type { RustWasmModule } from "./wasm-engine.ts";
import type { CommandDefinition } from "./command.ts";

/** What a subscription returns (Rust `SubMode`). */
export type LiveMode = "rows" | "ids" | "count" | "aggregate" | "get";

/** `subscribe` (Rust `SubscribeRequest`). */
export interface LiveSubscribeRequest {
  subId: number;
  spec: QuerySpec;
  mode: LiveMode;
  /** A named overlay; the default optimistic view without one. */
  overlay?: string;
  /** The confirmed view (no optimistic writes). */
  confirmed?: boolean;
  /** Ids of a `get` subscription. */
  ids?: string[];
  syncFilter?: { syncGroups: string[]; subscriptions: number[] };
}

/** A subscription's result (Rust `SubResult`). */
export interface LiveResult {
  subId: number;
  ids?: string[];
  total?: number;
  hasNext?: boolean;
  nextCursor?: unknown;
  scores?: Array<number | null>;
  count?: number;
  aggregate?: unknown;
  error?: string;
}

export interface LiveReject {
  localSeq: number;
  clientEventId: string;
  error: string;
}

/** JSON header of an update frame (Rust `UpdateHeader`). */
export interface LiveUpdateHeader {
  epoch: number;
  appliedLocalSeq: number;
  rejects?: LiveReject[];
  /** `localSeq`s of this tab's writes the server confirmed. */
  confirmed?: number[];
  results?: LiveResult[];
  removed?: Array<{ view?: string; model: string; id: string }>;
  reads?: Array<{ reqId: number; found: RowKey[] }>;
  rowViews?: Array<{ view?: string; count: number }>;
}

/** Tab to host (RFC 0004 section 6.1). */
export type LiveTabMessage =
  | { kind: "subscribe"; req: LiveSubscribeRequest }
  | { kind: "unsubscribe"; subId: number }
  | { kind: "read"; reqId: number; keys: RowKey[]; view?: string }
  | { kind: "mutate"; localSeq: number; clientEventId: string; op: MutationOp; overlay?: string }
  | { kind: "release"; keys: RowKey[]; view?: string }
  | { kind: "overlay"; action: "create" | "discard" | "promote"; name: string; fromOptimistic?: boolean };

/** Host to tab: one per host turn per tab with something new. */
export type LiveHostMessage =
  /** First message of a host to a tab: `durable` when acknowledged writes survive a restart of the host. */
  | { type: "liveHost"; durable: boolean }
  | { type: "liveUpdate"; frame: Uint8Array }
  | { type: "liveError"; subId?: number; error: string };

/** A row of the tab: the frame it came in and its index, decoded on first read. */
interface HeldRow {
  frame: ReturnType<typeof decodeUpdateFrame<LiveUpdateHeader>>;
  index: number;
  decoded?: RowState;
}

const viewKey = (view: string | undefined, model: string, id: string) => `${view ?? ""}\u0000${model}\u0000${id}`;

/**
 * A tab's end of the live protocol on one port. Keeps the latest result
 * of every subscription and the rows the host sent (by view), applies
 * updates in order, and numbers optimistic writes. Phase 2 builds the
 * main-thread cache and patch layer on top of it.
 */
export class LiveHostClient {
  private readonly _port: SharedPortLike;
  private readonly _onMessage: (ev: { data: unknown }) => void;
  private readonly _results = new Map<number, LiveResult>();
  private readonly _requests = new Map<number, LiveSubscribeRequest>();
  private readonly _rows = new Map<string, HeldRow>();
  private readonly _listeners = new Set<(header: LiveUpdateHeader) => void>();
  private readonly _reads = new Map<number, (found: RowKey[]) => void>();
  private _nextSub = 1;
  private _nextRead = 1;
  private _localSeq = 0;
  private _epoch = 0;
  private _appliedLocalSeq = 0;
  /** Writes sent and not yet covered by `appliedLocalSeq`, in order (what a re-send replays). */
  private readonly _unacked: Array<{ localSeq: number; clientEventId: string; op: MutationOp; overlay?: string }> = [];
  /**
   * Writes of the default view a host without durable storage acknowledged
   * and the server has not confirmed or rejected yet: a new host may not have
   * them, so `rebind` sends them again. A durable host (OPFS) acknowledges a
   * write only once its `pending.sbw1` holds it, so nothing is kept for it
   * (RFC 0004 section 6.7).
   */
  private readonly _forwarded = new Map<number, { localSeq: number; clientEventId: string; op: MutationOp; overlay?: string }>();
  /** The host said acknowledged writes survive its restart (`liveHost`). */
  private _durable = false;
  readonly rejects: LiveReject[] = [];
  readonly errors: string[] = [];
  updates = 0;

  constructor(port: SharedPortLike) {
    this._port = port;
    this._onMessage = (ev) => {
      const msg = ev.data as LiveHostMessage | null;
      if (!msg || typeof msg !== "object") return;
      if (msg.type === "liveHost") this._durable = msg.durable;
      else if (msg.type === "liveUpdate") this.apply(msg.frame);
      else if (msg.type === "liveError") this.errors.push(msg.error);
    };
    port.addEventListener("message", this._onMessage);
    port.start?.();
  }

  get epoch(): number {
    return this._epoch;
  }

  get appliedLocalSeq(): number {
    return this._appliedLocalSeq;
  }

  get pendingWrites(): number {
    return this._unacked.length;
  }

  /** Acknowledged writes the server has not settled yet. */
  get unconfirmedWrites(): number {
    return this._forwarded.size;
  }

  private send(msg: LiveTabMessage): void {
    this._port.postMessage({ type: "live", msg });
  }

  subscribe(req: Omit<LiveSubscribeRequest, "subId">): number {
    const subId = this._nextSub++;
    const full = { ...req, subId };
    this._requests.set(subId, full);
    this.send({ kind: "subscribe", req: full });
    return subId;
  }

  unsubscribe(subId: number): void {
    this._requests.delete(subId);
    this._results.delete(subId);
    this.send({ kind: "unsubscribe", subId });
  }

  /** Optimistic write; returns its `localSeq`. */
  mutate(op: MutationOp, opts: { clientEventId?: string; overlay?: string } = {}): number {
    const localSeq = ++this._localSeq;
    const clientEventId = opts.clientEventId ?? `live-${Date.now().toString(36)}-${localSeq}-${Math.random().toString(36).slice(2, 8)}`;
    const w = { localSeq, clientEventId, op, ...(opts.overlay !== undefined ? { overlay: opts.overlay } : {}) };
    this._unacked.push(w);
    this.send({ kind: "mutate", ...w });
    return localSeq;
  }

  read(keys: RowKey[], view?: string): Promise<RowKey[]> {
    const reqId = this._nextRead++;
    return new Promise((resolve) => {
      this._reads.set(reqId, resolve);
      this.send({ kind: "read", reqId, keys, ...(view !== undefined ? { view } : {}) });
    });
  }

  /** Drop rows from the cache and tell the host. */
  release(keys: RowKey[], view?: string): void {
    for (const k of keys) this._rows.delete(viewKey(view, k.model, k.id));
    this.send({ kind: "release", keys, ...(view !== undefined ? { view } : {}) });
  }

  overlay(action: "create" | "discard" | "promote", name: string, fromOptimistic = false): void {
    this.send({ kind: "overlay", action, name, fromOptimistic });
  }

  /**
   * A new host (leader change, reconnect to a replaced worker): the tab
   * resubscribes every live query, forgets the rows it held (the new host
   * starts with an empty sent-version map) and re-sends every write the
   * old host had not acknowledged, and those a host without durable
   * storage had (a durable one restored them from `pending.sbw1`); the
   * host drops writes whose `clientEventId` it has pending or applied.
   */
  rebind(): void {
    this._rows.clear();
    // The new host says again whether it is durable.
    this._durable = false;
    this._appliedLocalSeq = 0;
    for (const req of this._requests.values()) this.send({ kind: "subscribe", req });
    const resend = [...this._forwarded.values(), ...this._unacked].sort((a, b) => a.localSeq - b.localSeq);
    for (const w of resend) this.send({ kind: "mutate", ...w });
  }

  result(subId: number): LiveResult | undefined {
    return this._results.get(subId);
  }

  request(subId: number): LiveSubscribeRequest | undefined {
    return this._requests.get(subId);
  }

  subscriptions(): number[] {
    return [...this._requests.keys()];
  }

  row(model: string, id: string, view?: string): RowState | undefined {
    const held = this._rows.get(viewKey(view, model, id));
    if (!held) return undefined;
    held.decoded ??= held.frame.rowAt(held.index).row;
    return held.decoded;
  }

  heldRows(): Array<{ view?: string; key: RowKey }> {
    return [...this._rows.keys()].map((k) => {
      const [view, model, id] = k.split("\u0000") as [string, string, string];
      return { ...(view ? { view } : {}), key: { model, id } };
    });
  }

  onUpdate(listener: (header: LiveUpdateHeader) => void): () => void {
    this._listeners.add(listener);
    return () => this._listeners.delete(listener);
  }

  dispose(): void {
    this._port.removeEventListener?.("message", this._onMessage);
  }

  private apply(bytes: Uint8Array): void {
    const frame = decodeUpdateFrame<LiveUpdateHeader>(bytes);
    const h = frame.header;
    if (h.epoch < this._epoch) throw new Error(`live update epoch ${h.epoch} after ${this._epoch}`);
    this._epoch = h.epoch;
    this.updates++;
    let i = 0;
    for (const rv of h.rowViews ?? []) {
      for (let n = 0; n < rv.count; n++, i++) {
        const key = frame.keyAt(i);
        this._rows.set(viewKey(rv.view, key.model, key.id), { frame, index: i });
      }
    }
    for (const r of h.removed ?? []) this._rows.delete(viewKey(r.view, r.model, r.id));
    for (const r of h.results ?? []) {
      if (this._requests.has(r.subId)) this._results.set(r.subId, r);
    }
    this._appliedLocalSeq = Math.max(this._appliedLocalSeq, h.appliedLocalSeq);
    while (this._unacked.length > 0 && this._unacked[0]!.localSeq <= this._appliedLocalSeq) {
      const w = this._unacked.shift()!;
      if (w.overlay === undefined && !this._durable) this._forwarded.set(w.localSeq, w);
    }
    for (const rej of h.rejects ?? []) {
      this.rejects.push(rej);
      this._forwarded.delete(rej.localSeq);
    }
    for (const seq of h.confirmed ?? []) this._forwarded.delete(seq);
    for (const read of h.reads ?? []) {
      this._reads.get(read.reqId)?.(read.found);
      this._reads.delete(read.reqId);
    }
    for (const l of this._listeners) l(h);
  }
}

/** A connected pair of in-memory ports; messages arrive in a microtask, by reference. */
export function createMicrotaskPortPair(): [SharedPortLike, SharedPortLike] {
  const make = (peer: () => Set<(ev: { data: unknown }) => void>, own: Set<(ev: { data: unknown }) => void>): SharedPortLike => ({
    postMessage: (data) => {
      queueMicrotask(() => {
        for (const l of peer()) l({ data });
      });
    },
    addEventListener: (_t, l) => own.add(l),
    removeEventListener: (_t, l) => own.delete(l),
  });
  const a = new Set<(ev: { data: unknown }) => void>();
  const b = new Set<(ev: { data: unknown }) => void>();
  return [make(() => b, a), make(() => a, b)];
}

export interface SyncbaseHostOptions extends Omit<SharedSyncbaseHostOptions, "schema" | "loadWasm"> {
  /** The engine's WASM module (default: `@syncbase/wasm`, loaded once). */
  loadWasm?: SharedSyncbaseHostOptions["loadWasm"];
  /** The app's models (the host builds the schema it opens the engine with). */
  models?: ModelClass[];
  /** Or the schema itself. */
  schema?: SchemaDescriptor;
  /**
   * Commands run in the host (RFC 0004 section 8.5): `defineCommand` results, as a list or
   * a record. A `command` op expands against the host engine's row when it applies and again
   * on every rebase while it is pending; a name the host does not know is rejected at `mutate`.
   */
  commands?: ReadonlyArray<CommandDefinition<any>> | Readonly<Record<string, CommandDefinition<any>>>;
  /** Migrations of the app's schema versions (applied by the host when it opens the store). */
  migrations?: unknown[];
  /** Name of the local database (OPFS directory). */
  dbName?: string;
}

function hostOptions(opts: SyncbaseHostOptions & { loadWasm: SharedSyncbaseHostOptions["loadWasm"] }): SharedSyncbaseHostOptions {
  const schema = opts.schema ?? (opts.models ? buildSchemaDescriptor(opts.models) : undefined);
  const { commands, ...rest } = opts;
  return {
    ...rest,
    ...(schema ? { schema } : {}),
    ...(opts.dbName ? { dbName: opts.dbName } : {}),
    ...(commands ? { opfsOptions: { ...opts.opfsOptions, commands } } : {}),
  };
}

/**
 * The host in this process: `connect()` returns a tab's port (frames by
 * reference, delivered in a microtask).
 */
export function createInProcessHost(opts: SyncbaseHostOptions & { wasm?: RustWasmModule }): {
  host: SharedSyncbaseHost;
  connect(): SharedPortLike;
  connectClient(): LiveHostClient;
  /** Resolves once every queued host task and update delivery ran. */
  settled(): Promise<void>;
} {
  const wasm = opts.wasm;
  const host = new SharedSyncbaseHost(hostOptions({ ...opts, loadWasm: opts.loadWasm ?? (() => wasm!) }));
  const connect = () => {
    const [tab, hostPort] = createMicrotaskPortPair();
    host.attachPort(hostPort);
    return tab;
  };
  return {
    host,
    connect,
    connectClient: () => new LiveHostClient(connect()),
    settled: () => host.settled(),
  };
}

interface WorkerGlobalLike {
  onconnect?: ((ev: { ports: ReadonlyArray<SharedPortLike> }) => void) | null;
  postMessage?: (data: unknown, transfer?: unknown[]) => void;
  addEventListener?: (type: "message", listener: (ev: { data: unknown }) => void) => void;
}

/**
 * The worker entry an app bundles (RFC 0004 section 8.1):
 *
 * ```ts
 * // syncbase.worker.ts
 * import { serveSyncbaseHost } from "@syncbase/client/host";
 * import { models, commands, migrations } from "./schema";
 * serveSyncbaseHost({ models, commands, migrations });
 * ```
 *
 * In a SharedWorker every connecting tab gets a port; in a dedicated
 * worker the worker itself is the one port.
 */
export function serveSyncbaseHost(opts: SyncbaseHostOptions): SharedSyncbaseHost {
  const loadWasm =
    opts.loadWasm ??
    (async () => {
      const mod = (await import("@syncbase/wasm")) as { loadSyncbaseWasm: () => Promise<RustWasmModule> };
      return mod.loadSyncbaseWasm();
    });
  const host = new SharedSyncbaseHost(hostOptions({ ...opts, loadWasm }));
  const scope = globalThis as unknown as WorkerGlobalLike;
  if ("onconnect" in scope) {
    scope.onconnect = (ev) => {
      for (const port of ev.ports) host.attachPort(port);
    };
  } else if (scope.postMessage && scope.addEventListener) {
    const self = scope;
    host.attachPort({
      postMessage: (data, transfer) => self.postMessage!(data, transfer),
      addEventListener: (_t, l) => self.addEventListener!("message", l),
    });
  }
  return host;
}
