/**
 * The engine host of RFC 0004 (sections 6, 8.1 and 11): live queries over
 * the engine, for tabs that hold a cache instead of an engine.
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
 * tab lacks and what to re-run is the engine's (`blood/core/live_*.blood`); this
 * module only moves frames.
 */

import { decodeUpdateFrame } from "./row-codec.ts";
import type { ModelClass } from "./decorators.ts";
import { type SchemaLockfileLike, hostCompatKey, resolveSchema } from "./schema.ts";
import { HOST_PROTOCOL, SharedSyncbaseHost, type SharedPortLike, type SharedSyncbaseHostOptions } from "./shared-syncbase-host.ts";
import type { PartitionResolver } from "./partitions.ts";
import { isRowDeleted, type CrdtFieldState, type MutationOp, type RowKey, type RowState, type SchemaDescriptor } from "./types.ts";
import type { QuerySpec } from "./query-types.ts";
import type { RustWasmModule } from "./engine-binding.ts";
import type { CommandDefinition } from "./command.ts";
import type { DeclarativeMigration, MigrationRegistry, SchemaMigration } from "./migration.ts";
import type { SyncbaseFiles } from "./transport.ts";

/** What a subscription returns (the engine's `SubMode`). */
export type LiveMode = "rows" | "ids" | "count" | "aggregate" | "get";

/** `subscribe` (the engine's `SubscribeRequest`). */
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
  /**
   * What a query of a partial model binds (RFC 0004 section 6.8): the slice its filter names,
   * or the model (`modelSlice`). Unless the host holds the slice whole, the server answers the
   * query, and the host follows the slice's changes for it.
   */
  slice?: { model: string; indexName: string; keyValue: string };
  /**
   * The rows of the result the tab shows for this query already (a resubscribe after its host
   * changed): the view keeps that result until the new host has one at least as new.
   */
  shown?: string[];
}

/** A subscription's result (the engine's `SubResult`). */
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

/** JSON header of an update frame (the engine's `UpdateHeader`). */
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
  /** Rows whose CRDT fields are deltas against the held row (RFC 0004 section 8.6). */
  crdtDeltas?: LiveCrdtDelta[];
}

/**
 * A row of the frame whose listed CRDT fields are deltas: the frame's field has no checkpoint
 * and only the updates the tab lacks; the tab's field is its held field's checkpoint and updates
 * without those at `drop`, merged with the frame's updates in `(seq, bytes)` order.
 */
export interface LiveCrdtDelta {
  view?: string;
  model: string;
  id: string;
  fields: Array<{ field: string; drop?: number[] }>;
}

function compareBytes(a: Uint8Array, b: Uint8Array): number {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) if (a[i] !== b[i]) return a[i]! - b[i]!;
  return a.length - b.length;
}

/** The row a delta (`LiveCrdtDelta`) describes, from the held `base` and the frame's `row`. */
export function applyCrdtDelta(base: RowState, row: RowState, fields: LiveCrdtDelta["fields"]): RowState {
  const out: RowState = { ...row, fields: { ...row.fields } };
  for (const d of fields) {
    const b = base.fields[d.field];
    const n = row.fields[d.field];
    if (b?.kind !== "crdt" || n?.kind !== "crdt" || (b.value.checkpointCoveredSeq ?? 0) !== (n.value.checkpointCoveredSeq ?? 0)) {
      throw new Error(`live update: CRDT delta for ${d.field} without its base`);
    }
    const drop = d.drop && d.drop.length > 0 ? new Set(d.drop) : null;
    const kept = drop ? b.value.updates.filter((_, i) => !drop.has(i)) : b.value.updates;
    const add = n.value.updates;
    const updates: CrdtFieldState["updates"] = [];
    let i = 0;
    let j = 0;
    while (i < kept.length || j < add.length) {
      const x = kept[i];
      const y = add[j];
      if (y === undefined || (x !== undefined && (x.seq - y.seq || compareBytes(x.bytes, y.bytes)) < 0)) {
        updates.push(x!);
        i++;
      } else {
        updates.push(y);
        j++;
      }
    }
    out.fields[d.field] = { seq: n.seq, kind: "crdt", value: { checkpoint: b.value.checkpoint, checkpointCoveredSeq: n.value.checkpointCoveredSeq, updates } };
  }
  return out;
}

/** Tab to host (RFC 0004 section 6.1). */
export type LiveTabMessage =
  | { kind: "subscribe"; req: LiveSubscribeRequest }
  | { kind: "unsubscribe"; subId: number }
  | { kind: "read"; reqId: number; keys: RowKey[]; view?: string }
  /** `shown`: the partition of the row the tab shows (`MutationOp.partition`); `clearId`: `LiveHostClient.clearId`. */
  | { kind: "mutate"; localSeq: number; clientEventId: string; op: MutationOp; overlay?: string; scopeKey?: string; shown?: string; clearId?: string | null }
  /** `reqId`: answered as a `read` once the host processed the release (rows of updates taken before it are dropped). */
  | { kind: "release"; keys: RowKey[]; view?: string; reqId?: number }
  | { kind: "overlay"; action: "create" | "discard" | "promote"; name: string; fromOptimistic?: boolean; clearId?: string | null };

/** Host to tab: one per host turn per tab with something new. */
export type LiveHostMessage =
  /** First message of a host to a tab: `durable` when acknowledged writes survive a restart of the host; its `clearId`. */
  | { type: "liveHost"; durable: boolean; clearId: string }
  /**
   * `more`: a later part of the same update follows (a large update goes out in parts,
   * RFC 0004 section 10.3); `status`: the host's sync cursor and pending writes after it.
   */
  /**
   * `ackCap`: the tab may treat writes up to this `localSeq` as acknowledged, not the frame's
   * `appliedLocalSeq`: the host sends results of writes before its durable queue holds them,
   * and acknowledges them with `liveAck` once it does (RFC 0004 section 6.5).
   */
  | { type: "liveUpdate"; frame: Uint8Array; more?: boolean; status?: LiveHostStatus; ackCap?: number }
  /** The last part of an update had nothing left to send: what the earlier parts held applies now. */
  | { type: "liveUpdateEnd"; frame?: undefined; status?: LiveHostStatus; ackCap?: number }
  /** Writes up to `appliedLocalSeq` are in the host's durable queue now (after an `ackCap`). */
  | { type: "liveAck"; appliedLocalSeq: number }
  | { type: "liveError"; subId?: number; error: string };

/** The host's sync state, sent with every update. */
export interface LiveHostStatus {
  headSeq: number;
  /** Writes of the default view the host holds for the server (all tabs). */
  pending: number;
}

/**
 * A row of the tab: the frame it came in and its index, decoded on first read. A row that came
 * as a CRDT delta keeps the row it applies to (`base`) until then; `depth` counts the undecoded
 * deltas in that chain (`MAX_DELTA_CHAIN`).
 */
interface HeldRow {
  frame: ReturnType<typeof decodeUpdateFrame<LiveUpdateHeader>> | null;
  index: number;
  decoded?: RowState;
  delta?: { base: HeldRow; fields: LiveCrdtDelta["fields"] };
  depth?: number;
}

/** A row of an update whose last part has not arrived. */
interface HeldPart {
  held: HeldRow;
  ref: LiveUpdateEvent["rows"][number];
  gone: boolean;
}

/**
 * Undecoded CRDT deltas a held row may chain before the next one decodes it: each keeps its
 * frame, so a row updated often and never read holds at most this many frames. Chains of two
 * or more are decoded in idle time (`collapseDeltas`), so this bound is the fallback for a tab
 * that is never idle.
 */
const MAX_DELTA_CHAIN = 8;

/** Main-thread time one idle slice of `collapseDeltas` takes at most (ms). */
const COLLAPSE_SLICE_MS = 2;

const onIdle: (fn: () => void) => void =
  typeof requestIdleCallback === "function" ? (fn) => void requestIdleCallback(fn, { timeout: 500 }) : (fn) => void setTimeout(fn, 20);

/** What one applied update changed in the tab (`onUpdate`), in one synchronous step. */
export interface LiveUpdateEvent {
  header: LiveUpdateHeader;
  /** Another part of this update follows: results of subscriptions already answered wait for the last one. */
  more: boolean;
  /** Rows that arrived (new or a new version), by view; `vk` is the row's `viewKey`. */
  rows: Array<{ view?: string; model: string; id: string; vk: string }>;
  /** Rows of `rows` that arrived deleted (the same objects). */
  deleted: Array<{ view?: string; model: string; id: string; vk: string }>;
  /** Rows the tab dropped: removed by the host, or not sent again after a rebind. */
  removed: Array<{ view?: string; model: string; id: string }>;
  /** Results applied in this step (first results of new subscriptions arrive at once; changes with the last part). */
  results: LiveResult[];
  /** Rejects applied in this step. */
  rejects: LiveReject[];
  status?: LiveHostStatus;
}

const EMPTY_FRAME: ReturnType<typeof decodeUpdateFrame<LiveUpdateHeader>> = {
  header: { epoch: 0, appliedLocalSeq: 0 },
  rowCount: 0,
  keyAt: () => {
    throw new RangeError("empty update");
  },
  rowAt: () => {
    throw new RangeError("empty update");
  },
  deletedAt: () => {
    throw new RangeError("empty update");
  },
};

/** The view a request reads: its overlay, the confirmed rows, or none (what the tab shows). */
export const requestView = (req: Pick<LiveSubscribeRequest, "overlay" | "confirmed">) => req.overlay ?? (req.confirmed ? "__confirmed" : undefined);

export const viewKey = (view: string | undefined, model: string, id: string) => `${view ?? ""}\u0000${model}\u0000${id}`;

/**
 * An update of up to this many rows is decoded as it arrives (RFC 0004 section 7.3); larger
 * updates lazily. Counted over the whole update: a 2,500-row update came in parts of fewer
 * rows, each decoded in full (4.7 ms of the update's 11 ms on the main thread, section 10.8).
 */
export const EAGER_DECODE_ROWS = 200;

interface SentWrite {
  localSeq: number;
  clientEventId: string;
  op: MutationOp;
  overlay?: string;
  clearId?: string | null;
}

/**
 * A tab's end of the live protocol on one port. Keeps the latest result
 * of every subscription and the rows the host sent (by view), applies
 * updates in order, and numbers optimistic writes. The main-thread cache
 * (`cache.ts`) is built on it.
 *
 * An update in parts (`more`) applies as a whole with its last part, so the
 * tab never shows some of one change without the rest (RFC 0004 section
 * 6.2). Only the first result of a subscription applies at once, with its
 * rows, when none of them is a newer version of a row the tab has. An update
 * whose results name a row this tab is releasing waits the same way, for the
 * update that answers the release (it brings the row).
 */
export class LiveHostClient {
  private _port: SharedPortLike;
  private readonly _onMessage: (ev: { data: unknown }) => void;
  private readonly _results = new Map<number, LiveResult>();
  private readonly _requests = new Map<number, LiveSubscribeRequest>();
  private readonly _rows = new Map<string, HeldRow>();
  private readonly _listeners = new Set<(header: LiveUpdateHeader, ev: LiveUpdateEvent) => void>();
  private readonly _reads = new Map<number, (found: RowKey[]) => void>();
  /** What came of an update whose last part has not arrived. */
  private readonly _heldRows = new Map<string, HeldPart>();
  private readonly _heldReads: NonNullable<LiveUpdateHeader["reads"]> = [];
  private readonly _heldResults = new Map<number, LiveResult>();
  private readonly _heldRemovals = new Map<string, { view?: string; model: string; id: string }>();
  private _heldRejects: LiveReject[] = [];
  private _heldConfirmed: number[] = [];
  /** Rows held before a rebind, not yet sent again by the new host (dropped after its first full update). */
  private _staleRows: Map<string, HeldRow> | null = null;
  /** The read sent last by `rebind`; stale rows go once it is answered and the update is whole. */
  private _rebindRead: { reqId: number; answered: boolean } | null = null;
  /**
   * Subscriptions sent again by `rebind` the new host has not answered yet. Stale rows stay until
   * every one is answered: a new host may hold a query (a first bootstrap, RFC 0004 section
   * 6.8), and its rows must stay readable meanwhile.
   */
  private readonly _unanswered = new Set<number>();
  /** Waiters for the end of an update (`sync`). */
  private _syncWaiters: Array<{ reqId: number; answered: boolean; upTo: number; resolve: () => void }> = [];
  private _nextSub = 1;
  private _nextRead = 1;
  /** Rows released and the release not processed by the host yet: view key -> its `reqId`. */
  private readonly _releasing = new Map<string, number>();
  /** `reqId`s of releases the host has not answered. */
  private readonly _releaseAcks = new Set<number>();
  private _localSeq = 0;
  private _epoch = 0;
  private _appliedLocalSeq = 0;
  /** A `liveAck` that arrived while an update was mid-way: applied with its last part. */
  private _heldAck = 0;
  /** Rows of the earlier parts of the update in flight (`EAGER_DECODE_ROWS`). */
  private _updateRows = 0;
  /** Writes sent and not yet covered by `appliedLocalSeq`, in order (what a re-send replays). */
  private readonly _unacked: SentWrite[] = [];
  /**
   * Writes of the default view a host without durable storage acknowledged
   * and the server has not confirmed or rejected yet: a new host may not have
   * them, so `rebind` sends them again. A durable host (OPFS) acknowledges a
   * write only once its `pending.sbw1` holds it, so nothing is kept for it
   * (RFC 0004 section 6.7).
   */
  private readonly _forwarded = new Map<number, SentWrite>();
  /** The host said acknowledged writes survive its restart (`liveHost`). */
  private _durable = false;
  /**
   * The clear of the host's saved data that what this tab shows came after (`OpfsWorkerHost.clearId`;
   * `undefined`: it heard of none yet). `null`: the data was cleared since, so the tab may show rows
   * of a user who signed out, and every host refuses its writes until the app connects it again.
   */
  clearId: string | null | undefined;
  readonly rejects: LiveReject[] = [];
  readonly errors: string[] = [];
  updates = 0;
  /** Rows decoded so far (main-thread cost counters, `cache.ts` stats). */
  rowsDecoded = 0;

  constructor(port: SharedPortLike, private readonly userId = "") {
    this._port = port;
    this._onMessage = (ev) => {
      const msg = ev.data as LiveHostMessage | null;
      if (!msg || typeof msg !== "object") return;
      if (msg.type === "liveHost") {
        this._durable = msg.durable;
        this.onHost?.(msg.clearId);
      }
      else if (msg.type === "liveUpdate") this.apply(msg.frame, msg.more === true, msg.status, msg.ackCap);
      else if (msg.type === "liveUpdateEnd") this.apply(null, false, msg.status, msg.ackCap);
      else if (msg.type === "liveAck") {
        this._heldAck = Math.max(this._heldAck, msg.appliedLocalSeq);
        // Mid-update it waits for the update's last part (which applies acknowledgements).
        if (!this.midUpdate && this._heldAck > this._appliedLocalSeq) this.apply(null, false);
      }
      else if (msg.type === "liveError") {
        this.errors.push(msg.error);
        if (msg.subId !== undefined) this.fail(msg.subId, msg.error);
      }
    };
    port.addEventListener("message", this._onMessage);
    port.start?.();
  }

  /** Called with the `clearId` of a host that this tab now talks to. */
  onHost: ((clearId: string) => void) | null = null;

  /** `clearId` is `id` from now on, also for the writes no host acknowledged; `stale` marks those as made before it. */
  setClearId(id: string | null, stale: boolean): void {
    this.clearId = id;
    if (stale) this._forwarded.clear();
    for (const w of this._unacked) if (stale || w.clearId === undefined) w.clearId = stale ? null : id;
  }

  get port(): SharedPortLike {
    return this._port;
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

  /** The update in flight has parts left (results wait for them). */
  get midUpdate(): boolean {
    return this._heldRows.size > 0 || this._heldResults.size > 0 || this._heldRemovals.size > 0 || this._heldReads.length > 0;
  }

  /** Live messages of this turn, posted together (`flush`). */
  private _outbox: LiveTabMessage[] = [];

  /**
   * Queue a live message: the messages of one turn go to the host as one (a screen subscribes
   * its ten queries in one render, and the host runs them in one pass and answers in one
   * update, RFC 0004 section 10.8). Posted at the end of the turn, or before any other message
   * on the port (`SharedPortClient.beforePost`), so the order of a tab's messages is kept.
   */
  private send(msg: LiveTabMessage): void {
    this._outbox.push(msg);
    if (this._outbox.length === 1) queueMicrotask(() => this.flush());
  }

  /** Post the live messages queued so far (see `send`). */
  flush(): void {
    if (this._outbox.length === 0) return;
    const msgs = this._outbox;
    this._outbox = [];
    this._port.postMessage({ type: "live", userId: this.userId, msgs });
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
    this._heldResults.delete(subId);
    this._unanswered.delete(subId);
    this.send({ kind: "unsubscribe", subId });
    // The last query a new host had not answered went: rows of the old host no result names go now.
    if (this._staleRows && this._rebindRead?.answered && this._unanswered.size === 0) {
      queueMicrotask(() => {
        if (this._staleRows && this._rebindRead?.answered && this._unanswered.size === 0 && !this.midUpdate) this.apply(null, false);
      });
    }
  }

  /** Whether the tab keeps this row from a host it was bound to before (until the new host answered every query). @internal */
  isStale(model: string, id: string, view?: string): boolean {
    const k = viewKey(view, model, id);
    return !this._rows.has(k) && (this._staleRows?.has(k) ?? false);
  }

  /** Optimistic write; returns its `localSeq`. */
  mutate(op: MutationOp, opts: { clientEventId?: string; overlay?: string; scopeKey?: string } = {}): number {
    const localSeq = ++this._localSeq;
    const clientEventId = opts.clientEventId ?? `live-${Date.now().toString(36)}-${localSeq}-${Math.random().toString(36).slice(2, 8)}`;
    const row = this.row(op.model, op.id, opts.overlay);
    const shown = row && !isRowDeleted(row) ? row.partition : undefined;
    const w = { localSeq, clientEventId, op, ...(shown !== undefined && { shown }), ...(opts.scopeKey && { scopeKey: opts.scopeKey }), ...(opts.overlay !== undefined ? { overlay: opts.overlay } : {}), clearId: this.clearId };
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

  /**
   * Resolves once the host processed every message this tab sent before the
   * call and the update carrying their effect (all its parts) is applied.
   */
  sync(): Promise<void> {
    const reqId = this._nextRead++;
    return new Promise((resolve) => {
      // Also until the writes sent before the call are acknowledged (or refused).
      const w = { reqId, answered: false, upTo: this._localSeq, resolve };
      this._syncWaiters.push(w);
      this._reads.set(reqId, () => {
        w.answered = true;
      });
      this.send({ kind: "read", reqId, keys: [] });
    });
  }

  /** Forget a row here only (the cache evicted it; `release` tells the host, once per turn). */
  forget(model: string, id: string, view?: string): void {
    const vk = viewKey(view, model, id);
    this._rows.delete(vk);
    this._heldRows.delete(vk);
    this._staleRows?.delete(vk);
  }

  /**
   * Drop rows from the cache and tell the host. Until the host answers the release (a `read`
   * of no keys, answered in the first update it takes after processing it), a row of those
   * keys that arrives was sent before the host forgot it: it is dropped too, or the tab would
   * hold a row the host no longer tracks (never updated or removed again). A result that
   * names it is re-run by the release, which sends the row again; an update with such a
   * result waits for that (`apply`).
   */
  release(keys: RowKey[], view?: string): void {
    const reqId = this._nextRead++;
    for (const k of keys) {
      const vk = viewKey(view, k.model, k.id);
      this._rows.delete(vk);
      this._heldRows.delete(vk);
      this._staleRows?.delete(vk);
      this._releasing.set(vk, reqId);
    }
    this._releaseAcks.add(reqId);
    this.send({ kind: "release", keys, ...(view !== undefined ? { view } : {}), reqId });
  }

  overlay(action: "create" | "discard" | "promote", name: string, fromOptimistic = false): void {
    this.send({ kind: "overlay", action, name, fromOptimistic, clearId: this.clearId });
  }

  /** Forget the messages queued for a host that was replaced. */
  dropQueued(): void {
    this._outbox = [];
  }

  /**
   * A new host (leader change, reconnect to a replaced worker, `port` when
   * the tab reaches it on a new port): the tab resubscribes every live
   * query and re-sends every write the old host had not acknowledged, and
   * those a host without durable storage had (a durable one restored them
   * from `pending.sbw1`); the host drops writes whose `clientEventId` it has
   * pending or applied. The new host starts with an empty sent-version map:
   * rows the tab held stay readable until the new host's first full update,
   * which sends again every row a result references; rows it did not send
   * are dropped then. Results stay until their new answer arrives.
   */
  rebind(port?: SharedPortLike): void {
    // The resubscribes and re-sends below replace them.
    this.dropQueued();
    if (port && port !== this._port) {
      this._port.removeEventListener?.("message", this._onMessage);
      this._port = port;
      port.addEventListener("message", this._onMessage);
      port.start?.();
    }
    const stale = this._staleRows ?? new Map<string, HeldRow>();
    for (const [k, v] of this._rows) stale.set(k, v);
    this._rows.clear();
    this._staleRows = stale;
    // The new host holds nothing for this tab: no release is outstanding there.
    this._releasing.clear();
    this._releaseAcks.clear();
    this._heldRows.clear();
    this._heldReads.length = 0;
    this._heldResults.clear();
    this._heldRemovals.clear();
    this._heldRejects = [];
    this._heldConfirmed = [];
    // The new host says again whether it is durable, and counts epochs from its own start.
    this._durable = false;
    this._appliedLocalSeq = 0;
    this._heldAck = 0;
    this._updateRows = 0;
    this._epoch = 0;
    this._unanswered.clear();
    for (const req of this._requests.values()) {
      this._unanswered.add(req.subId);
      const result = this._results.get(req.subId);
      this.send({ kind: "subscribe", req: result ? { ...req, shown: result.ids ?? [] } : req });
    }
    const resend = [...this._forwarded.values(), ...this._unacked].sort((a, b) => a.localSeq - b.localSeq);
    for (const w of resend) this.send({ kind: "mutate", ...w });
    // Answered after every resubscribe (same queue priority, in order): an update in which each
    // result was answered again, so stale rows are dropped then; also wakes `sync` waiters.
    const reqId = this._nextRead++;
    const mark = { reqId, answered: false };
    this._rebindRead = mark;
    this._reads.set(reqId, () => {
      mark.answered = true;
    });
    this.send({ kind: "read", reqId, keys: [] });
    for (const w of this._syncWaiters) {
      if (!w.answered) this.send({ kind: "read", reqId: w.reqId, keys: [] });
    }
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

  /** Whether the tab holds this row (decoded or not). */
  has(model: string, id: string, view?: string): boolean {
    const k = viewKey(view, model, id);
    return this._rows.has(k) || (this._staleRows?.has(k) ?? false);
  }

  /** Whether the row is one kept from the host before a rebind that the new host has not sent again. */
  kept(model: string, id: string, view?: string): boolean {
    if (!this._staleRows) return false;
    const k = viewKey(view, model, id);
    return !this._rows.has(k) && this._staleRows.has(k);
  }

  row(model: string, id: string, view?: string): RowState | undefined {
    const k = viewKey(view, model, id);
    const held = this._rows.get(k) ?? this._staleRows?.get(k);
    if (!held) return undefined;
    return this.decodeHeld(held);
  }

  private decodeHeld(held: HeldRow): RowState {
    if (!held.decoded) {
      const row = held.frame!.rowAt(held.index).row;
      held.decoded = held.delta ? applyCrdtDelta(this.decodeHeld(held.delta.base), row, held.delta.fields) : row;
      held.frame = null;
      held.delta = undefined;
      this.rowsDecoded++;
    }
    return held.decoded;
  }

  /** The held row of `vk` as an identity: a new one each time the host sends the row (`RowSource`). */
  heldRef(vk: string): object | undefined {
    return this._rows.get(vk) ?? this._staleRows?.get(vk);
  }

  /** Whether the held row is deleted, without decoding it; `undefined` when none is held. */
  rowDeleted(model: string, id: string, view?: string, vk = viewKey(view, model, id)): boolean | undefined {
    const held = this._rows.get(vk) ?? this._staleRows?.get(vk);
    if (!held) return undefined;
    return held.decoded ? isRowDeleted(held.decoded) : held.frame!.deletedAt(held.index);
  }

  heldRows(): Array<{ view?: string; key: RowKey }> {
    const keys = new Set([...this._rows.keys(), ...(this._staleRows?.keys() ?? [])]);
    return [...keys].map((k) => {
      const [view, model, id] = k.split("\u0000") as [string, string, string];
      return { ...(view ? { view } : {}), key: { model, id } };
    });
  }

  /** Rows held, without decoding (stats). */
  get rowCount(): number {
    return this._rows.size + (this._staleRows?.size ?? 0);
  }

  onUpdate(listener: (header: LiveUpdateHeader, ev: LiveUpdateEvent) => void): () => void {
    this._listeners.add(listener);
    return () => this._listeners.delete(listener);
  }

  dispose(): void {
    this._port.removeEventListener?.("message", this._onMessage);
    this._collapse.length = 0;
  }

  /** Held rows with a chain of undecoded deltas, decoded in idle time (`MAX_DELTA_CHAIN`). */
  private readonly _collapse: Array<[string, HeldRow]> = [];

  private collapseLater(vk: string, held: HeldRow): void {
    if (this._collapse.push([vk, held]) === 1) onIdle(this.collapseDeltas);
  }

  private readonly collapseDeltas = (): void => {
    const until = performance.now() + COLLAPSE_SLICE_MS;
    let n = 0;
    while (n < this._collapse.length && performance.now() < until) {
      const end = Math.min(this._collapse.length, n + 32);
      for (; n < end; n++) {
        // Skipped when released or replaced since (a newer delta is queued itself).
        const [vk, held] = this._collapse[n]!;
        if (this._rows.get(vk) === held) this.decodeHeld(held);
      }
    }
    this._collapse.splice(0, n);
    if (this._collapse.length > 0) onIdle(this.collapseDeltas);
  };

  /**
   * The host could not run a subscription (its engine refused the request, e.g. an unknown
   * model): its result is that error, so a read of it fails instead of waiting forever.
   */
  private fail(subId: number, error: string): void {
    if (!this._requests.has(subId)) return;
    this._unanswered.delete(subId);
    const r: LiveResult = { subId, error };
    this._results.set(subId, r);
    this._heldResults.delete(subId);
    const header: LiveUpdateHeader = { epoch: this._epoch, appliedLocalSeq: this._appliedLocalSeq };
    const ev: LiveUpdateEvent = { header, more: this.midUpdate, rows: [], deleted: [], removed: [], results: [r], rejects: [] };
    for (const l of this._listeners) l(header, ev);
  }

  /** Whether a result names a row this tab is releasing (`release`). */
  private namesReleasing(r: LiveResult): boolean {
    const req = this._requests.get(r.subId);
    if (!req || this._releasing.size === 0) return false;
    const view = requestView(req);
    return r.ids?.some((id) => this._releasing.has(viewKey(view, req.spec.model, id))) ?? false;
  }

  private apply(bytes: Uint8Array | null, more: boolean, status?: LiveHostStatus, ackCap?: number): void {
    const frame = bytes ? decodeUpdateFrame<LiveUpdateHeader>(bytes) : EMPTY_FRAME;
    let h: LiveUpdateHeader = bytes ? frame.header : { epoch: this._epoch, appliedLocalSeq: this._appliedLocalSeq };
    if (h.epoch < this._epoch) throw new Error(`live update epoch ${h.epoch} after ${this._epoch}`);
    this._epoch = h.epoch;
    this.updates++;
    const eager = !more && this._updateRows + frame.rowCount <= EAGER_DECODE_ROWS;
    this._updateRows = more ? this._updateRows + frame.rowCount : 0;
    const rows: LiveUpdateEvent["rows"] = [];
    const deleted: LiveUpdateEvent["deleted"] = [];
    let deltas: Map<string, LiveCrdtDelta["fields"]> | null = null;
    for (const d of h.crdtDeltas ?? []) (deltas ??= new Map()).set(viewKey(d.view, d.model, d.id), d.fields);
    // Releases this part's host turn already processed: their rows in it are the host's again.
    const reads = h.reads ?? [];
    for (const read of reads) {
      if (!this._releaseAcks.delete(read.reqId)) continue;
      for (const [vk, id] of this._releasing) if (id === read.reqId) this._releasing.delete(vk);
    }
    if (!more) {
      const rejects = [...this._heldRejects, ...(h.rejects ?? [])];
      const confirmed = [...this._heldConfirmed, ...(h.confirmed ?? [])];
      // A result names a row whose release is under way: shown now, the view would lack the row
      // until the host sent it again. The whole update waits for the one that answers the release.
      const results = new Map(this._heldResults);
      for (const r of h.results ?? []) results.set(r.subId, r);
      more = [...results.values()].some((r) => this.namesReleasing(r));
      this._heldRejects = more ? rejects : [];
      this._heldConfirmed = more ? confirmed : [];
      if (more) this._heldAck = Math.max(this._heldAck, Math.min(h.appliedLocalSeq, ackCap ?? Infinity));
      else if (rejects.length > 0 || confirmed.length > 0) h = { ...h, rejects, confirmed };
    }
    const show = (vk: string, { held, ref, gone }: HeldPart): void => {
      this._rows.set(vk, held);
      if (this._staleRows?.size) this._staleRows.delete(vk);
      rows.push(ref);
      if (gone) deleted.push(ref);
    };
    if (!more) {
      for (const [vk, part] of this._heldRows) show(vk, part);
      this._heldRows.clear();
    }
    let i = 0;
    const releasing = this._releasing.size > 0;
    for (const rv of h.rowViews ?? []) {
      for (let n = 0; n < rv.count; n++, i++) {
        const key = frame.keyAt(i);
        const vk = viewKey(rv.view, key.model, key.id);
        // Taken before the host processed this tab's release of the row: the host forgets it.
        if (releasing && this._releasing.has(vk)) continue;
        const delta = deltas?.get(vk);
        let held: HeldRow;
        let gone = false;
        if (delta) {
          // A CRDT delta: applied to the held row when the row is read (most rows of a large
          // update are never read: RFC 0004 section 10.8). None held: the tab released it and the
          // host has not seen that yet (it forgets the row when it does), so the delta is dropped.
          const base = this._heldRows.get(vk)?.held ?? this._rows.get(vk);
          if (!base) continue;
          held = { frame, index: i, delta: { base, fields: delta }, depth: (base.decoded ? 0 : (base.depth ?? 0)) + 1 };
          if (eager || held.depth! > MAX_DELTA_CHAIN) this.decodeHeld(held);
          else if (held.depth! >= 2) this.collapseLater(vk, held);
        } else {
          held = eager ? { frame: null, index: i, decoded: frame.rowAt(i).row } : { frame, index: i };
          if (eager) this.rowsDecoded++;
          gone = held.decoded ? isRowDeleted(held.decoded) : frame.deletedAt(i);
        }
        if (this._heldRemovals.size > 0) this._heldRemovals.delete(vk);
        const ref = rv.view !== undefined ? { view: rv.view, model: key.model, id: key.id, vk } : { model: key.model, id: key.id, vk };
        if (more) this._heldRows.set(vk, { held, ref, gone });
        else show(vk, { held, ref, gone });
      }
    }
    for (const r of h.removed ?? []) this._heldRemovals.set(viewKey(r.view, r.model, r.id), r);
    const results: LiveResult[] = [];
    for (const r of h.results ?? []) {
      const req = this._requests.get(r.subId);
      if (!req) continue;
      this._unanswered.delete(r.subId);
      this._heldResults.set(r.subId, r);
      if (!more || this._results.has(r.subId) || this.namesReleasing(r)) continue;
      const view = requestView(req);
      const parts = (r.ids ?? []).flatMap((id): Array<[string, HeldPart]> => {
        const vk = viewKey(view, req.spec.model, id);
        const part = this._heldRows.get(vk);
        return part ? [[vk, part]] : [];
      });
      if (parts.some(([vk]) => this._rows.has(vk) || this._staleRows?.has(vk))) continue;
      for (const [vk, part] of parts) {
        this._heldRows.delete(vk);
        show(vk, part);
      }
      this._heldResults.delete(r.subId);
      this._results.set(r.subId, r);
      results.push(r);
    }
    this._heldReads.push(...reads);
    const removed: LiveUpdateEvent["removed"] = [];
    const rejects: LiveReject[] = [];
    if (!more) {
      for (const read of this._heldReads.splice(0)) {
        this._reads.get(read.reqId)?.(read.found);
        this._reads.delete(read.reqId);
      }
      for (const [vk, r] of this._heldRemovals) {
        this._rows.delete(vk);
        this._staleRows?.delete(vk);
        removed.push(r);
      }
      this._heldRemovals.clear();
      for (const [subId, r] of this._heldResults) {
        if (!this._requests.has(subId)) continue;
        this._results.set(subId, r);
        results.push(r);
      }
      this._heldResults.clear();
      this._appliedLocalSeq = Math.max(this._appliedLocalSeq, Math.min(h.appliedLocalSeq, ackCap ?? Infinity), this._heldAck);
      this._heldAck = 0;
      while (this._unacked.length > 0 && this._unacked[0]!.localSeq <= this._appliedLocalSeq) {
        const w = this._unacked.shift()!;
        if (w.overlay === undefined && !this._durable) this._forwarded.set(w.localSeq, w);
        // A row kept from the host before a rebind that this write deleted, and that the new
        // host did not send: it is gone. Kept, it showed again once the delete's patch settled
        // (`sync loop, regression seed 72278942`).
        if (w.op.op === "delete" && w.overlay === undefined) {
          const vk = viewKey(undefined, w.op.model, w.op.id);
          if (!this._rows.has(vk) && this._staleRows?.delete(vk)) removed.push({ model: w.op.model, id: w.op.id });
        }
      }
      for (const rej of h.rejects ?? []) {
        this.rejects.push(rej);
        rejects.push(rej);
        this._forwarded.delete(rej.localSeq);
        // Refused (its acknowledgement may be capped): never sent again.
        const i = this._unacked.findIndex((w) => w.localSeq === rej.localSeq);
        if (i >= 0) this._unacked.splice(i, 1);
      }
      for (const seq of h.confirmed ?? []) this._forwarded.delete(seq);
      // After a rebind, the first full update re-sent every row a result references: the rest is gone.
      if (this._staleRows && this._rebindRead?.answered && this._unanswered.size === 0) {
        this._rebindRead = null;
        for (const vk of this._staleRows.keys()) {
          const [view, model, id] = vk.split("\u0000") as [string, string, string];
          removed.push({ ...(view ? { view } : {}), model, id });
        }
        this._staleRows = null;
      }
    }
    const ev: LiveUpdateEvent = { header: h, more, rows, deleted, removed, results, rejects, ...(status ? { status } : {}) };
    for (const l of this._listeners) l(h, ev);
    if (!more && this._syncWaiters.length > 0) {
      const oldest = this._unacked[0]?.localSeq ?? Infinity;
      const ready = (w: { answered: boolean; upTo: number }) => w.answered && oldest > w.upTo;
      const done = this._syncWaiters.filter(ready);
      this._syncWaiters = this._syncWaiters.filter((w) => !ready(w));
      for (const w of done) w.resolve();
    }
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
  /**
   * The app's `syncbase.lock.json`: the host takes its schema and its schema version from it,
   * as a `SyncedStore` given the same lockfile does.
   */
  lockfile?: SchemaLockfileLike;
  /** Or the schema itself. */
  schema?: SchemaDescriptor;
  /**
   * Commands run in the host (RFC 0004 section 8.5): `defineCommand` results, as a list or
   * a record. A `command` op expands against the host engine's row when it applies and again
   * on every rebase while it is pending; a name the host does not know is rejected at `mutate`.
   */
  commands?: ReadonlyArray<CommandDefinition<any>> | Readonly<Record<string, CommandDefinition<any>>>;
  /**
   * How the server splits the workspace (the resolver it was given). With a split by sync group,
   * field or a custom rule, the host names the partition of each write: that of the row it holds,
   * or what a new row's data gives.
   */
  partitions?: PartitionResolver;
  /**
   * The app's schema version (default: the lockfile's, else 1). The host saves it with its replica and migrates a
   * replica saved at an older version when it opens it (`migrations`); a tab whose
   * `SyncedStore.schemaVersion` differs is refused at connect (`UpgradeRequiredError`, RFC 0004
   * section 8.9).
   */
  schemaVersion?: number;
  /** Migrations of the app's schema versions (applied by the host when it opens its replica). */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  /** Name of the local database (OPFS directory). */
  dbName?: string;
  /**
   * Build timestamp (ms since epoch) of this bundle. When provided (or injected as
   * `__SYNCBASE_BUILD_TIME__` by `@syncbase/vite`), a newer worker rejects takeover requests
   * from an older build instead of letting an old tab downgrade the active worker.
   */
  buildTime?: number;
}

/** Command names from either `commands` definitions or a schema lockfile's IR. */
function commandNamesOf(
  commands?: ReadonlyArray<CommandDefinition<any>> | Readonly<Record<string, CommandDefinition<any>>>,
  lockfile?: SchemaLockfileLike,
): string[] {
  if (commands) {
    const defs = Array.isArray(commands) ? commands : Object.values(commands);
    return defs.map((c) => c.name);
  }
  return lockfile?.ir.commands?.map((c) => c.name) ?? [];
}

/** Build timestamp injected by `@syncbase/vite` (`define.__SYNCBASE_BUILD_TIME__`), if present. */
function injectedBuildTime(): number | undefined {
  try {
    // eslint-disable-next-line no-undef
    const t = typeof __SYNCBASE_BUILD_TIME__ === "number" ? __SYNCBASE_BUILD_TIME__ : undefined;
    return typeof t === "number" && Number.isFinite(t) && t > 0 ? t : undefined;
  } catch {
    return undefined;
  }
}

declare const __SYNCBASE_BUILD_TIME__: number | undefined;

function hostOptions(opts: SyncbaseHostOptions & { loadWasm: SharedSyncbaseHostOptions["loadWasm"] }): SharedSyncbaseHostOptions {
  const resolved = opts.schema ? null : opts.models || opts.lockfile ? resolveSchema(opts) : null;
  const schema = opts.schema ?? resolved?.schema;
  const { commands, migrations, partitions, models: _models, lockfile: _lockfile, schemaVersion: _version, buildTime: _buildTime, ...rest } = opts;
  const schemaVersion = resolved?.schemaVersion ?? opts.schemaVersion;
  return {
    ...rest,
    ...(schema ? { schema } : {}),
    ...(opts.dbName ? { dbName: opts.dbName } : {}),
    opfsOptions: {
      ...opts.opfsOptions,
      ...(commands ? { commands } : {}),
      ...(schemaVersion !== undefined ? { schemaVersion } : {}),
      ...(migrations ? { migrations } : {}),
      ...(partitions ? { partitions } : {}),
    },
  };
}

/**
 * The host in this process: `connect()` returns a tab's port (frames by
 * reference, delivered in a microtask).
 */
export function createInProcessHost(opts: SyncbaseHostOptions & { wasm?: RustWasmModule }): {
  host: SharedSyncbaseHost;
  connect(): SharedPortLike;
  connectClient(userId?: string): LiveHostClient;
  /** Resolves once every queued host task and update delivery ran. */
  settled(): Promise<void>;
  /** The host has an upstream transport (a `SyncedStore` on it syncs). */
  readonly upstream: boolean;
  readonly files?: SyncbaseFiles;
  readonly dbName: string;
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
    connectClient: (userId) => new LiveHostClient(connect(), userId),
    // Tabs post their live messages at the end of a turn (`LiveHostClient.send`), and the port
    // delivers them a microtask later: those reach the host before it is asked whether it settled.
    settled: async () => {
      await Promise.resolve();
      await Promise.resolve();
      return host.settled();
    },
    upstream: Boolean(opts.transport || opts.createTransport),
    files: opts.transport?.files,
    dbName: opts.dbName ?? "syncbase",
  };
}

interface WorkerGlobalLike {
  close?: () => void;
  location?: { href: string };
  name?: string;
  importScripts?: (...urls: string[]) => void;
  onconnect?: ((ev: { ports: ReadonlyArray<SharedPortLike> }) => void) | null;
  postMessage?: (data: unknown, transfer?: unknown[]) => void;
  addEventListener?: (type: "message", listener: (ev: { data: unknown; ports?: ReadonlyArray<SharedPortLike> }) => void) => void;
}

/**
 * The message a tab posts to a dedicated host worker to hand it a port of its own
 * (`createBrowserSyncbase` without SharedWorker: the Web-Locks leader's worker serves the leader
 * tab and, relayed, every other tab, each on its own `MessageChannel`).
 */
export const ATTACH_PORT_MESSAGE = "syncbase:attachPort";

/** Whether this worker was started with `type: "module"`: `importScripts` throws in one, also without arguments. */
function isModuleWorker(scope: WorkerGlobalLike): boolean {
  try {
    scope.importScripts?.();
    return false;
  } catch {
    return true;
  }
}

/**
 * The worker entry an app bundles (RFC 0004 section 8.1):
 *
 * ```ts
 * // syncbase.worker.ts
 * import { serveSyncbaseHost } from "@syncbase/client";
 * import { models, commands, migrations } from "./schema";
 * serveSyncbaseHost({ models, commands, migrations });
 * ```
 *
 * In a SharedWorker every connecting tab gets a port. In a dedicated worker each
 * `{ type: ATTACH_PORT_MESSAGE }` message brings a tab's port (transferred), and the worker
 * itself is one more port for a single owner that talks to it directly (benchmarks, tests).
 */
export function serveSyncbaseHost(opts: SyncbaseHostOptions): SharedSyncbaseHost {
  const loadWasm =
    opts.loadWasm ??
    (async () => {
      const mod = (await import("@syncbase/wasm")) as { loadSyncbaseWasm: () => Promise<RustWasmModule> };
      return mod.loadSyncbaseWasm();
    });
  const scope = globalThis as unknown as WorkerGlobalLike;
  const resolved = hostOptions({ ...opts, loadWasm });
  const compat = resolved.schema
    ? hostCompatKey({
        schemaVersion: resolved.opfsOptions?.schemaVersion ?? 1,
        schema: resolved.schema,
        protocol: HOST_PROTOCOL,
        commands: commandNamesOf(opts.commands, opts.lockfile),
      })
    : undefined;
  const buildTime = opts.buildTime ?? injectedBuildTime();
  // A host that handed its replica to another build's host ends its worker, and a SharedWorker
  // says where it runs when it asks for the replica, so the other build's tabs can join it.
  const address =
    "onconnect" in scope && scope.location
      ? {
          url: scope.location.href,
          name: scope.name ?? "",
          module: isModuleWorker(scope),
          protocol: HOST_PROTOCOL,
          ...(compat ? { compat } : {}),
          ...(buildTime !== undefined ? { buildTime } : {}),
        }
      : undefined;
  const host = new SharedSyncbaseHost({ ...resolved, worker: { close: () => scope.close?.(), ...(address ? { address } : {}) } });
  if ("onconnect" in scope) {
    scope.onconnect = (ev) => {
      for (const port of ev.ports) host.attachPort(port);
    };
  } else if (scope.postMessage && scope.addEventListener) {
    const self = scope;
    const isAttach = (data: unknown) => (data as { type?: unknown } | null)?.type === ATTACH_PORT_MESSAGE;
    self.addEventListener!("message", (ev) => {
      if (isAttach(ev.data) && ev.ports?.[0]) host.attachPort(ev.ports[0]);
    });
    host.attachPort({
      postMessage: (data, transfer) => self.postMessage!(data, transfer),
      addEventListener: (_t, l) =>
        self.addEventListener!("message", (ev) => {
          if (!isAttach(ev.data)) l(ev);
        }),
    });
  }
  return host;
}
