/**
 * The main-thread cache of RFC 0004 (sections 4, 6.5, 9 and 10.1): what a
 * `SyncedStore` built on an engine host reads instead of an engine.
 *
 * - **Live entries**: one per query key (spec, mode, view, ids), each a
 *   subscription on the host. An entry keeps the last result the host sent
 *   and a version signal that changes only when that result changes (same
 *   ids, order, totals, cursor: same object). It lives while something
 *   watches its signal, and `retainMs` after the last read or watcher, so a
 *   remount (React StrictMode, a route back) finds it without a round trip.
 * - **Rows** are the host's, by view (`LiveHostClient`); a model instance per
 *   (view, model, id) shows its row, decoded on first read. Rows referenced
 *   by a live entry are pinned; the others sit in an LRU of `maxRows` and go
 *   back to the host in one `release` per turn.
 * - **Patch layer**: this tab's writes the host has not processed, in order.
 *   A row shows the host's row with them applied (field overwrites of
 *   `put`, `patch`, `delete`; commands and CRDT updates are not previewed).
 *   An entry is dropped in the same synchronous step that applies the
 *   update whose `appliedLocalSeq` covers it, or that rejects it.
 *
 * The cache evaluates no filter, sort or merge: result membership and order
 * are the host's. A write the patch layer shows changes rows, never results,
 * except that a row the tab deleted leaves every result at once (it no
 * longer exists for this tab), see `items`.
 *
 * Cost of applying an update: proportional to the rows it carries and the
 * results that changed (their ids). Rows are decoded lazily above
 * `EAGER_DECODE_ROWS` per update; a model instance is created when a result
 * is read, and decodes its row when a field is read.
 */

import { type Signal, batch, isCapturingRender, runInTransition, signal, suspendOn } from "@syncbase/reactive";
import { getModelMeta, type ModelClass } from "./decorators.ts";
import type { LiveHostClient, LiveHostStatus, LiveMode, LiveResult, LiveSubscribeRequest, LiveUpdateEvent } from "./host.ts";
import { viewKey } from "./host.ts";
import type { Model, RowSource } from "./model.ts";
import type { QuerySpec } from "./query-types.ts";
import { type MutationOp, type RowKey, type RowState, isRowDeleted } from "./types.ts";
import type { StreamRelayFrame } from "./types.ts";

export type LiveEntryStatus = "pending" | "ready" | "error";

/** What a live entry subscribes to. */
export interface LiveQueryKey {
  spec: QuerySpec;
  mode: LiveMode;
  overlay?: string;
  ids?: string[];
  /** The partial slice the query reads (not part of its identity: it follows from the spec). */
  slice?: LiveSubscribeRequest["slice"];
}

/** Main-thread work counters (benchmarks and the "nothing scales with loaded rows" test). */
export interface CacheStats {
  /** Updates applied (all parts). */
  updates: number;
  /** Rows that arrived. */
  rowsReceived: number;
  /** Model instances created. */
  modelsCreated: number;
  /** Model instances re-hydrated from a row (a decode each). */
  modelsHydrated: number;
  /** Instances whose row changed while unobserved: they decode it on their next read (counted then, RFC 0004 10.13). */
  modelsMarkedStale: number;
  /** Results that changed and were applied. */
  resultsApplied: number;
  /** Results the host sent again unchanged (kept their identity). */
  resultsUnchanged: number;
  /** Result item arrays built, and their total length. */
  itemArrays: number;
  itemArrayLength: number;
  /** Rows released to the host (LRU). */
  released: number;
}

/** Writes `onReject` can still name (`HostCache._sent`). */
const SENT_WRITES_KEPT = 16_384;

const DELETED_ROW: RowState = { fields: {}, deletedAt: 1, recreatedSeq: 0, syncGroups: [], updatedSeq: 0 };

function sameResult(a: LiveResult, b: LiveResult): boolean {
  if (a.error !== b.error || a.total !== b.total || (a.hasNext ?? false) !== (b.hasNext ?? false) || a.count !== b.count) return false;
  const ai = a.ids ?? [];
  const bi = b.ids ?? [];
  if (ai.length !== bi.length) return false;
  for (let i = 0; i < ai.length; i++) if (ai[i] !== bi[i]) return false;
  if (JSON.stringify(a.nextCursor) !== JSON.stringify(b.nextCursor)) return false;
  if (JSON.stringify(a.scores) !== JSON.stringify(b.scores)) return false;
  return JSON.stringify(a.aggregate) === JSON.stringify(b.aggregate);
}

/** Apply one write of the patch layer to a row (a field overwrite; `undefined`: no row). */
export function applyPatch(base: RowState | undefined, op: MutationOp): RowState | undefined {
  switch (op.op) {
    case "put": {
      const fields = { ...(base?.fields ?? {}) };
      for (const [k, v] of Object.entries(op.fields)) fields[k] = { seq: fields[k]?.seq ?? 0, kind: "scalar", value: v };
      return {
        ...(base ?? { updatedSeq: 0, syncGroups: [] }),
        fields,
        deletedAt: null,
        recreatedSeq: 0,
        syncGroups: op.syncGroups.length > 0 ? [...op.syncGroups] : (base?.syncGroups ?? []),
      };
    }
    case "patch": {
      if (!base) return undefined;
      const fields = { ...base.fields };
      for (const [k, v] of Object.entries(op.fields)) fields[k] = { seq: fields[k]?.seq ?? 0, kind: "scalar", value: v };
      return { ...base, fields, ...(op.syncGroups ? { syncGroups: [...op.syncGroups] } : {}) };
    }
    case "delete":
      if (!base) return undefined;
      return { ...base, deletedAt: Number.MAX_SAFE_INTEGER, recreatedSeq: 0, ...(op.syncGroups ? { syncGroups: [...op.syncGroups] } : {}) };
    default:
      // Commands and CRDT updates are not previewed: their effect arrives with the host's update.
      return base;
  }
}

/** Whether the patch layer previews `op` (RFC 0004 section 6.5). */
const previews = (op: MutationOp) => op.op === "put" || op.op === "patch" || op.op === "delete";

interface PatchEntry {
  localSeq: number;
  view: string | undefined;
  op: MutationOp;
  /** What the entry shows: the op itself, or a command's preview ops (field overwrites). */
  shows: MutationOp[];
  /** A host processed it (its update covered it); it still shows over a kept row (RFC 0004 10.9). */
  processed?: boolean;
}

export class LiveEntry {
  readonly key: string;
  readonly req: Omit<LiveSubscribeRequest, "subId">;
  readonly model: string;
  readonly view: string | undefined;
  subId: number | null = null;
  /** The partial slice the query binds (RFC 0004 section 6.8), if any. */
  slice: LiveSubscribeRequest["slice"] | undefined;
  result: LiveResult | null = null;
  /** Bumped when the result changes; watched by views that read it. */
  readonly version: Signal<number>;
  watchers = 0;
  holds = 0;
  lastUsed = 0;
  /** Ids this entry pins (rows and point reads). */
  pinned: readonly string[] = [];
  items: { result: LiveResult; deletes: number; items: Model[] } | null = null;
  /** View keys of ids its items left out for lack of a row (`HostCache.items`). */
  awaiting: string[] | null = null;
  private _ready: { promise: Promise<void>; resolve: () => void } | null = null;

  constructor(key: string, req: Omit<LiveSubscribeRequest, "subId">, onWatched: () => void, onUnwatched: () => void) {
    this.key = key;
    this.req = req;
    this.model = req.spec.model;
    this.view = req.overlay ?? (req.confirmed ? "__confirmed" : undefined);
    this.version = signal(0, { onWatched, onUnwatched });
  }

  get status(): LiveEntryStatus {
    if (!this.result) return "pending";
    return this.result.error ? "error" : "ready";
  }

  /** Resolves when the first result arrived. */
  ready(): Promise<void> {
    if (this.result) return Promise.resolve();
    if (!this._ready) {
      let resolve!: () => void;
      const promise = new Promise<void>((r) => {
        resolve = r;
      });
      this._ready = { promise, resolve };
    }
    return this._ready.promise;
  }

  /** @internal */
  _settle(): void {
    this._ready?.resolve();
    this._ready = null;
  }
}

export interface HostCacheOptions {
  client: LiveHostClient;
  /** Model classes by name. */
  ctorOf(model: string): ModelClass | undefined;
  /** Instances of the default view are the store's pool (`SyncedStore` passes it). */
  defaultPool: Map<string, Map<string, Model>>;
  /** Creates an instance bound to the store. */
  construct(ctor: ModelClass, id: string): Model;
  /** Unwatched rows kept (default 5,000, RFC 0004 section 9). */
  maxRows?: number;
  /** How long an entry nobody watches stays (default 30 s). */
  retainMs?: number;
  /** Rows of a model arrived or went (the store's model version signal). */
  onModelRows?(model: string): void;
  /** The host's status (sync cursor, pending writes). */
  onStatus?(status: LiveHostStatus): void;
  /** A host or server reject of this tab's write. */
  onReject?(reject: { localSeq: number; clientEventId: string; error: string; op?: MutationOp; overlay?: string }): void;
  /** An entry is about to go (its retention ran out, or memory pressure). */
  onEntryDropped?(entry: LiveEntry): void;
}

/** What the cache keeps about an instance it made (`Model._rowSlot`). */
interface RowSlot {
  view: string | undefined;
  model: string;
  id: string;
  vk: string;
  /** The held row (`LiveHostClient.heldRef`) the instance last decoded. */
  held: object | undefined;
  /** The instance's lazy row: the tab's row, noting which held row it was. */
  read: () => RowState | undefined;
}

export class HostCache implements RowSource {
  readonly client: LiveHostClient;
  /**
   * Moves once per update part that brought rows (`RowSource`): an instance compares its held row
   * when read next, instead of the update marking each changed instance (RFC 0004 10.13).
   */
  gen = 0;
  /** Instances whose row is read now, edited or shown deleted (`RowSource.watch`): updates decode these at once. */
  private readonly _watching = new Set<Model>();
  readonly stats: CacheStats = {
    updates: 0,
    rowsReceived: 0,
    modelsCreated: 0,
    modelsHydrated: 0,
    modelsMarkedStale: 0,
    resultsApplied: 0,
    resultsUnchanged: 0,
    itemArrays: 0,
    itemArrayLength: 0,
    released: 0,
  };
  maxRows: number;
  readonly retainMs: number;
  private readonly _opts: HostCacheOptions;
  private readonly _entries = new Map<string, LiveEntry>();
  private readonly _bySub = new Map<number, LiveEntry>();
  private readonly _pins = new Map<string, number>();
  /** Unpinned rows, oldest first. */
  private readonly _lru = new Map<string, { view: string | undefined; model: string; id: string }>();
  /** Instances of named overlays and the confirmed view. */
  private readonly _viewPools = new Map<string, Map<string, Map<string, Model>>>();
  private readonly _patches: PatchEntry[] = [];
  private readonly _patchByKey = new Map<string, PatchEntry[]>();
  /** Rows the patch layer deleted, by view (`items` leaves them out); `_deletes` counts changes. */
  private readonly _deleted = new Set<string>();
  private _deletes = 0;
  /**
   * Entries whose items left out an id the tab held no row for, by the row's view key. A row
   * can come after the result naming it (a row dropped while the tab's release of it was in
   * flight is sent again when the host processes the release, with no change to the result),
   * so its arrival rebuilds those entries' items.
   */
  private readonly _awaitingRows = new Map<string, Set<LiveEntry>>();
  private readonly _writeWaiters: Array<{ localSeq: number; resolve: () => void; reject: (e: Error) => void }> = [];
  /**
   * Writes of this tab the host has not processed, by `localSeq` (all ops, commands and CRDT
   * updates included): a query of their model and view may change when the host answers them
   * (`writesInFlight`, `useQueryPending`). `_inFlightVersion` changes when the set does.
   */
  private readonly _inFlight = new Map<number, string>();
  private readonly _inFlightByKey = new Map<string, number>();
  private readonly _inFlightVersion = signal(0);
  /**
   * Writes sent and not yet confirmed or rejected by the server, by `localSeq`, so `onReject`
   * can name the write a server reject refers to (it may come long after the host's
   * acknowledgement). Bounded: the oldest go past `SENT_WRITES_KEPT` (writes the server never
   * settles, e.g. a discarded overlay's).
   */
  private readonly _sent = new Map<number, { op: MutationOp; overlay?: string }>();
  private readonly _releases = new Map<string | undefined, RowKey[]>();
  private _releaseScheduled = false;
  private _sweep: ReturnType<typeof setTimeout> | null = null;
  private _sweepAt = Infinity;
  private _disposed = false;
  private readonly _offUpdate: () => void;

  constructor(opts: HostCacheOptions) {
    this._opts = opts;
    this.client = opts.client;
    this.maxRows = opts.maxRows ?? 5_000;
    this.retainMs = opts.retainMs ?? 30_000;
    this._offUpdate = this.client.onUpdate((_h, ev) => this.applyUpdate(ev));
  }

  dispose(): void {
    this._disposed = true;
    for (const m of [...this._watching]) this.release(m);
    this._offUpdate();
    if (this._sweep) clearTimeout(this._sweep);
  }

  // -- entries -----------------------------------------------------------------

  /** The entry of `key` (subscribed on first use); `touch` counts a read. */
  entry(q: LiveQueryKey): LiveEntry {
    const req: Omit<LiveSubscribeRequest, "subId"> = {
      spec: q.spec,
      mode: q.mode,
      ...(q.overlay !== undefined ? { overlay: q.overlay } : {}),
      ...(q.ids ? { ids: q.ids } : {}),
    };
    const key = JSON.stringify(req);
    let e = this._entries.get(key);
    if (!e) {
      const sent = q.slice ? { ...req, slice: q.slice } : req;
      const created: LiveEntry = new LiveEntry(
        key,
        req,
        () => {
          created.watchers++;
        },
        () => {
          created.watchers--;
          this.touch(created);
        },
      );
      e = created;
      if (q.slice) e.slice = q.slice;
      this._entries.set(key, e);
      e.subId = this.client.subscribe(sent);
      this._bySub.set(e.subId, e);
    }
    this.touch(e);
    return e;
  }

  /** The entry of `q` if it is subscribed (no subscription is made, no read counted). */
  peek(q: LiveQueryKey): LiveEntry | undefined {
    return this._entries.get(JSON.stringify({ spec: q.spec, mode: q.mode, ...(q.overlay !== undefined ? { overlay: q.overlay } : {}), ...(q.ids ? { ids: q.ids } : {}) }));
  }

  /** Keep `e` while held (a watched collection, a preload in flight). */
  hold(e: LiveEntry): () => void {
    e.holds++;
    let done = false;
    return () => {
      if (done) return;
      done = true;
      e.holds--;
      this.touch(e);
    };
  }

  entries(): LiveEntry[] {
    return [...this._entries.values()];
  }

  /** A read of `e`: it stays at least `retainMs` from now. */
  touch(e: LiveEntry): void {
    e.lastUsed = Date.now();
    this.scheduleSweep(e.lastUsed + this.retainMs);
  }

  private scheduleSweep(at: number): void {
    if (this._disposed || at >= this._sweepAt) return;
    if (this._sweep) clearTimeout(this._sweep);
    this._sweepAt = at;
    const t = setTimeout(() => {
      this._sweep = null;
      this._sweepAt = Infinity;
      this.sweep();
    }, Math.max(0, at - Date.now()) + 1);
    if (typeof t === "object" && "unref" in t && typeof t.unref === "function") t.unref();
    this._sweep = t;
  }

  /** Drop entries nobody watched or held for `retainMs`. */
  sweep(now = Date.now()): void {
    let next = Infinity;
    for (const e of [...this._entries.values()]) {
      if (e.watchers > 0 || e.holds > 0) continue;
      const due = e.lastUsed + this.retainMs;
      if (due <= now) this.drop(e);
      else next = Math.min(next, due);
    }
    if (next !== Infinity) this.scheduleSweep(next);
    this.evict();
  }

  /** Unsubscribe `e` now; its rows go to the LRU. */
  drop(e: LiveEntry): void {
    if (this._entries.get(e.key) !== e) return;
    this._opts.onEntryDropped?.(e);
    this._entries.delete(e.key);
    if (e.subId !== null) {
      this._bySub.delete(e.subId);
      this.client.unsubscribe(e.subId);
      e.subId = null;
    }
    this.repin(e, []);
    this.stopAwaiting(e);
    e._settle();
  }

  private stopAwaiting(e: LiveEntry): void {
    if (!e.awaiting) return;
    for (const vk of e.awaiting) {
      const set = this._awaitingRows.get(vk);
      set?.delete(e);
      if (set?.size === 0) this._awaitingRows.delete(vk);
    }
    e.awaiting = null;
  }

  // -- reads -------------------------------------------------------------------

  /** Read `e` in a view: `suspend` throws its first result's Promise while pending. */
  read(e: LiveEntry, suspend: boolean | undefined): LiveResult | null {
    e.version.get();
    this.touch(e);
    if (!e.result) {
      // In a render the read is deferred: the render's other reads subscribe in the same pass.
      if (suspend ?? isCapturingRender()) suspendOn(e.ready());
      return null;
    }
    if (e.result.error) throw new Error(e.result.error);
    return e.result;
  }

  /** The models of a rows / point-read result, in order (rows the tab deleted are left out). */
  items(e: LiveEntry, result: LiveResult): Model[] {
    const cached = e.items;
    if (cached && cached.result === result && cached.deletes === this._deletes) return cached.items;
    const ids = result.ids ?? [];
    const out: Model[] = [];
    const checkDeletes = this._deleted.size > 0;
    this.stopAwaiting(e);
    for (const id of ids) {
      const vk = viewKey(e.view, e.model, id);
      if (checkDeletes && this._deleted.has(vk)) continue;
      // A server answer keeps its ids until the query runs locally (RFC 0004 section 6.8): a row
      // deleted since is gone from the tab, and its old instance is not shown. A row still to
      // come shows when it arrives.
      if (!this.client.has(e.model, id, e.view) && !this._patchByKey.has(vk)) {
        (e.awaiting ??= []).push(vk);
        let set = this._awaitingRows.get(vk);
        if (!set) this._awaitingRows.set(vk, (set = new Set()));
        set.add(e);
        continue;
      }
      const m = this.model(e.view, e.model, id);
      if (m) out.push(m);
    }
    this.stats.itemArrays++;
    this.stats.itemArrayLength += out.length;
    // The same models in the same order: the same array (React memo, identity rule).
    const prev = cached?.items;
    const same = prev !== undefined && prev.length === out.length && out.every((m, i) => m === prev[i]);
    const items = same ? prev : out;
    e.items = { result, deletes: this._deletes, items };
    return items;
  }

  /** The instance of a row (created, not decoded, when the tab holds the row). */
  model(view: string | undefined, model: string, id: string): Model | undefined {
    const pool = this.pool(view, model);
    const existing = pool.get(id);
    if (existing) return existing;
    const vk = viewKey(view, model, id);
    if (!this.client.has(model, id, view) && !this._patchByKey.has(vk)) return undefined;
    const ctor = this._opts.ctorOf(model);
    if (!ctor) return undefined;
    const m = this._opts.construct(ctor, id);
    const slot: RowSlot = {
      view,
      model,
      id,
      vk,
      held: undefined,
      read: () => {
        slot.held = this.client.heldRef(vk);
        return this.row(view, model, id);
      },
    };
    m._setLazyRow(slot.read);
    m._setRowSource(this, slot);
    pool.set(id, m);
    this.stats.modelsCreated++;
    return m;
  }

  /** `RowSource`: on a read after an update, an instance whose held row changed reads it again. */
  check(m: Model): void {
    const s = m._rowSlot as RowSlot | undefined;
    if (!s || m._isLazy || this.client.heldRef(s.vk) === s.held) return;
    m._setLazyRow(s.read, true);
    this.stats.modelsMarkedStale++;
  }

  /**
   * `RowSource`: `m` is read now, edited, or shown deleted to a list (`on`), or no longer. The set
   * holds only such instances of the pools: one dropped from its pool is detached (`release`).
   */
  watch(m: Model, on: boolean): void {
    if (on) this._watching.add(m);
    else this._watching.delete(m);
  }

  /** An instance leaves its pool: it is neither watched nor checked any more. */
  release(m: Model): void {
    m._detachRowSource();
  }

  /** @internal Instances updates decode at once (`watch`). */
  get watchedCount(): number {
    return this._watching.size;
  }

  /** An instance a new store made (`_saveNewModel`): it reads the tab's row from now on. */
  adopt(m: Model, model: string): void {
    const vk = viewKey(undefined, model, m.id);
    const slot: RowSlot = {
      view: undefined,
      model,
      id: m.id,
      vk,
      held: this.client.heldRef(vk),
      read: () => {
        slot.held = this.client.heldRef(vk);
        return this.row(undefined, model, m.id);
      },
    };
    m._setRowSource(this, slot);
  }

  /** Whether the tab holds a live (not deleted) row of `(view, model, id)`. */
  cached(view: string | undefined, model: string, id: string): boolean {
    const r = this.row(view, model, id);
    return r !== undefined && !isRowDeleted(r);
  }

  pool(view: string | undefined, model: string): Map<string, Model> {
    let byModel: Map<string, Map<string, Model>>;
    if (view === undefined) byModel = this._opts.defaultPool;
    else {
      let p = this._viewPools.get(view);
      if (!p) {
        p = new Map();
        this._viewPools.set(view, p);
      }
      byModel = p;
    }
    let pool = byModel.get(model);
    if (!pool) {
      pool = new Map();
      byModel.set(model, pool);
    }
    return pool;
  }

  private readonly _streamOverlay = new Map<string, Map<string, StreamRelayFrame>>();

  private streamOpen(frame: StreamRelayFrame) {
    const row = this.client.row(frame.model, frame.id, "__confirmed") ?? this.client.row(frame.model, frame.id);
    return row && !isRowDeleted(row) && row.updatedSeq === frame.baseSeq;
  }

  streamRelay(frame: StreamRelayFrame) {
    if (!this.streamOpen(frame)) return;
    const key = viewKey(undefined, frame.model, frame.id);
    let fields = this._streamOverlay.get(key);
    if (!fields) this._streamOverlay.set(key, fields = new Map());
    const prior = fields.get(frame.field);
    if (prior?.scopeKey === frame.scopeKey && prior.baseSeq === frame.baseSeq &&
        (prior.attempt > frame.attempt || (prior.attempt === frame.attempt && prior.streamSeq >= frame.streamSeq))) return;
    fields.set(frame.field, frame);
    this.rehydrate(undefined, frame.model, frame.id, true);
  }

  clearStream(scopeKey: string, rows?: RowKey[], seq = Infinity) {
    for (const [key, fields] of this._streamOverlay) {
      let changed: RowKey | undefined;
      for (const [name, f] of fields) {
        if (scopeKey !== f.scopeKey || (rows && (seq <= f.baseSeq || !rows.some(r => r.model === f.model && r.id === f.id)))) continue;
        fields.delete(name);
        changed = f;
      }
      if (!fields.size) this._streamOverlay.delete(key);
      if (changed) this.rehydrate(undefined, changed.model, changed.id, true);
    }
  }

  /** The row the tab shows: the host's with this tab's unprocessed writes applied. */
  row(view: string | undefined, model: string, id: string): RowState | undefined {
    let base = this.client.row(model, id, view);
    const key = viewKey(view, model, id);
    const stream = this._streamOverlay.get(key);
    if (base && stream) {
      base = { ...base, fields: { ...base.fields } };
      for (const [name, f] of stream) {
        const local = [...this._sent.values()].some(({ op, overlay }) => !overlay && op.model === model && op.id === id && "fields" in op && Object.hasOwn(op.fields, name));
        if (!local && this.streamOpen(f)) base.fields[name] = { kind: "scalar", value: f.value, seq: base.updatedSeq };
      }
    }
    const ps = this._patchByKey.get(key);
    if (!ps) return base;
    let r = base;
    for (const p of ps) for (const o of p.shows) if (o.model === model && o.id === id) r = applyPatch(r, o);
    return r;
  }

  /** Rows the tab holds in a view (tests, diagnostics). */
  rowCount(): number {
    return this.client.rowCount;
  }

  // -- writes ------------------------------------------------------------------

  /**
   * Send a write: it shows at once on the rows it overwrites (urgent), and the Promise
   * resolves once the host processed it (rejects when the host refused it).
   */
  write(op: MutationOp, opts: { clientEventId: string; overlay?: string; preview?: MutationOp[]; scopeKey?: string }): Promise<void> {
    const view = opts.overlay;
    const localSeq = this.client.mutate(op, opts);
    this._sent.set(localSeq, { op, ...(view !== undefined ? { overlay: view } : {}) });
    const flightKey = `${view ?? ""}\u0000${op.model}`;
    this._inFlight.set(localSeq, flightKey);
    this._inFlightByKey.set(flightKey, (this._inFlightByKey.get(flightKey) ?? 0) + 1);
    this._inFlightVersion.bump();
    if (this._sent.size > SENT_WRITES_KEPT) this._sent.delete(this._sent.keys().next().value!);
    // A command shows its declared preview (`CommandDefinition.preview`), other ops themselves.
    const shows = (opts.preview ?? [op]).filter(previews);
    if (shows.length > 0) {
      const p: PatchEntry = { localSeq, view, op, shows };
      this._patches.push(p);
      const keys = new Map(shows.map((o) => [viewKey(view, o.model, o.id), o] as const));
      for (const [vk, o] of keys) {
        let list = this._patchByKey.get(vk);
        if (!list) {
          list = [];
          this._patchByKey.set(vk, list);
        }
        list.push(p);
      }
      // One urgent batch: the edit paints in the frame of the event that made it.
      batch(() => {
        for (const [vk, o] of keys) {
          this.markDeleted(vk, view, o.model, o.id);
          this._lru.delete(vk);
          this.rehydrate(view, o.model, o.id, true);
        }
      });
      for (const o of keys.values()) {
        // A row the tab creates and does not hold yet: the host sends it and keeps it current.
        if (o.op === "put" && !this.client.has(o.model, o.id, view)) void this.client.read([{ model: o.model, id: o.id }], view);
      }
    }
    return new Promise<void>((resolve, reject) => {
      this._writeWaiters.push({ localSeq, resolve, reject });
    });
  }

  /** Writes not processed by the host yet. */
  get pendingPatches(): number {
    return this._patches.length;
  }

  /** Patches the host processed that still show over rows kept from a previous host (RFC 0004 10.9). */
  get keptPatches(): number {
    return this._patches.filter((p) => p.processed && p.shows.some((o) => this.client.kept(o.model, o.id, p.view))).length;
  }

  /**
   * Whether writes of this tab to `model` in `view` wait for the host (reactive): results of
   * that model may still change when it answers them.
   */
  writesInFlight(view: string | undefined, model: string): boolean {
    this._inFlightVersion.get();
    return (this._inFlightByKey.get(`${view ?? ""}\u0000${model}`) ?? 0) > 0;
  }

  private markDeleted(vk: string, view: string | undefined, model: string, id: string): void {
    const r = this.row(view, model, id);
    const del = this._patchByKey.has(vk) && r !== undefined && isRowDeleted(r);
    if (del !== this._deleted.has(vk)) {
      if (del) this._deleted.add(vk);
      else this._deleted.delete(vk);
      this._deletes++;
      // Results of the model drop (or get back) the row in the same frame.
      for (const e of this._entries.values()) {
        if (e.model === model && e.view === view && e.result?.ids?.includes(id)) e.version.bump();
      }
    }
  }

  /**
   * Show the current row on an instance that already decoded one. An instance no one reads
   * (a row scrolled away, a result no view renders) is only marked stale: it decodes the row
   * when read again, so an update costs the rows on screen, not the rows held. An instance
   * only a result list watches (its lifecycle: every item of a 2,500-row page) is marked stale
   * too unless the update deletes it or brings it back (RFC 0004 section 10.8).
   */
  private rehydrate(view: string | undefined, model: string, id: string, now = false, vk?: string): void {
    const m = this.pool(view, model).get(id);
    if (!m || m._isLazy) return;
    // Decided here, against the current row: the instance's check of this generation is done.
    m._rowGen = this.gen;
    const slot = m._rowSlot as RowSlot | undefined;
    const stale = !m._isObserved() || (!m._readsRow() && this.client.rowDeleted(model, id, view, vk) === m._shownDeleted);
    if (!now && !m._hasLocalEdits && stale) {
      m._setLazyRow(slot?.read ?? (() => this.row(view, model, id)), true);
      this.stats.modelsMarkedStale++;
      return;
    }
    if (slot) slot.held = this.client.heldRef(slot.vk);
    const r = this.row(view, model, id);
    this.stats.modelsHydrated++;
    if (r) m._hydrateFromRow(r, isRowDeleted(r), true);
    else if (this.client.has(model, id, view) || this._patchByKey.has(viewKey(view, model, id))) return;
    else if (!m.isNew) {
      // No row and no write: a create the host rejected, or a row that went.
      m._hydrateFromRow(DELETED_ROW, true, true);
    }
  }

  // -- updates -----------------------------------------------------------------

  private applyUpdate(ev: LiveUpdateEvent): void {
    this.stats.updates++;
    this.stats.rowsReceived += ev.rows.length;
    const touchedModels = new Set<string>();
    const rehydrate = new Map<string, { view?: string | undefined; model: string; id: string }>();
    const settled: PatchEntry[] = [];
    // Instances check their row against this generation when read next (`RowSource`).
    if (ev.rows.length > 0) this.gen++;
    // Host changes render as a transition (RFC 0004 section 10.4).
    runInTransition(() => {
      // Writes the host processed or refused: their effect is in the host's rows now (or gone).
      if (!ev.more) {
        const applied = this.client.appliedLocalSeq;
        const rejected = new Set(ev.rejects.map((r) => r.localSeq));
        let keep = 0;
        for (const p of this._patches) {
          // A processed write over a row kept from the previous host (one the new host has not
          // sent again) keeps showing until the host sends the row or it goes: settled, the tab
          // showed the kept row without the edit (RFC 0004 10.9).
          if (p.localSeq <= applied) p.processed = true;
          const settles = rejected.has(p.localSeq) || (p.processed === true && !p.shows.some((o) => this.client.kept(o.model, o.id, p.view)));
          if (settles) settled.push(p);
          else this._patches[keep++] = p;
        }
        this._patches.length = keep;
        for (const p of settled) {
          for (const o of p.shows) {
            const vk = viewKey(p.view, o.model, o.id);
            const list = this._patchByKey.get(vk)?.filter((x) => x !== p);
            if (list === undefined) continue;
            if (list.length > 0) this._patchByKey.set(vk, list);
            else this._patchByKey.delete(vk);
            rehydrate.set(vk, { view: p.view, model: o.model, id: o.id });
          }
        }
      }
      for (const r of ev.rows) {
        touchedModels.add(r.model);
        if (!this._pins.has(r.vk)) this.lruTouch(r.vk, r);
      }
      if (this._awaitingRows.size > 0) {
        for (const r of ev.rows) {
          const waiting = this._awaitingRows.get(r.vk);
          if (!waiting) continue;
          for (const e of [...waiting]) {
            this.stopAwaiting(e);
            e.items = null;
            e.version.bump();
          }
        }
      }
      // A result may name a row that went (a server answer's, RFC 0004 section 6.8): item
      // arrays are built again on their next read.
      if (ev.removed.length > 0) this._deletes++;
      const removed = ev.removed.length > 0 ? new Set<string>() : null;
      for (const r of ev.removed) {
        const vk = viewKey(r.view, r.model, r.id);
        removed!.add(vk);
        touchedModels.add(r.model);
        rehydrate.delete(vk);
        this._lru.delete(vk);
        const pool = this.pool(r.view, r.model);
        const m = pool.get(r.id);
        if (m && !this._patchByKey.has(vk)) {
          pool.delete(r.id);
          m._hydrateFromRow(DELETED_ROW, true, true);
          this.release(m);
        }
      }
      // The rows of the update (unique per part), then rows of settled writes it did not bring.
      const marks = this._patchByKey.size > 0 || this._deleted.size > 0;
      // The update's rows are not visited one by one: an instance nobody reads finds its row
      // changed when read next (`check`). Instances read now (or edited, or shown deleted), and
      // rows that arrived deleted (a list watching the instance's lifecycle), decode now.
      if (ev.rows.length > 0) {
        for (const m of this._watching) {
          const s = m._rowSlot as RowSlot;
          if (this.client.heldRef(s.vk) === s.held || removed?.has(s.vk)) continue;
          if (rehydrate.size > 0) rehydrate.delete(s.vk);
          this.rehydrate(s.view, s.model, s.id, false, s.vk);
        }
        for (const r of ev.deleted) {
          if (removed?.has(r.vk)) continue;
          if (rehydrate.size > 0) rehydrate.delete(r.vk);
          this.rehydrate(r.view, r.model, r.id, false, r.vk);
        }
      }
      if (marks) {
        for (const r of ev.rows) {
          if (removed?.has(r.vk)) continue;
          if (this._patchByKey.has(r.vk) || this._deleted.has(r.vk)) this.markDeleted(r.vk, r.view, r.model, r.id);
        }
      }
      for (const [vk, { view, model, id }] of rehydrate) {
        this.rehydrate(view, model, id);
        if (this._patchByKey.has(vk) || this._deleted.has(vk)) this.markDeleted(vk, view, model, id);
      }
      for (const r of ev.results) {
        const e = this._bySub.get(r.subId);
        if (!e) continue;
        if (e.result && sameResult(e.result, r)) {
          this.stats.resultsUnchanged++;
          continue;
        }
        this.stats.resultsApplied++;
        e.result = r;
        if (e.req.mode === "rows" || e.req.mode === "get") this.repin(e, r.error ? [] : (r.ids ?? []));
        e.version.bump();
        e._settle();
      }
      for (const m of touchedModels) this._opts.onModelRows?.(m);
      if (!ev.more && this._inFlight.size > 0) {
        const applied = this.client.appliedLocalSeq;
        const rejected = new Set(ev.rejects.map((r) => r.localSeq));
        let changed = false;
        for (const [seq, key] of this._inFlight) {
          if (seq > applied && !rejected.has(seq)) continue;
          this._inFlight.delete(seq);
          const n = (this._inFlightByKey.get(key) ?? 1) - 1;
          if (n > 0) this._inFlightByKey.set(key, n);
          else this._inFlightByKey.delete(key);
          changed = true;
        }
        if (changed) this._inFlightVersion.bump();
      }
    });
    if (ev.status) this._opts.onStatus?.(ev.status);
    if (!ev.more) {
      const applied = this.client.appliedLocalSeq;
      const rejects = new Map(ev.rejects.map((r) => [r.localSeq, r]));
      for (const rej of ev.rejects) {
        const w = this._sent.get(rej.localSeq);
        this._sent.delete(rej.localSeq);
        this._opts.onReject?.({ ...rej, ...(w ? { op: w.op } : {}), ...(w?.overlay !== undefined ? { overlay: w.overlay } : {}) });
      }
      for (const seq of ev.header.confirmed ?? []) this._sent.delete(seq);
      let keep = 0;
      for (const w of this._writeWaiters) {
        const rej = rejects.get(w.localSeq);
        if (rej) w.reject(new Error(rej.error));
        else if (w.localSeq <= applied) w.resolve();
        else this._writeWaiters[keep++] = w;
      }
      this._writeWaiters.length = keep;
    }
    this.evict();
  }

  private repin(e: LiveEntry, ids: readonly string[]): void {
    const old = e.pinned;
    e.pinned = ids;
    // Only the ids that joined or left the result change a pin: a result reordered by a write
    // (2,500 rows sorted by a field the batch changed) keeps its pins.
    const before = new Set(old);
    const after = new Set(ids);
    for (const id of ids) {
      if (before.has(id)) continue;
      const vk = viewKey(e.view, e.model, id);
      this._pins.set(vk, (this._pins.get(vk) ?? 0) + 1);
      this._lru.delete(vk);
    }
    for (const id of old) {
      if (after.has(id)) continue;
      const vk = viewKey(e.view, e.model, id);
      const n = (this._pins.get(vk) ?? 1) - 1;
      if (n > 0) this._pins.set(vk, n);
      else {
        this._pins.delete(vk);
        if (this.client.has(e.model, id, e.view)) this.lruTouch(vk, { view: e.view, model: e.model, id });
      }
    }
  }

  private lruTouch(vk: string, r: { view?: string; model: string; id: string }): void {
    this._lru.delete(vk);
    this._lru.set(vk, { view: r.view, model: r.model, id: r.id });
  }

  /** Rows pinned by live entries (tests). */
  pinnedCount(): number {
    return this._pins.size;
  }

  /** Unpinned rows cached (tests). */
  lruCount(): number {
    return this._lru.size;
  }

  /**
   * Bound the cache to `maxRows` (pinned and unpinned rows together, RFC 0004 section 9):
   * unpinned rows go first, oldest first, except rows a mounted view still shows or with
   * writes in flight; then, while still over, entries nobody watches or holds (oldest read
   * first), whose rows then go the same way. Rows of watched entries stay whatever their
   * number. Evicted rows go to the host in one `release` per turn.
   */
  evict(): void {
    // Mid-update the new results wait for the last part, so rows they name are not pinned yet:
    // releasing one would make the host re-run the subscription and send it again (an update
    // that never ends). The bound applies again at the end of the update.
    if (this.client.midUpdate) return;
    if (this._pins.size + this._lru.size <= this.maxRows) return;
    this.evictLru();
    if (this._pins.size + this._lru.size <= this.maxRows) return;
    const idle = [...this._entries.values()]
      .filter((e) => e.watchers === 0 && e.holds === 0 && e.pinned.length > 0)
      .sort((a, b) => a.lastUsed - b.lastUsed);
    for (const e of idle) {
      if (this._pins.size + this._lru.size <= this.maxRows) break;
      this.drop(e);
      this.evictLru();
    }
  }

  private evictLru(): void {
    let budget = this._lru.size;
    for (const [vk, r] of this._lru) {
      if (this._pins.size + this._lru.size <= this.maxRows || budget-- <= 0) break;
      // Still on screen: kept, and looked at again last.
      if (!this.releaseRow(vk, r)) this.lruTouch(vk, r);
    }
  }

  /** Let go of the rows of `ids` no query, view or write in flight uses; returns how many went. */
  releaseUnused(model: string, ids: readonly string[]): number {
    let n = 0;
    for (const id of ids) {
      const vk = viewKey(undefined, model, id);
      const r = this._lru.get(vk);
      if (r && this.releaseRow(vk, r)) n++;
    }
    return n;
  }

  private releaseRow(vk: string, r: { view?: string; model: string; id: string }): boolean {
    const pool = this.pool(r.view, r.model);
    const m = pool.get(r.id);
    if (this._patchByKey.has(vk) || m?._isObserved()) return false;
    this._lru.delete(vk);
    if (m) this.release(m);
    pool.delete(r.id);
    this.client.forget(r.model, r.id, r.view);
    this.queueRelease(r.view, { model: r.model, id: r.id });
    return true;
  }

  private queueRelease(view: string | undefined, key: RowKey): void {
    let list = this._releases.get(view);
    if (!list) {
      list = [];
      this._releases.set(view, list);
    }
    list.push(key);
    this.stats.released++;
    if (this._releaseScheduled) return;
    this._releaseScheduled = true;
    queueMicrotask(() => {
      this._releaseScheduled = false;
      for (const [v, keys] of this._releases) {
        // A row that came back meanwhile (a result referenced it again) stays.
        const gone = keys.filter((k) => !this.client.has(k.model, k.id, v));
        if (gone.length > 0) this.client.release(gone, v);
      }
      this._releases.clear();
    });
  }

  /**
   * Forget every row of an overlay that went away (discard, promote); its instances
   * show the rows as deleted.
   */
  dropView(view: string): void {
    const p = this._viewPools.get(view);
    if (!p) return;
    batch(() => {
      for (const pool of p.values())
        for (const m of pool.values()) {
          m._hydrateFromRow(DELETED_ROW, true, true);
          this.release(m);
        }
    });
    this._viewPools.delete(view);
  }

  /** Instances of a model in every view (diagnostics). */
  instanceCount(): number {
    let n = 0;
    for (const p of this._opts.defaultPool.values()) n += p.size;
    for (const v of this._viewPools.values()) for (const p of v.values()) n += p.size;
    return n;
  }

  /** The model of a class (helper for callers holding a ctor). */
  static modelName(ctor: ModelClass): string {
    return getModelMeta(ctor).name;
  }
}
