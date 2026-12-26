import { Signal, type SignalOptions, batch, signal, untrack } from "@syncbase/reactive";
import { CrdtFieldController } from "./crdt.ts";
import { type ModelMeta, getModelMeta } from "./decorators.ts";
import { type ReactiveCollection } from "./collection.ts";
import type { SyncedStore } from "./store.ts";
import { type RowState, type ScalarValue, generateId, isRowDeleted } from "./types.ts";

export interface ModelInitOptions {
  id?: string;
  syncGroups?: string[];
  isNew?: boolean;
}

/**
 * Linear-style base class for all Syncbase models.
 *
 * Subclasses use Stage 3 decorators (`@model`, `@field`, `@belongsTo`, `@hasMany`,
 * `@crdtField`), mutate properties directly, and persist via `await todo.save()`
 * or `await todo.delete()`.
 */
/**
 * Persistence lifecycle of a model instance:
 *
 * ```
 * new --save()--> persisted --delete()--> deleted
 * new|persisted|deleted --server row hydrated--> persisted (or deleted if tombstoned)
 * ```
 */
export type ModelLifecycle = "new" | "persisted" | "deleted";

/**
 * @internal Where an instance of the host's cache reads its row (RFC 0004 section 10.13). An
 * update moves `gen` once instead of marking every instance whose row changed: an instance
 * checks on its next read whether its row changed since it read it (`check`). Instances whose
 * row something reads now (`watch`: a field or version with observers, a CRDT document, a
 * local edit, a deleted look) are few, and the update decodes those at once.
 */
export interface RowSource {
  readonly gen: number;
  check(m: Model): void;
  watch(m: Model, on: boolean): void;
}

/** @internal What an instance shows when its row went. */
export const DELETED_ROW: RowState = { fields: {}, deletedAt: 1, recreatedSeq: 0, syncGroups: [], updatedSeq: 0 };

/**
 * Unwrap a tracking snapshot Proxy back to its underlying live `Model`
 * instance (or return the model as-is if already live).
 */
export function unwrapModel<T extends Model>(model: T): T {
  const live = (model as unknown as { _liveModel?: T })._liveModel;
  return live ?? model;
}

export abstract class Model {
  readonly id: string;
  private _store: SyncedStore | null;
  /** Reactive so `isDeleted` readers re-render when a tombstone arrives. */
  private readonly _lifecycle: Signal<ModelLifecycle>;
  /** The host cache's row source (`RowSource`), the generation last checked, and its data. */
  private _rowSrc: RowSource | null = null;
  /** @internal */
  _rowGen = 0;
  /** @internal The row source's own data about this instance. */
  _rowSlot: unknown = undefined;
  /** Whether the row source has this instance in its watched set (`_syncWatch`). */
  private _watched = false;
  private _watchOpts: SignalOptions<unknown> | undefined = undefined;
  /** Monotonic per-row version signal driving structural-sharing snapshots & `useModel`. */
  private readonly _rowVersion = this._sig(0);
  private readonly _fieldSignals = new Map<string, Signal<unknown>>();
  /** Each field's initializer value (or `default`), for a row that lacks the field. */
  private _fieldInits: Map<string, unknown> | undefined;
  private readonly _dirtyFields = new Map<string, ScalarValue>();
  private readonly _crdtControllers = new Map<string, CrdtFieldController<any>>();
  private readonly _collections = new Map<string, ReactiveCollection<any>>();
  private _explicitSyncGroups?: string[];
  /**
   * The row this instance shows, not decoded yet (a store on the host's cache creates
   * instances for result ids without decoding their rows, RFC 0004 section 7.3): read on
   * first access to a field, the lifecycle or the row version.
   */
  private _lazyRow: (() => RowState | undefined) | null = null;
  /** The lazy row is all there is (`_hydrateFromRow` with `exact`). */
  private _lazyExact = false;

  constructor(store?: SyncedStore | null, initial?: Record<string, unknown>, opts?: ModelInitOptions) {
    this.id = opts?.id ?? (typeof initial?.id === "string" ? initial.id : generateId());
    this._store = store ?? null;
    this._lifecycle = this._sig<ModelLifecycle>((opts?.isNew ?? true) ? "new" : "persisted");
    this._explicitSyncGroups = opts?.syncGroups;

    if (initial) {
      for (const [k, v] of Object.entries(initial)) {
        if (k === "id") continue;
        if (v !== undefined && this.modelMeta.crdtFields.has(k)) throw new Error(`Cannot create ${this.modelName} with a value for the CRDT field '${k}': edit its document`);
        // A created value is not the field's initializer: a row that later lacks the field
        // shows the class's initializer or default, not what the instance was created with.
        const existing = this._fieldSignals.get(k);
        if (!existing) this._fieldSignals.set(k, this._sig(v));
        else if (existing.peek() === undefined) existing.set(v);
      }
    }
  }

  get modelMeta(): ModelMeta {
    return getModelMeta(this.constructor);
  }

  get modelName(): string {
    return this.modelMeta.name;
  }

  get lifecycle(): ModelLifecycle {
    this._ensureHydrated();
    return this._lifecycle.get();
  }

  get isNew(): boolean {
    this._ensureHydrated();
    return this._lifecycle.peek() === "new";
  }

  /** @internal Unsaved local edits or an unsaved create, without decoding a lazy row. */
  get _hasLocalEdits(): boolean {
    return this._dirtyFields.size > 0 || this._lifecycle.peek() === "new";
  }

  get isDirty(): boolean {
    return this._dirtyFields.size > 0 || this.isNew;
  }

  get isDeleted(): boolean {
    this._ensureHydrated();
    return this._lifecycle.get() === "deleted";
  }

  /** Internal per-row version signal used by React snapshot proxies & `useModel`. */
  get _rowVersionSignal(): Signal<number> {
    this._ensureHydrated();
    return this._rowVersion;
  }

  /** Internal lifecycle signal (`new` | `persisted` | `deleted`) for React proxies. */
  get _lifecycleSignal(): Signal<ModelLifecycle> {
    this._ensureHydrated();
    return this._lifecycle;
  }

  /**
   * @internal Show `row()` from the next read on, without decoding it now: a new instance,
   * or (`exact`) a cached one whose row changed while nothing observed it (RFC 0004 Phase 3b:
   * an update decodes only rows a mounted view shows).
   */
  _setLazyRow(row: () => RowState | undefined, exact = false): void {
    this._lazyRow = row;
    this._lazyExact = exact;
  }

  /** @internal Whether the row is still undecoded (`_setLazyRow`). */
  get _isLazy(): boolean {
    return this._lazyRow !== null;
  }

  /**
   * @internal Whether something reads this instance's row: its fields, its version, or a CRDT
   * document. A query result's list wraps every item and watches only its lifecycle (RFC 0004
   * section 10.8): such an instance needs the row again only when it is deleted or comes back.
   */
  _readsRow(): boolean {
    if (this._rowVersion.subscriberCount > 0) return true;
    for (const sig of this._fieldSignals.values()) if (sig.subscriberCount > 0) return true;
    return this._crdtControllers.size > 0;
  }

  /** @internal Whether the instance shows as deleted now, without decoding a lazy row. */
  get _shownDeleted(): boolean {
    return this._lifecycle.peek() === "deleted";
  }

  /** @internal Whether anything observes this instance (a mounted view): its row stays cached. */
  _isObserved(): boolean {
    if (this._rowVersion.subscriberCount > 0 || this._lifecycle.subscriberCount > 0) return true;
    for (const sig of this._fieldSignals.values()) if (sig.subscriberCount > 0) return true;
    // A CRDT field's controller holds its document: updates apply to it as they arrive.
    return this._crdtControllers.size > 0;
  }

  /** A signal of the row or the lifecycle: when its observers come or go, `_watchesRow` may change. */
  private _sig<T>(value: T): Signal<T> {
    return signal(value, (this._watchOpts ??= { onWatched: () => this._syncWatch(), onUnwatched: () => this._syncWatch() }) as SignalOptions<T>);
  }

  /** Tell the row source when `_watchesRow` changes: its watched set holds exactly these instances. */
  private _syncWatch(): void {
    const want = this._watchesRow;
    if (want === this._watched) return;
    this._watched = want;
    this._rowSrc?.watch(this, want);
  }

  /** @internal Read the row from `src` (the host's cache), checked against `src.gen` on every read. */
  _setRowSource(src: RowSource, slot: unknown): void {
    if (this._rowSrc !== src) this._detachRowSource();
    this._rowSrc = src;
    this._rowGen = src.gen;
    this._rowSlot = slot;
    this._syncWatch();
  }

  /**
   * @internal The row source dropped this instance from its pool: it is no longer watched or
   * checked, and keeps what it shows (a later instance of the row is a new one).
   */
  _detachRowSource(): void {
    if (this._watched) this._rowSrc?.watch(this, false);
    this._watched = false;
    this._rowSrc = null;
    this._rowSlot = undefined;
  }

  /**
   * @internal Whether the row source decodes this instance's changes at once: something reads
   * its row now, it has a local edit, or it shows deleted while something watches its lifecycle
   * (a result list that shows it again when the row comes back). Others check when read.
   */
  get _watchesRow(): boolean {
    if (this._rowSrc === null) return false;
    return this._hasLocalEdits || this._readsRow() || (this._lifecycle.subscriberCount > 0 && this._lifecycle.peek() === "deleted");
  }

  private _ensureHydrated(): void {
    const src = this._rowSrc;
    if (src !== null && src.gen !== this._rowGen) {
      this._rowGen = src.gen;
      src.check(this);
    }
    const lazy = this._lazyRow;
    if (lazy === null) return;
    this._lazyRow = null;
    // No row: a create the host refused, or a row that went, while nothing watched it. An
    // instance the cache let go of keeps what it shows (`_detachRowSource`).
    const row = lazy() ?? (this._rowSrc ? DELETED_ROW : undefined);
    if (row) this._hydrateFromRow(row, isRowDeleted(row), this._lazyExact);
  }

  /** Underlying live `Model` instance (used to unwrap read-only snapshot proxies). */
  get _liveModel(): this {
    return this;
  }

  /** Internal helper returning (or initializing) a field's Signal without tracking. */
  _getFieldSignal(name: string): Signal<unknown> {
    this._ensureHydrated();
    let sig = this._fieldSignals.get(name);
    if (!sig) {
      const defaultVal = this.modelMeta.fields.get(name)?.defaultValue?.();
      sig = this._sig(defaultVal);
      this._fieldSignals.set(name, sig);
    }
    return sig;
  }

  get syncGroups(): string[] {
    this._ensureHydrated();
    if (this._explicitSyncGroups) {
      return this._explicitSyncGroups;
    }
    if (this.modelMeta.syncGroupsFn) {
      return this.modelMeta.syncGroupsFn(this);
    }
    return [];
  }

  set syncGroups(groups: string[]) {
    this._explicitSyncGroups = [...groups];
  }

  /** Attach this model instance to a `SyncedStore` if constructed standalone. */
  attach(store: SyncedStore): this {
    this._store = store;
    return this;
  }

  /**
   * Persist new model or dirty field changes optimistically and enqueue sync.
   * Mirrors Linear's `todo.save()` ergonomics with per-field LWW diffs.
   */
  async save(): Promise<this> {
    const store = this.requireStore();
    if (this._lifecycle.peek() === "new") {
      const fields: Record<string, ScalarValue> = {};
      // Materialize inline defaults for all declared fields on new models.
      untrack(() => {
        for (const fName of this.modelMeta.fields.keys()) {
          if (!this._fieldSignals.has(fName)) {
            const v = (this as Record<string, unknown>)[fName];
            if (v !== undefined) {
              this._initField(fName, v);
            }
          }
        }
      });
      for (const [name, sig] of this._fieldSignals) {
        const v = sig.peek();
        if (v !== undefined) {
          fields[name] = v as ScalarValue;
        }
      }
      for (const [name, val] of this._dirtyFields) {
        fields[name] = val;
      }
      this._dirtyFields.clear();
      if (this._lifecycle.set("persisted")) {
        this._rowVersion.bump();
      }
      this._syncWatch();
      await store._saveNewModel(this, fields);
      return this;
    }

    if (this._dirtyFields.size === 0) {
      return this;
    }
    const patch: Record<string, ScalarValue> = {};
    for (const [name, val] of this._dirtyFields) {
      patch[name] = val;
    }
    this._dirtyFields.clear();
    this._syncWatch();
    await store._patchModel(this, patch);
    return this;
  }

  /** Optimistically delete this model (tombstone) and enqueue sync. */
  async delete(): Promise<void> {
    const store = this.requireStore();
    batch(() => {
      if (this._lifecycle.set("deleted")) {
        this._rowVersion.bump();
      }
      this._dirtyFields.clear();
    });
    this._syncWatch();
    await store._deleteModel(this);
  }

  /** Internal helper checking whether a field signal has been initialized. */
  _hasField(name: string): boolean {
    this._ensureHydrated();
    return this._fieldSignals.has(name);
  }

  /** Internal helper called by decorators during construction: a field's initializer value. */
  _noteFieldInit(name: string, value: unknown): void {
    if (value !== undefined) (this._fieldInits ??= new Map()).set(name, value);
  }

  /** Internal helper called by decorators during initialization. */
  _initField(name: string, value: unknown): void {
    this._noteFieldInit(name, value);
    const existing = this._fieldSignals.get(name);
    if (!existing) {
      this._fieldSignals.set(name, this._sig(value));
    } else if (existing.peek() === undefined) {
      existing.set(value);
    }
  }

  /** Internal helper called by `@field` getter. */
  _readField(name: string): unknown {
    this._ensureHydrated();
    let sig = this._fieldSignals.get(name);
    if (!sig) {
      const defaultVal = this.modelMeta.fields.get(name)?.defaultValue?.();
      sig = this._sig(defaultVal);
      this._fieldSignals.set(name, sig);
    }
    return sig.get();
  }

  /** Non-tracking field read used when freezing immutable per-row snapshots. */
  _peekField(name: string): unknown {
    this._ensureHydrated();
    let sig = this._fieldSignals.get(name);
    if (!sig) {
      const defaultVal = this.modelMeta.fields.get(name)?.defaultValue?.();
      sig = this._sig(defaultVal);
      this._fieldSignals.set(name, sig);
    }
    return sig.peek();
  }

  /** Internal helper called by `@field` setter. Marks field dirty for `save()`. */
  _writeField(name: string, value: unknown): void {
    this._ensureHydrated();
    batch(() => {
      let sig = this._fieldSignals.get(name);
      if (!sig) {
        sig = this._sig(value);
        this._fieldSignals.set(name, sig);
        this._rowVersion.bump();
      } else if (sig.set(value)) {
        this._rowVersion.bump();
      }
      this._dirtyFields.set(name, value as ScalarValue);
    });
    this._syncWatch();
  }

  /** Internal helper called by `@belongsTo` getter (supports Suspense hydration). */
  _readBelongsTo(propName: string): Model | undefined {
    const rel = this.modelMeta.belongsTo.get(propName);
    if (!rel) return undefined;
    const fkValue = this._readField(rel.foreignKey) as string | null | undefined;
    if (!fkValue) return undefined;
    const store = this._store;
    if (!store) return undefined;
    const targetCtor = rel.target();
    return rel.load === "lazy"
      ? store.getSuspense(targetCtor, fkValue)
      : store.get(targetCtor, fkValue);
  }

  /** Non-tracking `@belongsTo` lookup (never suspends; used for snapshot cache key checks). */
  _peekBelongsTo(propName: string): Model | undefined {
    const rel = this.modelMeta.belongsTo.get(propName);
    if (!rel) return undefined;
    const fkValue = this._peekField(rel.foreignKey) as string | null | undefined;
    if (!fkValue) return undefined;
    const store = this._store;
    if (!store) return undefined;
    return store._peekModel(rel.target(), fkValue);
  }

  /** Internal helper called by `@belongsTo` setter (updates the FK field). */
  _writeBelongsTo(propName: string, value: Model | undefined): void {
    const rel = this.modelMeta.belongsTo.get(propName);
    if (!rel) return;
    this._writeField(rel.foreignKey, value ? value.id : null);
  }

  /** Internal helper called by `@hasMany` getter. */
  _readHasMany(propName: string): ReactiveCollection<any> {
    const existing = this._collections.get(propName);
    if (existing) return existing;
    const rel = this.modelMeta.hasMany.get(propName);
    if (!rel) {
      throw new Error(`Unknown @hasMany relation '${propName}' on ${this.modelMeta.name}`);
    }
    const store = this.requireStore();
    const targetCtor = rel.target();
    const col = store.where(targetCtor, rel.foreignKey, this.id, {
      ...(rel.pageSize !== undefined ? { pageSize: rel.pageSize } : {}),
      ...(rel.orderBy !== undefined ? { orderBy: rel.orderBy as never } : {}),
    });
    this._collections.set(propName, col);
    return col;
  }

  /** Internal helper called by `@crdtField` getter. */
  _readCrdtField<TDoc = unknown>(propName: string): CrdtFieldController<TDoc> {
    this._ensureHydrated();
    let ctrl = this._crdtControllers.get(propName) as CrdtFieldController<TDoc> | undefined;
    if (!ctrl) {
      const cf = this.modelMeta.crdtFields.get(propName);
      if (!cf) {
        throw new Error(`Unknown @crdtField '${propName}' on ${this.modelMeta.name}`);
      }
      ctrl = new CrdtFieldController<TDoc>(cf.codec, (update) => {
        const store = this._store;
        if (store) {
          // Nobody waits for it: `onReject` tells the app when it is refused.
          store._commitCrdtUpdate(this, propName, update).catch(() => {});
        }
      });
      this._crdtControllers.set(propName, ctrl);
      this._syncWatch();
      // Hydrate from engine if already present.
      const store = this._store;
      if (store) {
        const existingState = store._peekCrdtState(this.modelMeta.name, this.id, propName);
        if (existingState) {
          ctrl.syncFromState(existingState);
        }
      }
    }
    return ctrl;
  }

  /** Apply materialized row state from the engine into this model's signals atomically. */
  _hydrateFromRow(row: RowState, isDeleted: boolean, exact = false): void {
    // A newer row replaces one not decoded yet.
    this._lazyRow = null;
    batch(() => {
      let changed = this._lifecycle.set(isDeleted ? "deleted" : "persisted");
      if (exact) {
        // The row is all there is (a store on the host's cache): a field it lacks shows its
        // default, so a rejected write leaves no trace.
        for (const [name, sig] of this._fieldSignals) {
          if (name in row.fields || this._dirtyFields.has(name)) continue;
          const meta = this.modelMeta.fields.get(name);
          if (!meta) continue;
          if (sig.subscriberCount === 0) {
            // Read again from the field's initializer or default.
            this._fieldSignals.delete(name);
            changed = true;
          } else {
            const init = meta.readInitial ? meta.readInitial(this) : this._fieldInits?.has(name) ? this._fieldInits.get(name) : meta.defaultValue?.();
            if (sig.set(init)) changed = true;
          }
        }
      }
      if (row.syncGroups.length > 0) {
        this._explicitSyncGroups = [...row.syncGroups];
      }
      for (const [fieldName, entry] of Object.entries(row.fields)) {
        if (entry.kind === "scalar") {
          // Do not clobber unsaved local edits while user is mid-edit before calling save().
          if (this._dirtyFields.has(fieldName)) {
            continue;
          }
          let sig = this._fieldSignals.get(fieldName);
          if (!sig) {
            sig = this._sig<unknown>(entry.value);
            this._fieldSignals.set(fieldName, sig);
            changed = true;
          } else if (sig.set(entry.value)) {
            changed = true;
          }
        } else if (entry.kind === "crdt") {
          const ctrl = this._crdtControllers.get(fieldName);
          if (ctrl) {
            const prevVer = ctrl._versionSignal.peek();
            ctrl.syncFromState(entry.value);
            if (ctrl._versionSignal.peek() !== prevVer) {
              changed = true;
            }
          }
        }
      }
      if (changed) {
        this._rowVersion.bump();
      }
    });
    // A deleted look a list watches is decoded at once when the row comes back (`_watchesRow`).
    this._syncWatch();
  }

  /** Internal helper called by `SyncedStore` when a peer CRDT relay frame arrives. */
  _applyEphemeralCrdtUpdate(fieldName: string, update: Uint8Array): void {
    const ctrl = this._crdtControllers.get(fieldName);
    if (ctrl) {
      ctrl.applyEphemeralUpdate(update);
    }
  }

  _dispose(): void {
    for (const ctrl of this._crdtControllers.values()) {
      ctrl.dispose();
    }
    this._crdtControllers.clear();
    this._detachRowSource();
  }

  private requireStore(): SyncedStore {
    if (!this._store) {
      throw new Error(
        `Model ${this.modelMeta.name}(${this.id}) is not attached to a SyncedStore. Create via store.create(...) or call model.attach(store).`,
      );
    }
    return this._store;
  }
}
