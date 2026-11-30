import { Signal, batch, signal, untrack } from "@syncbase/reactive";
import { CrdtFieldController } from "./crdt.ts";
import { type ModelMeta, getModelMeta } from "./decorators.ts";
import { type ReactiveCollection } from "./collection.ts";
import type { SyncedStore } from "./store.ts";
import { type RowState, type ScalarValue, generateId } from "./types.ts";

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

/** Typed field/relation patch accepted by `model.update(patch)`. */
export type ModelPatch<T extends Model> = Partial<{
  [K in keyof T as K extends
    | "id"
    | "modelMeta"
    | "modelName"
    | "lifecycle"
    | "isNew"
    | "isDirty"
    | "isDeleted"
    | "syncGroups"
    | `_${string}`
    ? never
    : T[K] extends (...args: any[]) => any
      ? never
      : T[K] extends ReactiveCollection<any>
        ? never
        : T[K] extends CrdtFieldController<any>
          ? never
          : K]: T[K];
}>;

/**
 * Unwrap a read-only tracking snapshot Proxy back to its underlying live `Model`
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
  /** Monotonic per-row version signal driving structural-sharing snapshots & `useModel`. */
  private readonly _rowVersion = signal(0);
  private readonly _fieldSignals = new Map<string, Signal<unknown>>();
  private readonly _dirtyFields = new Map<string, ScalarValue>();
  private readonly _crdtControllers = new Map<string, CrdtFieldController<any>>();
  private readonly _collections = new Map<string, ReactiveCollection<any>>();
  private _explicitSyncGroups?: string[];

  constructor(store?: SyncedStore | null, initial?: Record<string, unknown>, opts?: ModelInitOptions) {
    this.id = opts?.id ?? (typeof initial?.id === "string" ? initial.id : generateId());
    this._store = store ?? null;
    this._lifecycle = signal<ModelLifecycle>((opts?.isNew ?? true) ? "new" : "persisted");
    this._explicitSyncGroups = opts?.syncGroups;

    if (initial) {
      for (const [k, v] of Object.entries(initial)) {
        if (k === "id") continue;
        this._initField(k, v);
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
    return this._lifecycle.get();
  }

  get isNew(): boolean {
    return this._lifecycle.peek() === "new";
  }

  get isDirty(): boolean {
    return this._dirtyFields.size > 0 || this.isNew;
  }

  get isDeleted(): boolean {
    return this._lifecycle.get() === "deleted";
  }

  /** Internal per-row version signal used by React snapshot proxies & `useModel`. */
  get _rowVersionSignal(): Signal<number> {
    return this._rowVersion;
  }

  /** Internal lifecycle signal (`new` | `persisted` | `deleted`) for React proxies. */
  get _lifecycleSignal(): Signal<ModelLifecycle> {
    return this._lifecycle;
  }

  /** Underlying live `Model` instance (used to unwrap read-only snapshot proxies). */
  get _liveModel(): this {
    return this;
  }

  /** Internal helper returning (or initializing) a field's Signal without tracking. */
  _getFieldSignal(name: string): Signal<unknown> {
    let sig = this._fieldSignals.get(name);
    if (!sig) {
      const defaultVal = this.modelMeta.fields.get(name)?.defaultValue?.();
      sig = signal(defaultVal);
      this._fieldSignals.set(name, sig);
    }
    return sig;
  }

  get syncGroups(): string[] {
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
    await store._patchModel(this, patch);
    return this;
  }

  /**
   * Immutable-friendly optimistic update: applies a partial patch of scalar or
   * `@belongsTo` fields and saves atomically without mutating rendered snapshots.
   */
  async update(patch: ModelPatch<this>): Promise<this> {
    const entries = Object.entries(patch as Record<string, unknown>);
    if (entries.length === 0) return this;
    batch(() => {
      for (const [key, value] of entries) {
        if (this.modelMeta.belongsTo.has(key)) {
          this._writeBelongsTo(key, value as Model | undefined);
        } else {
          this._writeField(key, value);
        }
      }
    });
    return this.save();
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
    await store._deleteModel(this);
  }

  /** Internal helper checking whether a field signal has been initialized. */
  _hasField(name: string): boolean {
    return this._fieldSignals.has(name);
  }

  /** Internal helper called by decorators during initialization. */
  _initField(name: string, value: unknown): void {
    const existing = this._fieldSignals.get(name);
    if (!existing) {
      this._fieldSignals.set(name, signal(value));
    } else if (existing.peek() === undefined) {
      existing.set(value);
    }
  }

  /** Internal helper called by `@field` getter. */
  _readField(name: string): unknown {
    let sig = this._fieldSignals.get(name);
    if (!sig) {
      const defaultVal = this.modelMeta.fields.get(name)?.defaultValue?.();
      sig = signal(defaultVal);
      this._fieldSignals.set(name, sig);
    }
    return sig.get();
  }

  /** Non-tracking field read used when freezing immutable per-row snapshots. */
  _peekField(name: string): unknown {
    let sig = this._fieldSignals.get(name);
    if (!sig) {
      const defaultVal = this.modelMeta.fields.get(name)?.defaultValue?.();
      sig = signal(defaultVal);
      this._fieldSignals.set(name, sig);
    }
    return sig.peek();
  }

  /** Internal helper called by `@field` setter. Marks field dirty for `save()`. */
  _writeField(name: string, value: unknown): void {
    batch(() => {
      let sig = this._fieldSignals.get(name);
      if (!sig) {
        sig = signal(value);
        this._fieldSignals.set(name, sig);
        this._rowVersion.bump();
      } else if (sig.set(value)) {
        this._rowVersion.bump();
      }
      this._dirtyFields.set(name, value as ScalarValue);
    });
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
    const col = store.where(targetCtor, rel.foreignKey, this.id);
    this._collections.set(propName, col);
    return col;
  }

  /** Internal helper called by `@crdtField` getter. */
  _readCrdtField<TDoc = unknown>(propName: string): CrdtFieldController<TDoc> {
    let ctrl = this._crdtControllers.get(propName) as CrdtFieldController<TDoc> | undefined;
    if (!ctrl) {
      const cf = this.modelMeta.crdtFields.get(propName);
      if (!cf) {
        throw new Error(`Unknown @crdtField '${propName}' on ${this.modelMeta.name}`);
      }
      ctrl = new CrdtFieldController<TDoc>(cf.codec, (update) => {
        const store = this._store;
        if (store) {
          void store._commitCrdtUpdate(this, propName, update);
        }
      });
      this._crdtControllers.set(propName, ctrl);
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
  _hydrateFromRow(row: RowState, isDeleted: boolean): void {
    batch(() => {
      let changed = this._lifecycle.set(isDeleted ? "deleted" : "persisted");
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
            sig = signal<unknown>(entry.value);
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
