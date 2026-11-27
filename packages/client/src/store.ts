import { Signal, batch, signal } from "@syncbase/reactive";
import { ReactiveCollection } from "./collection.ts";
import type { CommandDefinition } from "./command.ts";
import {
  type ModelClass,
  buildSchemaDescriptor,
  getModelMeta,
} from "./decorators.ts";
import { Model } from "./model.ts";
import { type LocalEngineAdapter, MemoryLocalEngine } from "./storage.ts";
import type { ConnectionState, SyncTransport } from "./transport.ts";
import {
  type AffectedRow,
  type AwarenessFrame,
  type CrdtFieldState,
  type MutationOp,
  type RowState,
  type ScalarValue,
  type SchemaDescriptor,
  type ServerBatch,
  generateId,
  subscriptionHash,
} from "./types.ts";

export interface SyncedStoreOptions {
  models: ModelClass[];
  commands?: CommandDefinition<any>[];
  transport?: SyncTransport;
  localEngine?: LocalEngineAdapter;
  clientId?: string;
  userId?: string;
  syncGroups?: string[];
  /** Soft memory cap on hydrated models before LRU dehydration of unwatched collections. */
  maxCachedModels?: number;
}

/**
 * Central client store owning the model object pool, optimistic overlay engine,
 * partial-load / Suspense coordination, FNV-1a subscription refcounting,
 * CRDT delta routing, and ephemeral awareness state.
 */
export class SyncedStore {
  readonly clientId: string;
  readonly userId: string;
  readonly schema: SchemaDescriptor;
  readonly engine: LocalEngineAdapter;

  private readonly _modelCtors = new Map<string, ModelClass>();
  private readonly _pool = new Map<string, Map<string, Model>>();
  private readonly _modelVersions = new Map<string, Signal<number>>();
  private readonly _collections = new Map<string, ReactiveCollection<any>>();
  private readonly _activeSubscriptions = new Map<number, number>();
  private readonly _inFlightLoads = new Map<string, Promise<void>>();
  private readonly _awareness = new Map<string, Signal<Map<string, AwarenessFrame>>>();
  private readonly _connectionState = signal<ConnectionState>("disconnected");
  private readonly _transport?: SyncTransport;
  private readonly _maxCachedModels: number;
  private _syncGroups: string[];
  private _unsubTransport: Array<() => void> = [];
  private _bootstrapped = false;
  private _batchDepth = 0;
  private _batchQueue: Promise<unknown> = Promise.resolve();
  private _sendQueue: Promise<unknown> = Promise.resolve();

  constructor(options: SyncedStoreOptions) {
    this.clientId = options.clientId ?? generateId();
    this.userId = options.userId ?? "anonymous";
    this._syncGroups = [...(options.syncGroups ?? [])];
    this._transport = options.transport;
    this._maxCachedModels = options.maxCachedModels ?? 50_000;

    for (const ctor of options.models) {
      const meta = getModelMeta(ctor);
      this._modelCtors.set(meta.name, ctor);
      this._pool.set(meta.name, new Map());
      this._modelVersions.set(meta.name, signal(0));
    }

    this.schema = buildSchemaDescriptor(options.models);
    this.engine = options.localEngine ?? new MemoryLocalEngine(this.schema);

    for (const cmd of options.commands ?? []) {
      this.engine.registerCommand(cmd);
    }

    if (this._transport) {
      this.attachTransportListeners();
    }
  }

  private attachTransportListeners(): void {
    if (!this._transport || this._unsubTransport.length > 0) return;
    this._unsubTransport.push(
      this._transport.onServerBatch((srvBatch) => {
        void this.applyServerBatch(srvBatch);
      }),
    );
    this._unsubTransport.push(
      this._transport.onAwareness((frame) => {
        this.handleIncomingAwareness(frame);
      }),
    );
    if (this._transport.onConnectionState) {
      this._unsubTransport.push(
        this._transport.onConnectionState((st) => this._connectionState.set(st)),
      );
    }
  }

  get connectionState(): ConnectionState {
    return this._connectionState.get();
  }

  get syncGroups(): string[] {
    return [...this._syncGroups];
  }

  get headSeq(): number {
    return this.engine.headSeq();
  }

  /** Connect transport, bootstrap instant models, and flush pending offline mutations. */
  async connect(): Promise<void> {
    if (!this._transport) return;
    this.attachTransportListeners();
    if (!this._bootstrapped) {
      const boot = await this._transport.fetchBootstrap(this._syncGroups);
      if (boot.rows.length > 0 || boot.headSeq > 0) {
        const affected = await this.engine.hydrateRows(boot.rows, boot.headSeq);
        this.syncAffectedModels(affected);
      }
      this._bootstrapped = true;
    }

    await this._transport.connect({
      clientId: this.clientId,
      userId: this.userId,
      syncGroups: this._syncGroups,
      lastSeq: this.engine.headSeq(),
      subscriptions: this.engine.loadedSubscriptionHashes(),
    });

    const pending = this.engine.pendingMutations();
    if (pending.length > 0) {
      await this._transport.sendMutations(pending);
    }
    await this._batchQueue;
  }

  disconnect(): void {
    this._transport?.disconnect();
  }

  dispose(): void {
    this.disconnect();
    for (const u of this._unsubTransport) u();
    this._unsubTransport = [];
    for (const map of this._pool.values()) {
      for (const m of map.values()) m._dispose();
      map.clear();
    }
  }

  /** Instantiate a new unsaved model bound to this store. Call `await item.save()` to commit. */
  create<T extends Model>(
    ModelCtor: ModelClass<T>,
    initial?: Record<string, unknown>,
    opts?: { id?: string; syncGroups?: string[] },
  ): T {
    return new ModelCtor(this, initial, { ...opts, isNew: true });
  }

  /** Synchronous point lookup from object pool or local engine (non-suspending). */
  get<T extends Model>(ModelCtor: ModelClass<T>, id: string): T | undefined {
    const meta = getModelMeta(ModelCtor);
    this._modelVersions.get(meta.name)?.get();
    const pool = this._pool.get(meta.name)!;
    const existing = pool.get(id);
    if (existing) {
      return existing.isDeleted ? undefined : (existing as T);
    }
    const row = this.engine.get(meta.name, id);
    if (!row) return undefined;
    return this.materializeModel(ModelCtor, id, row);
  }

  /**
   * Suspense-aware point lookup: returns the model synchronously if already
   * hydrated, or triggers a partial fetch by primary key and throws the Promise.
   */
  getSuspense<T extends Model>(ModelCtor: ModelClass<T>, id: string): T | undefined {
    const found = this.get(ModelCtor, id);
    if (found) return found;
    if (!this._transport) return undefined;

    const meta = getModelMeta(ModelCtor);
    if (this.engine.isPartialLoaded(meta.name, "id", id)) {
      return undefined;
    }

    const loadKey = `id:${meta.name}:${id}`;
    let p = this._inFlightLoads.get(loadKey);
    if (!p) {
      p = this.loadPartialSlice(meta.name, "id", id).finally(() => {
        this._inFlightLoads.delete(loadKey);
      });
      this._inFlightLoads.set(loadKey, p);
    }
    throw p;
  }

  /** Return all currently hydrated live instances of `ModelCtor` (reactive). */
  all<T extends Model>(ModelCtor: ModelClass<T>): T[] {
    const meta = getModelMeta(ModelCtor);
    this._modelVersions.get(meta.name)?.get();
    const rows = this.engine.scanModel(meta.name);
    const out: T[] = [];
    for (const { key, row } of rows) {
      out.push(this.materializeModel(ModelCtor, key.id, row));
    }
    return out;
  }

  /**
   * Return a cached, Suspense-ready `ReactiveCollection<T>` for an indexed
   * equality slice `(ModelCtor, indexName, keyValue)`.
   */
  where<T extends Model>(
    ModelCtor: ModelClass<T>,
    indexName: string,
    keyValue: string,
  ): ReactiveCollection<T> {
    const meta = getModelMeta(ModelCtor);
    const colKey = `${meta.name}\x1f${indexName}\x1f${keyValue}`;
    const existing = this._collections.get(colKey);
    if (existing) {
      return existing as ReactiveCollection<T>;
    }

    const subHash = subscriptionHash(meta.name, indexName, keyValue);

    const col = new ReactiveCollection<T>({
      modelName: meta.name,
      indexName,
      keyValue,
      getItems: () => {
        const rows = this.engine.scanIndex(meta.name, indexName, keyValue);
        return rows.map(({ key, row }) => this.materializeModel(ModelCtor, key.id, row));
      },
      hydrator: {
        isHydrated: () => {
          if (meta.loadStrategy === "instant" || meta.loadStrategy === "local" || !this._transport) {
            return true;
          }
          return this.engine.isPartialLoaded(meta.name, indexName, keyValue);
        },
        ensureHydrated: async () => {
          await this.loadPartialSlice(meta.name, indexName, keyValue);
        },
        onWatched: () => {
          const prev = this._activeSubscriptions.get(subHash) ?? 0;
          this._activeSubscriptions.set(subHash, prev + 1);
          if (prev === 0 && this._transport) {
            void this._transport.updateSubscriptions(
              Array.from(this._activeSubscriptions.keys()),
            );
          }
        },
        onUnwatched: () => {
          const prev = this._activeSubscriptions.get(subHash) ?? 0;
          if (prev <= 1) {
            this._activeSubscriptions.delete(subHash);
            if (this._transport) {
              void this._transport.updateSubscriptions(
                Array.from(this._activeSubscriptions.keys()),
              );
            }
          } else {
            this._activeSubscriptions.set(subHash, prev - 1);
          }
        },
      },
    });

    this._collections.set(colKey, col);
    return col;
  }

  /**
   * Execute a named semantic command optimistically on the client and ship it
   * to the Sequencer so concurrent replays preserve user intent.
   */
  async runCommand<TPayload>(
    cmd: CommandDefinition<TPayload>,
    target: Model | string,
    payload: TPayload,
  ): Promise<void> {
    const id = typeof target === "string" ? target : target.id;
    const syncGroups = typeof target === "string" ? undefined : target.syncGroups;
    await this.commitLocalOp({
      op: "command",
      name: cmd.name,
      model: cmd.model,
      id,
      payload,
      syncGroups,
    });
  }

  /** Publish an ephemeral awareness update (e.g. rich-text cursor / selection). */
  setAwareness(channel: string, payload: Uint8Array): void {
    const frame: AwarenessFrame = {
      channel,
      clientId: this.clientId,
      userId: this.userId,
      payload,
      timestampMs: Date.now(),
    };
    this.handleIncomingAwareness(frame);
    this._transport?.sendAwareness(frame);
  }

  /** Reactive map of active peers' awareness frames on a channel (e.g. `doc:<id>`). */
  awareness(channel: string): Map<string, AwarenessFrame> {
    return this.ensureAwarenessSignal(channel).get();
  }

  /** Apply an authoritative server batch sequentially and update touched models atomically. */
  applyServerBatch(srvBatch: ServerBatch): Promise<AffectedRow[]> {
    const run = async () => {
      try {
        const affected = await this.engine.applyServerBatch(srvBatch);
        this.syncAffectedModels(affected);
        this.maybeDehydrateLru();
        return affected;
      } finally {
        this._batchDepth--;
      }
    };
    const startNow = this._batchDepth === 0;
    this._batchDepth++;
    const next = startNow ? run() : this._batchQueue.then(run);
    this._batchQueue = next.catch(() => {});
    return next;
  }

  /** Evict least-recently-used unwatched model instances when over memory budget. */
  dehydrateUnused(targetLimit = this._maxCachedModels): number {
    let total = 0;
    for (const m of this._pool.values()) total += m.size;
    if (total <= targetLimit) return 0;

    const unwatched = Array.from(this._collections.values())
      .filter((c) => !c.isWatched)
      .sort((a, b) => a.lastAccessedAt - b.lastAccessedAt);

    let evicted = 0;
    for (const col of unwatched) {
      if (total - evicted <= targetLimit) break;
      const pool = this._pool.get(col.modelName);
      if (!pool) continue;
      for (const item of col.current) {
        if (!item.isDirty) {
          item._dispose();
          pool.delete(item.id);
          evicted++;
        }
      }
    }
    return evicted;
  }

  // --- Internal hooks called by Model ---

  async _saveNewModel(instance: Model, fields: Record<string, ScalarValue>): Promise<void> {
    const modelName = getModelMeta(instance.constructor).name;
    const pool = this._pool.get(modelName);
    pool?.set(instance.id, instance);
    await this.commitLocalOp({
      op: "put",
      model: modelName,
      id: instance.id,
      fields,
      syncGroups: instance.syncGroups,
    });
  }

  async _patchModel(instance: Model, fields: Record<string, ScalarValue>): Promise<void> {
    const modelName = getModelMeta(instance.constructor).name;
    await this.commitLocalOp({
      op: "patch",
      model: modelName,
      id: instance.id,
      fields,
      syncGroups: instance.syncGroups.length > 0 ? instance.syncGroups : undefined,
    });
  }

  async _deleteModel(instance: Model): Promise<void> {
    const modelName = getModelMeta(instance.constructor).name;
    await this.commitLocalOp({
      op: "delete",
      model: modelName,
      id: instance.id,
      syncGroups: instance.syncGroups.length > 0 ? instance.syncGroups : undefined,
    });
  }

  async _commitCrdtUpdate(
    instance: Model,
    field: string,
    update: Uint8Array,
  ): Promise<void> {
    const modelName = getModelMeta(instance.constructor).name;
    await this.commitLocalOp({
      op: "crdtUpdate",
      model: modelName,
      id: instance.id,
      field,
      update,
      syncGroups: instance.syncGroups.length > 0 ? instance.syncGroups : undefined,
    });
  }

  _peekCrdtState(model: string, id: string, field: string): CrdtFieldState | undefined {
    const row = this.engine.get(model, id);
    const entry = row?.fields[field];
    if (entry && entry.kind === "crdt") {
      return entry.value;
    }
    return undefined;
  }

  private async commitLocalOp(op: MutationOp): Promise<void> {
    const clientEventId = `${this.clientId}:${generateId()}`;
    const { pending, affected } = await this.engine.applyLocal(clientEventId, op);
    this.syncAffectedModels(affected);
    if (this._transport) {
      const transport = this._transport;
      // Send local mutations strictly FIFO so server confirms in order without races.
      const sent = this._sendQueue.then(() => transport.sendMutations([pending]));
      this._sendQueue = sent.catch(() => {});
      await sent;
    }
  }

  private async loadPartialSlice(
    modelName: string,
    indexName: string,
    keyValue: string,
  ): Promise<void> {
    if (!this._transport) {
      this.engine.markPartialLoaded(modelName, indexName, keyValue);
      return;
    }
    const result = await this._transport.fetchPartial({
      model: modelName,
      indexName,
      keyValue,
      syncGroups: this._syncGroups,
    });
    this.engine.markPartialLoaded(modelName, indexName, keyValue);
    if (result.rows.length > 0) {
      const affected = await this.engine.hydrateRows(result.rows, result.firstSeq);
      this.syncAffectedModels(affected);
    } else {
      this.notifyCollectionsForModel(modelName);
    }
  }

  private materializeModel<T extends Model>(
    ModelCtor: ModelClass<T>,
    id: string,
    row: RowState,
  ): T {
    const meta = getModelMeta(ModelCtor);
    const pool = this._pool.get(meta.name)!;
    let instance = pool.get(id) as T | undefined;
    if (!instance) {
      instance = new ModelCtor(this, undefined, { id, isNew: false });
      pool.set(id, instance);
      instance._hydrateFromRow(row, false);
    }
    return instance;
  }

  private syncAffectedModels(affected: AffectedRow[]): void {
    if (affected.length === 0) return;
    const touchedModels = new Set<string>();
    batch(() => {
      for (const item of affected) {
        const { model, id } = item.key;
        touchedModels.add(model);
        const ctor = this._modelCtors.get(model);
        const pool = this._pool.get(model);
        if (!ctor || !pool) continue;

        const row = this.engine.get(model, id);
        let instance = pool.get(id);
        if (!row || item.deleted) {
          if (instance) {
            instance._hydrateFromRow(
              row ?? { fields: {}, deletedAt: 1, syncGroups: [], updatedSeq: 0 },
              true,
            );
          }
        } else {
          if (!instance) {
            const created = new ctor(this, undefined, { id, isNew: false }) as Model;
            pool.set(id, created);
            instance = created;
          }
          instance._hydrateFromRow(row, false);
        }
      }

      for (const modelName of touchedModels) {
        this._modelVersions.get(modelName)?.bump();
        this.notifyCollectionsForModel(modelName);
      }
    });
  }

  private notifyCollectionsForModel(modelName: string): void {
    for (const col of this._collections.values()) {
      if (col.modelName === modelName) {
        col.notifyChanged();
      }
    }
  }

  private ensureAwarenessSignal(channel: string): Signal<Map<string, AwarenessFrame>> {
    let sig = this._awareness.get(channel);
    if (!sig) {
      sig = signal(new Map<string, AwarenessFrame>(), { equals: () => false });
      this._awareness.set(channel, sig);
    }
    return sig;
  }

  private handleIncomingAwareness(frame: AwarenessFrame): void {
    const sig = this.ensureAwarenessSignal(frame.channel);
    const next = new Map(sig.peek());
    next.set(frame.clientId, frame);
    sig.set(next);
  }

  private maybeDehydrateLru(): void {
    let total = 0;
    for (const m of this._pool.values()) total += m.size;
    if (total > this._maxCachedModels) {
      this.dehydrateUnused(this._maxCachedModels);
    }
  }
}
