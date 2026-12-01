import { Signal, batch, runInTransition, signal } from "@syncbase/reactive";
import { ReactiveCollection } from "./collection.ts";
import type { CommandDefinition } from "./command.ts";
import {
  type ModelClass,
  buildSchemaDescriptor,
  getModelMeta,
} from "./decorators.ts";
import { Model, unwrapModel } from "./model.ts";
import {
  type DeclarativeMigration,
  MigrationRegistry,
  type SchemaMigration,
  toMigrationRegistry,
} from "./migration.ts";
import {
  BrowserPersistenceAdapter,
  type PersistedStoreSnapshot,
  type SyncPersistence,
} from "./persistence.ts";
import { SyncbaseQuery } from "./query.ts";
import {
  type QueryReadView,
  executeAggregate,
  executeCount,
  executeQuery,
  explainQuery,
} from "./query-engine.ts";
import type {
  AggregateResult,
  AggregateSpec,
  ExplainReport,
  FilterExpr,
  QueryHit,
  QueryResult,
  QuerySpec,
} from "./query-types.ts";
import { type LocalEngineAdapter, MemoryLocalEngine } from "./storage.ts";
import {
  type ConnectionState,
  type PartialLoadRequest,
  type PartialLoadResult,
  type SyncTransport,
  UpgradeRequiredError,
  type UpgradeRequiredInfo,
} from "./transport.ts";
import {
  type AffectedRow,
  type AwarenessFrame,
  type CrdtFieldState,
  type CrdtRelayFrame,
  type MutationOp,
  type PartitionCursorMap,
  type PendingMutation,
  type RowKey,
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
  /**
   * Idle grace period (ms) after a partial/lazy collection becomes unwatched
   * before automatic LRU dehydration evicts cold slices. When explicitly set,
   * unwatched partial slices dehydrate after this delay; otherwise dehydration
   * triggers automatically when hydrated models exceed `maxCachedModels` (default: 30_000 ms).
   */
  dehydrateAfterMs?: number;
  /**
   * Enable durable offline persistence across reloads. Pass a string database
   * name to automatically use OPFS (with IndexedDB fallback) in the browser,
   * or pass a custom `SyncPersistence` adapter.
   */
  persistence?: SyncPersistence | string;
  /** Monotonic client schema version used for forward migrations across OPFS/R2 snapshots (default: 1). */
  schemaVersion?: number;
  /** Forward row & pending-op migrations from older schema versions to `schemaVersion`. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  /** Invoked when the server rejects this client because `schemaVersion < minClientSchemaVersion`. */
  onUpgradeRequired?: (info: UpgradeRequiredInfo) => void;
}

export interface StoreDiagnostics {
  clientId: string;
  userId: string;
  schemaVersion: number;
  connectionState: ConnectionState;
  persistenceBackend: string;
  headSeq: number;
  partitionSeqs: PartitionCursorMap;
  pendingCount: number;
  syncGroups: string[];
  activeSubscriptions: number;
  hydratedModels: Record<string, number>;
}

const EMPTY_PAYLOAD = new Uint8Array(0);

/**
 * Central client store owning the model object pool, optimistic overlay engine,
 * partial-load / Suspense coordination, FNV-1a subscription refcounting,
 * CRDT delta routing, and ephemeral awareness state.
 */
export class SyncedStore {
  readonly clientId: string;
  readonly userId: string;
  readonly schemaVersion: number;
  readonly schema: SchemaDescriptor;
  readonly engine: LocalEngineAdapter;

  private readonly _migrations: MigrationRegistry;
  private readonly _modelCtors = new Map<string, ModelClass>();
  private readonly _pool = new Map<string, Map<string, Model>>();
  private readonly _modelVersions = new Map<string, Signal<number>>();
  /** Bumped on every write into a named overlay (create / apply / promote / discard). */
  private readonly _overlayVersions = new Map<string, Signal<number>>();
  /** Detached model instances showing a named overlay's rows (`query.inOverlay(name)`). */
  private readonly _overlayPools = new Map<string, Map<string, { model: Model; token: string }>>();
  private readonly _collections = new Map<string, ReactiveCollection<any>>();
  private readonly _activeSubscriptions = new Map<number, number>();
  private readonly _inFlightLoads = new Map<string, Promise<void>>();
  /** Per-tick microtask DataLoader queue collapsing horizontal Suspense partial fetches. */
  private _partialBatchQueue: Array<{
    key: string;
    model: string;
    indexName: string;
    keyValue: string;
    resolve: () => void;
    reject: (err: unknown) => void;
  }> = [];
  private _partialBatchScheduled = false;
  private readonly _awareness = new Map<string, Signal<Map<string, AwarenessFrame>>>();
  /** This client's own state per channel, kept so it can be sent again (query, reconnect). */
  private readonly _awarenessLocal = new Map<string, Uint8Array>();
  /** Channels this client reads; peers are asked for their state once per connection. */
  private readonly _awarenessWatched = new Set<string>();
  private _awarenessPaused = false;
  private readonly _connectionState = signal<ConnectionState>("disconnected");
  private readonly _pendingCount = signal<number>(0);
  private readonly _persistenceBackend = signal<string>("memory");
  private readonly _upgradeRequired = signal<UpgradeRequiredInfo | null>(null);
  private readonly _onUpgradeRequired?: (info: UpgradeRequiredInfo) => void;
  private readonly _transport?: SyncTransport;
  private readonly _persistence?: SyncPersistence;
  private readonly _maxCachedModels: number;
  private readonly _dehydrateAfterMs: number;
  private readonly _alwaysDehydrateOnIdle: boolean;
  private readonly _dehydrateTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private _syncGroups: string[];
  private _unsubTransport: Array<() => void> = [];
  private _unsubPeer?: () => void;
  private _persistTimer: ReturnType<typeof setTimeout> | null = null;
  private _persistQueue: Promise<unknown> = Promise.resolve();
  /**
   * Local snapshot restore: `notRestored --restoreFromPersistence()--> restoring
   * --snapshot applied--> restored` (`--no usable snapshot | error--> notRestored`).
   * Concurrent callers share one restore, so pending mutations replay once.
   */
  private _restore:
    | { status: "notRestored" }
    | { status: "restoring"; promise: Promise<boolean> }
    | { status: "restored" } = { status: "notRestored" };
  /**
   * First server sync: `needed --connect()--> bootstrapping --ok--> done`
   * (`--error--> needed`, so the next `connect()` retries). Concurrent
   * `connect()` calls share one bootstrap or delta catch-up.
   */
  private _bootstrap:
    | { status: "needed" }
    | { status: "bootstrapping"; promise: Promise<void> }
    | { status: "done" } = { status: "needed" };
  /**
   * Speculative relay: the highest seq the server reported as durable
   * (`null` until a batch carries `durableSeq`, which means "all of it").
   */
  private _durableSeq: number | null = null;
  /** Highest seq applied while it was above the durable watermark. */
  private _provisionalHead = 0;
  /**
   * This client's own mutations that the server committed above its durable
   * watermark, by client event id. The engine dropped them from its pending
   * queue when the event arrived; they are kept here until `durableSeq`
   * covers them, and replayed if the provisional events are rolled back.
   */
  private readonly _provisional = new Map<string, { seq: number; mutation: PendingMutation }>();
  /** Original queue position of replayed mutations, so resends keep the order they were made in. */
  private readonly _replayOrder = new Map<string, number>();
  private _rollback: Promise<void> | null = null;
  private _disposed = false;
  private _batchDepth = 0;
  private _batchQueue: Promise<unknown> = Promise.resolve();
  private _localQueue: Promise<unknown> = Promise.resolve();
  private _sendQueue: Promise<unknown> = Promise.resolve();

  constructor(options: SyncedStoreOptions) {
    this.clientId = options.clientId ?? generateId();
    this.userId = options.userId ?? "anonymous";
    this.schemaVersion = options.schemaVersion ?? 1;
    this._migrations = toMigrationRegistry(options.migrations);
    this._onUpgradeRequired = options.onUpgradeRequired;
    this._syncGroups = [...(options.syncGroups ?? [])];
    this._transport = options.transport;
    this._maxCachedModels = options.maxCachedModels ?? 50_000;
    this._alwaysDehydrateOnIdle = options.dehydrateAfterMs !== undefined;
    this._dehydrateAfterMs = options.dehydrateAfterMs ?? 30_000;
    if (typeof options.persistence === "string") {
      this._persistence = new BrowserPersistenceAdapter(options.persistence);
    } else if (options.persistence) {
      this._persistence = options.persistence;
    }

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
    if (this._persistence?.onPeerUpdate) {
      this._unsubPeer = this._persistence.onPeerUpdate((snap) => {
        void this.mergePeerSnapshot(snap);
      });
    }
    if (typeof (this.engine as { onPeerLocal?: unknown }).onPeerLocal === "function") {
      const unsub = (
        this.engine as unknown as {
          onPeerLocal: (cb: (affected: AffectedRow[]) => void) => () => void;
        }
      ).onPeerLocal((affected) => {
        this.syncAffectedModels(affected);
        this._pendingCount.set(this.engine.pendingMutations().length);
      });
      const prev = this._unsubPeer;
      this._unsubPeer = () => {
        prev?.();
        unsub();
      };
    }
    if (this.engine.backendName) {
      this._persistenceBackend.set(this.engine.backendName);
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
        runInTransition(() => this.handleIncomingAwareness(frame));
      }),
    );
    if (this._transport.onCrdtRelay) {
      this._unsubTransport.push(
        this._transport.onCrdtRelay((frame) => {
          runInTransition(() => this.handleIncomingCrdtRelay(frame));
        }),
      );
    }
    if (this._transport.onConnectionState) {
      this._unsubTransport.push(
        this._transport.onConnectionState((st) =>
          runInTransition(() => {
            const was = this._connectionState.peek();
            this._connectionState.set(st);
            if (st === "connected" && was !== "connected") this.announceAwareness();
            if (st !== "connected" && was === "connected") this.dropRemoteAwareness();
          }),
        ),
      );
    }
    if (this._transport.onReconnect) {
      this._unsubTransport.push(
        this._transport.onReconnect(() => {
          void this.resyncAfterReconnect();
        }),
      );
    }
    if (this._transport.onRevoke) {
      this._unsubTransport.push(
        this._transport.onRevoke((removedGroups) => {
          this.revokeSyncGroups(removedGroups);
        }),
      );
    }
    if (this._transport.onEvict) {
      this._unsubTransport.push(
        this._transport.onEvict((keys, seq) => {
          this.evictRows(keys, seq);
        }),
      );
    }
    if (this._transport.onUpgradeRequired) {
      this._unsubTransport.push(
        this._transport.onUpgradeRequired((info) => {
          this._upgradeRequired.set(info);
          this._onUpgradeRequired?.(info);
        }),
      );
    }
  }

  get connectionState(): ConnectionState {
    return this._connectionState.get();
  }

  /** Reactive upgrade notice when the server requires a newer client schema version. */
  get upgradeRequired(): UpgradeRequiredInfo | null {
    return this._upgradeRequired.get();
  }

  /** Reactive count of locally persisted mutations waiting for server confirmation. */
  get pendingCount(): number {
    return this._pendingCount.get();
  }

  /** Active durable storage backend (`opfs`, `indexeddb`, or `memory`). */
  get persistenceBackend(): string {
    return this._persistenceBackend.get();
  }

  get syncGroups(): string[] {
    return [...this._syncGroups];
  }

  get headSeq(): number {
    return this.engine.headSeq();
  }

  get partitionSeqs(): PartitionCursorMap {
    return this.engine.partitionSeqs ? this.engine.partitionSeqs() : {};
  }

  /**
   * Highest seq known to be durable on the server. Equals `headSeq` unless the
   * server relays speculatively and events above its durable watermark have
   * been applied here.
   */
  get durableSeq(): number {
    const head = this.engine.headSeq();
    return this._durableSeq === null ? head : Math.min(this._durableSeq, head);
  }

  /** Own mutations committed above the durable watermark and still held for a possible replay. */
  get provisionalMutationCount(): number {
    return this._provisional.size;
  }

  private _localRestore: Promise<boolean> | null = null;

  /**
   * Open the local replica without touching the network. Resolves `true` when a
   * snapshot from an earlier session was restored, so an app can render from it
   * at once and let `connect()` catch up in the background. `connect()` calls this itself.
   */
  restoreLocal(): Promise<boolean> {
    this._localRestore ??= (async () => {
      if (this.engine.init) {
        const initRes = await this.engine.init();
        if (this.engine.backendName) {
          this._persistenceBackend.set(this.engine.backendName);
        }
        if (initRes.headSeq > 0 || this.engine.pendingMutations().length > 0) {
          this._restore = { status: "restored" };
          this._pendingCount.set(this.engine.pendingMutations().length);
          for (const modelName of this._modelCtors.keys()) {
            this._modelVersions.get(modelName)?.bump();
            this.notifyCollectionsForModel(modelName);
          }
        }
      }
      await this.restoreFromPersistence();
      return this._restore.status === "restored";
    })();
    const attempt = this._localRestore;
    // A failed attempt (e.g. worker not ready) must not be cached: the next call retries.
    attempt.catch(() => {
      if (this._localRestore === attempt) this._localRestore = null;
    });
    return attempt;
  }

  /**
   * Restore any durable OPFS/IndexedDB snapshot (confirmed rows + unconfirmed
   * pending mutations) before connecting, connect transport, catch up, and flush
   * offline mutations. Resolves even if offline when local data was restored!
   */
  async connect(): Promise<void> {
    await this.restoreLocal();

    if (!this._transport) return;
    this.attachTransportListeners();

    try {
      await this.ensureBootstrapped();

      const pSeqs = this.partitionSeqs;
      await this._transport.connect({
        clientId: this.clientId,
        userId: this.userId,
        syncGroups: this._syncGroups,
        lastSeq: this.engine.headSeq(),
        partitionSeqs: Object.keys(pSeqs).length > 0 ? pSeqs : undefined,
        subscriptions: this.engine.loadedSubscriptionHashes(),
        schemaVersion: this.schemaVersion,
      });
      if (!this._transport.onConnectionState) this.announceAwareness();

      const pending = this.orderedPending();
      if (pending.length > 0) {
        await this._transport.sendMutations(pending);
      }
      await this._batchQueue;
    } catch (err) {
      if (err instanceof UpgradeRequiredError) {
        this._upgradeRequired.set(err.info);
        this._onUpgradeRequired?.(err.info);
        throw err;
      }
      // If we already restored durable local state, stay usable offline and let
      // transport reconnect automatically when network returns.
      if (this._restore.status !== "restored") {
        throw err;
      }
    }
  }

  private ensureBootstrapped(): Promise<void> {
    const cur = this._bootstrap;
    if (cur.status === "done") return Promise.resolve();
    if (cur.status === "bootstrapping") return cur.promise;
    const promise = (async () => {
      const hasCursor =
        this.engine.headSeq() > 0 || Object.keys(this.partitionSeqs).length > 0;
      if (hasCursor && this._transport?.fetchDelta) {
        await this.catchUpDeltasOrRebootstrap();
      } else {
        await this.fetchInitialBootstrap();
      }
    })().then(
      () => {
        this._bootstrap = { status: "done" };
        this.schedulePersist();
      },
      (err: unknown) => {
        this._bootstrap = { status: "needed" };
        throw err;
      },
    );
    this._bootstrap = { status: "bootstrapping", promise };
    return promise;
  }

  private async fetchInitialBootstrap(): Promise<void> {
    if (!this._transport) return;
    const boot = await this._transport.fetchBootstrap(this._syncGroups, this.schemaVersion);
    const hasPartitionSeqs = Boolean(
      boot.partitionSeqs && Object.keys(boot.partitionSeqs).length > 0,
    );
    if (boot.rows.length > 0 || boot.headSeq > 0 || hasPartitionSeqs) {
      const affected = await this.engine.hydrateRows(
        boot.rows,
        boot.headSeq,
        boot.partitionSeqs,
      );
      this.syncAffectedModels(affected);
    }
  }

  private async catchUpDeltasOrRebootstrap(inline = false): Promise<void> {
    if (!this._transport?.fetchDelta) return;
    let cursor = this.engine.headSeq();
    let pSeqs = this.partitionSeqs;
    for (let page = 0; page < 50; page++) {
      const hasPartitions = Object.keys(pSeqs).length > 0;
      const delta = await this._transport.fetchDelta(cursor, this._syncGroups, {
        limit: 250,
        partitionSeqs: hasPartitions ? pSeqs : undefined,
        schemaVersion: this.schemaVersion,
      });
      if (
        delta.rebootstrapRequired ||
        (delta.rebootstrapPartitions && delta.rebootstrapPartitions.length > 0) ||
        (!hasPartitions && delta.headSeq < cursor)
      ) {
        await this.performRebootstrap();
        // The server's log is shorter than what was applied here: provisional
        // events are gone with it, so whatever this client wrote in them is sent again.
        await this.replayProvisional();
        return;
      }
      const hasNewPartitionSeqs = Boolean(
        delta.partitionSeqs && Object.keys(delta.partitionSeqs).length > 0,
      );
      if (delta.events.length > 0 || delta.headSeq > cursor || hasNewPartitionSeqs) {
        if (inline) {
          await this.applyServerBatchImmediate(delta);
        } else {
          await this.applyServerBatch(delta);
        }
      }
      if (!delta.hasMore || delta.events.length === 0) break;
      cursor = delta.events[delta.events.length - 1]!.seq;
      pSeqs = this.partitionSeqs;
    }
  }

  /**
   * Recover cleanly when a client's `lastSeq` fell behind the server's compacted
   * WAL window: resets confirmed rows (preserving unconfirmed pending mutations),
   * re-bootstraps instant models, and re-hydrates currently watched partial slices.
   */
  async performRebootstrap(): Promise<void> {
    if (!this._transport) return;
    const watchedSlices = this.engine.loadedPartialSlices ? this.engine.loadedPartialSlices() : [];
    const cleared = this.engine.resetConfirmedState ? this.engine.resetConfirmedState() : [];
    if (cleared.length > 0) this.syncAffectedModels(cleared);
    await this.fetchInitialBootstrap();
    for (const s of watchedSlices) {
      await this.loadPartialSlice(s.model, s.indexName, s.keyValue);
    }
    this.schedulePersist();
  }

  private async resyncAfterReconnect(): Promise<void> {
    if (!this._transport) return;
    try {
      // Transports that report connection state announce from there.
      if (!this._transport.onConnectionState) this.announceAwareness();
      if (this.hasProvisionalState()) {
        // The connection dropped while events above the durable watermark were
        // applied. Whether the owner made them durable is unknown from here.
        await this.rollbackProvisional();
      } else {
        await this.catchUpDeltasOrRebootstrap();
      }
      const pending = this.orderedPending();
      if (pending.length > 0) {
        await this._transport.sendMutations(pending);
      }
    } catch {
      // ignore transient reconnect error; next reconnect retries
    }
  }

  /**
   * Update this client's authorized sync groups (e.g. after team/project removal)
   * and immediately purge any locally cached rows no longer authorized.
   */
  setSyncGroups(nextGroups: string[]): number {
    this._syncGroups = [...nextGroups];
    const allowed = new Set(this._syncGroups);
    const evicted = this.engine.purgeUnauthorizedRows
      ? this.engine.purgeUnauthorizedRows(allowed)
      : [];
    if (evicted.length > 0) {
      this.syncAffectedModels(evicted);
      for (const item of evicted) {
        this._pool.get(item.key.model)?.delete(item.key.id);
      }
    }
    this.schedulePersist();
    return evicted.length;
  }

  /** Revoke specific sync groups and purge all cached & persisted rows belonging only to them. */
  revokeSyncGroups(removedGroups: string[]): number {
    const removed = new Set(removedGroups);
    return this.setSyncGroups(this._syncGroups.filter((g) => !removed.has(g)));
  }

  /**
   * Evict specific rows locally (e.g. when a row's syncGroups moved out of this client's access).
   * When `atSeq` is provided, rows that already received a newer authoritative update
   * (`updatedSeq > atSeq`) are preserved so delayed/duplicated eviction frames cannot
   * clobber a row that subsequently moved back into this client's syncGroups.
   */
  evictRows(keys: RowKey[], atSeq?: number): number {
    if (keys.length === 0) return 0;
    const filtered =
      atSeq === undefined
        ? keys
        : keys.filter((k) => {
            const cur = this.engine.getRawConfirmed
              ? this.engine.getRawConfirmed(k.model, k.id)
              : this.engine.get(k.model, k.id);
            if (!cur) return true;
            return cur.updatedSeq <= atSeq;
          });
    if (filtered.length === 0) return 0;
    const evicted = this.engine.evictRows ? this.engine.evictRows(filtered) : [];
    if (evicted.length > 0) {
      this.syncAffectedModels(evicted);
      for (const item of evicted) {
        this._pool.get(item.key.model)?.delete(item.key.id);
      }
      this.schedulePersist();
    }
    return evicted.length;
  }

  /** Restore confirmed rows, hydrated slice markers, and pending offline queue from persistence. */
  async restoreFromPersistence(): Promise<boolean> {
    const cur = this._restore;
    if (cur.status === "restored") return true;
    if (cur.status === "restoring") return cur.promise;
    if (!this._persistence) return false;
    const promise = this.applyPersistedSnapshot(this._persistence).then(
      (restored) => {
        this._restore = restored ? { status: "restored" } : { status: "notRestored" };
        return restored;
      },
      (err: unknown) => {
        this._restore = { status: "notRestored" };
        throw err;
      },
    );
    this._restore = { status: "restoring", promise };
    return promise;
  }

  private async applyPersistedSnapshot(persistence: SyncPersistence): Promise<boolean> {
    const snap = await persistence.load();
    this._persistenceBackend.set(persistence.backendName);
    if (!snap) return false;

    const snapVer = snap.schemaVersion ?? 1;
    let rowsToHydrate = snap.rows;
    let pendingToReplay = snap.pendingMutations;
    if (snapVer !== this.schemaVersion) {
      if (this._migrations.canMigrate(snapVer, this.schemaVersion)) {
        rowsToHydrate = this._migrations.migrateRows(snap.rows, snapVer, this.schemaVersion);
        pendingToReplay = this._migrations.migratePendingMutations(
          snap.pendingMutations,
          snapVer,
          this.schemaVersion,
        );
      } else {
        // Incompatible schema version (e.g. downgrade or breaking change without migration): clear stale cache.
        await persistence.clear();
        return false;
      }
    }

    const hasPartitionSeqs = Boolean(
      snap.partitionSeqs && Object.keys(snap.partitionSeqs).length > 0,
    );
    if (rowsToHydrate.length > 0 || snap.headSeq > 0 || hasPartitionSeqs) {
      const affected = await this.engine.hydrateRows(
        rowsToHydrate,
        snap.headSeq,
        snap.partitionSeqs,
      );
      this.syncAffectedModels(affected);
    }
    for (const s of snap.loadedSlices) {
      this.engine.markPartialLoaded(s.model, s.indexName, s.keyValue);
    }
    for (const p of pendingToReplay) {
      const { affected } = await this.engine.applyLocal(p.clientEventId, p.op);
      this.syncAffectedModels(affected);
    }
    this._pendingCount.set(this.engine.pendingMutations().length);
    return true;
  }

  /** Clear durable browser persistence (e.g. on sign-out or DevTools reset). */
  async clearPersistence(): Promise<void> {
    if (typeof (this.engine as { clearOpfs?: unknown }).clearOpfs === "function") {
      await (this.engine as unknown as { clearOpfs: () => Promise<void> }).clearOpfs();
    }
    if (this._persistence) {
      await this._persistence.clear();
    }
  }

  /** Snapshot of live runtime metrics for DevTools / diagnostics. */
  getDiagnostics(): StoreDiagnostics {
    const hydratedModels: Record<string, number> = {};
    for (const [name, map] of this._pool) {
      hydratedModels[name] = map.size;
    }
    return {
      clientId: this.clientId,
      userId: this.userId,
      schemaVersion: this.schemaVersion,
      connectionState: this._connectionState.get(),
      persistenceBackend: this._persistenceBackend.get(),
      headSeq: this.engine.headSeq(),
      partitionSeqs: this.partitionSeqs,
      pendingCount: this._pendingCount.get(),
      syncGroups: [...this._syncGroups],
      activeSubscriptions: this._activeSubscriptions.size,
      hydratedModels,
    };
  }

  /** Start a chainable reactive query (`.where()`, `.whereRange()`, `.search()`, `.orderBy()`, `.limit()`). */
  query<T extends Model>(ModelCtor: ModelClass<T>): SyncbaseQuery<T> {
    return new SyncbaseQuery(this, ModelCtor);
  }

  /**
   * Reactive grouped aggregate over `ModelCtor` rows matching `options.filter`
   * (in the optimistic view, or the named `options.overlay`).
   */
  aggregate<T extends Model>(
    ModelCtor: ModelClass<T>,
    spec: AggregateSpec,
    options?: { filter?: FilterExpr; overlay?: string },
  ): AggregateResult {
    const model = getModelMeta(ModelCtor).name;
    this._trackQuery(model, options?.overlay);
    const query: QuerySpec = { model, aggregate: spec };
    if (options?.filter) query.filter = options.filter;
    return this._aggregateQuery(query, options?.overlay);
  }

  /** Planner report for a query over `ModelCtor` (`analyze: true` also executes it). */
  explain<T extends Model>(
    ModelCtor: ModelClass<T>,
    spec: Omit<QuerySpec, "model"> = {},
    options?: { analyze?: boolean; overlay?: string },
  ): ExplainReport {
    const model = getModelMeta(ModelCtor).name;
    return this._explainQuery({ ...spec, model }, options, options?.overlay);
  }

  /**
   * Run a declarative `QuerySpec` on the server over every authorized row
   * (R2 segments + hot rows), not just the locally hydrated ones. Cursors are
   * interchangeable with local `query()` cursors for the same spec.
   */
  async remoteQuery(spec: QuerySpec): Promise<QueryResult & { headSeq: number }> {
    const transport = this.requireRemote("remoteQuery");
    return transport.remoteQuery!(spec, this.schemaVersion);
  }

  /** Grouped aggregate (`spec.aggregate`) computed on the server. */
  async remoteAggregate(spec: QuerySpec): Promise<AggregateResult & { headSeq: number }> {
    const transport = this.requireRemote("remoteAggregate");
    return transport.remoteAggregate!(spec, this.schemaVersion);
  }

  /** Server planner report for `spec` (`analyze: true` also executes it there). */
  async remoteExplain(
    spec: QuerySpec,
    opts?: { analyze?: boolean },
  ): Promise<ExplainReport & { headSeq: number }> {
    const transport = this.requireRemote("remoteExplain");
    return transport.remoteExplain!(spec, {
      analyze: opts?.analyze ?? false,
      schemaVersion: this.schemaVersion,
    });
  }

  private requireRemote(method: "remoteQuery" | "remoteAggregate" | "remoteExplain"): SyncTransport {
    const transport = this._transport;
    if (!transport || typeof transport[method] !== "function") {
      throw new Error(`SyncedStore.${method}() requires a transport that implements ${method}`);
    }
    return transport;
  }

  /** @internal Register reactive dependencies of a query over `model` (and `overlay`). */
  _trackQuery(model: string, overlay?: string): void {
    this._modelVersions.get(model)?.get();
    if (overlay !== undefined) this.overlayVersion(overlay).get();
  }

  /** @internal Run `spec` through the engine's query pushdown (TS executor fallback). */
  _runQuery(spec: QuerySpec, overlay?: string): QueryResult {
    const eng = this.engine;
    if (overlay !== undefined) {
      return eng.queryInOverlay
        ? eng.queryInOverlay(overlay, spec)
        : executeQuery(this.fallbackView(overlay), spec);
    }
    return eng.query ? eng.query(spec) : executeQuery(this.fallbackView(), spec);
  }

  /** @internal */
  _countQuery(spec: QuerySpec, overlay?: string): number {
    const eng = this.engine;
    if (overlay !== undefined) {
      return eng.countQueryInOverlay
        ? eng.countQueryInOverlay(overlay, spec)
        : executeCount(this.fallbackView(overlay), spec);
    }
    return eng.countQuery ? eng.countQuery(spec) : executeCount(this.fallbackView(), spec);
  }

  /** @internal */
  _aggregateQuery(spec: QuerySpec, overlay?: string): AggregateResult {
    const eng = this.engine;
    if (overlay !== undefined) {
      return eng.aggregateInOverlay
        ? eng.aggregateInOverlay(overlay, spec)
        : executeAggregate(this.fallbackView(overlay), spec);
    }
    return eng.aggregate ? eng.aggregate(spec) : executeAggregate(this.fallbackView(), spec);
  }

  /** @internal */
  _explainQuery(spec: QuerySpec, opts?: { analyze?: boolean }, overlay?: string): ExplainReport {
    const eng = this.engine;
    const analyze = { analyze: opts?.analyze ?? false };
    if (overlay !== undefined) {
      return eng.explainInOverlay
        ? eng.explainInOverlay(overlay, spec, analyze)
        : explainQuery(this.fallbackView(overlay), spec, analyze);
    }
    return eng.explain ? eng.explain(spec, analyze) : explainQuery(this.fallbackView(), spec, analyze);
  }

  /**
   * @internal Live model for a query hit: the pooled instance in the optimistic
   * view, or a detached instance mirroring the overlay row for `overlay`.
   */
  _hydrateHit<T extends Model>(ModelCtor: ModelClass<T>, hit: QueryHit, overlay?: string): T | undefined {
    const meta = getModelMeta(ModelCtor);
    if (overlay === undefined) {
      const pooled = this._pool.get(meta.name)?.get(hit.id) as T | undefined;
      if (pooled) return pooled;
      const row = hit.row ?? this.engine.get(meta.name, hit.id);
      return row ? this.materializeModel(ModelCtor, hit.id, row) : undefined;
    }
    let pool = this._overlayPools.get(overlay);
    if (!pool) {
      pool = new Map();
      this._overlayPools.set(overlay, pool);
    }
    const key = `${meta.name}\x1f${hit.id}`;
    const token = `${this.overlayVersion(overlay).peek()}:${this._modelVersions.get(meta.name)?.peek() ?? 0}`;
    const cached = pool.get(key);
    if (cached && cached.token === token) return cached.model as T;
    const row = hit.row ?? this.engine.getInOverlay?.(overlay, meta.name, hit.id) ?? null;
    if (!row) return undefined;
    const instance = (cached?.model as T | undefined) ?? new ModelCtor(this, undefined, { id: hit.id, isNew: false });
    instance._hydrateFromRow(row, false);
    pool.set(key, { model: instance, token });
    return instance;
  }

  private overlayVersion(name: string): Signal<number> {
    let sig = this._overlayVersions.get(name);
    if (!sig) {
      sig = signal(0);
      this._overlayVersions.set(name, sig);
    }
    return sig;
  }

  private bumpOverlay(name: string): void {
    this._overlayVersions.get(name)?.bump();
  }

  /** Read view over `engine.scanModel*` for adapters without query pushdown. */
  private fallbackView(overlay?: string): QueryReadView {
    const eng = this.engine;
    return {
      schema: this.schema,
      scanModel: (model) => {
        if (overlay === undefined) return eng.scanModel(model);
        if (!eng.scanModelInOverlay) {
          throw new Error("LocalEngineAdapter does not support named overlays");
        }
        return eng.scanModelInOverlay(overlay, model);
      },
    };
  }

  private async mergePeerSnapshot(snap: PersistedStoreSnapshot): Promise<void> {
    if (snap.rows.length > 0 && snap.headSeq >= this.engine.headSeq()) {
      const affected = await this.engine.hydrateRows(
        snap.rows,
        snap.headSeq,
        snap.partitionSeqs,
      );
      this.syncAffectedModels(affected);
    }
  }

  private schedulePersist(): void {
    if (!this._persistence) return;
    if (this._persistTimer) return;
    this._persistTimer = setTimeout(() => {
      this._persistTimer = null;
      void this.flushPersistence();
    }, 60);
  }

  /** Immediately write current confirmed state + pending offline queue to durable persistence. */
  async flushPersistence(): Promise<void> {
    if (typeof (this.engine as { flushL0ToOpfs?: unknown }).flushL0ToOpfs === "function") {
      await this._localQueue;
      await (
        this.engine as unknown as { flushL0ToOpfs: () => Promise<unknown> }
      ).flushL0ToOpfs();
    }
    if (!this._persistence) return;
    if (this._persistTimer) {
      clearTimeout(this._persistTimer);
      this._persistTimer = null;
    }
    await this._localQueue;
    const persistence = this._persistence;
    const pSeqs = this.partitionSeqs;
    const snap: PersistedStoreSnapshot = {
      version: 1,
      schemaVersion: this.schemaVersion,
      headSeq: this.engine.headSeq(),
      partitionSeqs: Object.keys(pSeqs).length > 0 ? pSeqs : undefined,
      rows: this.engine.exportConfirmedRows ? this.engine.exportConfirmedRows() : [],
      // Provisional mutations are not durable on the server yet: a reload must send them again.
      pendingMutations: [
        ...Array.from(this._provisional.values(), (p) => p.mutation),
        ...this.engine.pendingMutations(),
      ],
      loadedSlices: this.engine.loadedPartialSlices ? this.engine.loadedPartialSlices() : [],
      savedAt: Date.now(),
    };
    const p = this._persistQueue.then(async () => {
      await persistence.save(snap);
      this._persistenceBackend.set(persistence.backendName);
    });
    this._persistQueue = p.catch(() => {});
    await p;
  }

  disconnect(): void {
    // Tell peers now: tabs that share this browser's connection do not see it close.
    if (!this._awarenessPaused) {
      for (const channel of this._awarenessLocal.keys()) {
        this._transport?.sendAwareness(this.awarenessFrame(channel, EMPTY_PAYLOAD));
      }
    }
    this._transport?.disconnect();
  }

  dispose(): void {
    this._disposed = true;
    this.disconnect();
    if (this._persistTimer) {
      clearTimeout(this._persistTimer);
      this._persistTimer = null;
    }
    for (const t of this._dehydrateTimers.values()) clearTimeout(t);
    this._dehydrateTimers.clear();
    this._unsubPeer?.();
    this._persistence?.close?.();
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
    return this._peekModel(ModelCtor, id);
  }

  /** @internal Non-tracking point lookup (used by per-row `useModel` & snapshot proxies). */
  _peekModel<T extends Model>(ModelCtor: ModelClass<T>, id: string): T | undefined {
    const meta = getModelMeta(ModelCtor);
    const pool = this._pool.get(meta.name);
    if (!pool) return undefined;
    const existing = pool.get(id);
    if (existing) {
      return existing.isDeleted ? undefined : (existing as T);
    }
    const row = this.engine.get(meta.name, id);
    if (!row) return undefined;
    return this.materializeModel(ModelCtor, id, row);
  }

  /** @internal Model-level version signal (watched when a row is missing/unhydrated). */
  _modelVersionSignal(modelName: string): Signal<number> | undefined {
    return this._modelVersions.get(modelName);
  }

  /**
   * Suspense-aware point lookup: returns the model synchronously if already
   * hydrated, or triggers a partial fetch by primary key and throws the Promise.
   */
  getSuspense<T extends Model>(ModelCtor: ModelClass<T>, id: string): T | undefined {
    const found = this._peekModel(ModelCtor, id);
    if (found) {
      // O(1) per-row tracking: watch only this row's lifecycle, not every row in the table.
      found._lifecycleSignal.get();
      return found;
    }
    const meta = getModelMeta(ModelCtor);
    this._modelVersions.get(meta.name)?.get();
    if (!this._transport) return undefined;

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
          const pendingTimer = this._dehydrateTimers.get(colKey);
          if (pendingTimer) {
            clearTimeout(pendingTimer);
            this._dehydrateTimers.delete(colKey);
          }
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

          if (
            (meta.loadStrategy === "partial" || meta.loadStrategy === "lazy") &&
            this._transport &&
            this._dehydrateAfterMs >= 0
          ) {
            const existingTimer = this._dehydrateTimers.get(colKey);
            if (existingTimer) clearTimeout(existingTimer);
            const timer = setTimeout(() => {
              this._dehydrateTimers.delete(colKey);
              const curCol = this._collections.get(colKey);
              if (!curCol || curCol.isWatched) return;
              if (this._alwaysDehydrateOnIdle || this.totalPoolSize() > this._maxCachedModels) {
                this.dehydrateSlice(curCol);
              }
            }, this._dehydrateAfterMs);
            if (typeof timer === "object" && "unref" in timer && typeof timer.unref === "function") {
              timer.unref();
            }
            this._dehydrateTimers.set(colKey, timer);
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

  /**
   * Create a lightweight named overlay (fork / draft / sandbox) sharing this
   * store's confirmed base without duplicating confirmed data.
   */
  createOverlay(name: string, opts?: { fromOptimistic?: boolean }): void {
    if (!this.engine.createOverlay) {
      throw new Error("LocalEngineAdapter does not support named overlays");
    }
    this.engine.createOverlay(name, opts);
    this._overlayPools.delete(name);
    this.bumpOverlay(name);
  }

  /** List active named overlays on the underlying engine. */
  listOverlays(): string[] {
    return this.engine.listOverlays ? this.engine.listOverlays() : [];
  }

  /** Discard a named overlay in O(1), leaving confirmed state untouched. */
  discardOverlay(name: string): boolean {
    if (!this.engine.discardOverlay) return false;
    const discarded = this.engine.discardOverlay(name);
    this._overlayPools.delete(name);
    this.bumpOverlay(name);
    return discarded;
  }

  /** Apply a mutation into a named overlay without affecting the live reactive view. */
  async applyLocalToOverlay(name: string, op: MutationOp): Promise<void> {
    if (!this.engine.applyLocalToOverlay) {
      throw new Error("LocalEngineAdapter does not support named overlays");
    }
    const clientEventId = `${this.clientId}:${generateId()}`;
    await this.engine.applyLocalToOverlay(name, clientEventId, op);
    runInTransition(() => this.bumpOverlay(name));
  }

  /**
   * Promote a named overlay's pending edits into the default optimistic overlay,
   * updating reactive models/collections immediately and shipping them to the server.
   */
  async promoteOverlay(name: string): Promise<void> {
    if (!this.engine.promoteOverlay) {
      throw new Error("LocalEngineAdapter does not support named overlays");
    }
    const applied = this._localQueue.then(async () => {
      const { pending, affected } = await this.engine.promoteOverlay!(name);
      this._overlayPools.delete(name);
      batch(() => {
        this.syncAffectedModels(affected);
        this.bumpOverlay(name);
      });
      this._pendingCount.set(this.engine.pendingMutations().length);
      this.schedulePersist();
      return pending;
    });
    this._localQueue = applied.catch(() => {});
    const pending = await applied;
    if (this._transport && pending.length > 0) {
      const transport = this._transport;
      const sent = this._sendQueue.then(() => transport.sendMutations(pending));
      this._sendQueue = sent.catch(() => {});
      await sent;
    }
  }

  /**
   * Publish this client's ephemeral state on a channel (e.g. a rich-text cursor), replacing
   * the previous one. `null` (or an empty payload) leaves the channel.
   *
   * The state is sent again when a peer starts watching the channel and after a reconnect,
   * and peers drop it when this client leaves, closes the page or loses its connection.
   */
  setAwareness(channel: string, payload: Uint8Array | null): void {
    const state = payload ?? EMPTY_PAYLOAD;
    if (state.byteLength === 0) {
      if (!this._awarenessLocal.delete(channel)) return;
    } else {
      this._awarenessLocal.set(channel, state);
    }
    const frame = this.awarenessFrame(channel, state);
    this.handleIncomingAwareness(frame);
    if (!this._awarenessPaused) this._transport?.sendAwareness(frame);
  }

  /**
   * Reactive map of the clients that currently have state on a channel (e.g. `doc:<id>`),
   * by client id, this client included. Reading a channel starts watching it.
   */
  awareness(channel: string): Map<string, AwarenessFrame> {
    if (!this._awarenessWatched.has(channel)) {
      this._awarenessWatched.add(channel);
      this._transport?.sendAwareness(this.awarenessFrame(channel, EMPTY_PAYLOAD, "query"));
    }
    return this.ensureAwarenessSignal(channel).get();
  }

  /**
   * Hide this client from its peers without forgetting its state, e.g. while the page is
   * hidden for good (`pagehide`). `resumeAwareness()` shows it again.
   */
  pauseAwareness(): void {
    if (this._awarenessPaused) return;
    this._awarenessPaused = true;
    for (const channel of this._awarenessLocal.keys()) {
      this._transport?.sendAwareness(this.awarenessFrame(channel, EMPTY_PAYLOAD));
    }
  }

  resumeAwareness(): void {
    if (!this._awarenessPaused) return;
    this._awarenessPaused = false;
    this.announceAwareness();
  }

  private hasSequenceGap(srvBatch: ServerBatch): boolean {
    if (srvBatch.prevPartitionSeqs) {
      const local = this.partitionSeqs;
      for (const [pid, prev] of Object.entries(srvBatch.prevPartitionSeqs)) {
        if (prev > (local[pid] ?? 0)) return true;
      }
      return false;
    }
    if (
      !srvBatch.partitionId &&
      !srvBatch.partitionSeqs &&
      srvBatch.prevSeq !== undefined &&
      srvBatch.prevSeq > this.engine.headSeq()
    ) {
      return true;
    }
    return false;
  }

  private async applyServerBatchImmediate(srvBatch: ServerBatch): Promise<AffectedRow[]> {
    const tracksDurability =
      srvBatch.durableSeq !== undefined && !srvBatch.partitionId && !srvBatch.partitionSeqs;
    let engineBatch = srvBatch;
    if (tracksDurability) {
      this.retainProvisional(srvBatch, srvBatch.durableSeq!);
      // Engines (the Rust one included) only know the base batch shape.
      const { durableSeq: _durableSeq, ...rest } = srvBatch;
      engineBatch = rest;
    }
    const affected = await this.engine.applyServerBatch(engineBatch);
    if (tracksDurability) {
      this.advanceDurableSeq(srvBatch.durableSeq!);
    } else if (
      this._durableSeq !== null &&
      !srvBatch.partitionId &&
      !srvBatch.partitionSeqs &&
      srvBatch.headSeq > 0
    ) {
      // No watermark on the batch: all of it is durable.
      this.advanceDurableSeq(srvBatch.headSeq);
    }
    runInTransition(() => {
      this.syncAffectedModels(affected);
      if (srvBatch.evictedKeys && srvBatch.evictedKeys.length > 0) {
        this.evictRows(srvBatch.evictedKeys, srvBatch.headSeq > 0 ? srvBatch.headSeq : undefined);
      }
      this._pendingCount.set(this.engine.pendingMutations().length);
    });
    this.schedulePersist();
    this.maybeDehydrateLru();
    return affected;
  }

  // ---------------------------------------------------------------------------
  // Speculative relay: provisional events above the server's durable watermark
  // ---------------------------------------------------------------------------

  /** True while events above the durable watermark are applied, or own mutations wait for it. */
  private hasProvisionalState(): boolean {
    return (
      this._provisional.size > 0 ||
      (this._durableSeq !== null && this._provisionalHead > this._durableSeq)
    );
  }

  /**
   * Before a batch reaches the engine: keep a copy of every own pending
   * mutation the batch commits above `durableSeq`. The engine drops them from
   * its queue on commit, but the commit is not durable yet.
   */
  private retainProvisional(srvBatch: ServerBatch, durableSeq: number): void {
    let pendingById: Map<string, PendingMutation> | null = null;
    for (const ev of srvBatch.events) {
      if (ev.seq <= durableSeq) continue;
      if (ev.seq > this._provisionalHead) this._provisionalHead = ev.seq;
      const ids = ev.coalescedClientEventIds?.length
        ? [ev.clientEventId, ...ev.coalescedClientEventIds]
        : [ev.clientEventId];
      for (const cid of ids) {
        if (!cid || this._provisional.has(cid)) continue;
        if (!pendingById) {
          pendingById = new Map();
          for (const p of this.engine.pendingMutations()) pendingById.set(p.clientEventId, p);
        }
        const mutation = pendingById.get(cid);
        if (mutation) this._provisional.set(cid, { seq: ev.seq, mutation });
      }
    }
  }

  private advanceDurableSeq(durableSeq: number): void {
    if (this._durableSeq === null || durableSeq > this._durableSeq) this._durableSeq = durableSeq;
    if (this._provisional.size === 0) return;
    for (const [cid, held] of this._provisional) {
      if (held.seq <= this._durableSeq) this._provisional.delete(cid);
    }
  }

  /** Pending mutations in the order they were made, replayed ones in their original place. */
  private orderedPending(): PendingMutation[] {
    const pending = this.engine.pendingMutations();
    if (this._replayOrder.size === 0) return pending;
    const live = new Set(pending.map((p) => p.clientEventId));
    for (const cid of this._replayOrder.keys()) {
      if (!live.has(cid)) this._replayOrder.delete(cid);
    }
    if (this._replayOrder.size === 0) return pending;
    const order = (p: PendingMutation) => this._replayOrder.get(p.clientEventId) ?? p.localSeq;
    return pending
      .map((p, i) => ({ p, i }))
      .sort((a, b) => order(a.p) - order(b.p) || a.i - b.i)
      .map((x) => x.p);
  }

  /**
   * Put the held mutations back into the engine's pending queue (and the
   * optimistic overlay). Their client event ids are unchanged, so a server
   * that did make them durable acknowledges the resend instead of applying it twice.
   */
  private async replayProvisional(): Promise<void> {
    this._durableSeq = null;
    this._provisionalHead = 0;
    if (this._provisional.size === 0) return;
    const held = Array.from(this._provisional.values()).sort(
      (a, b) => a.mutation.localSeq - b.mutation.localSeq,
    );
    this._provisional.clear();
    const pendingIds = new Set(this.engine.pendingMutations().map((p) => p.clientEventId));
    const replay = this._localQueue.then(async () => {
      for (const { mutation } of held) {
        if (pendingIds.has(mutation.clientEventId)) continue;
        this._replayOrder.set(mutation.clientEventId, mutation.localSeq);
        const { affected } = await this.engine.applyLocal(mutation.clientEventId, mutation.op);
        this.syncAffectedModels(affected);
      }
      this._pendingCount.set(this.engine.pendingMutations().length);
    });
    this._localQueue = replay.catch(() => {});
    await replay;
    this.schedulePersist();
  }

  /**
   * Drop provisional state: replace confirmed rows with a fresh bootstrap
   * (reads only see durable state) and replay the held mutations. The
   * bootstrap is fetched before anything is cleared, and retried while a new
   * owner is still taking over.
   */
  private rollbackProvisional(): Promise<void> {
    this._rollback ??= (async () => {
      const transport = this._transport;
      if (!transport) return;
      let boot: Awaited<ReturnType<SyncTransport["fetchBootstrap"]>> | null = null;
      let lastErr: unknown;
      for (let attempt = 0; attempt < 8 && !this._disposed; attempt++) {
        try {
          boot = await transport.fetchBootstrap(this._syncGroups, this.schemaVersion);
          break;
        } catch (err) {
          if (err instanceof UpgradeRequiredError) throw err;
          lastErr = err;
          await new Promise<void>((r) => setTimeout(r, Math.min(1_000, 100 * 2 ** attempt)));
        }
      }
      if (!boot) throw lastErr ?? new Error("store disposed");
      const fetched = boot;
      // In line with server batches, so none of them is applied halfway through the swap.
      const applied = this.enqueueBatchWork(async () => {
        const watchedSlices = this.engine.loadedPartialSlices ? this.engine.loadedPartialSlices() : [];
        const cleared = this.engine.resetConfirmedState ? this.engine.resetConfirmedState() : [];
        if (cleared.length > 0) this.syncAffectedModels(cleared);
        const affected = await this.engine.hydrateRows(fetched.rows, fetched.headSeq, fetched.partitionSeqs);
        this.syncAffectedModels(affected);
        return watchedSlices;
      });
      for (const s of await applied) {
        await this.loadPartialSlice(s.model, s.indexName, s.keyValue);
      }
      await this.replayProvisional();
      // Durable events newer than the bootstrap that were applied before the swap.
      await this.catchUpDeltasOrRebootstrap().catch(() => {});
    })().finally(() => {
      this._rollback = null;
    });
    return this._rollback;
  }

  /** Apply an authoritative server batch sequentially and update touched models atomically. */
  applyServerBatch(srvBatch: ServerBatch): Promise<AffectedRow[]> {
    return this.enqueueBatchWork(async () => {
      if (this.hasSequenceGap(srvBatch) && this._transport?.fetchDelta) {
        await this.catchUpDeltasOrRebootstrap(true);
      }
      return this.applyServerBatchImmediate(srvBatch);
    });
  }

  /** Run `fn` after every server batch queued so far (at once when none is). */
  private enqueueBatchWork<T>(fn: () => Promise<T>): Promise<T> {
    const run = async () => {
      try {
        return await fn();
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

  /**
   * Dehydrate one cold unwatched partial/lazy collection slice, freeing its
   * unreferenced, clean model instances from both the object pool and local
   * engine so revisiting smoothly re-suspends and rehydrates from server/R2.
   */
  dehydrateSlice(col: ReactiveCollection<any>): number {
    if (col.isWatched) return 0;
    const pool = this._pool.get(col.modelName);
    if (!pool) return 0;

    // Protect rows still referenced by any currently watched collection of the same model.
    const protectedIds = new Set<string>();
    for (const other of this._collections.values()) {
      if (other !== col && other.isWatched && other.modelName === col.modelName) {
        for (const item of other.current) protectedIds.add(item.id);
      }
    }
    // Protect rows with unconfirmed pending mutations so offline writes are never evicted.
    for (const pending of this.engine.pendingMutations()) {
      if (pending.op.model === col.modelName) protectedIds.add(pending.op.id);
    }

    const evictKeys: RowKey[] = [];
    for (const item of col.current) {
      if (item.isDirty || protectedIds.has(item.id)) continue;
      item._dispose();
      pool.delete(item.id);
      evictKeys.push({ model: col.modelName, id: item.id });
    }

    if (evictKeys.length > 0 && this.engine.evictRows) {
      this.engine.evictRows(evictKeys);
    }
    this.engine.unmarkPartialLoaded?.(col.modelName, col.indexName, col.keyValue);
    col.notifyChanged();
    return evictKeys.length;
  }

  private totalPoolSize(): number {
    let total = 0;
    for (const m of this._pool.values()) total += m.size;
    return total;
  }

  /** Evict least-recently-used unwatched model instances & cold slices when over memory budget. */
  dehydrateUnused(targetLimit = this._maxCachedModels): number {
    const total = this.totalPoolSize();
    if (total <= targetLimit) return 0;

    const unwatched = Array.from(this._collections.values())
      .filter((c) => !c.isWatched)
      .sort((a, b) => a.lastAccessedAt - b.lastAccessedAt);

    let evicted = 0;
    for (const col of unwatched) {
      if (total - evicted <= targetLimit) break;
      evicted += this.dehydrateSlice(col);
    }
    return evicted;
  }

  // --- Internal hooks called by Model ---

  async _saveNewModel(instance: Model, fields: Record<string, ScalarValue>): Promise<void> {
    const live = unwrapModel(instance);
    const modelName = getModelMeta(live.constructor).name;
    const pool = this._pool.get(modelName);
    pool?.set(live.id, live);
    await this.commitLocalOp({
      op: "put",
      model: modelName,
      id: live.id,
      fields,
      syncGroups: live.syncGroups,
    });
  }

  async _patchModel(instance: Model, fields: Record<string, ScalarValue>): Promise<void> {
    const live = unwrapModel(instance);
    const modelName = getModelMeta(live.constructor).name;
    await this.commitLocalOp({
      op: "patch",
      model: modelName,
      id: live.id,
      fields,
      syncGroups: live.syncGroups.length > 0 ? live.syncGroups : undefined,
    });
  }

  async _deleteModel(instance: Model): Promise<void> {
    const live = unwrapModel(instance);
    const modelName = getModelMeta(live.constructor).name;
    await this.commitLocalOp({
      op: "delete",
      model: modelName,
      id: live.id,
      syncGroups: live.syncGroups.length > 0 ? live.syncGroups : undefined,
    });
  }

  async _commitCrdtUpdate(
    instance: Model,
    field: string,
    update: Uint8Array,
  ): Promise<void> {
    const live = unwrapModel(instance);
    const modelName = getModelMeta(live.constructor).name;
    await this.commitLocalOp({
      op: "crdtUpdate",
      model: modelName,
      id: live.id,
      field,
      update,
      syncGroups: live.syncGroups.length > 0 ? live.syncGroups : undefined,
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
    const applied = this._localQueue.then(async () => {
      const { pending, affected } = await this.engine.applyLocal(clientEventId, op);
      this.syncAffectedModels(affected);
      this._pendingCount.set(this.engine.pendingMutations().length);
      this.schedulePersist();
      return pending;
    });
    this._localQueue = applied.catch(() => {});
    const pending = await applied;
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

    // Coalesce concurrent partial fetches triggered within the same microtask tick
    // (e.g. 50 sibling React 19 Suspense rows loading lazy relations) into ONE
    // `fetchPartialBatch` round-trip when supported by the transport.
    return new Promise<void>((resolve, reject) => {
      const key = `${modelName}\x1f${indexName}\x1f${keyValue}`;
      this._partialBatchQueue.push({
        key,
        model: modelName,
        indexName,
        keyValue,
        resolve,
        reject,
      });
      if (!this._partialBatchScheduled) {
        this._partialBatchScheduled = true;
        queueMicrotask(() => {
          void this.flushPartialBatchQueue();
        });
      }
    });
  }

  private async flushPartialBatchQueue(): Promise<void> {
    this._partialBatchScheduled = false;
    const queued = this._partialBatchQueue.splice(0, this._partialBatchQueue.length);
    if (queued.length === 0) return;
    const transport = this._transport;
    if (!transport) {
      for (const item of queued) {
        this.engine.markPartialLoaded(item.model, item.indexName, item.keyValue);
        item.resolve();
      }
      return;
    }

    // Deduplicate identical `(model, indexName, keyValue)` entries within the tick.
    const grouped = new Map<
      string,
      {
        model: string;
        indexName: string;
        keyValue: string;
        waiters: Array<{ resolve: () => void; reject: (err: unknown) => void }>;
      }
    >();
    for (const item of queued) {
      let g = grouped.get(item.key);
      if (!g) {
        g = {
          model: item.model,
          indexName: item.indexName,
          keyValue: item.keyValue,
          waiters: [],
        };
        grouped.set(item.key, g);
      }
      g.waiters.push({ resolve: item.resolve, reject: item.reject });
    }
    const unique = Array.from(grouped.values());

    try {
      let results: PartialLoadResult[];
      if (unique.length === 1 || !transport.fetchPartialBatch) {
        results = await Promise.all(
          unique.map((u) =>
            transport.fetchPartial({
              model: u.model,
              indexName: u.indexName,
              keyValue: u.keyValue,
              syncGroups: this._syncGroups,
              schemaVersion: this.schemaVersion,
            }),
          ),
        );
      } else {
        const reqs: PartialLoadRequest[] = unique.map((u) => ({
          model: u.model,
          indexName: u.indexName,
          keyValue: u.keyValue,
          syncGroups: this._syncGroups,
          schemaVersion: this.schemaVersion,
        }));
        results = await transport.fetchPartialBatch(reqs);
      }

      const allAffected: AffectedRow[] = [];
      const emptyModels = new Set<string>();
      for (let i = 0; i < unique.length; i++) {
        const u = unique[i]!;
        const result = results[i] ?? { rows: [], firstSeq: 0 };
        this.engine.markPartialLoaded(u.model, u.indexName, u.keyValue);
        if (
          result.rows.length > 0 ||
          (result.partitionSeqs && Object.keys(result.partitionSeqs).length > 0)
        ) {
          const affected = await this.engine.hydrateRows(
            result.rows,
            result.firstSeq,
            result.partitionSeqs,
          );
          allAffected.push(...affected);
        } else {
          emptyModels.add(u.model);
        }
      }

      runInTransition(() => {
        if (allAffected.length > 0) {
          this.syncAffectedModels(allAffected);
        }
        for (const m of emptyModels) {
          this.notifyCollectionsForModel(m);
        }
      });
      if (allAffected.length > 0) {
        this.maybeDehydrateLru();
      }
      this.schedulePersist();

      for (const u of unique) {
        for (const w of u.waiters) w.resolve();
      }
    } catch (err) {
      for (const u of unique) {
        for (const w of u.waiters) w.reject(err);
      }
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
      if (this.totalPoolSize() > this._maxCachedModels) {
        this.dehydrateUnused(this._maxCachedModels);
      }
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

  private awarenessFrame(
    channel: string,
    payload: Uint8Array,
    kind?: AwarenessFrame["kind"],
  ): AwarenessFrame {
    const frame: AwarenessFrame = {
      channel,
      clientId: this.clientId,
      userId: this.userId,
      payload,
      timestampMs: Date.now(),
    };
    if (kind) frame.kind = kind;
    return frame;
  }

  /** A new connection knows nothing about us: send our states, and ask for the peers'. */
  private announceAwareness(): void {
    if (!this._transport) return;
    for (const channel of this._awarenessWatched) {
      this._transport.sendAwareness(this.awarenessFrame(channel, EMPTY_PAYLOAD, "query"));
    }
    if (this._awarenessPaused) return;
    for (const [channel, payload] of this._awarenessLocal) {
      this._transport.sendAwareness(this.awarenessFrame(channel, payload));
    }
  }

  /** Remove peers' states that match `gone`. A channel's signal only changes if something was removed. */
  private removeAwareness(gone: (frame: AwarenessFrame) => boolean): void {
    for (const sig of this._awareness.values()) {
      const current = sig.peek();
      let next: Map<string, AwarenessFrame> | null = null;
      for (const [clientId, frame] of current) {
        if (clientId === this.clientId || !gone(frame)) continue;
        next ??= new Map(current);
        next.delete(clientId);
      }
      if (next) sig.set(next);
    }
  }

  /** Without a connection we would not hear peers leave. Tabs of this browser are not affected. */
  private dropRemoteAwareness(): void {
    this.removeAwareness((frame) => frame.connectionId !== undefined);
  }

  private handleIncomingAwareness(frame: AwarenessFrame): void {
    if (frame.kind === "gone") {
      if (!frame.connectionId) return;
      this.removeAwareness(
        (f) => f.connectionId === frame.connectionId && f.userId === frame.userId,
      );
      return;
    }
    if (frame.kind === "query") {
      const mine = this._awarenessLocal.get(frame.channel);
      if (mine && frame.clientId !== this.clientId && !this._awarenessPaused) {
        this._transport?.sendAwareness(this.awarenessFrame(frame.channel, mine));
      }
      return;
    }
    const sig = this.ensureAwarenessSignal(frame.channel);
    const current = sig.peek();
    if (frame.payload.byteLength === 0) {
      if (!current.has(frame.clientId)) return;
      const next = new Map(current);
      next.delete(frame.clientId);
      sig.set(next);
      return;
    }
    const next = new Map(current);
    next.set(frame.clientId, frame);
    sig.set(next);
  }

  private handleIncomingCrdtRelay(frame: CrdtRelayFrame): void {
    if (frame.clientId === this.clientId) return;
    const inst = this._pool.get(frame.model)?.get(frame.id);
    if (inst) {
      inst._applyEphemeralCrdtUpdate(frame.field, frame.update);
    }
  }

  private maybeDehydrateLru(): void {
    let total = 0;
    for (const m of this._pool.values()) total += m.size;
    if (total > this._maxCachedModels) {
      this.dehydrateUnused(this._maxCachedModels);
    }
  }
}
