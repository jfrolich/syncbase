import { Signal, runInTransition, signal } from "@syncbase/reactive";
import type { Model } from "./model.ts";

export interface CollectionHydrator {
  isHydrated(): boolean;
  /**
   * Resolves once the rows are in. A scope that fails to load is retried while it waits, or rejects
   * it with `failFast`.
   */
  ensureHydrated(failFast?: boolean): Promise<void>;
  onWatched(): void;
  onUnwatched(): void;
  /** Whether rows follow the loaded ones. */
  hasMore(): boolean;
  /** Rows in the collection, also those not loaded. */
  count(): number;
  /** Load `rows` more (a page by default); resolves once they show. */
  loadMore(rows?: number): Promise<void>;
}

/** Rows a collection loads at first, and with each `loadMore()`, unless it was given a `pageSize`. */
export const DEFAULT_PAGE_SIZE = 100;

/** How a collection pages its rows (`store.where(..., options)`, `@hasMany(..., options)`). */
export interface CollectionOptions<T = Model> {
  /** Rows loaded at first and with each `loadMore()` (default `DEFAULT_PAGE_SIZE`). */
  pageSize?: number;
  /** The order of the rows: a field (ascending), or `[field, direction]`. Default: by id. */
  orderBy?: (keyof T & string) | readonly [keyof T & string, "asc" | "desc"];
}

/**
 * Reads of a collection's array surface (`length`, indexes, `map`, `some`, ...) that the class
 * does not define go to `items`, so the collection reads as the array of its rows.
 */
const arraySurface: ProxyHandler<ReactiveCollection<Model>> = {
  get(target, prop, receiver) {
    if (prop in target) return Reflect.get(target, prop, receiver);
    if (prop === "constructor" || !(prop in Array.prototype || isIndex(prop))) return undefined;
    const items = (receiver as ReactiveCollection<Model>).items;
    const value = Reflect.get(items, prop);
    return typeof value === "function" ? value.bind(items) : value;
  },
};

function isIndex(prop: string | symbol): boolean {
  return typeof prop === "string" && Number.isInteger(Number(prop)) && String(Number(prop)) === prop;
}

// The array surface `arraySurface` adds at runtime.
export interface ReactiveCollection<T extends Model> extends ReadonlyArray<T> {}

/**
 * Reactive, Suspense-aware model collection (backing `@hasMany` relations and
 * indexed queries such as `store.where(Todo, "teamId", teamId)`).
 *
 * - Paged: it holds the first `pageSize` rows (in its `orderBy` order), never the whole
 *   list. `hasMore` says rows follow, `loadMore()` loads the next page (the rows shown stay
 *   meanwhile), `count` is the number of rows in the whole collection.
 * - A `ReadonlyArray` of its loaded rows: `length`, indexes, `map`, iteration and the other
 *   array reads go to `.items`.
 * - Reading `.items` throws the hydration `Promise` for React `<Suspense>` if
 *   its first page is not yet loaded.
 * - Tracks `onWatched` / `onUnwatched` transitions to drive FNV-1a sync
 *   subscriptions and LRU dehydration when unused.
 */
export class ReactiveCollection<T extends Model> {
  readonly modelName: string;
  readonly indexName: string;
  readonly keyValue: string;

  private readonly _version: Signal<number>;
  private readonly _getItems: () => T[];
  private readonly _hydrator: CollectionHydrator;
  /**
   * `unloaded --items--> loading --settled--> (hydrated per hydrator)`.
   * Whether the slice is hydrated is owned by the hydrator; this only tracks
   * the one in-flight load that suspended readers share. `load()` has its own, which can reject.
   */
  private _load: { status: "idle" } | { status: "loading"; promise: Promise<void> } = {
    status: "idle",
  };
  private _lastAccessedAt = Date.now();
  private _watched = false;
  private _lastHydrated: boolean | null = null;
  private _lastMemberIds: string[] | null = null;

  constructor(options: {
    modelName: string;
    indexName: string;
    keyValue: string;
    getItems: () => T[];
    hydrator: CollectionHydrator;
  }) {
    this.modelName = options.modelName;
    this.indexName = options.indexName;
    this.keyValue = options.keyValue;
    this._getItems = options.getItems;
    this._hydrator = options.hydrator;
    this._version = signal(0, {
      onWatched: () => {
        this._watched = true;
        this._lastAccessedAt = Date.now();
        this._hydrator.onWatched();
      },
      onUnwatched: () => {
        this._watched = false;
        this._lastAccessedAt = Date.now();
        this._hydrator.onUnwatched();
      },
    });
    return new Proxy(this, arraySurface as ProxyHandler<this>);
  }

  get isWatched(): boolean {
    return this._watched;
  }

  get lastAccessedAt(): number {
    return this._lastAccessedAt;
  }

  get isHydrated(): boolean {
    this._version.get();
    return this._hydrator.isHydrated();
  }

  /** Internal version signal used by React tracking proxies. */
  get _versionSignal(): Signal<number> {
    return this._version;
  }

  /** Preload the first page without suspending. Rejects when the collection's scope fails to load. */
  load(): Promise<T[]> {
    this._lastAccessedAt = Date.now();
    if (this._hydrator.isHydrated()) {
      return Promise.resolve(this._getItems());
    }
    return this._hydrator.ensureHydrated(true).then(() => {
      runInTransition(() => this._version.bump());
      this._lastAccessedAt = Date.now();
      return this._getItems();
    });
  }

  private startLoad(): Promise<void> {
    if (this._load.status === "loading") return this._load.promise;
    const promise = this._hydrator.ensureHydrated().finally(() => {
      this._load = { status: "idle" };
      runInTransition(() => this._version.bump());
    });
    this._load = { status: "loading", promise };
    return promise;
  }

  private captureMembership(items: T[]): T[] {
    this._lastHydrated = this._hydrator.isHydrated();
    this._lastMemberIds = items.map((i) => i.id);
    return items;
  }

  /**
   * Suspense-ready items getter:
   * - If hydrated, subscribes the caller to collection changes and returns items.
   * - If not yet hydrated, starts partial loading and throws the in-flight Promise
   *   so the nearest React `<Suspense>` boundary suspends cleanly.
   */
  get items(): T[] {
    this._lastAccessedAt = Date.now();
    this._version.get();
    if (!this._hydrator.isHydrated()) {
      throw this.startLoad();
    }
    return this.captureMembership(this._getItems());
  }

  /** Non-suspending reactive read (returns whatever is currently in memory). */
  get current(): T[] {
    this._lastAccessedAt = Date.now();
    this._version.get();
    return this.captureMembership(this._getItems());
  }

  /**
   * Subscribe the caller to this slice (and its sync subscription) without
   * materializing items; with `suspend`, throw the hydration Promise when the
   * slice is not loaded yet.
   */
  track(options?: { suspend?: boolean }): void {
    this._lastAccessedAt = Date.now();
    this._version.get();
    if (options?.suspend && !this._hydrator.isHydrated()) {
      throw this.startLoad();
    }
  }

  /**
   * Rows in the collection, also those not loaded (`length` counts the loaded ones). Suspends
   * like `items`.
   */
  get count(): number {
    void this.items;
    return this._hydrator.count();
  }

  /** Whether rows follow the loaded ones (`false` until the first page is in). */
  get hasMore(): boolean {
    this._version.get();
    return this._hydrator.hasMore();
  }

  /**
   * Load the next page (`rows` more; the collection's page size by default). The rows shown
   * stay until the larger page is in. Resolves once it shows; a call while one is loading
   * returns that load.
   */
  loadMore(rows?: number): Promise<void> {
    this._lastAccessedAt = Date.now();
    return this._hydrator.loadMore(rows).finally(() => runInTransition(() => this._version.bump()));
  }

  sort(compareFn: (a: T, b: T) => number): T[] {
    return [...this.items].sort(compareFn);
  }

  /**
   * Called by `SyncedStore` whenever a row in this model changes.
   * Only bumps `_version` when hydration status or ordered row membership actually
   * changed, avoiding unnecessary parent list re-renders on scalar field edits.
   */
  notifyChanged(): void {
    const hydrated = this._hydrator.isHydrated();
    if (this._lastMemberIds !== null && this._lastHydrated === hydrated) {
      const nextItems = this._getItems();
      if (nextItems.length === this._lastMemberIds.length) {
        let same = true;
        for (let i = 0; i < nextItems.length; i++) {
          if (nextItems[i]!.id !== this._lastMemberIds[i]) {
            same = false;
            break;
          }
        }
        if (same) return;
      }
      this._lastMemberIds = nextItems.map((i) => i.id);
    } else {
      this._lastMemberIds = null;
    }
    this._lastHydrated = hydrated;
    this._version.bump();
  }
}
