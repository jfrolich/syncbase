import { isCapturingRender } from "@syncbase/reactive";
import type { LiveEntry } from "./cache.ts";
import { type ModelClass, getModelMeta } from "./decorators.ts";
import type { Model } from "./model.ts";
import type {
  AggregateResult,
  AggregateSpec,
  ExplainReport,
  FilterExpr,
  NullsOrder,
  QueryCursor,
  QueryResult,
  QuerySpec,
  QueryValue,
  SortDirection,
  SortField,
  WireQueryCursor,
} from "./query-types.ts";
import { fromWireCursor } from "./query-types.ts";
import type { SyncedStore } from "./store.ts";

export type { SortDirection } from "./query-types.ts";

/** Above this many matches, a `.filter(fn)` query warns in development (RFC 0004 section 8.2). */
export const FILTER_FN_WARN_MATCHES = 2_000;
let warnedFilterFn = false;

export interface RangeBounds<T = number | string> {
  gt?: T;
  gte?: T;
  lt?: T;
  lte?: T;
}

/** One page of a `SyncbaseQuery`. */
export interface QueryPage<T> {
  items: T[];
  /** Matches before `offset` / `after` / `limit` (only with `.withTotal()`). */
  total?: number;
  hasNext: boolean;
  /** Keyset cursor for `.after(cursor)` (absent when the query has a JS `.filter()`). */
  nextCursor?: QueryCursor;
  /** BM25 relevance by model id (present when the query has a text clause). */
  scores?: ReadonlyMap<string, number>;
}

type SortableField<T> = (keyof T & string) | "_id" | "_score";

/**
 * Chainable, reactive query builder over `SyncedStore`, executed by the local
 * engine's declarative query pushdown (`engine.query` / `countQuery` /
 * `aggregate` / `explain`, Rust `syncbase-core::query` under `syncbase-wasm`).
 *
 * - The first `.where(field, stringValue)` also binds the indexed partial-load
 *   slice `store.where(ctor, field, value)`: it subscribes to that slice and,
 *   with `{ suspend: true }`, throws its hydration Promise for `<Suspense>`.
 * - Every execution tracks the model's row version (and the named overlay's
 *   version for `.inOverlay(name)`), so `useQuery()` / `autorun()` /
 *   `useQuery()` re-run when rows change optimistically, in the overlay, or
 *   through a server batch.
 * - Declarative clauses run in the engine. Opaque `.filter(fn)` predicates run
 *   afterwards in JS over the engine's sorted matches, followed by `offset` /
 *   `limit` (keyset `.after()` and `.aggregate()` reject them).
 */
export class SyncbaseQuery<T extends Model> {
  private readonly _store: SyncedStore;
  private readonly _ctor: ModelClass<T>;
  private _slice: { field: string; value: string } | null = null;
  private readonly _filters: FilterExpr[] = [];
  private readonly _predicates: Array<(item: T) => boolean> = [];
  private readonly _sorts: SortField[] = [];
  private _offset = 0;
  private _limit: number | null = null;
  private _after: QueryCursor | null = null;
  private _includeTotal = false;
  private _overlay: string | null = null;

  constructor(store: SyncedStore, ctor: ModelClass<T>) {
    this._store = store;
    this._ctor = ctor;
  }

  /** Equality filter; the first string equality also binds the partial-load slice. */
  where<K extends keyof T & string>(field: K, value: T[K]): this {
    if (!this._slice && typeof value === "string") {
      this._slice = { field, value };
    }
    this._filters.push({ type: "eq", field, value: value as QueryValue });
    return this;
  }

  whereNe<K extends keyof T & string>(field: K, value: T[K]): this {
    this._filters.push({ type: "ne", field, value: value as QueryValue });
    return this;
  }

  /** Filter where `item[field]` is in `values`. */
  whereIn<K extends keyof T & string>(field: K, values: readonly T[K][]): this {
    this._filters.push({ type: "in", field, values: values as readonly QueryValue[] });
    return this;
  }

  whereNotIn<K extends keyof T & string>(field: K, values: readonly T[K][]): this {
    this._filters.push({ type: "notIn", field, values: values as readonly QueryValue[] });
    return this;
  }

  /** Numeric or lexicographic bounds (`null` values never match). */
  whereRange<K extends keyof T & string>(field: K, bounds: RangeBounds): this {
    const clause: Extract<FilterExpr, { type: "range" }> = { type: "range", field };
    if (bounds.gt !== undefined) clause.gt = bounds.gt;
    if (bounds.gte !== undefined) clause.gte = bounds.gte;
    if (bounds.lt !== undefined) clause.lt = bounds.lt;
    if (bounds.lte !== undefined) clause.lte = bounds.lte;
    this._filters.push(clause);
    return this;
  }

  /** Field is present and not `null`. */
  whereExists<K extends keyof T & string>(field: K): this {
    this._filters.push({ type: "exists", field });
    return this;
  }

  /** String prefix match. */
  wherePrefix<K extends keyof T & string>(field: K, prefix: string): this {
    this._filters.push({ type: "prefix", field, prefix });
    return this;
  }

  /** Negate an arbitrary `FilterExpr`. */
  whereNot(filter: FilterExpr): this {
    this._filters.push({ type: "not", clause: filter });
    return this;
  }

  /** AND an arbitrary `FilterExpr` (`or`, nested `and` / `not`, `text`, ...). */
  whereExpr(filter: FilterExpr): this {
    this._filters.push(filter);
    return this;
  }

  /** Opaque JS predicate, evaluated after the engine over live models. */
  filter(predicate: (item: T) => boolean): this {
    this._predicates.push(predicate);
    return this;
  }

  /**
   * Case-insensitive text search: token match on `fullText` fields, substring
   * match elsewhere; scores hits with BM25 (sort with `orderBy("_score", "desc")`).
   * Without `fields` every string / JSON field is searched; with several
   * fields every query term must appear in at least one of them.
   */
  search(query: string, fields?: Array<keyof T & string>): this {
    if (query.trim().length === 0) return this;
    if (!fields || fields.length === 0) {
      this._filters.push({ type: "text", query });
    } else if (fields.length === 1) {
      this._filters.push({ type: "text", field: fields[0]!, query });
    } else {
      const terms = query.trim().split(/\s+/);
      this._filters.push({
        type: "and",
        clauses: terms.map((term) => ({
          type: "or",
          clauses: fields.map((field) => ({ type: "text", field, query: term })),
        })),
      });
    }
    return this;
  }

  /** Append a sort key; later calls break ties (`_id` asc always breaks the rest). */
  orderBy(field: SortableField<T>, direction: SortDirection = "asc", nulls: NullsOrder = "last"): this {
    this._sorts.push({ field, direction, nulls });
    return this;
  }

  offset(n: number): this {
    this._offset = Math.max(0, n);
    return this;
  }

  limit(n: number): this {
    this._limit = Math.max(0, n);
    return this;
  }

  /** Keyset pagination: continue after `cursor` (from `page().nextCursor`). */
  after(cursor: QueryCursor | null | undefined): this {
    this._after = cursor ?? null;
    return this;
  }

  /** Report the pre-pagination match count in `page().total`. */
  withTotal(include = true): this {
    this._includeTotal = include;
    return this;
  }

  /** Read from the named overlay (fork / draft) instead of the optimistic view. */
  inOverlay(name: string | null): this {
    this._overlay = name;
    return this;
  }

  /**
   * The `QuerySpec` sent to the engine. With JS `.filter()` predicates the
   * engine only receives the filter and sort: paging then happens in JS.
   */
  toSpec(): QuerySpec {
    const model = getModelMeta(this._ctor).name;
    const spec: QuerySpec = { model };
    const filter = this.filterExpr();
    if (filter) spec.filter = filter;
    if (this._sorts.length > 0) spec.sort = this._sorts.map((s) => ({ ...s }));
    if (this._predicates.length > 0) return spec;
    if (this._limit !== null) spec.limit = this._limit;
    if (this._offset > 0) spec.offset = this._offset;
    if (this._after) spec.after = this._after;
    if (this._includeTotal) spec.includeTotal = true;
    return spec;
  }

  /**
   * Execute reactively and return one page of live models. With an unhydrated
   * partial `.where()` slice and `suspend: true`, throws its hydration Promise.
   */
  page(options?: { suspend?: boolean }): QueryPage<T> {
    if (this._store.cache) return this.cachedPage(options);
    this.track(options);
    if (this._predicates.length > 0) return this.pageWithPredicates();
    if (this._limit === 0) {
      const page: QueryPage<T> = { items: [], hasNext: false };
      if (this._includeTotal) {
        page.total = this._store._countQuery(this.countSpec(), this._overlay ?? undefined);
      }
      return page;
    }
    const result = this._store._runQuery(this.toSpec(), this._overlay ?? undefined);
    const items: T[] = [];
    let scores: Map<string, number> | undefined;
    for (const hit of result.hits) {
      const item = this._store._hydrateHit(this._ctor, hit, this._overlay ?? undefined);
      if (item) items.push(item);
      if (hit.score !== undefined) (scores ??= new Map()).set(hit.id, hit.score);
    }
    const page: QueryPage<T> = { items, hasNext: result.hasNext };
    if (result.total !== undefined) page.total = result.total;
    if (result.nextCursor) page.nextCursor = result.nextCursor;
    if (scores) page.scores = scores;
    return page;
  }

  /** Matching live models (reactive). */
  all(options?: { suspend?: boolean }): T[] {
    return this.page(options).items;
  }

  first(options?: { suspend?: boolean }): T | undefined {
    const prevLimit = this._limit;
    this._limit = 1;
    try {
      return this.page(options).items[0];
    } finally {
      this._limit = prevLimit;
    }
  }

  /** Number of matches, ignoring `offset`, `limit`, and `after`. */
  count(options?: { suspend?: boolean }): number {
    if (this._store.cache) {
      if (this._predicates.length > 0) return this.cachedMatches(options).items.length;
      this.trackSlice(options);
      const cache = this._store.cache;
      const r = cache.read(this.liveEntry("count", this.countSpec()), options?.suspend);
      return r?.count ?? 0;
    }
    this.track(options);
    if (this._predicates.length > 0) {
      return this.matchesWithPredicates().items.length;
    }
    return this._store._countQuery(this.countSpec(), this._overlay ?? undefined);
  }

  /** Grouped aggregate over the matching rows (row sort / paging do not apply). */
  aggregate(spec: AggregateSpec, options?: { suspend?: boolean }): AggregateResult {
    if (this._predicates.length > 0) {
      throw new Error(
        "SyncbaseQuery.aggregate() cannot run with a JS .filter() predicate: express the filter with where*/whereExpr",
      );
    }
    if (this._after) {
      throw new Error("SyncbaseQuery.aggregate() cannot be combined with .after(cursor)");
    }
    if (this._store.cache) {
      this.trackSlice(options);
      return this._store._liveAggregate({ ...this.countSpec(), aggregate: spec }, this._overlay ?? undefined, options?.suspend);
    }
    this.track(options);
    return this._store._aggregateQuery(
      { ...this.countSpec(), aggregate: spec },
      this._overlay ?? undefined,
    );
  }

  /** Planner report for `toSpec()` (`analyze: true` also executes it); asynchronous (RFC 0004 section 8.2). */
  explain(options?: { analyze?: boolean }): Promise<ExplainReport> {
    return this._store._explainQuery(this.toSpec(), options, this._overlay ?? undefined);
  }

  /**
   * Run `toSpec()` on the server (`store.remoteQuery`) over every authorized
   * row. Returns raw hits (not live models) plus the server `headSeq`.
   */
  async remotePage(): Promise<QueryResult & { headSeq: number }> {
    this.assertRemotable("remotePage");
    return this._store.remoteQuery(this.toSpec());
  }

  /** Grouped aggregate over the matching rows, computed on the server. */
  async remoteAggregate(spec: AggregateSpec): Promise<AggregateResult & { headSeq: number }> {
    this.assertRemotable("remoteAggregate");
    if (this._after) {
      throw new Error("SyncbaseQuery.remoteAggregate() cannot be combined with .after(cursor)");
    }
    return this._store.remoteAggregate({ ...this.countSpec(), aggregate: spec });
  }

  /** Server planner report for `toSpec()` (`analyze: true` also executes it there). */
  async remoteExplain(options?: { analyze?: boolean }): Promise<ExplainReport & { headSeq: number }> {
    this.assertRemotable("remoteExplain");
    return this._store.remoteExplain(this.toSpec(), options);
  }

  private assertRemotable(method: string): void {
    if (this._predicates.length > 0) {
      throw new Error(
        `SyncbaseQuery.${method}() cannot run with a JS .filter() predicate: express the filter with where*/whereExpr`,
      );
    }
    if (this._overlay !== null) {
      throw new Error(`SyncbaseQuery.${method}() cannot read a local overlay`);
    }
  }

  /**
   * @internal The live entry this query reads on a store with a host (`null` otherwise):
   * `preload` and `queryStatus` use it.
   */
  _liveEntry(): LiveEntry | null {
    if (!this._store.cache) return null;
    if (this._limit === 0 && this._predicates.length === 0) return this.liveEntry("count", this.countSpec());
    return this.liveEntry("rows", this.toSpec());
  }

  /** @internal The partial slice this query binds, fetched when it is not loaded yet. */
  _ensureSlice(): Promise<void> | null {
    if (!this._slice) return null;
    if (this._store.cache) return this._store._hostSlice(this._ctor, this._slice.field, this._slice.value, false);
    const col = this._store.where(this._ctor, this._slice.field, this._slice.value);
    return col.isHydrated ? null : col.load().then(() => undefined);
  }

  private liveEntry(mode: "rows" | "count", spec: QuerySpec): LiveEntry {
    return this._store._live({ spec, mode, ...(this._overlay !== null ? { overlay: this._overlay } : {}) });
  }

  /**
   * Read the slice binding on a host: subscribe, fetch it when it is not loaded, and suspend
   * while it loads where a read may suspend (`suspend`, by default inside a captured render),
   * so a view never shows the replica's answer before the slice is in.
   */
  private trackSlice(options?: { suspend?: boolean }): void {
    if (!this._slice) return;
    this._store._hostSlice(this._ctor, this._slice.field, this._slice.value, options?.suspend ?? isCapturingRender());
  }

  /** `page()` from the cache: the host's result, the cached models. */
  private cachedPage(options?: { suspend?: boolean }): QueryPage<T> {
    this.trackSlice(options);
    if (this._predicates.length > 0) return this.pageWithPredicates(options);
    const cache = this._store.cache!;
    if (this._limit === 0) {
      const page: QueryPage<T> = { items: [], hasNext: false };
      if (this._includeTotal) page.total = cache.read(this.liveEntry("count", this.countSpec()), options?.suspend)?.count ?? 0;
      return page;
    }
    const e = this.liveEntry("rows", this.toSpec());
    const r = cache.read(e, options?.suspend);
    if (!r) return { items: [], hasNext: false };
    const items = cache.items(e, r) as T[];
    const page: QueryPage<T> = { items, hasNext: r.hasNext ?? false };
    if (r.total !== undefined) page.total = r.total;
    if (r.nextCursor) page.nextCursor = fromWireCursor(r.nextCursor as WireQueryCursor);
    if (r.scores) {
      const scores = new Map<string, number>();
      const ids = r.ids ?? [];
      for (let i = 0; i < ids.length; i++) {
        const sc = r.scores[i];
        if (sc !== null && sc !== undefined) scores.set(ids[i]!, sc);
      }
      page.scores = scores;
    }
    return page;
  }

  /** The declarative part's whole result from the cache, then the JS predicates. */
  private cachedMatches(options?: { suspend?: boolean }): { items: T[]; scores?: Map<string, number> } {
    if (this._after) {
      throw new Error(
        "SyncbaseQuery.after(cursor) cannot be combined with a JS .filter() predicate: express the filter with where*/whereExpr",
      );
    }
    this.trackSlice(options);
    const cache = this._store.cache!;
    const e = this.liveEntry("rows", this.toSpec());
    const r = cache.read(e, options?.suspend);
    if (!r) return { items: [] };
    const all = cache.items(e, r) as T[];
    if (all.length > FILTER_FN_WARN_MATCHES && !warnedFilterFn && (globalThis as { process?: { env?: Record<string, string | undefined> } }).process?.env?.NODE_ENV !== "production") {
      warnedFilterFn = true;
      console.warn(
        `syncbase: a query with .filter(fn) reads all ${all.length} matches of its declarative part on the main thread; express the filter with where*/whereExpr`,
      );
    }
    const items: T[] = [];
    let scores: Map<string, number> | undefined;
    const ids = r.ids ?? [];
    const scoreOf = new Map<string, number>();
    if (r.scores) for (let i = 0; i < ids.length; i++) if (r.scores[i] != null) scoreOf.set(ids[i]!, r.scores[i]!);
    for (const item of all) {
      if (!this._predicates.every((p) => p(item))) continue;
      items.push(item);
      const sc = scoreOf.get(item.id);
      if (sc !== undefined) (scores ??= new Map()).set(item.id, sc);
    }
    return scores ? { items, scores } : { items };
  }

  private filterExpr(): FilterExpr | null {
    if (this._filters.length === 0) return null;
    if (this._filters.length === 1) return this._filters[0]!;
    return { type: "and", clauses: [...this._filters] };
  }

  private countSpec(): QuerySpec {
    const spec: QuerySpec = { model: getModelMeta(this._ctor).name };
    const filter = this.filterExpr();
    if (filter) spec.filter = filter;
    return spec;
  }

  private track(options?: { suspend?: boolean }): void {
    if (this._slice) {
      this._store.where(this._ctor, this._slice.field, this._slice.value).track(options);
    }
    this._store._trackQuery(getModelMeta(this._ctor).name, this._overlay ?? undefined);
  }

  /** Engine filter + sort, then JS predicates (order preserved). */
  private matchesWithPredicates(): { items: T[]; scores?: Map<string, number> } {
    if (this._after) {
      throw new Error(
        "SyncbaseQuery.after(cursor) cannot be combined with a JS .filter() predicate: express the filter with where*/whereExpr",
      );
    }
    const result = this._store._runQuery(this.toSpec(), this._overlay ?? undefined);
    const items: T[] = [];
    let scores: Map<string, number> | undefined;
    for (const hit of result.hits) {
      const item = this._store._hydrateHit(this._ctor, hit, this._overlay ?? undefined);
      if (!item || !this._predicates.every((p) => p(item))) continue;
      items.push(item);
      if (hit.score !== undefined) (scores ??= new Map()).set(hit.id, hit.score);
    }
    return scores ? { items, scores } : { items };
  }

  private pageWithPredicates(options?: { suspend?: boolean }): QueryPage<T> {
    const { items: matches, scores } = this._store.cache ? this.cachedMatches(options) : this.matchesWithPredicates();
    const end = this._limit !== null ? this._offset + this._limit : matches.length;
    const items = matches.slice(this._offset, end);
    const page: QueryPage<T> = { items, hasNext: matches.length > end };
    if (this._includeTotal) page.total = matches.length;
    if (scores) {
      const kept = new Map<string, number>();
      for (const item of items) {
        const s = scores.get(item.id);
        if (s !== undefined) kept.set(item.id, s);
      }
      page.scores = kept;
    }
    return page;
  }
}
