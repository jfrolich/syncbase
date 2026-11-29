import { type ModelClass, getModelMeta } from "./decorators.ts";
import type { Model } from "./model.ts";
import type { SyncedStore } from "./store.ts";

export type SortDirection = "asc" | "desc";

export interface RangeBounds<T = number | string> {
  gt?: T;
  gte?: T;
  lt?: T;
  lte?: T;
}

/**
 * Chainable, reactive query builder over `SyncedStore`.
 *
 * - `.where(indexField, value)` automatically hooks into Syncbase's indexed
 *   partial-load `ReactiveCollection` (triggering React `<Suspense>` if not yet hydrated).
 * - `.whereIn()`, `.whereRange()`, `.filter()`, `.search()`, `.orderBy()`,
 *   `.offset()`, and `.limit()` compose locally with fine-grained reactivity.
 */
export class SyncbaseQuery<T extends Model> {
  private readonly _store: SyncedStore;
  private readonly _ctor: ModelClass<T>;
  private _indexClause: { field: string; value: string } | null = null;
  private readonly _predicates: Array<(item: T) => boolean> = [];
  private readonly _sorts: Array<{ field: keyof T & string; dir: SortDirection }> = [];
  private _searchSpec: { tokens: string[]; fields?: Array<keyof T & string> } | null = null;
  private _offset = 0;
  private _limit: number | null = null;

  constructor(store: SyncedStore, ctor: ModelClass<T>) {
    this._store = store;
    this._ctor = ctor;
  }

  /** Filter by an equality predicate (uses indexed partial-load slice for the first clause). */
  where<K extends keyof T & string>(field: K, value: T[K]): this {
    if (!this._indexClause && typeof value === "string") {
      this._indexClause = { field, value };
    } else {
      this._predicates.push((item) => item[field] === value);
    }
    return this;
  }

  /** Filter where `item[field]` is in `values`. */
  whereIn<K extends keyof T & string>(field: K, values: readonly T[K][]): this {
    const set = new Set<unknown>(values);
    this._predicates.push((item) => set.has(item[field]));
    return this;
  }

  /** Filter where a comparable scalar field falls within numeric or lexicographic bounds. */
  whereRange<K extends keyof T & string>(field: K, bounds: RangeBounds): this {
    this._predicates.push((item) => {
      const v = item[field] as unknown as number | string | null | undefined;
      if (v === null || v === undefined) return false;
      if (bounds.gt !== undefined && !(v > bounds.gt)) return false;
      if (bounds.gte !== undefined && !(v >= bounds.gte)) return false;
      if (bounds.lt !== undefined && !(v < bounds.lt)) return false;
      if (bounds.lte !== undefined && !(v <= bounds.lte)) return false;
      return true;
    });
    return this;
  }

  /** Arbitrary predicate filter evaluated reactively against live model getters. */
  filter(predicate: (item: T) => boolean): this {
    this._predicates.push(predicate);
    return this;
  }

  /**
   * Case-insensitive tokenized full-text search across scalar string fields
   * (or an explicit list of `fields`). Every whitespace-separated token must match.
   */
  search(query: string, fields?: Array<keyof T & string>): this {
    const tokens = query
      .trim()
      .toLowerCase()
      .split(/\s+/)
      .filter(Boolean);
    if (tokens.length > 0) {
      this._searchSpec = { tokens, fields };
    }
    return this;
  }

  /** Append a sort key (`asc` or `desc`). Multiple `.orderBy()` calls act as tie-breakers. */
  orderBy<K extends keyof T & string>(field: K, direction: SortDirection = "asc"): this {
    this._sorts.push({ field, dir: direction });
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

  /**
   * Execute the query reactively and return matching live models.
   * When backed by an unhydrated partial `.where()` slice and `suspend` is true,
   * throws the hydration Promise for React `<Suspense>`.
   */
  all(options?: { suspend?: boolean }): T[] {
    let items: T[];
    if (this._indexClause) {
      const col = this._store.where(this._ctor, this._indexClause.field, this._indexClause.value);
      items = options?.suspend ? [...col.items] : [...col.current];
    } else {
      items = this._store.all(this._ctor);
    }

    if (this._predicates.length > 0) {
      items = items.filter((item) => {
        for (const pred of this._predicates) {
          if (!pred(item)) return false;
        }
        return true;
      });
    }

    if (this._searchSpec) {
      const { tokens, fields } = this._searchSpec;
      items = items.filter((item) => {
        const haystack = buildSearchHaystack(item, fields);
        for (const tok of tokens) {
          if (!haystack.includes(tok)) return false;
        }
        return true;
      });
    }

    if (this._sorts.length > 0) {
      const sorts = this._sorts;
      items.sort((a, b) => {
        for (const s of sorts) {
          const av = a[s.field];
          const bv = b[s.field];
          const cmp = compareValues(av, bv);
          if (cmp !== 0) return s.dir === "asc" ? cmp : -cmp;
        }
        return 0;
      });
    }

    if (this._offset > 0 || this._limit !== null) {
      const end = this._limit !== null ? this._offset + this._limit : undefined;
      items = items.slice(this._offset, end);
    }

    return items;
  }

  first(options?: { suspend?: boolean }): T | undefined {
    const prevLimit = this._limit;
    this._limit = 1;
    try {
      return this.all(options)[0];
    } finally {
      this._limit = prevLimit;
    }
  }

  count(options?: { suspend?: boolean }): number {
    const prevOffset = this._offset;
    const prevLimit = this._limit;
    this._offset = 0;
    this._limit = null;
    try {
      return this.all(options).length;
    } finally {
      this._offset = prevOffset;
      this._limit = prevLimit;
    }
  }
}

function buildSearchHaystack(item: Model, fields?: string[]): string {
  const parts: string[] = [];
  if (fields && fields.length > 0) {
    for (const f of fields) {
      const val = (item as unknown as Record<string, unknown>)[f];
      if (typeof val === "string" || typeof val === "number") {
        parts.push(String(val));
      }
    }
  } else {
    const meta = getModelMeta(item.constructor);
    for (const fieldName of meta.fields.keys()) {
      const val = (item as unknown as Record<string, unknown>)[fieldName];
      if (typeof val === "string" || typeof val === "number") {
        parts.push(String(val));
      } else if (Array.isArray(val)) {
        parts.push(val.map((v) => String(v)).join(" "));
      }
    }
  }
  return parts.join(" ").toLowerCase();
}

function compareValues(a: unknown, b: unknown): number {
  if (a === b) return 0;
  if (a === null || a === undefined) return 1;
  if (b === null || b === undefined) return -1;
  if (typeof a === "number" && typeof b === "number") return a - b;
  return String(a).localeCompare(String(b));
}
