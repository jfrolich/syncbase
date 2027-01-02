/**
 * Brute force for declarative queries, the oracle of the edge reader's differential suite
 * (`edge-read-concurrency.test.ts`): every row is tested against the filter, then sorted and
 * paged. It shares no code with what it checks (the engine's planner, its index executor, posting lists,
 * segments, the edge reader); its rows come from a rows-only engine folding the committed
 * events, a different engine path (`RowState` merges and key-range scans, no index).
 *
 * It covers the shapes the suite sends, with the engine's contract (RFC 0003 section 9):
 * - filters `eq`, `ne`, `in`, `range`, `exists`, `prefix`, `text` on a full-text field (every
 *   query word is a word of the field) and `and` / `or` / `not`;
 * - sorts on fields, `_id` and `_score`, nulls last unless `nulls: "first"`, ties by id in
 *   code point order; `offset`, `limit` and keyset cursors (`after`), `includeTotal`;
 * - BM25 of RFC 0003 section 9.5 (the order of operations and the logarithm bit for bit, so
 *   `_score` compares exactly), with statistics over the rows the query reads, or the cursor's;
 * - aggregates grouped by a field's value with `countAll` and `sum`.
 */
import type { AggregateResult, FilterExpr, QueryCursor, QuerySpec, QueryValue, RowKey, RowState, ScoreStats } from "@syncbase/client";

type Row = { key: RowKey; row: RowState };
type Hit = { id: string; fields: Record<string, QueryValue>; score?: number };

const scalars = (row: RowState): Record<string, QueryValue> => {
  const out: Record<string, QueryValue> = {};
  for (const [k, e] of Object.entries(row.fields)) if (e.kind === "scalar") out[k] = e.value as QueryValue;
  return out;
};

/** UTF-8 byte order (code point order) of strings. */
function compareStrings(a: string, b: string): number {
  const x = [...a].map((c) => c.codePointAt(0)!);
  const y = [...b].map((c) => c.codePointAt(0)!);
  for (let i = 0; i < Math.min(x.length, y.length); i++) if (x[i] !== y[i]) return x[i]! - y[i]!;
  return x.length - y.length;
}

const rank = (v: QueryValue): number =>
  v === null || v === undefined ? 0 : typeof v === "boolean" ? 1 : typeof v === "number" ? 2 : typeof v === "string" ? 3 : 4;

/** `Null < Bool < Number < String < everything else`. */
function compareValues(a: QueryValue, b: QueryValue): number {
  const ra = rank(a);
  const rb = rank(b);
  if (ra !== rb) return Math.sign(ra - rb);
  if (typeof a === "number" && typeof b === "number") return Math.sign(a - b);
  if (typeof a === "string" && typeof b === "string") return Math.sign(compareStrings(a, b));
  if (typeof a === "boolean" && typeof b === "boolean") return Number(a) - Number(b);
  return 0;
}

const isNull = (v: QueryValue | undefined) => v === null || v === undefined;

/** Lower-cased words: runs of letters and digits. */
const words = (s: string) => s.toLowerCase().split(/[^\p{Alphabetic}\p{N}]+/u).filter((w) => w.length > 0);

function matches(f: FilterExpr, id: string, fields: Record<string, QueryValue>, fullText: Set<string>): boolean {
  const get = (name: string): QueryValue | undefined => (name === "_id" ? id : fields[name]);
  switch (f.type) {
    case "all":
      return true;
    case "eq": {
      const v = get(f.field);
      return isNull(v) ? isNull(f.value) : compareValues(v!, f.value) === 0;
    }
    case "ne":
      return !matches({ type: "eq", field: f.field, value: f.value }, id, fields, fullText);
    case "in":
      return f.values.some((x) => matches({ type: "eq", field: f.field, value: x }, id, fields, fullText));
    case "range": {
      const v = get(f.field);
      if (isNull(v)) return false;
      if (f.gt !== undefined && compareValues(v!, f.gt) <= 0) return false;
      if (f.gte !== undefined && compareValues(v!, f.gte) < 0) return false;
      if (f.lt !== undefined && compareValues(v!, f.lt) >= 0) return false;
      if (f.lte !== undefined && compareValues(v!, f.lte) > 0) return false;
      return true;
    }
    case "exists":
      return !isNull(get(f.field));
    case "prefix": {
      const v = get(f.field);
      return typeof v === "string" && v.startsWith(f.prefix);
    }
    case "text": {
      if (!f.field || !fullText.has(f.field) || f.prefix) throw new Error(`query-oracle: unsupported text filter ${JSON.stringify(f)}`);
      const want = words(f.query);
      if (want.length === 0) return true;
      const v = get(f.field);
      if (typeof v !== "string") return false;
      const have = new Set(words(v));
      return want.every((w) => have.has(w));
    }
    case "and":
      return f.clauses.every((c) => matches(c, id, fields, fullText));
    case "or":
      return f.clauses.some((c) => matches(c, id, fields, fullText));
    case "not":
      return !matches(f.clause, id, fields, fullText);
    default:
      throw new Error(`query-oracle: unsupported filter ${JSON.stringify(f)}`);
  }
}

const hasText = (f: FilterExpr | null | undefined): boolean =>
  !!f && (f.type === "text" || ((f.type === "and" || f.type === "or") && f.clauses.some(hasText)) || (f.type === "not" && hasText(f.clause)));

/** The `(field, word)` pairs a query scores: words of its `text` clauses outside a `not`, ascending, once each. */
function scoreTerms(f: FilterExpr | null | undefined): Array<[string, string]> {
  const out = new Map<string, [string, string]>();
  const walk = (e: FilterExpr) => {
    if (e.type === "text" && e.field) for (const w of words(e.query)) out.set(`${e.field}\0${w}`, [e.field, w]);
    else if (e.type === "and" || e.type === "or") e.clauses.forEach(walk);
  };
  if (f) walk(f);
  return [...out.values()].sort((a, b) => compareStrings(a[0], b[0]) || compareStrings(a[1], b[1]));
}

// --- BM25 (RFC 0003 section 9.5) ---------------------------------------------------------------

const K1 = 1.2;
const B = 0.75;

/** fdlibm `__ieee754_log` (the engine's `det_ln`), with basic operations only: `Math.log` may differ in the last bit. */
function ln(x: number): number {
  const view = new DataView(new ArrayBuffer(8));
  view.setFloat64(0, x);
  let hx = view.getInt32(0);
  const lx = view.getUint32(4);
  let k = 0;
  if (hx < 0x00100000) {
    if (((hx & 0x7fffffff) | lx) === 0) return -Infinity;
    if (hx < 0) return NaN;
    k -= 54;
    x *= 1.8014398509481984e16;
    view.setFloat64(0, x);
    hx = view.getInt32(0);
  }
  if (hx >= 0x7ff00000) return x + x;
  k += (hx >> 20) - 1023;
  hx &= 0x000fffff;
  const i0 = (hx + 0x95f64) & 0x100000;
  view.setFloat64(0, x);
  view.setInt32(0, hx | (i0 ^ 0x3ff00000));
  x = view.getFloat64(0);
  k += i0 >> 20;
  const f = x - 1.0;
  const LN2_HI = 6.9314718036912381649e-1;
  const LN2_LO = 1.90821492927058770002e-10;
  if ((0x000fffff & (2 + hx)) < 3) {
    if (f === 0) return k === 0 ? 0 : k * LN2_HI + k * LN2_LO;
    const r = f * f * (0.5 - 0.33333333333333333 * f);
    return k === 0 ? f - r : k * LN2_HI - ((r - k * LN2_LO) - f);
  }
  const s = f / (2.0 + f);
  const z = s * s;
  const w = z * z;
  const t1 = w * (3.999999999940941908e-1 + w * (2.222219843214978396e-1 + w * 1.531383769920937332e-1));
  const t2 = z * (6.666666666666735130e-1 + w * (2.857142874366239149e-1 + w * (1.818357216161805012e-1 + w * 1.479819860511658591e-1)));
  const i = (hx - 0x6147a) | (0x6b851 - hx);
  const r = t2 + t1;
  if (i > 0) {
    const hfsq = 0.5 * f * f;
    return k === 0 ? f - (hfsq - s * (hfsq + r)) : k * LN2_HI - ((hfsq - (s * (hfsq + r) + k * LN2_LO)) - f);
  }
  return k === 0 ? f - s * (f - r) : k * LN2_HI - ((s * (f - r) - k * LN2_LO) - f);
}

/** A field length as the index stores it (Lucene `SmallFloat.intToByte4` and back). */
function quantizedLength(len: number): number {
  const toInt4 = (i: number) => {
    const bits = 32 - Math.clz32(i);
    if (bits < 4) return i;
    const shift = bits - 4;
    return ((i >>> shift) & 0x07) | ((shift + 1) << 3);
  };
  const fromInt4 = (i: number) => {
    const shift = (i >> 3) - 1;
    return shift === -1 ? i & 0x07 : ((i & 0x07) | 0x08) * 2 ** shift;
  };
  const free = 255 - toInt4(0x7fffffff);
  const n = Math.min(len, 0x7fffffff);
  return n < free ? n : free + fromInt4(free + toInt4(n - free) - free);
}

function statsOver(rows: Array<{ fields: Record<string, QueryValue> }>, terms: Array<[string, string]>): ScoreStats {
  const stats: ScoreStats = { fields: {}, df: {} };
  for (const [f, w] of terms) {
    stats.fields[f] ??= { docs: 0, tokens: 0 };
    (stats.df[f] ??= {})[w] = 0;
  }
  for (const { fields } of rows) {
    for (const f of Object.keys(stats.fields)) {
      const v = fields[f];
      const ws = typeof v === "string" ? words(v) : [];
      if (ws.length === 0) continue;
      stats.fields[f]!.docs += 1;
      stats.fields[f]!.tokens += ws.length;
      const have = new Set(ws);
      for (const w of Object.keys(stats.df[f]!)) if (have.has(w)) stats.df[f]![w]! += 1;
    }
  }
  return stats;
}

function bm25(fields: Record<string, QueryValue>, terms: Array<[string, string]>, stats: ScoreStats): number {
  let score = 0.0;
  for (const [f, w] of terms) {
    const v = fields[f];
    const ws = typeof v === "string" ? words(v) : [];
    const tf = ws.filter((x) => x === w).length;
    if (tf === 0) continue;
    const { docs, tokens } = stats.fields[f] ?? { docs: 0, tokens: 0 };
    const df = Math.min(stats.df[f]?.[w] ?? 0, docs);
    const idf = ln(1.0 + (docs - df + 0.5) / (df + 0.5));
    const avgdl = docs === 0 ? 1.0 : tokens / docs;
    const norm = K1 * ((1.0 - B) + B * (quantizedLength(ws.length) / avgdl));
    score += idf * ((tf * (K1 + 1.0)) / (tf + norm));
  }
  return score;
}

// --- Queries -----------------------------------------------------------------------------------

export class QueryOracle {
  private readonly docs: Array<{ id: string; fields: Record<string, QueryValue> }>;

  /** `rows`: the live rows of `model` the query reads; `fullText`: its full-text fields. */
  constructor(rows: readonly Row[], private readonly fullText: Set<string>) {
    this.docs = rows.map((r) => ({ id: r.key.id, fields: scalars(r.row) }));
  }

  private matching(spec: QuerySpec) {
    return this.docs.filter((d) => !spec.filter || matches(spec.filter, d.id, d.fields, this.fullText));
  }

  query(spec: QuerySpec): { hits: Hit[]; hasNext: boolean; total?: number; nextCursor?: Pick<QueryCursor, "sortValues" | "lastId" | "scoreStats"> } {
    const sort = spec.sort ?? [];
    const byScore = sort.some((s) => s.field === "_score");
    const terms = scoreTerms(spec.filter);
    const scoring = hasText(spec.filter);
    const stats = scoring ? (byScore && spec.after?.scoreStats ? spec.after.scoreStats : statsOver(this.docs, terms)) : null;
    let rows = this.matching(spec).map((d) => {
      const score = stats ? bm25(d.fields, terms, stats) : undefined;
      const sortValues = sort.map((s) => (s.field === "_score" ? (score ?? null) : s.field === "_id" ? d.id : (d.fields[s.field] ?? null)));
      return { ...d, score, sortValues };
    });
    const cmp = (a: QueryValue[], aId: string, b: readonly QueryValue[], bId: string) => {
      for (let i = 0; i < sort.length; i++) {
        const s = sort[i]!;
        const an = isNull(a[i]);
        const bn = isNull(b[i]);
        const c = an && bn ? 0 : an ? (s.nulls === "first" ? -1 : 1) : bn ? (s.nulls === "first" ? 1 : -1) : (s.direction === "desc" ? -1 : 1) * compareValues(a[i]!, b[i]!);
        if (c !== 0) return c;
      }
      return compareStrings(aId, bId);
    };
    const total = rows.length;
    const after = spec.after;
    if (after) rows = rows.filter((r) => cmp(r.sortValues, r.id, after.sortValues, after.lastId) > 0);
    rows.sort((a, b) => cmp(a.sortValues, a.id, b.sortValues, b.id));
    const from = rows.slice(spec.offset ?? 0);
    const limit = spec.limit ?? null;
    const page = limit === null ? from : from.slice(0, limit);
    const hasNext = limit !== null && from.length > limit;
    const last = page[page.length - 1];
    return {
      hits: page.map((r) => ({ id: r.id, fields: r.fields, ...(r.score !== undefined ? { score: r.score } : {}) })),
      hasNext,
      ...(spec.includeTotal ? { total } : {}),
      ...(hasNext && last ? { nextCursor: { sortValues: last.sortValues, lastId: last.id, ...(byScore && stats ? { scoreStats: stats } : {}) } } : {}),
    };
  }

  /** Rows matching the query's filter. */
  countQuery(spec: QuerySpec): number {
    return this.matching(spec).length;
  }

  /** `aggregate` with `value` groups and `countAll` / `sum` measures; groups ordered by key, null first. */
  aggregate(spec: QuerySpec): Pick<AggregateResult, "groups"> {
    const agg = spec.aggregate!;
    const groupBy = agg.groups ?? [];
    const groups = new Map<string, { keys: QueryValue[]; n: number[]; sums: Array<number | null> }>();
    for (const d of this.matching(spec)) {
      const keys = groupBy.map((g) => {
        if (g.form !== "value") throw new Error(`query-oracle: unsupported group ${JSON.stringify(g)}`);
        return d.fields[g.field] ?? null;
      });
      const k = JSON.stringify(keys);
      let g = groups.get(k);
      if (!g) groups.set(k, (g = { keys, n: agg.measures.map(() => 0), sums: agg.measures.map(() => null) }));
      agg.measures.forEach((m, i) => {
        if (m.kind === "countAll") g!.n[i]! += 1;
        else if (m.kind === "sum") {
          const v = d.fields[m.field!];
          if (typeof v === "number") g!.sums[i] = (g!.sums[i] ?? 0) + v;
        } else throw new Error(`query-oracle: unsupported measure ${m.kind}`);
      });
    }
    const ordered = [...groups.values()].sort((a, b) => {
      for (let i = 0; i < a.keys.length; i++) {
        const c = compareValues(a.keys[i]!, b.keys[i]!);
        if (c !== 0) return c;
      }
      return 0;
    });
    return {
      groups: ordered.map((g) => {
        const columns: Record<string, QueryValue> = {};
        groupBy.forEach((gk, i) => (columns[gk.name] = g.keys[i]!));
        agg.measures.forEach((m, i) => (columns[m.name] = m.kind === "countAll" ? g.n[i]! : g.sums[i]!));
        return { columns: Object.fromEntries(Object.entries(columns).sort((a, b) => compareStrings(a[0], b[0]))) };
      }),
    };
  }
}
