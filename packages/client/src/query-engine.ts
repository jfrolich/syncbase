/**
 * Pure TypeScript port of `crates/syncbase-core/src/query/{ast,canonical,planner,exec}.rs`.
 *
 * Powers `MemoryLocalEngine.query*` and the `SyncbaseQuery` fallback for
 * adapters without query pushdown. Planning (set-algebra lowering, bounded
 * rewrites, compound index fusion, candidate / scoring / selection operators)
 * is ported operator for operator so `explain` reports match `syncbase-wasm`.
 * Execution materializes every visible row of the model and evaluates the
 * original filter, which returns exactly the rows every Rust candidate
 * strategy returns (each Rust strategy re-verifies its predicates on the row).
 */

import {
  type AggregateResult,
  DEFAULT_QUERY_LIMITS,
  type ExecutionStats,
  type ExplainAlternative,
  type ExplainOperator,
  type ExplainReport,
  type PlannerExplainReport,
  type ScoreStats,
  type PlannerOutcome,
  type PlannerStats,
  type QueryLimits,
  type QueryResult,
  type QuerySpec,
  type RewriteStep,
  type SortDirection,
  type WireAggregateSpec,
  type WireFilterExpr,
  type WireQueryCursor,
  type WireQuerySpec,
  type WireSortField,
  type WireValue,
  emptyExplainIo,
  formatExplainText,
  formatPlannerExplainText,
  formatF64Debug,
  formatF64Display,
  fromWireCursor,
  queryBindingHash,
  rowScalarToWireValue,
  toWireQuerySpec,
  wireValueToJsValue,
} from "./query-types.ts";
import type { ModelSchema, RowKey, RowState, SchemaDescriptor } from "./types.ts";

// =============================================================================
// Read view
// =============================================================================

/** Minimal layered read view the TS executor runs against. */
export interface QueryReadView {
  readonly schema: SchemaDescriptor;
  /** Every live (non-deleted) row of `model` visible in this view. */
  scanModel(model: string): Array<{ key: RowKey; row: RowState }>;
  /** Reported as `segmentsConsulted` (default 0). */
  readonly segmentCount?: number;
  /** Reported as `overlaysConsulted` (default 1, like every Rust read view). */
  readonly overlayCount?: number;
  /**
   * Cheap storage statistics for costing `OrderFirst` against
   * `CandidateFirstTopK` (Rust `ReadView::estimate_*`). Without it no facts
   * are available and the planner keeps its rule-based choice.
   */
  readonly planStats?: QueryPlanStatsSource;
}

/** Bounds for a posting-range scan (Rust `PostingRange`). */
export interface PostingKeyRange {
  min: string | null;
  max: string | null;
  inclusiveMin: boolean;
  inclusiveMax: boolean;
}

/** Layer-aware statistics source mirroring Rust `ReadView::estimate_*` inputs. */
export interface QueryPlanStatsSource {
  /**
   * Upper bound on rows of `model` across every layer of the view, counting
   * shadowed versions and tombstones once per layer that holds them (Rust
   * `estimate_model_rows`: data-block `row_count`s + memtable + overlay rows).
   */
  modelRows(model: string): number;
  /**
   * Row identifiers (any string unique per row) listed under the exact posting
   * key `(model, indexName, keyValue)` in any layer of the view, stale postings
   * of shadowed rows included (Rust `scan_posting_keys`).
   */
  postingIds(model: string, indexName: string, keyValue: string): Iterable<string>;
  /**
   * Row identifiers listed under `(model, indexName, key)` for every `key`
   * within `range` (UTF-8 / Rust `str::cmp` order), stale postings included
   * (Rust `count_posting_range`). Omit if the view cannot cheaply scan posting
   * ranges.
   */
  postingRangeIds?(
    model: string,
    indexName: string,
    range: PostingKeyRange,
  ): Iterable<string>;
  /**
   * Whether every layer of the view carries `__ord:<field>` postings (Rust
   * `footer.has_ordered_postings()` on every segment). Defaults to `true` when
   * `postingRangeIds` is provided; set `false` to model a view with pre-v5
   * segments where `__ord:` ranges cannot be estimated without data-block reads.
   */
  readonly hasOrderedPostings?: boolean;
}

/** Rust `PlanFacts`: `undefined` fields are unavailable facts. */
export interface PlanFacts {
  modelRows?: number;
  estimatedCandidates?: number;
}

class Doc {
  readonly id: string;
  readonly row: RowState;
  private _fields: Map<string, WireValue> | null = null;

  constructor(id: string, row: RowState) {
    this.id = id;
    this.row = row;
  }

  /** `RowState::scalar_field` (CRDT fields are not scalars). */
  scalar(field: string): WireValue | undefined {
    return this.fields().get(field);
  }

  fields(): Map<string, WireValue> {
    if (!this._fields) {
      const out = new Map<string, WireValue>();
      for (const [k, entry] of Object.entries(this.row.fields)) {
        if (entry.kind === "scalar") out.set(k, rowScalarToWireValue(entry.value));
      }
      this._fields = out;
    }
    return this._fields;
  }
}

// =============================================================================
// Errors
// =============================================================================

export class QueryError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "QueryError";
  }
}

const invalidQuery = (msg: string) => new QueryError(`invalid query: ${msg}`);
const limitExceeded = (msg: string) => new QueryError(`query limit exceeded: ${msg}`);

// =============================================================================
// Strings, values, canonical encodings (`canonical.rs`)
// =============================================================================

/** Rust `str::cmp` (UTF-8 byte order == code point order). */
export function compareStrings(a: string, b: string): number {
  if (a === b) return 0;
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    const ca = a.charCodeAt(i);
    const cb = b.charCodeAt(i);
    if (ca !== cb) {
      if (ca >= 0xd800 && cb >= 0xd800) return utf16Fix(ca) - utf16Fix(cb);
      return ca - cb;
    }
  }
  return a.length - b.length;
}

function utf16Fix(c: number): number {
  if (c >= 0xe000) return c - 0x800;
  if (c >= 0xd800) return c + 0x2000;
  return c;
}

const utf8 = new TextEncoder();
const I64_LIMIT = 9223372036854775808; // 2^63

const sign = (n: number) => (n < 0 ? -1 : n > 0 ? 1 : 0);

function typeRank(v: WireValue): number {
  switch (v.t) {
    case "Null":
      return 0;
    case "Bool":
      return 1;
    case "I64":
    case "F64":
      return 2;
    case "String":
      return 3;
    case "Bytes":
      return 4;
    case "Json":
      return 5;
  }
}

function compareF64(a: number, b: number): number {
  const an = Number.isNaN(a);
  const bn = Number.isNaN(b);
  if (an && bn) return 0;
  if (an) return 1;
  if (bn) return -1;
  return a < b ? -1 : a > b ? 1 : 0;
}

function compareBytes(a: readonly number[], b: readonly number[]): number {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    if (a[i] !== b[i]) return a[i]! - b[i]!;
  }
  return a.length - b.length;
}

/** `compare_values`: `Null < Bool < Number < String < Bytes < Json`, `I64` and `F64` unified. */
export function compareWireValues(a: WireValue, b: WireValue): number {
  if ((a.t === "I64" || a.t === "F64") && (b.t === "I64" || b.t === "F64")) {
    if (a.t === "I64" && b.t === "I64") return sign(a.v - b.v);
    return compareF64(a.v, b.v);
  }
  if (a.t !== b.t) return sign(typeRank(a) - typeRank(b));
  switch (a.t) {
    case "Null":
      return 0;
    case "Bool":
      return Number(a.v) - Number((b as { v: boolean }).v);
    case "String":
    case "Json":
      return sign(compareStrings(a.v, (b as { v: string }).v));
    case "Bytes":
      return sign(compareBytes(a.v, (b as { v: number[] }).v));
    default:
      return 0;
  }
}

export const wireValuesEqual = (a: WireValue, b: WireValue) => compareWireValues(a, b) === 0;

const f64View = new DataView(new ArrayBuffer(8));
const SIGN_BIT = 1n << 63n;
const U64_MASK = (1n << 64n) - 1n;

/** `encode_ordered_f64` (`-0.0` normalized to `+0.0`). */
function orderedF64Bits(v: number): bigint {
  f64View.setFloat64(0, v === 0 ? 0 : v);
  const bits = f64View.getBigUint64(0);
  return (bits & SIGN_BIT) === 0n ? bits ^ SIGN_BIT : ~bits & U64_MASK;
}

const hex16 = (n: bigint) => n.toString(16).padStart(16, "0");

function bytesHex(bytes: readonly number[]): string {
  let out = "";
  for (const b of bytes) out += b.toString(16).padStart(2, "0");
  return out;
}

/** `encode_canonical_value` (`None` for `Null` / non-finite `F64`). */
export function encodeCanonicalValue(v: WireValue): string | null {
  switch (v.t) {
    case "Null":
      return null;
    case "Bool":
      return v.v ? "b:1" : "b:0";
    case "I64":
      return `i:${hex16((BigInt(v.v) & U64_MASK) ^ SIGN_BIT)}`;
    case "F64":
      return Number.isFinite(v.v) ? `f:${hex16(orderedF64Bits(v.v))}` : null;
    case "String":
      return `s:${v.v}`;
    case "Bytes":
      return `x:${bytesHex(v.v)}`;
    case "Json":
      return `j:${v.v}`;
  }
}

const ORDERED_KEY_MAX_CHARS = 1023;
const ORDERED_KEY_MAX_BYTES = 2047;

function truncateChars(s: string): string {
  let count = 0;
  for (let i = 0; i < s.length; i++) {
    if (count === ORDERED_KEY_MAX_CHARS) return s.slice(0, i);
    const c = s.charCodeAt(i);
    if (c >= 0xd800 && c < 0xdc00 && i + 1 < s.length) i++;
    count++;
  }
  return s;
}

/** `encode_ordered_number` for JS-representable numbers (residual is always 0). */
function encodeOrderedNumber(n: number): string {
  if (Number.isNaN(n)) return `${hex16(U64_MASK)}0000`;
  return `${hex16(orderedF64Bits(n))}0000`;
}

/** `encode_ordered_index_key` (`None` only for `Null`). */
export function encodeOrderedIndexKey(v: WireValue): string | null {
  switch (v.t) {
    case "Null":
      return null;
    case "Bool":
      return v.v ? "b:1" : "b:0";
    case "I64":
    case "F64":
      return `n:${encodeOrderedNumber(v.v)}`;
    case "String":
      return `s:${truncateChars(v.v)}`;
    case "Bytes":
      return `x:${bytesHex(v.v.slice(0, ORDERED_KEY_MAX_BYTES))}`;
    case "Json":
      return `z:${truncateChars(v.v)}`;
  }
}

/** `ordered_prefix_range`: `(min, max, maxInclusive)`. */
function orderedPrefixRange(prefix: string): [string, string, boolean] {
  const kept = truncateChars(prefix);
  const min = `s:${kept}`;
  if (kept.length < prefix.length) return [min, min, true];
  return [min, prefixSuccessor(min), false];
}

function prefixSuccessor(s: string): string {
  const chars = Array.from(s, (c) => c.codePointAt(0)!);
  while (chars.length > 0) {
    const last = chars.pop()!;
    let next = last + 1;
    if (next >= 0xd800 && next <= 0xdfff) next = 0xe000;
    if (next <= 0x10ffff) {
      chars.push(next);
      return String.fromCodePoint(...chars);
    }
  }
  return String.fromCodePoint(0x10ffff);
}

function valueAsF64(v: WireValue): number | null {
  if (v.t === "I64") return v.v;
  if (v.t === "F64" && Number.isFinite(v.v)) return v.v;
  return null;
}

function valueAsTimestampMs(v: WireValue): number | null {
  if (v.t === "I64") return v.v;
  if (v.t === "F64" && Number.isFinite(v.v)) return Math.trunc(v.v);
  if (v.t === "String") return parseIso8601UtcMs(v.v);
  return null;
}

function daysInMonth(year: number, month: number): number {
  switch (month) {
    case 1:
    case 3:
    case 5:
    case 7:
    case 8:
    case 10:
    case 12:
      return 31;
    case 4:
    case 6:
    case 9:
    case 11:
      return 30;
    case 2:
      return (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0 ? 29 : 28;
    default:
      return 0;
  }
}

const divEuclid = (a: number, b: number) => Math.floor(a / b);
const remEuclid = (a: number, b: number) => a - Math.floor(a / b) * b;

function daysFromCivil(year: number, month: number, day: number): number {
  const y = year - (month <= 2 ? 1 : 0);
  const era = divEuclid(y, 400);
  const yoe = y - era * 400;
  const doy = Math.trunc((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
  const doe = yoe * 365 + Math.trunc(yoe / 4) - Math.trunc(yoe / 100) + doy;
  return era * 146_097 + doe - 719_468;
}

function civilFromDays(z0: number): [number, number, number] {
  const z = z0 + 719_468;
  const era = divEuclid(z, 146_097);
  const doe = z - era * 146_097;
  const yoe = Math.trunc(
    (doe - Math.trunc(doe / 1_460) + Math.trunc(doe / 36_524) - Math.trunc(doe / 146_096)) / 365,
  );
  const y = yoe + era * 400;
  const doy = doe - (365 * yoe + Math.trunc(yoe / 4) - Math.trunc(yoe / 100));
  const mp = Math.trunc((5 * doy + 2) / 153);
  const d = doy - Math.trunc((153 * mp + 2) / 5) + 1;
  const m = mp + (mp < 10 ? 3 : -9);
  return [y + (m <= 2 ? 1 : 0), m, d];
}

const isDigits = (s: string) => s.length > 0 && /^[0-9]+$/.test(s);
const parseUnsigned = (s: string): number | null => (isDigits(s) ? Number(s) : null);

function parseYear(s: string): number | null {
  // Rust `i64::from_str` accepts a leading `+` / `-`.
  if (/^[+-]?[0-9]+$/.test(s)) return Number(s);
  return null;
}

/** `parse_iso8601_utc_ms`. */
export function parseIso8601UtcMs(s: string): number | null {
  const b = utf8.encode(s);
  if (b.length !== s.length) return null; // non-ASCII never parses (byte slicing)
  if (b.length < 10 || s[4] !== "-" || s[7] !== "-") return null;
  const year = parseYear(s.slice(0, 4));
  const month = parseUnsigned(s.slice(5, 7));
  const day = parseUnsigned(s.slice(8, 10));
  if (year === null || month === null || day === null) return null;
  if (month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month)) return null;

  let hour = 0;
  let min = 0;
  let sec = 0;
  let ms = 0;
  let tz = 0;
  if (s.length !== 10) {
    if (s.length < 19 || (s[10] !== "T" && s[10] !== "t" && s[10] !== " ")) return null;
    if (s[13] !== ":" || s[16] !== ":") return null;
    const h = parseUnsigned(s.slice(11, 13));
    const mi = parseUnsigned(s.slice(14, 16));
    const se = parseUnsigned(s.slice(17, 19));
    if (h === null || mi === null || se === null || h > 23 || mi > 59 || se > 59) return null;
    hour = h;
    min = mi;
    sec = se;
    let pos = 19;
    if (pos < s.length && s[pos] === ".") {
      pos++;
      const start = pos;
      while (pos < s.length && s[pos]! >= "0" && s[pos]! <= "9") pos++;
      const frac = s.slice(start, pos);
      if (frac.length === 0) return null;
      ms = Number(frac.slice(0, 3).padEnd(3, "0"));
    }
    if (pos === s.length || (pos + 1 === s.length && (s[pos] === "Z" || s[pos] === "z"))) {
      tz = 0;
    } else if (pos + 6 === s.length && (s[pos] === "+" || s[pos] === "-") && s[pos + 3] === ":") {
      const sgn = s[pos] === "-" ? -1 : 1;
      const oh = parseYear(s.slice(pos + 1, pos + 3));
      const om = parseYear(s.slice(pos + 4, pos + 6));
      if (oh === null || om === null) return null;
      if (oh > 14 || om > 59 || (oh === 14 && om !== 0)) return null;
      tz = sgn * (oh * 60 + om);
    } else {
      return null;
    }
  }
  const days = daysFromCivil(year, month, day);
  return (days * 86_400 + hour * 3_600 + min * 60 + sec - tz * 60) * 1_000 + ms;
}

const HOUR_MS = 3_600_000;
const DAY_MS = 86_400_000;

/** `date_trunc_utc_ms` (`week` starts on Monday). */
export function dateTruncUtcMs(ms: number, bucket: "hour" | "day" | "week" | "month"): number {
  switch (bucket) {
    case "hour":
      return divEuclid(ms, HOUR_MS) * HOUR_MS;
    case "day":
      return divEuclid(ms, DAY_MS) * DAY_MS;
    case "week": {
      const days = divEuclid(ms, DAY_MS);
      return (days - remEuclid(days + 3, 7)) * DAY_MS;
    }
    case "month": {
      const [y, m] = civilFromDays(divEuclid(ms, DAY_MS));
      return daysFromCivil(y, m, 1) * DAY_MS;
    }
  }
}

const pad = (n: number, w: number) =>
  n < 0 ? `-${String(-n).padStart(w - 1, "0")}` : String(n).padStart(w, "0");

/** `format_iso8601_utc_ms`. */
export function formatIso8601UtcMs(ms: number): string {
  const days = divEuclid(ms, DAY_MS);
  const rem = remEuclid(ms, DAY_MS);
  const [y, m, d] = civilFromDays(days);
  const totalSecs = Math.trunc(rem / 1000);
  const millis = rem % 1000;
  const base = `${pad(y, 4)}-${pad(m, 2)}-${pad(d, 2)}T${pad(Math.trunc(totalSecs / 3600), 2)}:${pad(Math.trunc((totalSecs % 3600) / 60), 2)}:${pad(totalSecs % 60, 2)}`;
  return millis === 0 ? `${base}Z` : `${base}.${pad(millis, 3)}Z`;
}

// =============================================================================
// Tokenizers
// =============================================================================

const NON_ALNUM = /[^\p{Alphabetic}\p{N}]+/u;

/** Rust `tokenize_text` (query / haystack tokens, order and duplicates kept). */
export function tokenizeText(input: string): string[] {
  const out: string[] = [];
  for (const part of input.split(NON_ALNUM)) {
    if (part.length > 0) out.push(part.toLowerCase());
  }
  return out;
}

/** Rust `schema::tokenize_full_text` (sorted by UTF-8 order, deduplicated). */
export function tokenizeFullTextExact(input: string): string[] {
  const sorted = tokenizeText(input).sort(compareStrings);
  return sorted.filter((t, i) => i === 0 || t !== sorted[i - 1]);
}

/**
 * `full_text_query_terms` (`schema.rs`): a full-text query's whole words, and with `prefix` the
 * word it ends in (no separator after it), which matches every word it starts.
 */
export function fullTextQueryTerms(query: string, prefix: boolean | undefined): { whole: string[]; last: string | null } {
  const whole = tokenizeFullTextExact(query);
  if (!prefix || !/[\p{Alphabetic}\p{N}]$/u.test(query)) return { whole, last: null };
  const words = tokenizeText(query);
  const last = words[words.length - 1];
  if (last === undefined) return { whole, last: null };
  if (words.filter((w) => w === last).length === 1) return { whole: whole.filter((t) => t !== last), last };
  return { whole, last };
}

/** `full_text_matches` (`schema.rs`): the sorted words of a text match a query's terms. */
function fullTextMatches(have: string[], whole: string[], last: string | null): boolean {
  if (!whole.every((t) => binaryIncludes(have, t))) return false;
  if (last === null) return true;
  let lo = 0;
  let hi = have.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (compareStrings(have[mid]!, last) < 0) lo = mid + 1;
    else hi = mid;
  }
  return lo < have.length && have[lo]!.startsWith(last);
}

// =============================================================================
// Validation (`ast.rs`)
// =============================================================================

function checkFieldName(name: string): void {
  if (name.length === 0 || name.includes("\0")) {
    throw invalidQuery(`invalid field name: ${rustDebugString(name)}`);
  }
}

function checkFiniteValue(v: WireValue): void {
  if (v.t === "F64" && !Number.isFinite(v.v)) {
    throw invalidQuery("query numeric value must be finite");
  }
}

function validateFilter(
  expr: WireFilterExpr,
  depth: number,
  clauses: { n: number },
  limits: QueryLimits,
): void {
  if (depth > limits.maxDepth) {
    throw limitExceeded(`query filter nesting depth exceeds max_depth (${limits.maxDepth})`);
  }
  clauses.n++;
  if (clauses.n > limits.maxClauses) {
    throw limitExceeded(`query filter clause count exceeds max_clauses (${limits.maxClauses})`);
  }
  switch (expr.type) {
    case "all":
      return;
    case "eq":
    case "ne":
      checkFieldName(expr.field);
      checkFiniteValue(expr.value);
      return;
    case "in":
    case "notIn":
      checkFieldName(expr.field);
      if (expr.values.length > limits.maxMembershipValues) {
        throw limitExceeded(
          `membership filter has ${expr.values.length} values, exceeding max_membership_values (${limits.maxMembershipValues})`,
        );
      }
      for (const v of expr.values) checkFiniteValue(v);
      return;
    case "range": {
      checkFieldName(expr.field);
      if (expr.gt && expr.gte) throw invalidQuery("range filter cannot specify both gt and gte");
      if (expr.lt && expr.lte) throw invalidQuery("range filter cannot specify both lt and lte");
      if (!expr.gt && !expr.gte && !expr.lt && !expr.lte) {
        throw invalidQuery("range filter must specify at least one bound");
      }
      for (const b of [expr.gt, expr.gte, expr.lt, expr.lte]) {
        if (!b) continue;
        if (b.t === "Null") throw invalidQuery("range filter bound cannot be null");
        checkFiniteValue(b);
      }
      return;
    }
    case "exists":
    case "prefix":
      checkFieldName(expr.field);
      return;
    case "text":
      if (expr.field !== null) checkFieldName(expr.field);
      return;
    case "and":
    case "or":
      for (const c of expr.clauses) validateFilter(c, depth + 1, clauses, limits);
      return;
    case "not":
      validateFilter(expr.clause, depth + 1, clauses, limits);
      return;
  }
}

function validateAggregate(agg: WireAggregateSpec, limits: QueryLimits): void {
  if (agg.groups.length > limits.maxAggregateKeys) {
    throw limitExceeded(
      `aggregate has ${agg.groups.length} group keys, exceeding max_aggregate_keys (${limits.maxAggregateKeys})`,
    );
  }
  if (agg.measures.length === 0) throw invalidQuery("aggregate must have at least one measure");
  if (agg.measures.length > limits.maxAggregateMeasures) {
    throw limitExceeded(
      `aggregate has ${agg.measures.length} measures, exceeding max_aggregate_measures (${limits.maxAggregateMeasures})`,
    );
  }
  for (const g of agg.groups) {
    checkFieldName(g.name);
    checkFieldName(g.field);
  }
  for (const m of agg.measures) {
    checkFieldName(m.name);
    if (m.kind !== "countAll") {
      if (m.field === null) throw invalidQuery(`measure '${m.name}' requires a field`);
      checkFieldName(m.field);
    }
    if (m.elements && m.kind !== "count" && m.kind !== "sum" && m.kind !== "avg") {
      throw invalidQuery(
        `measure '${m.name}': elements/unnest is only valid for count, sum, and avg`,
      );
    }
  }
  if (agg.having) validateFilter(agg.having, 0, { n: 0 }, limits);
  if (agg.orderBy.length > limits.maxSortFields) {
    throw limitExceeded(
      `aggregate orderBy has ${agg.orderBy.length} entries, exceeding max_sort_fields (${limits.maxSortFields})`,
    );
  }
  if (agg.limit !== null && (agg.limit === 0 || agg.limit > limits.maxAggregateGroups)) {
    throw limitExceeded(
      `aggregate limit (${agg.limit}) must be between 1 and ${limits.maxAggregateGroups}`,
    );
  }
}

/** `QuerySpec::validate`. */
export function validateQuerySpec(spec: WireQuerySpec, limits: QueryLimits = DEFAULT_QUERY_LIMITS): void {
  if (spec.model.length === 0) throw invalidQuery("model name must not be empty");
  if (spec.filter) validateFilter(spec.filter, 0, { n: 0 }, limits);
  const sortCount = spec.sort.length + 1;
  if (sortCount > limits.maxSortFields) {
    throw limitExceeded(
      `sort fields (${sortCount} including implicit _id) exceed max_sort_fields (${limits.maxSortFields})`,
    );
  }
  if (spec.limit !== null && (spec.limit === 0 || spec.limit > limits.maxLimit)) {
    throw limitExceeded(`limit (${spec.limit}) must be between 1 and ${limits.maxLimit}`);
  }
  if (spec.aggregate) {
    if (spec.sort.length > 0 || spec.after) {
      throw invalidQuery("aggregate queries use aggregate.orderBy, not top-level sort or after");
    }
    validateAggregate(spec.aggregate, limits);
  }
}

// =============================================================================
// Filter evaluation (`exec.rs`)
// =============================================================================

function getRowField(field: string, doc: Doc): WireValue | undefined {
  if (field === "_id") return { t: "String", v: doc.id };
  return doc.scalar(field);
}

function isFullTextField(model: ModelSchema | undefined, field: string): boolean {
  return model?.fields.some((f) => f.name === field && f.fullText === true) ?? false;
}

function rangeMatches(
  v: WireValue,
  expr: Extract<WireFilterExpr, { type: "range" }>,
): boolean {
  if (v.t === "Null") return false;
  if (expr.gt && compareWireValues(v, expr.gt) <= 0) return false;
  if (expr.gte && compareWireValues(v, expr.gte) < 0) return false;
  if (expr.lt && compareWireValues(v, expr.lt) >= 0) return false;
  if (expr.lte && compareWireValues(v, expr.lte) > 0) return false;
  return true;
}

function rowTextHaystack(doc: Doc, field: string | null): string {
  if (field !== null) {
    const v = doc.scalar(field);
    if (v?.t === "String" || v?.t === "Json") return v.v.toLowerCase();
    return "";
  }
  const parts: string[] = [];
  // `row.fields` is a BTreeMap: iterate fields in key order.
  const entries = [...doc.fields().entries()].sort((a, b) => compareStrings(a[0], b[0]));
  for (const [, v] of entries) {
    if (v.t === "String" || v.t === "Json") parts.push(v.v.toLowerCase());
  }
  return parts.join(" ");
}

function binaryIncludes(sorted: readonly string[], needle: string): boolean {
  let lo = 0;
  let hi = sorted.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const c = compareStrings(sorted[mid]!, needle);
    if (c === 0) return true;
    if (c < 0) lo = mid + 1;
    else hi = mid;
  }
  return false;
}

/** `eval_filter_in`. */
function evalFilter(expr: WireFilterExpr, doc: Doc, model: ModelSchema | undefined): boolean {
  switch (expr.type) {
    case "all":
      return true;
    case "eq": {
      const v = getRowField(expr.field, doc);
      return v ? wireValuesEqual(v, expr.value) : expr.value.t === "Null";
    }
    case "ne": {
      const v = getRowField(expr.field, doc);
      return v ? !wireValuesEqual(v, expr.value) : expr.value.t !== "Null";
    }
    case "in": {
      const v = getRowField(expr.field, doc);
      return v
        ? expr.values.some((t) => wireValuesEqual(v, t))
        : expr.values.some((t) => t.t === "Null");
    }
    case "notIn": {
      const v = getRowField(expr.field, doc);
      return v
        ? !expr.values.some((t) => wireValuesEqual(v, t))
        : !expr.values.some((t) => t.t === "Null");
    }
    case "range": {
      const v = getRowField(expr.field, doc);
      return v ? rangeMatches(v, expr) : false;
    }
    case "exists": {
      const v = getRowField(expr.field, doc);
      return v !== undefined && v.t !== "Null";
    }
    case "prefix": {
      const v = getRowField(expr.field, doc);
      return v?.t === "String" && v.v.startsWith(expr.prefix);
    }
    case "text": {
      if (expr.field !== null && isFullTextField(model, expr.field)) {
        const { whole, last } = fullTextQueryTerms(expr.query, expr.prefix);
        if (whole.length === 0 && last === null) return true;
        const v = doc.scalar(expr.field);
        if (v?.t !== "String") return false;
        return fullTextMatches(tokenizeFullTextExact(v.v), whole, last);
      }
      const tokens = tokenizeText(expr.query);
      if (tokens.length === 0) return true;
      const hay = rowTextHaystack(doc, expr.field);
      return tokens.every((t) => hay.includes(t));
    }
    case "and":
      return expr.clauses.every((c) => evalFilter(c, doc, model));
    case "or":
      return expr.clauses.some((c) => evalFilter(c, doc, model));
    case "not":
      return !evalFilter(expr.clause, doc, model);
  }
}

/** `eval_having` over aggregate output columns. */
function evalHaving(expr: WireFilterExpr, cols: Map<string, WireValue>): boolean {
  switch (expr.type) {
    case "all":
      return true;
    case "eq": {
      const v = cols.get(expr.field);
      return v ? wireValuesEqual(v, expr.value) : expr.value.t === "Null";
    }
    case "ne": {
      const v = cols.get(expr.field);
      return v ? !wireValuesEqual(v, expr.value) : expr.value.t !== "Null";
    }
    case "in": {
      const v = cols.get(expr.field);
      return v
        ? expr.values.some((t) => wireValuesEqual(v, t))
        : expr.values.some((t) => t.t === "Null");
    }
    case "notIn": {
      const v = cols.get(expr.field);
      return v
        ? !expr.values.some((t) => wireValuesEqual(v, t))
        : !expr.values.some((t) => t.t === "Null");
    }
    case "range": {
      const v = cols.get(expr.field);
      return v ? rangeMatches(v, expr) : false;
    }
    case "exists": {
      const v = cols.get(expr.field);
      return v !== undefined && v.t !== "Null";
    }
    case "prefix": {
      const v = cols.get(expr.field);
      return v?.t === "String" && v.v.startsWith(expr.prefix);
    }
    case "text": {
      const tokens = tokenizeText(expr.query);
      if (tokens.length === 0) return true;
      let hay: string;
      if (expr.field !== null) {
        const v = cols.get(expr.field);
        hay = v?.t === "String" ? v.v.toLowerCase() : "";
      } else {
        const entries = [...cols.entries()].sort((a, b) => compareStrings(a[0], b[0]));
        hay = entries
          .filter(([, v]) => v.t === "String")
          .map(([, v]) => (v as { v: string }).v.toLowerCase())
          .join(" ");
      }
      return tokens.every((t) => hay.includes(t));
    }
    case "and":
      return expr.clauses.every((c) => evalHaving(c, cols));
    case "or":
      return expr.clauses.some((c) => evalHaving(c, cols));
    case "not":
      return !evalHaving(expr.clause, cols);
  }
}

// =============================================================================
// Rust `Debug` rendering (explain descriptions)
// =============================================================================

export function rustDebugString(s: string): string {
  let out = '"';
  for (const ch of s) {
    const c = ch.codePointAt(0)!;
    switch (ch) {
      case "\t":
        out += "\\t";
        continue;
      case "\r":
        out += "\\r";
        continue;
      case "\n":
        out += "\\n";
        continue;
      case "\\":
        out += "\\\\";
        continue;
      case '"':
        out += '\\"';
        continue;
      case "\0":
        out += "\\0";
        continue;
    }
    if (c < 0x20 || (c >= 0x7f && c < 0xa0)) {
      out += `\\u{${c.toString(16)}}`;
    } else {
      out += ch;
    }
  }
  return `${out}"`;
}

function debugValue(v: WireValue): string {
  switch (v.t) {
    case "Null":
      return "Null";
    case "Bool":
      return `Bool(${v.v})`;
    case "I64":
      return `I64(${v.v})`;
    case "F64":
      return `F64(${formatF64Debug(v.v)})`;
    case "String":
      return `String(${rustDebugString(v.v)})`;
    case "Bytes":
      return `Bytes([${v.v.join(", ")}])`;
    case "Json":
      return `Json(${rustDebugString(v.v)})`;
  }
}

/** `Value::to_index_key`. */
function valueToIndexKey(v: WireValue): string | null {
  switch (v.t) {
    case "Null":
      return null;
    case "Bool":
      return v.v ? "1" : "0";
    case "I64":
      return String(v.v);
    case "F64":
      return formatF64Display(v.v);
    case "String":
    case "Json":
      return v.v;
    case "Bytes":
      return bytesHex(v.v);
  }
}

/** `describe_filter`. */
export function describeFilter(f: WireFilterExpr): string {
  switch (f.type) {
    case "all":
      return "all";
    case "eq":
      return `eq(${f.field}, ${debugValue(f.value)})`;
    case "ne":
      return `ne(${f.field}, ${debugValue(f.value)})`;
    case "in":
      return `in(${f.field}, len=${f.values.length})`;
    case "notIn":
      return `notIn(${f.field}, len=${f.values.length})`;
    case "range": {
      const bounds: string[] = [];
      if (f.gt) bounds.push(`gt=${debugValue(f.gt)}`);
      if (f.gte) bounds.push(`gte=${debugValue(f.gte)}`);
      if (f.lt) bounds.push(`lt=${debugValue(f.lt)}`);
      if (f.lte) bounds.push(`lte=${debugValue(f.lte)}`);
      return `range(${f.field}, ${bounds.join(", ")})`;
    }
    case "exists":
      return `exists(${f.field})`;
    case "prefix":
      return `prefix(${f.field}, ${rustDebugString(f.prefix)})`;
    case "text":
      return f.field !== null
        ? `text(${f.field}, ${rustDebugString(f.query)})`
        : `text(*, ${rustDebugString(f.query)})`;
    case "and":
      return `and(${f.clauses.map(describeFilter).join(", ")})`;
    case "or":
      return `or(${f.clauses.map(describeFilter).join(", ")})`;
    case "not":
      return `not(${describeFilter(f.clause)})`;
  }
}

// =============================================================================
// Planner (`planner.rs`)
// =============================================================================

interface KeyRange {
  min: string | null;
  max: string | null;
  inclusiveMin: boolean;
  inclusiveMax: boolean;
}

const pointRange = (key: string): KeyRange => ({
  min: key,
  max: key,
  inclusiveMin: true,
  inclusiveMax: true,
});

function describeRange(r: KeyRange): string {
  const lo = r.min === null ? "(-inf" : `${r.inclusiveMin ? "[" : "("}${rustDebugString(r.min)}`;
  const hi = r.max === null ? "+inf)" : `${rustDebugString(r.max)}${r.inclusiveMax ? "]" : ")"}`;
  return `${lo}, ${hi}`;
}

type SetExpr =
  | { k: "all" }
  | { k: "empty" }
  | { k: "ids"; ids: string[] }
  | { k: "eq"; index: string; key: string; verify: WireFilterExpr }
  | { k: "in"; index: string; keys: string[]; verify: WireFilterExpr }
  | { k: "range"; index: string; range: KeyRange; verify: WireFilterExpr }
  | { k: "ft"; index: string; tokens: string[]; verify: WireFilterExpr }
  | { k: "residual"; filter: WireFilterExpr }
  | { k: "intersect"; items: SetExpr[] }
  | { k: "union"; items: SetExpr[] }
  | { k: "diff"; base: SetExpr; subtract: SetExpr };

const ALL: SetExpr = { k: "all" };
const EMPTY: SetExpr = { k: "empty" };

/** Structural `PartialEq` for `SetExpr` (Rust derives it). */
const setExprKey = (e: SetExpr): string => JSON.stringify(e);

function describeSetExpr(e: SetExpr): string {
  switch (e.k) {
    case "all":
      return "AllRows";
    case "empty":
      return "Empty";
    case "ids":
      return `PrimaryIds(count=${e.ids.length})`;
    case "eq":
      return `IndexEq(${e.index}=${rustDebugString(e.key)})`;
    case "in":
      return `IndexIn(${e.index}, values=${e.keys.length})`;
    case "range":
      return `IndexRange(${e.index}, ${describeRange(e.range)})`;
    case "ft":
      return `IndexFullText(${e.index}, tokens=${e.tokens.length})`;
    case "residual":
      return `Residual(${describeFilter(e.filter)})`;
    case "intersect":
      return `Intersect(${e.items.map(describeSetExpr).join(", ")})`;
    case "union":
      return `Union(${e.items.map(describeSetExpr).join(", ")})`;
    case "diff":
      return `Difference(${describeSetExpr(e.base)}, ${describeSetExpr(e.subtract)})`;
  }
}

type ProbeKind =
  | { k: "anyKey"; keys: string[] }
  | { k: "allKeys"; keys: string[] }
  | { k: "range"; range: KeyRange };

interface IndexProbe {
  indexName: string;
  kind: ProbeKind;
  verify: WireFilterExpr;
}

function probeCost(p: IndexProbe): number {
  switch (p.kind.k) {
    case "anyKey":
      return p.kind.keys.length;
    case "allKeys":
      return 1;
    case "range": {
      const r = p.kind.range;
      if (r.min !== null && r.min === r.max) return 1;
      if (r.min !== null && r.max !== null) return 64;
      return 256;
    }
  }
}

function describeProbe(p: IndexProbe): string {
  switch (p.kind.k) {
    case "anyKey":
      return `${p.indexName} keys=${p.kind.keys.length}`;
    case "allKeys":
      return `${p.indexName} tokens=${p.kind.keys.length}`;
    case "range":
      return `${p.indexName} range=${describeRange(p.kind.range)}`;
  }
}

function probeFromSetExpr(e: SetExpr): IndexProbe | null {
  switch (e.k) {
    case "eq":
      return { indexName: e.index, kind: { k: "anyKey", keys: [e.key] }, verify: e.verify };
    case "in":
      return { indexName: e.index, kind: { k: "anyKey", keys: [...e.keys] }, verify: e.verify };
    case "range":
      return { indexName: e.index, kind: { k: "range", range: { ...e.range } }, verify: e.verify };
    case "ft":
      return { indexName: e.index, kind: { k: "allKeys", keys: [...e.tokens] }, verify: e.verify };
    default:
      return null;
  }
}

type CandidateStrategy =
  | { k: "empty" }
  | { k: "pk"; ids: string[]; residual: WireFilterExpr | null }
  | { k: "index"; probe: IndexProbe; residual: WireFilterExpr | null }
  | { k: "staged"; stages: IndexProbe[]; residual: WireFilterExpr | null }
  | { k: "union"; branches: IndexProbe[]; residual: WireFilterExpr | null }
  | { k: "scan"; residual: WireFilterExpr | null };

type ScoringStrategy = { k: "none" } | { k: "bm25"; clauses: number };

type SelectionStrategy =
  | { k: "keyOrder" }
  | { k: "topK"; n: number }
  | { k: "orderFirst"; field: string; direction: SortDirection }
  | { k: "fullSort" }
  | { k: "countSink" }
  | { k: "hashAggregate"; postingShortcut: boolean };

interface PhysicalPlan {
  model: string;
  logicalDescription: string;
  normalizedDescription: string;
  candidates: CandidateStrategy;
  scoring: ScoringStrategy;
  selection: SelectionStrategy;
  stats: PlannerStats;
  operators: ExplainOperator[];
}

function singleFieldIndexName(model: ModelSchema | undefined, field: string): string | null {
  if (!model) return null;
  if (model.fields.some((f) => f.name === field && f.indexed)) return field;
  const idx = model.indexes.find((i) => i.fields.length === 1 && i.fields[0] === field);
  return idx ? idx.name : null;
}

const orderedIndexName = (field: string) => `__ord:${field}`;
const fullTextIndexName = (field: string) => `__ft:${field}`;

function orderedIndexFor(model: ModelSchema | undefined, field: string): string | null {
  return model?.fields.some((f) => f.name === field && f.indexed) ? orderedIndexName(field) : null;
}

const EXACT_FLOAT_INT = 9_007_199_254_740_992; // 2^53

/** `exact_equality_key`. */
function exactEqualityKey(v: WireValue): string | null {
  switch (v.t) {
    case "Null":
      return null;
    case "I64":
      return v.v !== 0 && Math.abs(v.v) < EXACT_FLOAT_INT ? String(v.v) : null;
    case "F64":
      return v.v !== 0 && Math.abs(v.v) < EXACT_FLOAT_INT ? valueToIndexKey(v) : null;
    default:
      return valueToIndexKey(v);
  }
}

function lowerEq(
  field: string,
  value: WireValue,
  verify: WireFilterExpr,
  model: ModelSchema | undefined,
): SetExpr {
  const indexName = singleFieldIndexName(model, field);
  if (indexName !== null) {
    const key = exactEqualityKey(value);
    if (key !== null) return { k: "eq", index: indexName, key, verify };
  }
  const ordered = orderedIndexFor(model, field);
  const key = encodeOrderedIndexKey(value);
  if (ordered !== null && key !== null) {
    return { k: "range", index: ordered, range: pointRange(key), verify };
  }
  return { k: "residual", filter: verify };
}

function isContradictoryRange(e: Extract<WireFilterExpr, { type: "range" }>): boolean {
  const lower = e.gt ? { v: e.gt, inc: false } : e.gte ? { v: e.gte, inc: true } : null;
  const upper = e.lt ? { v: e.lt, inc: false } : e.lte ? { v: e.lte, inc: true } : null;
  if (!lower || !upper) return false;
  const c = compareWireValues(lower.v, upper.v);
  if (c > 0) return true;
  if (c === 0) return !(lower.inc && upper.inc);
  return false;
}

function lowerFilter(expr: WireFilterExpr, model: ModelSchema | undefined): SetExpr {
  switch (expr.type) {
    case "all":
      return ALL;
    case "eq":
      if (expr.field === "_id") {
        return expr.value.t === "String" ? { k: "ids", ids: [expr.value.v] } : EMPTY;
      }
      return lowerEq(expr.field, expr.value, expr, model);
    case "ne":
      if (singleFieldIndexName(model, expr.field) !== null && valueToIndexKey(expr.value) !== null) {
        const inner = lowerFilter({ type: "eq", field: expr.field, value: expr.value }, model);
        return { k: "diff", base: ALL, subtract: inner };
      }
      return { k: "residual", filter: expr };
    case "in": {
      if (expr.values.length === 0) return EMPTY;
      if (expr.field === "_id") {
        const ids = expr.values
          .filter((v): v is { t: "String"; v: string } => v.t === "String")
          .map((v) => v.v)
          .sort(compareStrings)
          .filter((id, i, arr) => i === 0 || id !== arr[i - 1]);
        return ids.length === 0 ? EMPTY : { k: "ids", ids };
      }
      const indexName = singleFieldIndexName(model, expr.field);
      if (indexName !== null) {
        const exact = expr.values.map(exactEqualityKey);
        if (exact.every((k): k is string => k !== null)) {
          const keys = (exact as string[])
            .sort(compareStrings)
            .filter((k, i, arr) => i === 0 || k !== arr[i - 1]);
          if (keys.length === 1) return { k: "eq", index: indexName, key: keys[0]!, verify: expr };
          return { k: "in", index: indexName, keys, verify: expr };
        }
      }
      if (orderedIndexFor(model, expr.field) !== null && !expr.values.some((v) => v.t === "Null")) {
        return {
          k: "union",
          items: expr.values.map((v) =>
            lowerEq(expr.field, v, { type: "eq", field: expr.field, value: v }, model),
          ),
        };
      }
      return { k: "residual", filter: expr };
    }
    case "notIn":
      if (expr.values.length === 0) return ALL;
      return { k: "residual", filter: expr };
    case "range": {
      if (isContradictoryRange(expr)) return EMPTY;
      const index = orderedIndexFor(model, expr.field);
      if (index === null) return { k: "residual", filter: expr };
      const lo = expr.gt ?? expr.gte;
      const hi = expr.lt ?? expr.lte;
      return {
        k: "range",
        index,
        range: {
          min: lo ? encodeOrderedIndexKey(lo) : null,
          max: hi ? encodeOrderedIndexKey(hi) : null,
          inclusiveMin: true,
          inclusiveMax: true,
        },
        verify: expr,
      };
    }
    case "prefix": {
      const index = orderedIndexFor(model, expr.field);
      if (index === null) return { k: "residual", filter: expr };
      const [min, max, inclusiveMax] = orderedPrefixRange(expr.prefix);
      return {
        k: "range",
        index,
        range: { min, max, inclusiveMin: true, inclusiveMax },
        verify: expr,
      };
    }
    case "text":
      if (expr.field !== null && isFullTextField(model, expr.field)) {
        const { whole: tokens, last } = fullTextQueryTerms(expr.query, expr.prefix);
        if (tokens.length === 0 && last === null) return ALL;
        // The word being typed is checked on the row.
        if (last !== null) return { k: "residual", filter: expr };
        return { k: "ft", index: fullTextIndexName(expr.field), tokens, verify: expr };
      }
      return { k: "residual", filter: expr };
    case "and":
      if (expr.clauses.length === 0) return ALL;
      return { k: "intersect", items: expr.clauses.map((c) => lowerFilter(c, model)) };
    case "or":
      if (expr.clauses.length === 0) return EMPTY;
      return { k: "union", items: expr.clauses.map((c) => lowerFilter(c, model)) };
    case "not":
      return { k: "diff", base: ALL, subtract: lowerFilter(expr.clause, model) };
    default:
      return { k: "residual", filter: expr };
  }
}

interface RewriteCtx {
  model: ModelSchema | undefined;
  iteration: number;
  changed: boolean;
  work: number;
  maxWork: number;
  rewrites: RewriteStep[];
}

function note(ctx: RewriteCtx, rule: string): void {
  ctx.changed = true;
  ctx.rewrites.push({ iteration: ctx.iteration, rule });
}

function dedupe(items: SetExpr[], ctx: RewriteCtx, rule: string): SetExpr[] {
  const out: SetExpr[] = [];
  const seen = new Set<string>();
  for (const item of items) {
    const key = setExprKey(item);
    if (seen.has(key)) {
      note(ctx, rule);
    } else {
      seen.add(key);
      out.push(item);
    }
  }
  return out;
}

function fuseCompoundIndexes(items: SetExpr[], model: ModelSchema, ctx: RewriteCtx): SetExpr[] {
  const eqByField = new Map<string, { pos: number; key: string; verify: WireFilterExpr }>();
  items.forEach((item, idx) => {
    const f =
      item.k === "eq" && item.verify.type === "eq"
        ? item.verify
        : item.k === "residual" && item.filter.type === "eq"
          ? item.filter
          : null;
    if (!f || f.type !== "eq") return;
    const key = exactEqualityKey(f.value);
    if (key !== null && !eqByField.has(f.field)) {
      eqByField.set(f.field, {
        pos: idx,
        key,
        verify: { type: "eq", field: f.field, value: f.value },
      });
    }
  });

  const compound = model.indexes
    .filter((i) => i.fields.length > 1)
    .sort((a, b) => b.fields.length - a.fields.length);
  const consumed = items.map(() => false);
  const fused: SetExpr[] = [];
  for (const idx of compound) {
    const positions: number[] = [];
    const parts: string[] = [];
    const verifies: WireFilterExpr[] = [];
    let all = true;
    for (const f of idx.fields) {
      const hit = eqByField.get(f);
      if (hit && !consumed[hit.pos]) {
        positions.push(hit.pos);
        parts.push(hit.key);
        verifies.push(hit.verify);
        continue;
      }
      all = false;
      break;
    }
    if (all) {
      for (const p of positions) consumed[p] = true;
      note(ctx, `compound-index-fusion(${idx.name})`);
      fused.push({
        k: "eq",
        index: idx.name,
        key: parts.join("\x1f"),
        verify: { type: "and", clauses: verifies },
      });
    }
  }
  if (fused.length === 0) return items;
  return [...fused, ...items.filter((_, i) => !consumed[i])];
}

function rewriteOnce(expr: SetExpr, ctx: RewriteCtx): SetExpr {
  ctx.work++;
  if (ctx.work >= ctx.maxWork) return expr;
  switch (expr.k) {
    case "intersect": {
      let flat: SetExpr[] = [];
      for (const c of expr.items) {
        const rc = rewriteOnce(c, ctx);
        if (rc.k === "intersect") {
          note(ctx, "flatten-intersect");
          flat.push(...rc.items);
        } else {
          flat.push(rc);
        }
      }
      if (flat.some((c) => c.k === "empty")) {
        note(ctx, "intersect-empty");
        return EMPTY;
      }
      const before = flat.length;
      flat = flat.filter((c) => c.k !== "all");
      if (flat.length < before) note(ctx, "intersect-all");
      let deduped = dedupe(flat, ctx, "intersect-self");
      if (ctx.model) deduped = fuseCompoundIndexes(deduped, ctx.model, ctx);
      const seenEq = new Map<string, string>();
      for (const item of deduped) {
        if (item.k !== "eq") continue;
        const prev = seenEq.get(item.index);
        if (prev !== undefined) {
          if (prev !== item.key) {
            note(ctx, "contradictory-equality");
            return EMPTY;
          }
        } else {
          seenEq.set(item.index, item.key);
        }
      }
      if (deduped.length === 0) return ALL;
      if (deduped.length === 1) return deduped[0]!;
      return { k: "intersect", items: deduped };
    }
    case "union": {
      let flat: SetExpr[] = [];
      for (const c of expr.items) {
        const rc = rewriteOnce(c, ctx);
        if (rc.k === "union") {
          note(ctx, "flatten-union");
          flat.push(...rc.items);
        } else {
          flat.push(rc);
        }
      }
      if (flat.some((c) => c.k === "all")) {
        note(ctx, "union-all");
        return ALL;
      }
      const before = flat.length;
      flat = flat.filter((c) => c.k !== "empty");
      if (flat.length < before) note(ctx, "union-empty");
      const deduped = dedupe(flat, ctx, "union-self");
      if (deduped.length === 0) return EMPTY;
      if (deduped.length === 1) return deduped[0]!;
      return { k: "union", items: deduped };
    }
    case "diff": {
      const b = rewriteOnce(expr.base, ctx);
      const s = rewriteOnce(expr.subtract, ctx);
      if (b.k === "empty") {
        note(ctx, "difference-empty-left");
        return EMPTY;
      }
      if (s.k === "empty") {
        note(ctx, "difference-empty-right");
        return b;
      }
      if (s.k === "all") {
        note(ctx, "difference-all");
        return EMPTY;
      }
      if (setExprKey(b) === setExprKey(s)) {
        note(ctx, "difference-self");
        return EMPTY;
      }
      if (b.k === "all" && s.k === "diff" && s.base.k === "all") {
        note(ctx, "double-negation");
        return s.subtract;
      }
      return { k: "diff", base: b, subtract: s };
    }
    default:
      return expr;
  }
}

function rewriteFixedPoint(
  initial: SetExpr,
  model: ModelSchema | undefined,
  limits: QueryLimits,
): [SetExpr, PlannerStats] {
  let expr = initial;
  const ctx: RewriteCtx = {
    model,
    iteration: 0,
    changed: false,
    work: 0,
    maxWork: limits.maxRewriteWork,
    rewrites: [],
  };
  let iterations = 0;
  let outcome: PlannerOutcome = "saturated";
  for (let iter = 0; iter < limits.maxRewriteIterations; iter++) {
    iterations = iter + 1;
    ctx.iteration = iter;
    ctx.changed = false;
    expr = rewriteOnce(expr, ctx);
    if (ctx.work >= limits.maxRewriteWork) {
      outcome = "work-limit";
      break;
    }
    if (!ctx.changed) {
      outcome = "saturated";
      break;
    }
    if (iter + 1 === limits.maxRewriteIterations) outcome = "iteration-limit";
  }
  return [expr, { outcome, iterations, workUnits: ctx.work, rewrites: ctx.rewrites }];
}

function combineAnd(clauses: WireFilterExpr[]): WireFilterExpr | null {
  if (clauses.length === 0) return null;
  if (clauses.length === 1) return clauses[0]!;
  return { type: "and", clauses };
}

function setExprToFilter(e: SetExpr): WireFilterExpr | null {
  switch (e.k) {
    case "all":
      return null;
    case "empty":
      return { type: "not", clause: { type: "all" } };
    case "ids":
      return { type: "in", field: "_id", values: e.ids.map((v) => ({ t: "String", v })) };
    case "eq":
    case "in":
    case "range":
    case "ft":
      return e.verify;
    case "residual":
      return e.filter;
    case "intersect":
      return combineAnd(e.items.map(setExprToFilter).filter((f): f is WireFilterExpr => f !== null));
    case "union": {
      const clauses = e.items.map(setExprToFilter).filter((f): f is WireFilterExpr => f !== null);
      if (clauses.length === 0) return null;
      if (clauses.length === 1) return clauses[0]!;
      return { type: "or", clauses };
    }
    case "diff": {
      const neg: WireFilterExpr = { type: "not", clause: setExprToFilter(e.subtract) ?? { type: "all" } };
      const bf = setExprToFilter(e.base);
      return bf === null ? neg : { type: "and", clauses: [bf, neg] };
    }
  }
}

const op = (
  id: number,
  category: string,
  operator: string,
  detail: string,
  alternatives: ExplainAlternative[] = [],
): ExplainOperator => ({ id, category, operator, detail, alternatives });

const alt = (operator: string, eligible: boolean, reason: string | null): ExplainAlternative => ({
  operator,
  eligible,
  reason,
});

function selectCandidates(
  expr: SetExpr,
  rawFilter: WireFilterExpr,
): [CandidateStrategy, ExplainOperator] {
  switch (expr.k) {
    case "empty":
      return [{ k: "empty" }, op(1, "candidate", "Empty", "short-circuited by rewrite")];
    case "all":
      return [{ k: "scan", residual: null }, op(1, "candidate", "ModelScan", "unfiltered full model scan")];
    case "ids":
      return [
        { k: "pk", ids: [...expr.ids], residual: null },
        op(1, "candidate", "PrimaryKeyLookup", `ids=${expr.ids.length}`, [
          alt("ModelScan", true, "primary-key-lookup-cheaper"),
        ]),
      ];
    case "eq":
    case "in":
    case "range":
    case "ft": {
      const probe = probeFromSetExpr(expr)!;
      return [
        { k: "index", probe, residual: null },
        op(1, "candidate", "IndexAccess", `index=${describeProbe(probe)}`, [
          alt("ModelScan", true, "index-access-cheaper"),
        ]),
      ];
    }
    case "intersect": {
      let primary = null as string[] | null;
      const stages: IndexProbe[] = [];
      const residuals: WireFilterExpr[] = [];
      for (const c of expr.items) {
        if (c.k === "ids") {
          primary = primary === null ? [...c.ids] : primary.filter((id) => binaryIncludes(c.ids, id));
          continue;
        }
        const probe = probeFromSetExpr(c);
        if (probe) {
          stages.push(probe);
        } else {
          const f = setExprToFilter(c);
          if (f) residuals.push(f);
        }
      }
      if (primary !== null) {
        const ids: string[] = primary;
        if (ids.length === 0) {
          return [{ k: "empty" }, op(1, "candidate", "Empty", "disjoint primary key intersection")];
        }
        for (const s of stages) residuals.push(s.verify);
        return [
          { k: "pk", ids, residual: combineAnd(residuals) },
          op(1, "candidate", "PrimaryKeyLookup", `ids=${ids.length} +residual`),
        ];
      }
      const residual = combineAnd(residuals);
      if (stages.length === 0) {
        return [
          { k: "scan", residual },
          op(1, "candidate", "ModelScan", "no indexed equality/in clause in conjunction", [
            alt("StagedConjunction", false, "no-indexed-clauses"),
          ]),
        ];
      }
      stages.sort((a, b) => probeCost(a) - probeCost(b));
      if (stages.length === 1) {
        const probe = stages[0]!;
        return [
          { k: "index", probe, residual },
          op(1, "candidate", "IndexAccess", `index=${describeProbe(probe)}`, [
            alt("ModelScan", true, "index-access-cheaper"),
          ]),
        ];
      }
      return [
        { k: "staged", stages, residual },
        op(1, "candidate", "StagedConjunction", `stages=[${stages.map((s) => s.indexName).join(", ")}]`, [
          alt("EagerSourceAccess", true, "staged-pruning-preferred"),
          alt("ModelScan", true, "staged-conjunction-cheaper"),
        ]),
      ];
    }
    case "union": {
      const branches: IndexProbe[] = [];
      let allIndexed = true;
      for (const c of expr.items) {
        const probe = probeFromSetExpr(c);
        if (!probe) {
          allIndexed = false;
          break;
        }
        branches.push(probe);
      }
      if (allIndexed && branches.length > 0) {
        return [
          { k: "union", branches, residual: null },
          op(1, "candidate", "IndexUnion", `branches=[${branches.map((b) => b.indexName).join(", ")}]`, [
            alt("ModelScan", true, "index-union-cheaper"),
          ]),
        ];
      }
      return [
        { k: "scan", residual: rawFilter },
        op(1, "candidate", "ModelScan", "union contains non-indexed branch", [
          alt("IndexUnion", false, "non-indexed-union-branch"),
        ]),
      ];
    }
    case "diff":
    case "residual":
      return [
        { k: "scan", residual: setExprToFilter(expr) },
        op(1, "candidate", "ModelScan", "residual predicate requires row evaluation", [
          alt("IndexAccess", false, "predicate-not-index-driven"),
        ]),
      ];
  }
}

function orderFirstRejection(
  spec: WireQuerySpec,
  model: ModelSchema | undefined,
  candidates: CandidateStrategy,
  scoring: ScoringStrategy,
): string | null {
  const primary = spec.sort[0]!;
  if (primary.field === "_score" || primary.field === "_id") return "virtual-sort-field";
  if (orderedIndexFor(model, primary.field) === null) return "ordered-sort-column-unavailable";
  if (primary.nulls === "first") return "nulls-first-unindexed";
  if (spec.includeTotal) return "total-requires-full-candidate-set";
  if (scoring.k === "bm25") return "bm25-requires-full-candidate-set";
  if (candidates.k === "empty" || candidates.k === "pk") return "candidate-set-already-small";
  return null;
}

const debugDirection = (d: SortDirection) => (d === "asc" ? "Asc" : "Desc");

/**
 * Rust `order_first_is_cheaper`: `null` when the cost rule does not apply
 * (unfiltered scan or a missing / zero fact), else whether `OrderFirst` beats
 * `CandidateFirstTopK` for `k = offset + limit + 1`. `CandidateFirstTopK` wins
 * when `c <= 2k` or `c * c < k * m` (exact, in bigint like Rust's `u128`).
 */
export function orderFirstIsCheaper(
  unfilteredScan: boolean,
  facts: PlanFacts,
  k: number,
): boolean | null {
  if (unfilteredScan) return null;
  if (facts.estimatedCandidates === undefined) return null;
  if (facts.modelRows === undefined || facts.modelRows <= 0) return null;
  const c = BigInt(facts.estimatedCandidates);
  const kk = BigInt(k);
  const m = BigInt(facts.modelRows);
  const candidateFirst = c <= kk * 2n || c * c < kk * m;
  return !candidateFirst;
}

function bigintIsqrt(n: bigint): bigint {
  if (n < 2n) return n;
  let x = 1n << BigInt((n.toString(2).length + 1) >> 1);
  while (true) {
    const y = (x + n / x) >> 1n;
    if (y >= x) return x;
    x = y;
  }
}

/**
 * Rust `order_first_stop_at`: smallest candidate count `c` at which
 * `orderFirstIsCheaper` picks `OrderFirst` for `k` and `m > 0`:
 * `max(2k + 1, ceil(sqrt(k * m)))` in bigint, clamped to `Number.MAX_SAFE_INTEGER`.
 */
export function orderFirstStopAt(k: number, modelRows: number): number {
  const kk = BigInt(k);
  const mm = BigInt(modelRows);
  const product = kk * mm;
  let root = bigintIsqrt(product);
  if (root * root < product) root += 1n;
  const twoKPlus1 = kk * 2n + 1n;
  const bound = twoKPlus1 > root ? twoKPlus1 : root;
  const maxSafe = BigInt(Number.MAX_SAFE_INTEGER);
  return Number(bound > maxSafe ? maxSafe : bound);
}

const isUnfilteredScan = (c: CandidateStrategy) => c.k === "scan" && c.residual === null;

function selectResultOperator(
  spec: WireQuerySpec,
  model: ModelSchema | undefined,
  candidates: CandidateStrategy,
  scoring: ScoringStrategy,
  countOnly: boolean,
  facts: PlanFacts,
): [SelectionStrategy, ExplainOperator] {
  if (countOnly) {
    return [{ k: "countSink" }, op(3, "selection", "CountSink", "count-only aggregation")];
  }
  const agg = spec.aggregate;
  if (agg) {
    const postingShortcut =
      candidates.k === "scan" &&
      candidates.residual === null &&
      agg.groups.length === 1 &&
      agg.groups[0]!.form === "value" &&
      singleFieldIndexName(model, agg.groups[0]!.field) !== null &&
      agg.measures.every((m) => m.kind === "countAll");
    return [
      { k: "hashAggregate", postingShortcut },
      op(
        3,
        "aggregate",
        "HashAggregate",
        `groups=${agg.groups.length} measures=${agg.measures.length} postingShortcut=${postingShortcut}`,
      ),
    ];
  }
  const natural =
    spec.sort.length === 0 ||
    (spec.sort.length === 1 && spec.sort[0]!.field === "_id" && spec.sort[0]!.direction === "asc");
  if (natural) {
    return [
      { k: "keyOrder" },
      op(3, "selection", "KeyOrder", "natural primary _id asc order", [
        alt("CandidateFirstTopK", false, "already-in-key-order"),
      ]),
    ];
  }
  if (spec.limit !== null) {
    const k = (spec.offset ?? 0) + spec.limit + 1;
    const rejection = orderFirstRejection(spec, model, candidates, scoring);
    const cost = orderFirstIsCheaper(isUnfilteredScan(candidates), facts, k);
    if (rejection === null && cost !== false) {
      const primary = spec.sort[0]!;
      const topKReason = cost === true ? "order-first-cheaper" : "order-first-early-termination";
      return [
        { k: "orderFirst", field: primary.field, direction: primary.direction },
        op(
          3,
          "selection",
          "OrderFirst",
          `index=${orderedIndexName(primary.field)} direction=${debugDirection(primary.direction)} k=${k} sort_fields=${spec.sort.length}`,
          [
            alt("CandidateFirstTopK", true, topKReason),
            alt("FullSort", true, "order-first-early-termination"),
          ],
        ),
      ];
    }
    return [
      { k: "topK", n: k },
      op(3, "selection", "CandidateFirstTopK", `heap k=${k} sort_fields=${spec.sort.length}`, [
        rejection === null
          ? alt("OrderFirst", true, "selective-candidates-cheaper")
          : alt("OrderFirst", false, rejection),
        alt("FullSort", true, "top-k-heap-cheaper"),
      ]),
    ];
  }
  return [
    { k: "fullSort" },
    op(3, "selection", "FullSort", `sort_fields=${spec.sort.length}`, [
      alt("CandidateFirstTopK", false, "unbounded-limit"),
    ]),
  ];
}

function countTextClauses(e: WireFilterExpr): number {
  switch (e.type) {
    case "text":
      return 1;
    case "and":
    case "or":
      return e.clauses.reduce((n, c) => n + countTextClauses(c), 0);
    case "not":
      return countTextClauses(e.clause);
    default:
      return 0;
  }
}

function describePhysicalPlan(plan: PhysicalPlan): string {
  const res = (r: WireFilterExpr | null) => (r ? " +Residual" : "");
  const c = plan.candidates;
  let cand: string;
  switch (c.k) {
    case "empty":
      cand = "Empty";
      break;
    case "pk":
      cand = `PrimaryKeyLookup(ids=${c.ids.length}${res(c.residual)})`;
      break;
    case "index":
      cand = `IndexAccess(${describeProbe(c.probe)}${res(c.residual)})`;
      break;
    case "staged":
      cand = `StagedConjunction(stages=[${c.stages.map((s) => s.indexName).join(", ")}]${res(c.residual)})`;
      break;
    case "union":
      cand = `IndexUnion(branches=[${c.branches.map((s) => s.indexName).join(", ")}]${res(c.residual)})`;
      break;
    case "scan":
      cand = `ModelScan(${c.residual ? "filtered" : "all"})`;
      break;
  }
  const s = plan.selection;
  let sel: string;
  switch (s.k) {
    case "keyOrder":
      sel = "KeyOrder";
      break;
    case "topK":
      sel = `CandidateFirstTopK(k=${s.n})`;
      break;
    case "orderFirst":
      sel = `OrderFirst(${s.field} ${debugDirection(s.direction)})`;
      break;
    case "fullSort":
      sel = "FullSort";
      break;
    case "countSink":
      sel = "CountSink";
      break;
    case "hashAggregate":
      sel = s.postingShortcut ? "HashAggregate(postingShortcut=true)" : "HashAggregate";
      break;
  }
  return `${cand} -> ${sel}`;
}

/** `plan_query_with_facts` (`plan_query` when `facts` is empty). */
function planQuery(
  spec: WireQuerySpec,
  schema: SchemaDescriptor,
  limits: QueryLimits,
  countOnly: boolean,
  facts: PlanFacts = {},
): PhysicalPlan {
  const model = schema.models[spec.model];
  const rawFilter: WireFilterExpr = spec.filter ?? { type: "all" };
  const logicalDescription = describeFilter(rawFilter);
  const [normalized, stats] = rewriteFixedPoint(lowerFilter(rawFilter, model), model, limits);
  const [candidates, candidateOp] = selectCandidates(normalized, rawFilter);
  const textClauses = countTextClauses(rawFilter);
  const scoring: ScoringStrategy = textClauses > 0 ? { k: "bm25", clauses: textClauses } : { k: "none" };
  const scoringOp = op(
    2,
    "scoring",
    scoring.k === "bm25" ? "Bm25" : "NoScoring",
    scoring.k === "bm25" ? `clauses=${scoring.clauses}` : "none",
  );
  const [selection, selectionOp] = selectResultOperator(
    spec,
    model,
    candidates,
    scoring,
    countOnly,
    facts,
  );
  return {
    model: spec.model,
    logicalDescription,
    normalizedDescription: describeSetExpr(normalized),
    candidates,
    scoring,
    selection,
    stats,
    operators: [candidateOp, scoringOp, selectionOp],
  };
}

/** Whether `estimateProbe` returns a count (Rust `ReadView::probe_is_estimable`). */
function probeIsEstimable(stats: QueryPlanStatsSource, probe: IndexProbe): boolean {
  if (probe.indexName.startsWith("__ord:")) {
    return (
      probe.kind.k === "range" &&
      stats.postingRangeIds !== undefined &&
      stats.hasOrderedPostings !== false
    );
  }
  if (probe.kind.k === "range") {
    return stats.postingRangeIds !== undefined;
  }
  return true;
}

/** Size of a probe's posting key set (Rust `ReadView::estimate_probe`). */
function estimateProbe(
  stats: QueryPlanStatsSource,
  model: string,
  probe: IndexProbe,
  stopAt?: number,
): number | null {
  if (!probeIsEstimable(stats, probe)) return null;
  switch (probe.kind.k) {
    case "anyKey": {
      const union = new Set<string>();
      for (const key of probe.kind.keys) {
        for (const id of stats.postingIds(model, probe.indexName, key)) union.add(id);
      }
      return union.size;
    }
    case "allKeys": {
      let acc: Set<string> | null = null;
      for (const key of probe.kind.keys) {
        const next = new Set<string>();
        for (const id of stats.postingIds(model, probe.indexName, key)) {
          if (acc === null || acc.has(id)) next.add(id);
        }
        if (next.size === 0) return 0;
        acc = next;
      }
      return acc === null ? 0 : acc.size;
    }
    case "range": {
      const union = new Set<string>();
      for (const id of stats.postingRangeIds!(model, probe.indexName, probe.kind.range)) {
        if (stopAt !== undefined && union.size >= stopAt) break;
        union.add(id);
      }
      return union.size;
    }
  }
}

/** Rust `ReadView::estimate_candidate_count_bounded`. */
function estimateCandidateCount(
  stats: QueryPlanStatsSource,
  model: string,
  candidates: CandidateStrategy,
  stopAt?: number,
): number | null {
  switch (candidates.k) {
    case "empty":
      return 0;
    case "pk":
      return candidates.ids.length;
    case "index":
      return estimateProbe(stats, model, candidates.probe, stopAt);
    case "staged": {
      let best: number | null = null;
      for (const stage of candidates.stages) {
        const n = estimateProbe(stats, model, stage, stopAt);
        if (n !== null) best = best === null ? n : Math.min(best, n);
      }
      return best;
    }
    case "union": {
      for (const branch of candidates.branches) {
        if (!probeIsEstimable(stats, branch)) return null;
      }
      let sum = 0;
      for (const branch of candidates.branches) {
        if (stopAt !== undefined && sum >= stopAt) break;
        const remaining = stopAt !== undefined ? stopAt - sum : undefined;
        const n = estimateProbe(stats, model, branch, remaining);
        if (n === null) return null;
        sum = Math.min(Number.MAX_SAFE_INTEGER, sum + n);
      }
      return sum;
    }
    case "scan":
      return null;
  }
}

/**
 * Rust `plan_query_for_view`: facts are gathered only when the fact-free plan
 * picks `OrderFirst` over an index-driven candidate set, and counting stops
 * once `orderFirstStopAt(k, modelRows)` is reached.
 */
function planQueryForView(
  view: QueryReadView,
  spec: WireQuerySpec,
  limits: QueryLimits,
  countOnly: boolean,
): PhysicalPlan {
  const plan = planQuery(spec, view.schema, limits, countOnly);
  if (plan.selection.k !== "orderFirst" || isUnfilteredScan(plan.candidates)) return plan;
  const stats = view.planStats;
  if (!stats) return plan;
  const modelRows = stats.modelRows(spec.model);
  if (modelRows <= 0) return plan;
  const k = (spec.offset ?? 0) + (spec.limit ?? 0) + 1;
  const stopAt = orderFirstStopAt(k, modelRows);
  const estimated = estimateCandidateCount(stats, spec.model, plan.candidates, stopAt);
  if (estimated === null) return plan;
  return planQuery(spec, view.schema, limits, countOnly, {
    modelRows,
    estimatedCandidates: estimated,
  });
}

// =============================================================================
// Execution (`exec.rs`)
// =============================================================================

interface ScoredRow {
  doc: Doc;
  score: number | null;
  sortValues: WireValue[];
}

function emptyStats(view: QueryReadView): ExecutionStats {
  return {
    segmentsConsulted: view.segmentCount ?? 0,
    overlaysConsulted: view.overlayCount ?? 1,
    bloomSkips: 0,
    postingBlocksRead: 0,
    postingBlocksPruned: 0,
    orderFirstFallback: false,
    postingLookups: 0,
    stagesPlanned: 0,
    stagesEntered: 0,
    shortCircuited: false,
    candidatesExamined: 0,
    rowsMatched: 0,
    rowsReturned: 0,
  };
}

function ensureModelExists(view: QueryReadView, model: string): ModelSchema {
  const m = view.schema.models[model];
  if (!m) throw new QueryError(`unknown model: ${model}`);
  return m;
}

/** Rows matching `spec.filter` (every strategy returns exactly the filter's rows). */
function collectMatchingRows(
  view: QueryReadView,
  plan: PhysicalPlan,
  spec: WireQuerySpec,
  model: ModelSchema,
  stats: ExecutionStats,
): Doc[] {
  const c = plan.candidates;
  switch (c.k) {
    case "empty":
      stats.shortCircuited = true;
      return [];
    case "index":
      stats.stagesPlanned = 1;
      stats.stagesEntered = 1;
      break;
    case "staged":
    case "union":
      stats.stagesPlanned = c.k === "staged" ? c.stages.length : c.branches.length;
      stats.stagesEntered = stats.stagesPlanned;
      break;
    default:
      break;
  }
  const filter = spec.filter;
  if (c.k === "pk") {
    const wanted = new Set(c.ids);
    const out: Doc[] = [];
    for (const { key, row } of view.scanModel(spec.model)) {
      if (!wanted.has(key.id)) continue;
      stats.candidatesExamined++;
      const doc = new Doc(key.id, row);
      if (!filter || evalFilter(filter, doc, model)) out.push(doc);
    }
    return out;
  }
  const rows = view.scanModel(spec.model);
  stats.candidatesExamined = rows.length;
  const out: Doc[] = [];
  for (const { key, row } of rows) {
    const doc = new Doc(key.id, row);
    if (!filter || evalFilter(filter, doc, model)) out.push(doc);
  }
  if (out.length === 0 && c.k !== "scan") stats.shortCircuited = true;
  return out;
}

/**
 * `(field, token)` pairs the Rust index executor scores: tokens of `text`
 * clauses on full-text fields outside a `not`, ascending and deduplicated.
 * Other `text` clauses filter without scoring (score 0).
 */
function collectScoreTerms(filter: WireFilterExpr | null, model: ModelSchema): Array<[string, string]> {
  const seen = new Set<string>();
  const out: Array<[string, string]> = [];
  const walk = (f: WireFilterExpr) => {
    switch (f.type) {
      case "text":
        if (f.field !== null && isFullTextField(model, f.field)) {
          // The word being typed adds no score.
          for (const t of fullTextQueryTerms(f.query, f.prefix).whole) {
            const k = `${f.field}\u0000${t}`;
            if (!seen.has(k)) {
              seen.add(k);
              out.push([f.field, t]);
            }
          }
        }
        return;
      case "and":
      case "or":
        for (const c of f.clauses) walk(c);
        return;
      default:
        return;
    }
  };
  if (filter) walk(filter);
  return out.sort((a, b) => compareStrings(a[0], b[0]) || compareStrings(a[1], b[1]));
}

/** Token counts and length of a full-text field value (Rust `tokenize_full_text_counts`). */
function fieldTokenCounts(doc: Doc, field: string): { counts: Map<string, number>; len: number } | null {
  const v = doc.scalar(field);
  if (v?.t !== "String") return null;
  const tokens = tokenizeText(v.v);
  if (tokens.length === 0) return null;
  const counts = new Map<string, number>();
  for (const t of tokens) counts.set(t, (counts.get(t) ?? 0) + 1);
  return { counts, len: tokens.length };
}

/**
 * Statistics of the query's score terms: the cursor's for a later `_score`
 * page, else exact over every live row of the model in the view (Rust adds
 * the index files' list counts, which also hold superseded documents until
 * a merge drops them, so its document frequencies can be slightly higher).
 */
function queryScoreStats(view: QueryReadView, spec: WireQuerySpec, model: ModelSchema): ScoreStats {
  const sortsByScore = spec.sort.some((s) => s.field === "_score");
  if (sortsByScore && spec.after?.scoreStats) return spec.after.scoreStats;
  const terms = collectScoreTerms(spec.filter, model);
  const stats: ScoreStats = { fields: {}, df: {} };
  if (terms.length === 0) return stats;
  const fields = [...new Set(terms.map(([f]) => f))];
  for (const f of fields) {
    stats.fields[f] = { docs: 0, tokens: 0 };
    stats.df[f] = {};
  }
  for (const [f, t] of terms) stats.df[f]![t] = 0;
  for (const { key, row } of view.scanModel(spec.model)) {
    const doc = new Doc(key.id, row);
    for (const f of fields) {
      const tc = fieldTokenCounts(doc, f);
      if (!tc) continue;
      const fs = stats.fields[f]!;
      fs.docs += 1;
      fs.tokens += tc.len;
      const df = stats.df[f]!;
      for (const t of Object.keys(df)) if (tc.counts.has(t)) df[t] = df[t]! + 1;
    }
  }
  return stats;
}

/** Index BM25 of each document over `terms` (ascending `(field, token)`). */
function indexScores(docs: Doc[], terms: Array<[string, string]>, stats: ScoreStats): number[] {
  return docs.map((doc) => {
    const parts: IndexBm25Term[] = [];
    const byField = new Map<string, ReturnType<typeof fieldTokenCounts>>();
    for (const [f, t] of terms) {
      if (!byField.has(f)) byField.set(f, fieldTokenCounts(doc, f));
      const tc = byField.get(f);
      const tf = tc?.counts.get(t) ?? 0;
      if (!tc || tf === 0) continue;
      const fs = stats.fields[f] ?? { docs: 0, tokens: 0 };
      parts.push({ tf, len: tc.len, df: stats.df[f]?.[t] ?? 0, docs: fs.docs, tokens: fs.tokens });
    }
    return indexBm25Score(parts);
  });
}

// -----------------------------------------------------------------------------
// Index BM25 (RFC 0003 section 9.5), the scoring of every engine.
// Twin of `crates/syncbase-core/src/query/index_exec/score.rs`, checked bit for
// bit against `test/fixtures/bm25-vectors.json`, which Rust generates.
//
// Order of operations (identical on both sides; only IEEE-754 + - * /):
//   n     = docs
//   avgdl = tokens / n, or 1 when docs == 0
//   df    = min(df, docs)
//   idf   = detLn(1 + (n - df + 0.5) / (df + 0.5))
//   dl    = quantizeFieldLength(len)
//   norm  = K1 * ((1 - B) + B * (dl / avgdl))
//   term  = idf * ((tf * (K1 + 1)) / (tf + norm))
//   score = ((0 + term_1) + term_2) + ...   terms with tf >= 1, in ascending
//           (field, token) code point order (`compareStrings`)
// -----------------------------------------------------------------------------

export const INDEX_BM25_K1 = 1.2;
export const INDEX_BM25_B = 0.75;

const lnView = new DataView(new ArrayBuffer(8));
const LN2_HI = 6.9314718036912381649e-1;
const LN2_LO = 1.90821492927058770002e-10;
const TWO54 = 1.8014398509481984e16;
const LG1 = 6.666666666666735130e-1;
const LG2 = 3.999999999940941908e-1;
const LG3 = 2.857142874366239149e-1;
const LG4 = 2.222219843214978396e-1;
const LG5 = 1.818357216161805012e-1;
const LG6 = 1.531383769920937332e-1;
const LG7 = 1.479819860511658591e-1;

function highWord(x: number): number {
  lnView.setFloat64(0, x);
  return lnView.getInt32(0);
}

/**
 * Natural logarithm, bit for bit fdlibm `__ieee754_log` with basic operations
 * only (`Math.log` differs between engines in the last bit).
 */
export function detLn(x: number): number {
  lnView.setFloat64(0, x);
  let hx = lnView.getInt32(0);
  const lx = lnView.getUint32(4);
  let k = 0;
  if (hx < 0x00100000) {
    if (((hx & 0x7fffffff) | lx) === 0) return -Infinity;
    if (hx < 0) return NaN;
    k -= 54;
    x *= TWO54;
    hx = highWord(x);
  }
  if (hx >= 0x7ff00000) return x + x;
  k += (hx >> 20) - 1023;
  hx &= 0x000fffff;
  const i0 = (hx + 0x95f64) & 0x100000;
  lnView.setFloat64(0, x);
  lnView.setInt32(0, hx | (i0 ^ 0x3ff00000));
  x = lnView.getFloat64(0);
  k += i0 >> 20;
  const f = x - 1.0;
  if ((0x000fffff & (2 + hx)) < 3) {
    if (f === 0) {
      if (k === 0) return 0;
      return k * LN2_HI + k * LN2_LO;
    }
    const r = f * f * (0.5 - 0.33333333333333333 * f);
    if (k === 0) return f - r;
    return k * LN2_HI - ((r - k * LN2_LO) - f);
  }
  const s = f / (2.0 + f);
  const dk = k;
  const z = s * s;
  let i = hx - 0x6147a;
  const w = z * z;
  const j = 0x6b851 - hx;
  const t1 = w * (LG2 + w * (LG4 + w * LG6));
  const t2 = z * (LG1 + w * (LG3 + w * (LG5 + w * LG7)));
  i |= j;
  const r = t2 + t1;
  if (i > 0) {
    const hfsq = 0.5 * f * f;
    if (k === 0) return f - (hfsq - s * (hfsq + r));
    return dk * LN2_HI - ((hfsq - (s * (hfsq + r) + dk * LN2_LO)) - f);
  }
  if (k === 0) return f - s * (f - r);
  return dk * LN2_HI - ((s * (f - r) - dk * LN2_LO) - f);
}

function longToInt4(i: number): number {
  const numBits = 32 - Math.clz32(i);
  if (numBits < 4) return i;
  const shift = numBits - 4;
  return ((i >>> shift) & 0x07) | ((shift + 1) << 3);
}

function int4ToLong(i: number): number {
  const bits = i & 0x07;
  const shift = (i >> 3) - 1;
  return shift === -1 ? bits : (bits | 0x08) * 2 ** shift;
}

const FIELD_LEN_FREE_VALUES = 255 - longToInt4(0x7fffffff);

/** Field length as the index stores it (Lucene `SmallFloat.intToByte4`, then back). */
export function quantizeFieldLength(len: number): number {
  const i = Math.min(len, 0x7fffffff);
  if (i < FIELD_LEN_FREE_VALUES) return i;
  const code = FIELD_LEN_FREE_VALUES + longToInt4(i - FIELD_LEN_FREE_VALUES);
  return FIELD_LEN_FREE_VALUES + int4ToLong(code - FIELD_LEN_FREE_VALUES);
}

export function indexBm25Idf(df: number, docs: number): number {
  const n = docs;
  const d = Math.min(df, docs);
  return detLn(1.0 + (n - d + 0.5) / (d + 0.5));
}

export function indexBm25AvgLength(docs: number, tokens: number): number {
  return docs === 0 ? 1.0 : tokens / docs;
}

/** One term of one document; `len` is the raw field length in tokens. */
export interface IndexBm25Term {
  tf: number;
  len: number;
  /** Summed list counts of the term over the index files. */
  df: number;
  /** `manifest.index.stats` of the term's field. */
  docs: number;
  tokens: number;
}

export function indexBm25TermScore(tf: number, quantizedLen: number, idf: number, avgdl: number): number {
  const norm = INDEX_BM25_K1 * ((1.0 - INDEX_BM25_B) + INDEX_BM25_B * (quantizedLen / avgdl));
  return idf * ((tf * (INDEX_BM25_K1 + 1.0)) / (tf + norm));
}

/** Score of one document: its terms (tf >= 1) in ascending (field, token) order. */
export function indexBm25Score(terms: readonly IndexBm25Term[]): number {
  let score = 0.0;
  for (const t of terms) {
    const idf = indexBm25Idf(t.df, t.docs);
    score += indexBm25TermScore(t.tf, quantizeFieldLength(t.len), idf, indexBm25AvgLength(t.docs, t.tokens));
  }
  return score;
}

function extractSortValues(sort: WireSortField[], doc: Doc, score: number | null): WireValue[] {
  return sort.map((s) => {
    if (s.field === "_score") return score === null ? { t: "Null" } : { t: "F64", v: score };
    return getRowField(s.field, doc) ?? { t: "Null" };
  });
}

const NULL_VALUE: WireValue = { t: "Null" };

function compareSortTuples(
  aVals: readonly WireValue[],
  aId: string,
  bVals: readonly WireValue[],
  bId: string,
  sort: readonly WireSortField[],
): number {
  for (let i = 0; i < sort.length; i++) {
    const s = sort[i]!;
    const av = aVals[i] ?? NULL_VALUE;
    const bv = bVals[i] ?? NULL_VALUE;
    const aNull = av.t === "Null";
    const bNull = bv.t === "Null";
    let cmp: number;
    if (aNull && bNull) cmp = 0;
    else if (aNull) cmp = s.nulls === "first" ? -1 : 1;
    else if (bNull) cmp = s.nulls === "first" ? 1 : -1;
    else {
      const raw = compareWireValues(av, bv);
      cmp = s.direction === "asc" ? raw : -raw;
    }
    if (cmp !== 0) return cmp;
  }
  return compareStrings(aId, bId);
}

interface WireQueryOutput {
  hits: Array<{ id: string; score: number | null; doc: Doc }>;
  total: number | null;
  hasNext: boolean;
  nextCursor: WireQueryCursor | null;
}

function executeQueryInternal(
  view: QueryReadView,
  spec: WireQuerySpec,
  limits: QueryLimits,
): [WireQueryOutput, ExecutionStats] {
  validateQuerySpec(spec, limits);
  if (spec.aggregate) {
    throw invalidQuery("use execute_aggregate for queries with an aggregate specification");
  }
  const model = ensureModelExists(view, spec.model);
  const binding = queryBindingHash(spec);
  if (spec.after && (spec.after.model !== spec.model || spec.after.bindingHash !== binding)) {
    throw invalidQuery("query cursor does not match query model/filter/sort binding");
  }
  const plan = planQueryForView(view, spec, limits, false);
  const stats = emptyStats(view);
  const matched = collectMatchingRows(view, plan, spec, model, stats);
  stats.rowsMatched = matched.length;

  const scoreStats = plan.scoring.k === "bm25" ? queryScoreStats(view, spec, model) : null;
  const scores = scoreStats ? indexScores(matched, collectScoreTerms(spec.filter, model), scoreStats) : null;
  let rows: ScoredRow[] = matched.map((doc, i) => {
    const score = scores ? scores[i]! : null;
    return { doc, score, sortValues: extractSortValues(spec.sort, doc, score) };
  });
  const total = spec.includeTotal ? rows.length : null;
  const after = spec.after;
  if (after) {
    rows = rows.filter(
      (r) => compareSortTuples(r.sortValues, r.doc.id, after.sortValues, after.lastId, spec.sort) > 0,
    );
  }
  rows.sort((a, b) => compareSortTuples(a.sortValues, a.doc.id, b.sortValues, b.doc.id, spec.sort));

  const offset = spec.offset ?? 0;
  const afterOffset = rows.slice(offset);
  let page = afterOffset;
  let hasNext = false;
  if (spec.limit !== null && afterOffset.length > spec.limit) {
    page = afterOffset.slice(0, spec.limit);
    hasNext = true;
  }
  const last = page[page.length - 1];
  const nextCursor: WireQueryCursor | null =
    hasNext && last
      ? {
          version: 1,
          model: spec.model,
          bindingHash: binding,
          sortValues: last.sortValues,
          lastId: last.doc.id,
          ...(scoreStats && spec.sort.some((s) => s.field === "_score") ? { scoreStats } : {}),
        }
      : null;
  stats.rowsReturned = page.length;
  return [
    {
      hits: page.map((r) => ({ id: r.doc.id, score: r.score, doc: r.doc })),
      // OrderFirst never reports a total (it is rejected when a total is requested).
      total,
      hasNext,
      nextCursor,
    },
    stats,
  ];
}

function materializeHits(out: WireQueryOutput, spec: WireQuerySpec): QueryResult {
  const result: QueryResult = {
    hits: out.hits.map(({ id, score, doc }) => {
      const fields: Record<string, ReturnType<typeof wireValueToJsValue>> = {};
      if (spec.select) {
        for (const col of spec.select) {
          if (col === "_id") {
            fields._id = id;
          } else {
            const v = doc.scalar(col);
            if (v) fields[col] = wireValueToJsValue(v);
          }
        }
        return score === null ? { id, fields } : { id, score, fields };
      }
      const entries = [...doc.fields().entries()].sort((a, b) => compareStrings(a[0], b[0]));
      for (const [k, v] of entries) fields[k] = wireValueToJsValue(v);
      return score === null ? { id, fields, row: doc.row } : { id, score, fields, row: doc.row };
    }),
    hasNext: out.hasNext,
  };
  if (out.total !== null) result.total = out.total;
  if (out.nextCursor) result.nextCursor = fromWireCursor(out.nextCursor);
  return result;
}

// ----------------------------- aggregation ----------------------------------

type Accumulator =
  | { k: "countAll"; n: number }
  | { k: "count"; n: number }
  | { k: "sum"; sum: number; has: boolean }
  | { k: "avg"; sum: number; n: number }
  | { k: "min"; v: WireValue | null }
  | { k: "max"; v: WireValue | null };

function newAccumulator(kind: string): Accumulator {
  switch (kind) {
    case "countAll":
      return { k: "countAll", n: 0 };
    case "count":
      return { k: "count", n: 0 };
    case "sum":
      return { k: "sum", sum: 0, has: false };
    case "avg":
      return { k: "avg", sum: 0, n: 0 };
    case "min":
      return { k: "min", v: null };
    default:
      return { k: "max", v: null };
  }
}

function pushScalar(acc: Accumulator, v: WireValue): void {
  switch (acc.k) {
    case "countAll":
    case "count":
      acc.n++;
      return;
    case "sum": {
      const n = valueAsF64(v);
      if (n !== null) {
        acc.sum += n;
        acc.has = true;
      }
      return;
    }
    case "avg": {
      const n = valueAsF64(v);
      if (n !== null) {
        acc.sum += n;
        acc.n++;
      }
      return;
    }
    case "min":
      if (acc.v === null || compareWireValues(v, acc.v) < 0) acc.v = v;
      return;
    case "max":
      if (acc.v === null || compareWireValues(v, acc.v) > 0) acc.v = v;
      return;
  }
}

function pushRow(acc: Accumulator, value: WireValue | undefined, expand: boolean): void {
  if (acc.k === "countAll") {
    acc.n++;
    return;
  }
  if (!value || value.t === "Null") return;
  if (expand) {
    for (const e of expandJsonElements(value)) if (e.t !== "Null") pushScalar(acc, e);
  } else {
    pushScalar(acc, value);
  }
}

function finishAccumulator(acc: Accumulator): WireValue {
  switch (acc.k) {
    case "countAll":
    case "count":
      return { t: "I64", v: acc.n };
    case "sum":
      return acc.has ? { t: "F64", v: acc.sum } : NULL_VALUE;
    case "avg":
      return acc.n > 0 ? { t: "F64", v: acc.sum / acc.n } : NULL_VALUE;
    case "min":
    case "max":
      return acc.v ?? NULL_VALUE;
  }
}

/** `serde_json::Value::to_string` (object keys sorted: no `preserve_order`). */
function serdeJsonValue(j: unknown): string {
  if (j === null) return "null";
  if (typeof j === "boolean") return j ? "true" : "false";
  if (typeof j === "number") {
    if (Number.isInteger(j) && Math.abs(j) < 2 ** 64) return BigInt(j).toString();
    return JSON.stringify(j);
  }
  if (typeof j === "string") return JSON.stringify(j);
  if (Array.isArray(j)) return `[${j.map(serdeJsonValue).join(",")}]`;
  const obj = j as Record<string, unknown>;
  const keys = Object.keys(obj).sort(compareStrings);
  return `{${keys.map((k) => `${JSON.stringify(k)}:${serdeJsonValue(obj[k])}`).join(",")}}`;
}

function jsonToValue(j: unknown): WireValue {
  if (j === null) return NULL_VALUE;
  if (typeof j === "boolean") return { t: "Bool", v: j };
  if (typeof j === "number") {
    return Number.isInteger(j) && Math.abs(j) < I64_LIMIT ? { t: "I64", v: j } : { t: "F64", v: j };
  }
  if (typeof j === "string") return { t: "String", v: j };
  return { t: "Json", v: serdeJsonValue(j) };
}

function expandJsonElements(v: WireValue): WireValue[] {
  if (v.t === "Json") {
    try {
      const parsed = JSON.parse(v.v) as unknown;
      if (Array.isArray(parsed)) return parsed.map(jsonToValue);
    } catch {
      // fall through
    }
  }
  return [v];
}

function cartesian(perKey: WireValue[][]): WireValue[][] {
  let acc: WireValue[][] = [[]];
  for (const vals of perKey) {
    if (vals.length === 0) return [];
    const next: WireValue[][] = [];
    for (const prefix of acc) for (const v of vals) next.push([...prefix, v]);
    acc = next;
  }
  return acc;
}

function compareKeyVectors(a: string[], b: string[]): number {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    const c = compareStrings(a[i]!, b[i]!);
    if (c !== 0) return c;
  }
  return a.length - b.length;
}

function foldAggregate(
  docs: Doc[],
  agg: WireAggregateSpec,
  limits: QueryLimits,
): AggregateResult {
  const groups = new Map<string, { canonical: string[]; keys: WireValue[]; accs: Accumulator[] }>();
  for (const doc of docs) {
    const perKey: WireValue[][] = agg.groups.map((g) => {
      const raw = getRowField(g.field, doc);
      switch (g.form) {
        case "value":
          return [raw ?? NULL_VALUE];
        case "expand":
          return !raw || raw.t === "Null" ? [] : expandJsonElements(raw);
        case "bucket": {
          const ms = raw ? valueAsTimestampMs(raw) : null;
          return ms === null
            ? [NULL_VALUE]
            : [{ t: "String", v: formatIso8601UtcMs(dateTruncUtcMs(ms, g.bucket)) }];
        }
      }
    });
    for (const tuple of cartesian(perKey)) {
      const canonical = tuple.map((v) => encodeCanonicalValue(v) ?? "0:null");
      const mapKey = canonical.join("\u0000\u0001");
      let entry = groups.get(mapKey);
      if (!entry) {
        if (groups.size >= limits.maxAggregateGroups) {
          throw limitExceeded(
            `aggregate group count exceeds max_aggregate_groups (${limits.maxAggregateGroups})`,
          );
        }
        entry = { canonical, keys: tuple, accs: agg.measures.map((m) => newAccumulator(m.kind)) };
        groups.set(mapKey, entry);
      }
      agg.measures.forEach((m, i) => {
        const fv = m.field !== null ? getRowField(m.field, doc) : undefined;
        pushRow(entry!.accs[i]!, fv, m.elements);
      });
    }
  }

  const ordered = [...groups.values()].sort((a, b) => compareKeyVectors(a.canonical, b.canonical));
  let rows: Array<Map<string, WireValue>> = [];
  for (const g of ordered) {
    const cols = new Map<string, WireValue>();
    agg.groups.forEach((gk, i) => cols.set(gk.name, g.keys[i]!));
    agg.measures.forEach((m, i) => cols.set(m.name, finishAccumulator(g.accs[i]!)));
    if (agg.having && !evalHaving(agg.having, cols)) continue;
    rows.push(cols);
  }
  if (agg.orderBy.length > 0) {
    rows = rows.sort((a, b) => {
      for (const s of agg.orderBy) {
        const av = a.get(s.field) ?? NULL_VALUE;
        const bv = b.get(s.field) ?? NULL_VALUE;
        const aNull = av.t === "Null";
        const bNull = bv.t === "Null";
        let cmp: number;
        if (aNull && bNull) cmp = 0;
        else if (aNull) cmp = s.nulls === "first" ? -1 : 1;
        else if (bNull) cmp = s.nulls === "first" ? 1 : -1;
        else {
          const raw = compareWireValues(av, bv);
          cmp = s.direction === "asc" ? raw : -raw;
        }
        if (cmp !== 0) return cmp;
      }
      for (const g of agg.groups) {
        const cmp = compareWireValues(a.get(g.name) ?? NULL_VALUE, b.get(g.name) ?? NULL_VALUE);
        if (cmp !== 0) return cmp;
      }
      return 0;
    });
  }
  const totalGroups = rows.length;
  const pageLimit = agg.limit ?? limits.defaultAggregatePageGroups;
  const hasNext = rows.length > pageLimit;
  return {
    groups: rows.slice(0, pageLimit).map((cols) => {
      const columns: Record<string, ReturnType<typeof wireValueToJsValue>> = {};
      const entries = [...cols.entries()].sort((a, b) => compareStrings(a[0], b[0]));
      for (const [k, v] of entries) columns[k] = wireValueToJsValue(v);
      return { columns };
    }),
    totalGroups,
    hasNext,
  };
}

function executeAggregateInternal(
  view: QueryReadView,
  spec: WireQuerySpec,
  limits: QueryLimits,
): [AggregateResult, ExecutionStats] {
  validateQuerySpec(spec, limits);
  const model = ensureModelExists(view, spec.model);
  if (!spec.aggregate) throw invalidQuery("aggregate specification is required");
  const plan = planQuery(spec, view.schema, limits, false);
  const stats = emptyStats(view);
  const matched = collectMatchingRows(view, plan, spec, model, stats);
  stats.rowsMatched = matched.length;
  const result = foldAggregate(matched, spec.aggregate, limits);
  stats.rowsReturned = result.groups.length;
  return [result, stats];
}

// =============================================================================
// Public entry points
// =============================================================================

const asWire = (spec: QuerySpec): WireQuerySpec => toWireQuerySpec(spec);

export function executeQuery(
  view: QueryReadView,
  spec: QuerySpec,
  limits: QueryLimits = DEFAULT_QUERY_LIMITS,
): QueryResult {
  const wire = asWire(spec);
  const [out] = executeQueryInternal(view, wire, limits);
  return materializeHits(out, wire);
}

export function executeCount(
  view: QueryReadView,
  spec: QuerySpec,
  limits: QueryLimits = DEFAULT_QUERY_LIMITS,
): number {
  const wire = asWire(spec);
  validateQuerySpec(wire, limits);
  const model = ensureModelExists(view, wire.model);
  const plan = planQuery(wire, view.schema, limits, true);
  return collectMatchingRows(view, plan, wire, model, emptyStats(view)).length;
}

export function executeAggregate(
  view: QueryReadView,
  spec: QuerySpec,
  limits: QueryLimits = DEFAULT_QUERY_LIMITS,
): AggregateResult {
  return executeAggregateInternal(view, asWire(spec), limits)[0];
}

/** The TypeScript planner's plan of `spec` (with execution stats when
 * `analyze`). */
export function explainPlan(
  view: QueryReadView,
  spec: QuerySpec,
  opts: { analyze?: boolean; countOnly?: boolean } = {},
  limits: QueryLimits = DEFAULT_QUERY_LIMITS,
): PlannerExplainReport {
  const wire = asWire(spec);
  const analyze = opts.analyze ?? false;
  const countOnly = opts.countOnly ?? false;
  validateQuerySpec(wire, limits);
  const model = ensureModelExists(view, wire.model);
  const plan = planQueryForView(view, wire, limits, countOnly);
  let actual: ExecutionStats | undefined;
  if (analyze) {
    if (countOnly) {
      const stats = emptyStats(view);
      stats.rowsMatched = collectMatchingRows(view, plan, wire, model, stats).length;
      stats.rowsReturned = 1;
      actual = stats;
    } else if (wire.aggregate) {
      actual = executeAggregateInternal(view, wire, limits)[1];
    } else {
      actual = executeQueryInternal(view, wire, limits)[1];
    }
  }
  const report: PlannerExplainReport = {
    analyzed: analyze,
    model: plan.model,
    logicalPlan: plan.logicalDescription,
    normalizedPlan: plan.normalizedDescription,
    selectedPlan: describePhysicalPlan(plan),
    planner: plan.stats,
    operators: plan.operators,
  };
  if (actual) report.actual = actual;
  report.text = formatPlannerExplainText(report);
  return report;
}

/** `spec`'s plan in the shared {@link ExplainReport} shape (the Rust
 * `IndexExplain`), filled from the TypeScript planner: no I/O (rows are in
 * memory), every candidate examined counts as a fetched row. */
export function explainQuery(
  view: QueryReadView,
  spec: QuerySpec,
  opts: { analyze?: boolean; countOnly?: boolean } = {},
  limits: QueryLimits = DEFAULT_QUERY_LIMITS,
): ExplainReport {
  const plan = explainPlan(view, spec, opts, limits);
  const actual = plan.actual;
  const report: ExplainReport = {
    model: plan.model,
    filter: plan.normalizedPlan,
    residuals: [],
    needsUniverse: false,
    scoreTerms: [],
    selection: plan.selectedPlan,
    done: plan.analyzed,
    io: emptyExplainIo(),
    counts: {
      sureDocs: 0,
      maybeDocs: 0,
      docsResolved: 0,
      rowsFetched: actual?.candidatesExamined ?? 0,
      tailRows: 0,
      rowsMatched: actual?.rowsMatched ?? 0,
      rowsReturned: actual?.rowsReturned ?? 0,
    },
  };
  report.text = formatExplainText(report);
  return report;
}
