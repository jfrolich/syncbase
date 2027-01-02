/**
 * Declarative query / aggregate / explain contract mirroring the engine's
 * (`blood/core/query_{ast,json,result}.blood`, `explain.blood`) 1:1.
 *
 * Two shapes exist for every type that carries a scalar value:
 *
 * - The public shape (`QuerySpec`, `FilterExpr`, `QueryResult`, ...) uses
 *   natural JS values (`string | number | boolean | null | Uint8Array | object`).
 * - The wire shape (`WireQuerySpec`, `WireFilterExpr`, `WireQueryResult`, ...)
 *   uses the engine's adjacently tagged `Value` JSON (`{ t: "I64", v: 5 }`),
 *   exactly what `@syncbase/wasm` produces and accepts.
 *
 * `toWireQuerySpec` / `fromWireQueryResult` / `fromWireAggregateResult` /
 * `fromWireExplainReport` convert between the two.
 */

import type { RowState, ScalarValue, SchemaDescriptor } from "./types.ts";
import { type RustRowStateJson, rustJsonToRowState } from "./engine-binding.ts";

// =============================================================================
// Scalar values
// =============================================================================

/** Natural JS scalar accepted in filters and returned in hits / aggregate columns. */
export type QueryValue = ScalarValue;

/** The engine's `Value` JSON: the type in `t`, the content in `v`. */
export type WireValue =
  | { t: "Null" }
  | { t: "Bool"; v: boolean }
  | { t: "I64"; v: number }
  | { t: "F64"; v: number }
  | { t: "String"; v: string }
  | { t: "Bytes"; v: number[] }
  | { t: "Json"; v: string };

const I64_LIMIT = 9223372036854775808; // 2^63

/**
 * Encode a JS value as an engine `Value`: safe integers become `I64`, other finite
 * numbers `F64` (the engine's `compare_values` and ordered index keys treat equal
 * `I64` / `F64` numbers as equal), `bigint` becomes `I64`, `Uint8Array`
 * becomes `Bytes`, and objects / arrays become `Json` strings.
 */
export function jsValueToWireValue(value: unknown): WireValue {
  if (value === null || value === undefined) return { t: "Null" };
  switch (typeof value) {
    case "boolean":
      return { t: "Bool", v: value };
    case "number":
      if (!Number.isFinite(value)) {
        throw new Error("invalid query: query numeric value must be finite");
      }
      return Number.isSafeInteger(value) ? { t: "I64", v: value } : { t: "F64", v: value };
    case "bigint":
      if (value < -(2n ** 63n) || value >= 2n ** 63n) {
        throw new Error("invalid query: bigint value is outside the i64 range");
      }
      return { t: "I64", v: Number(value) };
    case "string":
      return { t: "String", v: value };
    default:
      if (value instanceof Uint8Array) return { t: "Bytes", v: Array.from(value) };
      return { t: "Json", v: JSON.stringify(value) };
  }
}

/**
 * Encode a stored row scalar exactly as `scalarToRustValue` writes it into
 * the engine (integers become `I64`, so aggregate group keys match).
 */
export function rowScalarToWireValue(value: unknown): WireValue {
  if (typeof value === "number") {
    if (Number.isInteger(value) && Math.abs(value) < I64_LIMIT) return { t: "I64", v: value };
    return { t: "F64", v: value };
  }
  if (value === null || value === undefined) return { t: "Null" };
  if (typeof value === "boolean") return { t: "Bool", v: value };
  if (typeof value === "string") return { t: "String", v: value };
  if (value instanceof Uint8Array) return { t: "Bytes", v: Array.from(value) };
  return { t: "Json", v: JSON.stringify(value) };
}

/** Decode an engine `Value` into a natural JS value (`Json` is parsed). */
export function wireValueToJsValue(value: WireValue): QueryValue {
  switch (value.t) {
    case "Null":
      return null;
    case "Bool":
    case "I64":
    case "F64":
    case "String":
      return value.v;
    case "Bytes":
      return new Uint8Array(value.v);
    case "Json":
      try {
        return JSON.parse(value.v) as QueryValue;
      } catch {
        return value.v;
      }
  }
}

// =============================================================================
// Query AST (public, JS-valued)
// =============================================================================

export type SortDirection = "asc" | "desc";
export type NullsOrder = "first" | "last";

export interface QueryLimits {
  maxDepth: number;
  maxClauses: number;
  maxMembershipValues: number;
  maxSortFields: number;
  maxLimit: number;
  maxAggregateKeys: number;
  maxAggregateMeasures: number;
  maxAggregateGroups: number;
  defaultAggregatePageGroups: number;
  maxRewriteIterations: number;
  maxRewriteWork: number;
}

/** The defaults of the engine's `QueryLimits`. */
export const DEFAULT_QUERY_LIMITS: Readonly<QueryLimits> = Object.freeze({
  maxDepth: 32,
  maxClauses: 1024,
  maxMembershipValues: 1024,
  maxSortFields: 16,
  maxLimit: 100_000,
  maxAggregateKeys: 8,
  maxAggregateMeasures: 16,
  maxAggregateGroups: 100_000,
  defaultAggregatePageGroups: 1_000,
  maxRewriteIterations: 8,
  maxRewriteWork: 65_536,
});

/** Composable boolean and scalar filter AST (`FilterExpr`, `tag = "type"`). */
export type FilterExpr =
  | { type: "all" }
  | { type: "eq"; field: string; value: QueryValue }
  | { type: "ne"; field: string; value: QueryValue }
  | { type: "in"; field: string; values: readonly QueryValue[] }
  | { type: "notIn"; field: string; values: readonly QueryValue[] }
  | {
      type: "range";
      field: string;
      gt?: QueryValue;
      gte?: QueryValue;
      lt?: QueryValue;
      lte?: QueryValue;
    }
  | { type: "exists"; field: string }
  | { type: "prefix"; field: string; prefix: string }
  /**
   * Token search on a `fullText` field, substring search otherwise; `field` omitted searches every
   * string / JSON field. `prefix` (search as you type, full-text fields): the word the query ends
   * in also matches every word it starts, so `segment c` finds "segment cache".
   */
  | { type: "text"; field?: string | null; query: string; prefix?: boolean }
  | { type: "and"; clauses: readonly FilterExpr[] }
  | { type: "or"; clauses: readonly FilterExpr[] }
  | { type: "not"; clause: FilterExpr };

/** Sort clause; `_id` and `_score` (BM25) are virtual fields. */
export interface SortField {
  field: string;
  direction?: SortDirection;
  nulls?: NullsOrder;
}

/** Keyset cursor bound to `(model, filter, sort)` via an FNV-1a `bindingHash`. */
/**
 * BM25 statistics a `_score` page was scored with (the engine's `ScoreStats`), so
 * later pages score identically: per scored full-text field its live
 * documents and summed length, per field and token its document frequency.
 */
export interface ScoreStats {
  fields: Record<string, { docs: number; tokens: number }>;
  df: Record<string, Record<string, number>>;
}

export interface QueryCursor {
  version: number;
  model: string;
  bindingHash: string;
  sortValues: QueryValue[];
  lastId: string;
  /** Present on cursors of `_score` pages. */
  scoreStats?: ScoreStats;
  /** A `_score` page merged across partitions: each partition's statistics, by partition id. */
  partitionScoreStats?: Record<string, ScoreStats>;
}

export type TimeBucket = "hour" | "day" | "week" | "month";

export type GroupForm =
  | { form: "value" }
  | { form: "expand" }
  | { form: "bucket"; bucket: TimeBucket };

/** Group key; `form` is flattened into the key, exactly as in the engine's JSON. */
export type GroupKey = { name: string; field: string } & GroupForm;

export type MeasureKind = "countAll" | "count" | "sum" | "avg" | "min" | "max";

export interface MeasureSpec {
  name: string;
  kind: MeasureKind;
  /** Source field (omit for `countAll`). */
  field?: string | null;
  /** Expand JSON array elements (`count`, `sum`, `avg` only). */
  elements?: boolean;
}

export interface AggregateSpec {
  groups?: readonly GroupKey[];
  measures: readonly MeasureSpec[];
  /** Filter over output columns (group names and measure names). */
  having?: FilterExpr | null;
  orderBy?: readonly SortField[];
  limit?: number | null;
}

export interface QuerySpec {
  model: string;
  distinctBy?: string;
  filter?: FilterExpr | null;
  sort?: readonly SortField[];
  limit?: number | null;
  offset?: number | null;
  after?: QueryCursor | null;
  includeTotal?: boolean;
  /** Scalar field projection (`_id` allowed); omit for the full row. */
  select?: readonly string[] | null;
  aggregate?: AggregateSpec | null;
}

// =============================================================================
// Results (public, JS-valued)
// =============================================================================

export interface QueryHit {
  id: string;
  /** BM25 score, present whenever the filter has a `text` clause. */
  score?: number;
  fields: Record<string, QueryValue>;
  /** Full row when `select` was omitted. */
  row?: RowState;
}

export interface QueryResult {
  hits: QueryHit[];
  total?: number;
  hasNext: boolean;
  nextCursor?: QueryCursor;
}

export interface AggregateRow {
  columns: Record<string, QueryValue>;
}

export interface AggregateResult {
  groups: AggregateRow[];
  totalGroups: number;
  hasNext: boolean;
}

/** I/O an execution requested (the engine's `IoStats`; zero for in-memory engines). */
export interface ExplainIo {
  rounds: number;
  requests: number;
  bytes: number;
  objects: number;
  indexFooters: number;
  indexFooterBytes: number;
  indexBlocks: number;
  indexBlockBytes: number;
  segmentFooters: number;
  segmentFooterBytes: number;
  dataBlocks: number;
  dataBlockBytes: number;
  footerCacheHits: number;
  blockCacheHits: number;
}

/** What an execution did with documents and rows (the engine's `ExecCounts`). */
export interface ExplainCounts {
  sureDocs: number;
  maybeDocs: number;
  docsResolved: number;
  rowsFetched: number;
  tailRows: number;
  rowsMatched: number;
  rowsReturned: number;
}

/**
 * Plan and cost of a query: the engine's `IndexExplain`
 * (RFC 0003 section 9).
 */
export interface ExplainReport {
  model: string;
  /** The lowered filter: exact lists, superset lists, ranges, residuals. */
  filter: string;
  /** Predicates the index cannot answer; their candidates are row-checked. */
  residuals: string[];
  needsUniverse: boolean;
  /** `field:token` of every scoring term. */
  scoreTerms: string[];
  selection: string;
  /** Analyzed (the execution ran) rather than dry. */
  done: boolean;
  io: ExplainIo;
  counts: ExplainCounts;
  /** Rendered by the engine's `IndexExplain.format_text`. */
  text?: string;
}

// =============================================================================
// Wire shapes (the engine's exact JSON)
// =============================================================================

export type WireFilterExpr =
  | { type: "all" }
  | { type: "eq"; field: string; value: WireValue }
  | { type: "ne"; field: string; value: WireValue }
  | { type: "in"; field: string; values: WireValue[] }
  | { type: "notIn"; field: string; values: WireValue[] }
  | {
      type: "range";
      field: string;
      gt: WireValue | null;
      gte: WireValue | null;
      lt: WireValue | null;
      lte: WireValue | null;
    }
  | { type: "exists"; field: string }
  | { type: "prefix"; field: string; prefix: string }
  | { type: "text"; field: string | null; query: string; prefix?: boolean }
  | { type: "and"; clauses: WireFilterExpr[] }
  | { type: "or"; clauses: WireFilterExpr[] }
  | { type: "not"; clause: WireFilterExpr };

export interface WireSortField {
  field: string;
  direction: SortDirection;
  nulls: NullsOrder;
}

export interface WireQueryCursor {
  version: number;
  model: string;
  bindingHash: string;
  sortValues: WireValue[];
  lastId: string;
  scoreStats?: ScoreStats;
  partitionScoreStats?: Record<string, ScoreStats>;
}

export type WireGroupKey = { name: string; field: string } & GroupForm;

export interface WireMeasureSpec {
  name: string;
  kind: MeasureKind;
  field: string | null;
  elements: boolean;
}

export interface WireAggregateSpec {
  groups: WireGroupKey[];
  measures: WireMeasureSpec[];
  having: WireFilterExpr | null;
  orderBy: WireSortField[];
  limit: number | null;
}

export interface WireQuerySpec {
  model: string;
  distinctBy?: string;
  filter: WireFilterExpr | null;
  sort: WireSortField[];
  limit: number | null;
  offset: number | null;
  after: WireQueryCursor | null;
  includeTotal: boolean;
  select: string[] | null;
  aggregate: WireAggregateSpec | null;
}

export interface WireQueryHit {
  id: string;
  score?: number;
  fields: Record<string, WireValue>;
  row?: RustRowStateJson;
}

export interface WireQueryResult {
  hits: WireQueryHit[];
  total?: number;
  hasNext: boolean;
  nextCursor?: WireQueryCursor;
}

export interface WireAggregateResult {
  groups: Array<{ columns: Record<string, WireValue> }>;
  totalGroups: number;
  hasNext: boolean;
}

// =============================================================================
// Conversions
// =============================================================================

export function toWireFilter(filter: FilterExpr): WireFilterExpr {
  switch (filter.type) {
    case "all":
      return { type: "all" };
    case "eq":
    case "ne":
      return { type: filter.type, field: filter.field, value: jsValueToWireValue(filter.value) };
    case "in":
    case "notIn":
      return {
        type: filter.type,
        field: filter.field,
        values: filter.values.map(jsValueToWireValue),
      };
    case "range": {
      const bound = (v: QueryValue | undefined) => (v === undefined ? null : jsValueToWireValue(v));
      return {
        type: "range",
        field: filter.field,
        gt: bound(filter.gt),
        gte: bound(filter.gte),
        lt: bound(filter.lt),
        lte: bound(filter.lte),
      };
    }
    case "exists":
      return { type: "exists", field: filter.field };
    case "prefix":
      return { type: "prefix", field: filter.field, prefix: filter.prefix };
    case "text":
      return { type: "text", field: filter.field ?? null, query: filter.query, ...(filter.prefix ? { prefix: true } : {}) };
    case "and":
    case "or":
      return { type: filter.type, clauses: filter.clauses.map(toWireFilter) };
    case "not":
      return { type: "not", clause: toWireFilter(filter.clause) };
    default:
      throw new Error(`invalid query: unknown filter type ${JSON.stringify((filter as { type: unknown }).type)}`);
  }
}

export function fromWireFilter(filter: WireFilterExpr): FilterExpr {
  switch (filter.type) {
    case "all":
      return { type: "all" };
    case "eq":
    case "ne":
      return { type: filter.type, field: filter.field, value: wireValueToJsValue(filter.value) };
    case "in":
    case "notIn":
      return { type: filter.type, field: filter.field, values: filter.values.map(wireValueToJsValue) };
    case "range": {
      const out: Extract<FilterExpr, { type: "range" }> = { type: "range", field: filter.field };
      if (filter.gt) out.gt = wireValueToJsValue(filter.gt);
      if (filter.gte) out.gte = wireValueToJsValue(filter.gte);
      if (filter.lt) out.lt = wireValueToJsValue(filter.lt);
      if (filter.lte) out.lte = wireValueToJsValue(filter.lte);
      return out;
    }
    case "exists":
      return { type: "exists", field: filter.field };
    case "prefix":
      return { type: "prefix", field: filter.field, prefix: filter.prefix };
    case "text":
      return {
        type: "text",
        ...(filter.field === null ? {} : { field: filter.field }),
        query: filter.query,
        ...(filter.prefix ? { prefix: true } : {}),
      };
    case "and":
    case "or":
      return { type: filter.type, clauses: filter.clauses.map(fromWireFilter) };
    case "not":
      return { type: "not", clause: fromWireFilter(filter.clause) };
  }
}

export function toWireSortField(sort: SortField): WireSortField {
  return { field: sort.field, direction: sort.direction ?? "asc", nulls: sort.nulls ?? "last" };
}

export function toWireCursor(cursor: QueryCursor): WireQueryCursor {
  return {
    version: cursor.version,
    model: cursor.model,
    bindingHash: cursor.bindingHash,
    sortValues: cursor.sortValues.map(jsValueToWireValue),
    lastId: cursor.lastId,
    ...(cursor.scoreStats ? { scoreStats: cursor.scoreStats } : {}),
    ...(cursor.partitionScoreStats ? { partitionScoreStats: cursor.partitionScoreStats } : {}),
  };
}

export function fromWireCursor(cursor: WireQueryCursor): QueryCursor {
  return {
    version: cursor.version,
    model: cursor.model,
    bindingHash: cursor.bindingHash,
    sortValues: cursor.sortValues.map(wireValueToJsValue),
    lastId: cursor.lastId,
    ...(cursor.scoreStats ? { scoreStats: cursor.scoreStats } : {}),
    ...(cursor.partitionScoreStats ? { partitionScoreStats: cursor.partitionScoreStats } : {}),
  };
}

function toWireGroupKey(g: GroupKey): WireGroupKey {
  switch (g.form) {
    case "value":
    case "expand":
      return { name: g.name, field: g.field, form: g.form };
    case "bucket":
      return { name: g.name, field: g.field, form: "bucket", bucket: g.bucket };
    default:
      throw new Error(`invalid query: unknown group form ${JSON.stringify((g as { form: unknown }).form)}`);
  }
}

export function toWireAggregateSpec(agg: AggregateSpec): WireAggregateSpec {
  return {
    groups: (agg.groups ?? []).map(toWireGroupKey),
    measures: agg.measures.map((m) => ({
      name: m.name,
      kind: m.kind,
      field: m.field ?? null,
      elements: m.elements ?? false,
    })),
    having: agg.having ? toWireFilter(agg.having) : null,
    orderBy: (agg.orderBy ?? []).map(toWireSortField),
    limit: agg.limit ?? null,
  };
}

/** Fill every default, so that we and the engine hash and validate the same spec. */
export function toWireQuerySpec(spec: QuerySpec): WireQuerySpec {
  return {
    model: spec.model,
    ...(spec.distinctBy !== undefined && { distinctBy: spec.distinctBy }),
    filter: spec.filter ? toWireFilter(spec.filter) : null,
    sort: (spec.sort ?? []).map(toWireSortField),
    limit: spec.limit ?? null,
    offset: spec.offset ?? null,
    after: spec.after ? toWireCursor(spec.after) : null,
    includeTotal: spec.includeTotal ?? false,
    select: spec.select ? [...spec.select] : null,
    aggregate: spec.aggregate ? toWireAggregateSpec(spec.aggregate) : null,
  };
}

export function fromWireQueryHit(hit: WireQueryHit): QueryHit {
  const fields: Record<string, QueryValue> = {};
  for (const [k, v] of Object.entries(hit.fields)) fields[k] = wireValueToJsValue(v);
  const out: QueryHit = { id: hit.id, fields };
  if (hit.score !== undefined && hit.score !== null) out.score = hit.score;
  if (hit.row) out.row = rustJsonToRowState(hit.row);
  return out;
}

export function fromWireQueryResult(result: WireQueryResult): QueryResult {
  const out: QueryResult = { hits: result.hits.map(fromWireQueryHit), hasNext: result.hasNext };
  if (result.total !== undefined && result.total !== null) out.total = result.total;
  if (result.nextCursor) out.nextCursor = fromWireCursor(result.nextCursor);
  return out;
}

export function fromWireAggregateResult(result: WireAggregateResult): AggregateResult {
  return {
    groups: result.groups.map((g) => {
      const columns: Record<string, QueryValue> = {};
      for (const [k, v] of Object.entries(g.columns)) columns[k] = wireValueToJsValue(v);
      return { columns };
    }),
    totalGroups: result.totalGroups,
    hasNext: result.hasNext,
  };
}

/** A WASM `IndexExplain` JSON (already in its wire shape). */
export function fromWireExplainReport(report: ExplainReport): ExplainReport {
  return report;
}

// =============================================================================
// serde_json-compatible serialization + binding hash
// =============================================================================

/** Shortest round-trip decimal digits and exponent of a finite, non-zero `|n|`. */
function shortestDigits(n: number): { digits: string; exp: number } {
  const [mant, e] = Math.abs(n).toExponential().split("e");
  return { digits: mant!.replace(".", ""), exp: Number(e) };
}

/** `ryu::Buffer::format_finite`, as used by `serde_json` for `f64`. */
export function formatF64Ryu(n: number): string {
  if (n === 0) return Object.is(n, -0) ? "-0.0" : "0.0";
  const sign = n < 0 ? "-" : "";
  const { digits, exp } = shortestDigits(n);
  const length = digits.length;
  const kk = exp + 1;
  const k = kk - length;
  let body: string;
  if (k >= 0 && kk <= 16) {
    body = `${digits}${"0".repeat(k)}.0`;
  } else if (kk > 0 && kk <= 16) {
    body = `${digits.slice(0, kk)}.${digits.slice(kk)}`;
  } else if (kk > -5 && kk <= 0) {
    body = `0.${"0".repeat(-kk)}${digits}`;
  } else if (length === 1) {
    body = `${digits}e${kk - 1}`;
  } else {
    body = `${digits[0]}.${digits.slice(1)}e${kk - 1}`;
  }
  return sign + body;
}

/** Rust `{:?}` for `f64`. */
export function formatF64Debug(n: number): string {
  if (Number.isNaN(n)) return "NaN";
  if (!Number.isFinite(n)) return n > 0 ? "inf" : "-inf";
  if (n === 0) return Object.is(n, -0) ? "-0.0" : "0.0";
  const abs = Math.abs(n);
  const sign = n < 0 ? "-" : "";
  const { digits, exp } = shortestDigits(n);
  if (abs < 1e-4 || abs >= 1e16) {
    const mant = digits.length === 1 ? digits : `${digits[0]}.${digits.slice(1)}`;
    return `${sign}${mant}e${exp}`;
  }
  return sign + decimalFromDigits(digits, exp, true);
}

/** Rust `Display` for `f64` (never exponential). */
export function formatF64Display(n: number): string {
  if (Number.isNaN(n)) return "NaN";
  if (!Number.isFinite(n)) return n > 0 ? "inf" : "-inf";
  if (n === 0) return Object.is(n, -0) ? "-0" : "0";
  const sign = n < 0 ? "-" : "";
  const { digits, exp } = shortestDigits(n);
  return sign + decimalFromDigits(digits, exp, false);
}

function decimalFromDigits(digits: string, exp: number, forceFraction: boolean): string {
  const kk = exp + 1;
  if (kk <= 0) return `0.${"0".repeat(-kk)}${digits}`;
  if (kk >= digits.length) {
    return `${digits}${"0".repeat(kk - digits.length)}${forceFraction ? ".0" : ""}`;
  }
  return `${digits.slice(0, kk)}.${digits.slice(kk)}`;
}

function serdeValue(v: WireValue): string {
  switch (v.t) {
    case "Null":
      return '{"t":"Null"}';
    case "Bool":
      return `{"t":"Bool","v":${v.v ? "true" : "false"}}`;
    case "I64":
      return `{"t":"I64","v":${Number.isSafeInteger(v.v) ? String(v.v) : BigInt(v.v).toString()}}`;
    case "F64":
      return `{"t":"F64","v":${Number.isFinite(v.v) ? formatF64Ryu(v.v) : "null"}}`;
    case "String":
      return `{"t":"String","v":${JSON.stringify(v.v)}}`;
    case "Bytes":
      return `{"t":"Bytes","v":[${v.v.join(",")}]}`;
    case "Json":
      return `{"t":"Json","v":${JSON.stringify(v.v)}}`;
  }
}

function serdeOptValue(v: WireValue | null): string {
  return v === null ? "null" : serdeValue(v);
}

/** Byte-identical to the engine's JSON of a `FilterExpr`. */
export function serdeFilterJson(f: WireFilterExpr): string {
  const field = (name: string) => `"field":${JSON.stringify(name)}`;
  switch (f.type) {
    case "all":
      return '{"type":"all"}';
    case "eq":
    case "ne":
      return `{"type":"${f.type}",${field(f.field)},"value":${serdeValue(f.value)}}`;
    case "in":
    case "notIn":
      return `{"type":"${f.type}",${field(f.field)},"values":[${f.values.map(serdeValue).join(",")}]}`;
    case "range":
      return `{"type":"range",${field(f.field)},"gt":${serdeOptValue(f.gt)},"gte":${serdeOptValue(f.gte)},"lt":${serdeOptValue(f.lt)},"lte":${serdeOptValue(f.lte)}}`;
    case "exists":
      return `{"type":"exists",${field(f.field)}}`;
    case "prefix":
      return `{"type":"prefix",${field(f.field)},"prefix":${JSON.stringify(f.prefix)}}`;
    case "text":
      return `{"type":"text","field":${f.field === null ? "null" : JSON.stringify(f.field)},"query":${JSON.stringify(f.query)}${f.prefix ? ',"prefix":true' : ""}}`;
    case "and":
    case "or":
      return `{"type":"${f.type}","clauses":[${f.clauses.map(serdeFilterJson).join(",")}]}`;
    case "not":
      return `{"type":"not","clause":${serdeFilterJson(f.clause)}}`;
  }
}

function serdeSortJson(s: WireSortField): string {
  return `{"field":${JSON.stringify(s.field)},"direction":"${s.direction}","nulls":"${s.nulls}"}`;
}

const utf8 = new TextEncoder();

/** A composite index's key value (`store.load(Model, index, key)`): its parts joined by `\x1f`, as the engine's schema writes them. */
export function encodeCompositeIndexKey(parts: readonly (string | number | boolean)[]): string {
  return parts.map((p) => String(p)).join("\x1f");
}

/** The field values the key `keyValue` of index `indexName` stands for: one, or one per field of a composite index. */
export function indexKeyFields(
  schema: SchemaDescriptor,
  model: string,
  indexName: string,
  keyValue: string,
): Array<[field: string, value: string | number | boolean]> {
  const m = schema.models[model];
  const fields = m?.indexes?.find((i) => i.name === indexName && i.fields.length > 0)?.fields ?? [indexName];
  const parts = fields.length > 1 ? keyValue.split("\x1f") : [keyValue];
  return fields.map((field, i) => {
    const raw = parts[i] ?? "";
    const type = m?.fields.find((f) => f.name === field)?.fieldType;
    if (type === "number") {
      const n = Number(raw);
      return [field, raw.trim() !== "" && Number.isFinite(n) ? n : raw];
    }
    return [field, type === "boolean" ? raw === "1" || raw === "true" : raw];
  });
}

/**
 * The engine's `query_binding_hash`: 64-bit FNV-1a over
 * `model | json(filter) | json(sort)` as 16 lowercase hex chars.
 */
export function queryBindingHash(spec: WireQuerySpec): string {
  const filterJson = spec.filter ? serdeFilterJson(spec.filter) : "null";
  const sortJson = `[${spec.sort.map(serdeSortJson).join(",")}]`;
  const suffix = spec.distinctBy === undefined ? "" : `|distinct:${spec.distinctBy}`;
  const bytes = utf8.encode(`${spec.model}|${filterJson}|${sortJson}${suffix}`);
  const MASK = 0xffffffffffffffffn;
  let hash = 0xcbf29ce484222325n;
  for (let i = 0; i < bytes.length; i++) {
    hash ^= BigInt(bytes[i]!);
    hash = (hash * 0x100000001b3n) & MASK;
  }
  return hash.toString(16).padStart(16, "0");
}
