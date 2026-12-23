/**
 * What a query must answer, by reading every row: written from the documentation of the query
 * AST and not from either engine, so that an error they share can show.
 */
export { aggregate, bytewise, canonical, compare, type Field, matches, type Model, ordered, type Row, type Scalar, tagged, visible };

type Field = { name: string; type: string; indexed: boolean; text: boolean };
type Model = { name: string; fields: Field[]; indexes: { name: string; fields: string[] }[] };
type Scalar = null | boolean | bigint | number | string | Uint8Array | { json: string };
/** `fields` has no CRDTs, `crdt` is the sequence of the one there is; `hidden` rows are deleted or incomplete. */
type Row = { seq: number; deleted?: boolean; incomplete?: boolean; groups: string[]; fields: Record<string, Scalar>; crdt?: number };
type Any = any; // a filter or a specification, as its JSON

/** The order of UTF-8, which is that of code points. */
const bytewise = (a: string, b: string) => Buffer.compare(Buffer.from(a), Buffer.from(b));
const rank = (v: Scalar) => (v === null ? 0 : typeof v === "boolean" ? 1 : typeof v === "bigint" || typeof v === "number" ? 2 : typeof v === "string" ? 3 : v instanceof Uint8Array ? 4 : 5);
const order = (a: any, b: any) => (a < b ? -1 : a > b ? 1 : 0);

function compare(a: Scalar, b: Scalar): number {
  const k = rank(a);
  if (k !== rank(b)) return k - rank(b);
  if (k === 0) return 0;
  if (k === 2) return Number(Number.isNaN(a)) - Number(Number.isNaN(b)) || order(a, b);
  if (k === 3) return bytewise(a as string, b as string);
  if (k === 4) return Buffer.compare(a as Uint8Array, b as Uint8Array);
  if (k === 5) return bytewise((a as { json: string }).json, (b as { json: string }).json);
  return order(a, b);
}

const untag = (j: { t: string; v?: any }): Scalar =>
  j.t === "Null" ? null : j.t === "I64" ? BigInt(j.v) : j.t === "Bytes" ? Uint8Array.from(j.v) : j.t === "Json" ? { json: j.v } : j.v;
/** A value in JSON; integers stay exact as bigints. */
const tagged = (v: Scalar): any =>
  v === null ? { t: "Null" } : typeof v === "boolean" ? { t: "Bool", v } : typeof v === "bigint" ? { t: "I64", v } : typeof v === "number" ? { t: "F64", v }
    : typeof v === "string" ? { t: "String", v } : v instanceof Uint8Array ? { t: "Bytes", v: [...v] } : { t: "Json", v: v.json };

const words = (s: string) => s.split(/[^\p{Alphabetic}\p{N}]+/u).filter(Boolean).map((x) => x.toLowerCase());

type Get = (field: string) => Scalar | undefined;

function matches(f: Any, get: Get, model?: Model, all: () => Scalar[] = () => []): boolean {
  const v = f.field === undefined || f.field === null ? undefined : get(f.field), or = v === undefined ? null : v;
  const is = (x: any) => compare(or, untag(x)) === 0;
  switch (f.type) {
    case "all": return true;
    case "eq": return is(f.value);
    case "ne": return !is(f.value);
    case "in": return f.values.some(is);
    case "notIn": return !f.values.some(is);
    case "exists": return or !== null;
    case "prefix": return typeof or === "string" && or.startsWith(f.prefix);
    case "range": {
      const side = (b: any, ok: (c: number) => boolean) => b === undefined || b === null || ok(compare(or, untag(b)));
      return or !== null && side(f.gt, (c) => c > 0) && side(f.gte, (c) => c >= 0) && side(f.lt, (c) => c < 0) && side(f.lte, (c) => c <= 0);
    }
    case "text": {
      const tokens = words(f.query);
      if (!tokens.length) return true;
      if (model?.fields.some((x) => x.name === f.field && x.text)) {
        const have = typeof or === "string" ? words(or) : [], last = f.prefix && /[\p{Alphabetic}\p{N}]$/u.test(f.query) ? tokens.pop()! : null;
        return tokens.every((t) => have.includes(t)) && (last === null || have.some((h) => h.startsWith(last)));
      }
      const text = (x: Scalar) => (typeof x === "string" ? x : x !== null && typeof x === "object" && "json" in x ? x.json : null)?.toLowerCase();
      const hay = f.field === undefined || f.field === null ? all().map(text).filter((x) => x !== undefined).join(" ") : (text(or) ?? "");
      return tokens.every((t) => hay.includes(t));
    }
    case "and": return f.clauses.every((c: Any) => matches(c, get, model, all));
    case "or": return f.clauses.some((c: Any) => matches(c, get, model, all));
    case "not": return !matches(f.clause, get, model, all);
  }
  throw new Error(`filter ${f.type}`);
}

const of = (id: string, row: Row): Get => (field) => (field === "_id" ? id : row.fields[field]);

/** The live rows of a model that a caller may see and that match, by id. */
function visible(rows: Iterable<[string, Row]>, model: Model, filter: Any, groups: string[] | null): [string, Row][] {
  return [...rows].filter(([id, x]) => !x.deleted && !x.incomplete && (!groups || !x.groups.length || x.groups.some((g) => groups.includes(g)))
    && (!filter || matches(filter, of(id, x), model, () => Object.keys(x.fields).sort(bytewise).map((k) => x.fields[k]!)))).sort((a, b) => bytewise(a[0], b[0]));
}

const by = (sort: Any[], a: Get, b: Get): number => {
  for (const s of sort) {
    const x = a(s.field) ?? null, y = b(s.field) ?? null;
    const c = x === null || y === null ? (Number(x === null) - Number(y === null)) * (s.nulls === "first" ? -1 : 1) : compare(x, y) * (s.direction === "desc" ? -1 : 1);
    if (c) return c;
  }
  return 0;
};

/** The hits of a query without score, all pages after one another, and how many match. */
function ordered(rows: [string, Row][], spec: Any): { ids: string[]; total: number } {
  const all = [...rows].sort((a, b) => by(spec.sort ?? [], of(...a), of(...b)) || bytewise(a[0], b[0])), seen = new Set<string>();
  const out = spec.distinctBy ? all.filter(([id, x]) => { const k = canonical(of(id, x)(spec.distinctBy) ?? null); return !seen.has(k) && seen.add(k); }) : all;
  return { ids: out.map((x) => x[0]), total: out.length };
}

/** A text for each value that groups tell apart: integers and floats differ, and NaN is null. */
function canonical(v: Scalar): string {
  const hex = (n: bigint) => BigInt.asUintN(64, n).toString(16).padStart(16, "0");
  if (v === null || (typeof v === "number" && !Number.isFinite(v))) return "0:null";
  if (typeof v === "boolean") return `b:${Number(v)}`;
  if (typeof v === "bigint") return `i:${hex(v ^ (1n << 63n))}`;
  if (typeof v === "number") { const bits = new BigUint64Array(Float64Array.of(v === 0 ? 0 : v).buffer)[0]!; return `f:${hex(bits >> 63n ? ~bits : bits ^ (1n << 63n))}`; }
  return typeof v === "string" ? `s:${v}` : v instanceof Uint8Array ? `x:${Buffer.from(v).toString("hex")}` : `j:${v.json}`;
}

const elements = (v: Scalar): Scalar[] => {
  if (v === null || typeof v !== "object" || !("json" in v)) return [v];
  let j: any;
  try { j = JSON.parse(v.json); } catch { return [v]; }
  if (!Array.isArray(j)) return [v];
  return j.map((x) => (x === null || typeof x === "boolean" || typeof x === "string" ? x : typeof x === "number" ? (Number.isInteger(x) ? BigInt(x) : x) : { json: JSON.stringify(x) }));
};

/** Milliseconds of a time, of which the rows here have only these shapes. */
const millis = (v: Scalar): number | null => {
  if (typeof v === "bigint") return Number(v);
  if (typeof v === "number") return Number.isFinite(v) ? Math.trunc(v) : null;
  return typeof v === "string" && /^\d{4}-\d\d-\d\d(T\d\d:\d\d:\d\dZ)?$/.test(v) ? Date.parse(v) : null;
};
const bucket = (ms: number, unit: string): string => {
  const d = new Date(ms);
  if (unit !== "hour") d.setUTCHours(0); 
  d.setUTCMinutes(0, 0, 0);
  if (unit === "week") d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7));
  if (unit === "month") d.setUTCDate(1);
  return d.toISOString().replace(".000", "");
};

/** Every group, in order, that `having` accepts. */
function aggregate(rows: [string, Row][], a: Any): Record<string, Scalar>[] {
  const groups = new Map<string, { key: Scalar[]; texts: string[]; rows: Get[] }>();
  for (const [id, row] of rows) {
    const get = of(id, row);
    let tuples: Scalar[][] = [[]];
    for (const g of a.groups ?? []) {
      const v = get(g.field) ?? null, ms = g.form === "bucket" ? millis(v) : null;
      const vals = g.form === "value" ? [v] : g.form === "expand" ? (v === null ? [] : elements(v)) : [ms === null ? null : bucket(ms, g.bucket)];
      tuples = tuples.flatMap((t) => vals.map((x) => [...t, x]));
    }
    for (const t of tuples) {
      const texts = t.map(canonical), k = JSON.stringify(texts);
      if (!groups.has(k)) groups.set(k, { key: t.map((x) => (typeof x === "number" && !Number.isFinite(x) ? null : x)), texts, rows: [] });
      groups.get(k)!.rows.push(get);
    }
  }
  const out = [...groups.values()].sort((x, y) => { for (let i = 0; i < x.texts.length; i++) { const c = bytewise(x.texts[i]!, y.texts[i]!); if (c) return c; } return 0; }).map((g) => {
    const cols: Record<string, Scalar> = {};
    (a.groups ?? []).forEach((x: Any, i: number) => { cols[x.name] = g.key[i]!; });
    for (const m of a.measures) {
      const vals = g.rows.map((get) => (m.field ? get(m.field) ?? null : null)).filter((v) => v !== null).flatMap((v) => (m.elements ? elements(v).filter((e) => e !== null) : [v]));
      const nums = vals.filter((v) => typeof v === "bigint" || (typeof v === "number" && Number.isFinite(v))).map(Number), sum = nums.reduce((x, y) => x + y, 0);
      const best = (sign: number) => vals.reduce<Scalar>((x, y) => (x === null || compare(y, x) * sign > 0 ? y : x), null);
      cols[m.name] = m.kind === "countAll" ? BigInt(g.rows.length) : m.kind === "count" ? BigInt(vals.length) : m.kind === "sum" ? (nums.length ? sum : null) : m.kind === "avg" ? (nums.length ? sum / nums.length : null) : best(m.kind === "max" ? 1 : -1);
    }
    return cols;
  }).filter((cols) => !a.having || matches(a.having, (f) => cols[f], undefined, () => Object.keys(cols).sort(bytewise).map((k) => cols[k]!)));
  if (!a.orderBy?.length) return out;
  const tie = (a.groups ?? []).map((g: Any) => g.name);
  return out.sort((x, y) => by(a.orderBy, (f) => x[f], (f) => y[f]) || tie.reduce((c: number, f: string) => c || compare(x[f] ?? null, y[f] ?? null), 0));
}
