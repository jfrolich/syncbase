/**
 * Sends the same random rows and queries to the read side of the Rust and the Blood engine, and
 * fails on the first different answer; then times both.
 *
 *   bun blood/compare/query.ts --rust <rust.wasm> --blood <blood.wasm> [--seeds 200] [--from 1] [--only layers] [--bench]
 */
import { readFileSync } from "node:fs";
import { aggregate, bytewise, compare, type Field, type Model, ordered, type Row, type Scalar, tagged, visible } from "./oracle";
import { cases, merged } from "./cases";
import { arg, Engine, files, In, jsonText, rng, type Rng, same, utf8, W } from "./shared";

const rust = new Engine("rust", arg("rust")), blood = new Engine("blood", arg("blood"));
const engines = [rust, blood];
const seen: Record<string, number> = {};
const tally = (what: string, n = 1) => { seen[what] = (seen[what] ?? 0) + n; };
let seed = 0;

type Answer = Uint8Array | number;

/** The answer of both engines to one call. */
function ask(what: string, op: number, input: Uint8Array): Answer {
  const [a, b] = engines.map((e) => e.query(op, input)) as [Answer, Answer];
  same(`seed ${seed}: ${what}`, a, b);
  return a;
}

function putSchema(w: W, models: Model[]) {
  w.u32(models.length);
  for (const m of models) {
    w.str(m.name).u32(m.fields.length);
    for (const f of m.fields) { w.str(f.name).u8(Number(f.indexed)).u8(Number(f.text)).u8(Number(f.type === "crdt")); if (f.type === "crdt") w.str("yjs"); }
    w.u32(m.indexes.length);
    for (const x of m.indexes) { w.str(x.name).u32(x.fields.length); for (const f of x.fields) w.str(f); }
  }
}

function putValue(w: W, v: Scalar) {
  if (v === null) w.u8(0);
  else if (typeof v === "boolean") w.u8(1).u8(Number(v));
  else if (typeof v === "bigint") w.u8(2).num(8, (d, a) => d.setBigInt64(a, v, true));
  else if (typeof v === "number") w.u8(3).num(8, (d, a) => d.setFloat64(a, v, true));
  else if (typeof v === "string") w.u8(4).str(v);
  else if (v instanceof Uint8Array) w.u8(5).bytes(v);
  else w.u8(6).str(v.json);
}

function putRow(w: W, row: Row) {
  w.u64(row.seq).u8(Number(row.deleted ?? false) | (Number(row.incomplete ?? false) << 1));
  if (row.deleted) w.u64(row.seq);
  w.u64(row.deleted ? 0 : row.seq).u64(row.seq);
  const names = [...Object.keys(row.fields), ...(row.crdt ? ["votes"] : [])].sort();
  w.u32(row.groups.length);
  for (const g of [...row.groups].sort()) w.str(g);
  w.u32(names.length);
  for (const f of names) {
    // The CRDT keeps the one update it was made with, since each version here is the whole row.
    if (f === "votes") w.str(f).u64(row.crdt!).u8(1).u64(0).bytes(new Uint8Array()).u32(1).u64(row.crdt!).bytes(Uint8Array.of(1));
    else { w.str(f).u64(row.seq).u8(0); putValue(w, row.fields[f]!); }
  }
}

const FIELDS = ["body", "kind", "n", "title"], WORDS = ["fix", "Fixes", "cache", "the", "É", "éa", "sync", "bug", "x1", "a", "ﬁ", "İ"];
const words = (r: Rng, n: number) => Array.from({ length: r.int(n) }, () => r.pick(WORDS)).join(r.pick([" ", ", ", "-"]));

function schema(r: Rng): Model[] {
  return ["M", "N"].map((name) => ({
    name,
    fields: FIELDS.map((f) => ({ name: f, type: "string", indexed: r.next() < 0.6, text: r.next() < 0.6 })),
    indexes: [...(r.next() < 0.6 ? [{ name: "pair", fields: ["kind", "n"] }] : []), ...(r.next() < 0.4 ? [{ name: "single", fields: ["kind"] }] : [])],
  }));
}

/** Writes to layers of rows in memory, and every way to read them. */
function layers(r: Rng) {
  const w = new W(), names = ["__sg", "pair", "single", "__ordx:pair", ...FIELDS.flatMap((f) => [`__ord:${f}`, `__ft:${f}`])], many = r.next() < 0.1;
  putSchema(w, schema(r));
  putSchema(w, schema(r));
  for (const xs of [names, FIELDS]) { w.u32(xs.length); for (const x of xs) w.str(x); }
  const id = () => (many ? `r${r.int(400)}` : r.pick(["", "a", "a\0", "b", "é", "z", "r1", "r2"]));
  const key = () => w.str(r.pick(["M", "M", "M", "N", "Unknown"])).str(id());
  const value = (f: string): Scalar => (f === "n" ? r.pick([null, 0, -0, 1.5, 7n, -3n, true]) : f === "kind" ? r.pick(["bug", "a", "", { json: "[1]" }, "k\0"]) : words(r, many ? 12 : 5));
  const row = () => putRow(w, {
    seq: 1 + r.int(4), deleted: r.next() < 0.15, groups: ["g1", "g2"].filter(() => r.next() < 0.4),
    fields: Object.fromEntries(FIELDS.filter(() => r.next() < 0.7).map((f) => [f, value(f)])),
  });
  const maybe = () => { if (r.next() < 0.3) w.u8(0); else w.u8(1).str(id()); };
  const bound = (keys: string[]) => { const k = r.int(3); w.u8(k); if (k) w.str(r.pick(keys)); };
  const code = () => r.pick([0, 0, 0, 0, 1, 1, 1, 2, 3, 3, 4, 9, 9, 10, 10, 10, 11, 11, 12, 13, ...(r.next() < 0.1 ? [5, 6, 7, 8] : [])]);
  const n = many ? 1500 : 1 + r.int(60);
  w.u32(n);
  for (let i = 0; i < n; i++) {
    const c = many && r.next() < 0.7 ? r.pick([0, 0, 1, 2, 3]) : code();
    w.u8(c).u8(c === 13 && many ? 2 : r.pick(many ? [0, 0, 0, 0, 1, 2] : [0, 0, 1, 2]));
    tally(["layer upserts", "layer mutations", "layer removals", "layer deferred removals", "layer reclaims", "layers switched to rows only", "layer reindexes", "layers cleared", "layers released", "layer row ranges", "layer key ranges", "mask changes", "stack reads", "layer dumps"][c]!);
    if (c <= 1) { key(); row(); }
    else if (c <= 3 || c === 12) key();
    else if (c === 4) w.u64(r.pick([0, 1, 3, 1e6]));
    else if (c === 5) w.u8(r.int(2));
    else if (c === 8) w.u64(r.pick([1, 7, 1e6]));
    else if (c === 9) { w.str(r.pick(["M", "N"])); maybe(); maybe(); }
    else if (c === 10) {
      const index = r.pick(names), keys = index.startsWith("__ft") ? ["a", "fix", "fixes", "z", "é"] : index === "__sg" ? ["", "g1", "g2"] : ["s:a", "s:bug", "s:c", "n:", "n:c", "a", ""];
      w.str(r.pick(["M", "N"])).str(index); bound(keys); bound(keys);
    } else if (c === 11) { w.str(r.pick(["M", "N"])).u64(r.pick([1, 2, 3, 2n ** 32n, 2n ** 53n])).u8(r.int(2)); row(); }
  }
  if (typeof ask("layers", 0, w.done()) === "number") throw new Error(`seed ${seed}: bad layer program`);
  tally(many ? "programs of large layers" : "programs of small layers");
}


const { reseal } = files();
type Json = any;
/** What rows of the queries can hold. */
const LONG = "s".repeat(1022), TIMES: Scalar[] = ["2024-02-29T23:59:59Z", "2024-02-29", "2023-12-31T00:00:00Z", "1969-12-31", 1709251199000n, 0n, -1n, 86_400_000.5, "soon"];
const VALUES: Record<string, (r: Rng) => Scalar> = {
  team: (r) => r.pick(["red", "red", "red", "blue", "green", "r"]),
  kind: (r) => r.pick(["bug", "bug", "task", "", "ta", "k\0", "1", "b\x1fug", "\u{1F600}", "\uFFFD", `${LONG}s`, `${LONG}sa`, `${LONG}sb`, LONG]),
  n: (r) => r.pick([...[1n, 2n, 3n, 4n, 5n, 1n, 2n], 0, -0, 0n, 1.5, 2, 5, 1e300, NaN, Infinity, -Infinity, 2n ** 53n + 1n, 2 ** 53, -(2n ** 63n), 2n ** 63n - 1n, 2 ** 63, "5", true]),
  rank: (r) => BigInt(r.int(200)),
  done: (r) => r.next() < 0.5,
  title: (r) => words(r, 6), body: (r) => (r.next() < 0.05 ? 7n : words(r, r.pick([40, 40, 40, 400]))), // the index rounds long lengths
  tags: (r) => (r.next() < 0.1 ? "tag" : { json: r.pick(['["a","b"]', '["a","a",null]', "[]", "[1,2.5,true]", '[{"b":1},[2]]', '{"a":1}', "[bad", '"a"', "3"]) }),
  data: (r) => Uint8Array.from({ length: r.int(3) }, () => r.pick([0, 1, 0xab, 0xff])),
  at: (r) => r.pick(TIMES),
};
const NAMES = Object.keys(VALUES), TYPES: Record<string, string> = { n: "number", rank: "number", done: "boolean", tags: "json", data: "bytes" };

function richSchema(r: Rng): Model[] {
  const model = (name: string): Model => ({
    name,
    fields: [...NAMES.map((f): Field => ({ name: f, type: TYPES[f] ?? "string", indexed: r.next() < 0.6, text: ["title", "body", "kind"].includes(f) && r.next() < (f === "kind" ? 0.2 : 0.8) })), { name: "votes", type: "crdt", indexed: r.next() < 0.3, text: false }],
    indexes: ([["pair", ["team", "rank"]], ["triple", ["team", "kind", "n"]], ["kinds", ["kind"]], ["timed", ["done", "at"]], ["same", ["rank"]], ["same", ["team", "at"]], ["n", ["kind", "n"]]] as [string, string[]][]).filter(() => r.next() < 0.45).map(([n, fields]) => ({ name: n, fields })),
  });
  return [model("M"), model("N")];
}
const schemaJson = (models: Model[]) => utf8(JSON.stringify({ models: Object.fromEntries(models.map((m) => [m.name, {
  name: m.name, fields: m.fields.map((f) => ({ name: f.name, fieldType: f.type, indexed: f.indexed, fullText: f.text, ...(f.type === "crdt" ? { crdtCodec: "yjs" } : {}) })), indexes: m.indexes,
}])) }));

type Rows = Map<string, Row>; // by "model/id"
const split = (key: string) => [key[0]!, key.slice(2)] as const;

/** The rows of one store and its files, which one engine writes and both read. */
class Files {
  rows: Rows = new Map();
  private segments: string[] = [];
  private index: string;
  private levels: string | null = null;
  private n = 0;
  private readonly writer: Engine;
  readonly objects = new Map<string, Uint8Array>();
  constructor(readonly r: Rng, readonly models: Model[], readonly t: number, readonly at: string, readonly ids: number, first?: number) {
    this.writer = r.pick(engines);
    this.index = `{"runs":[],"nextDocId":{"M":${first ?? r.pick([0, 0, 7, 2 ** 32 - 20, 2n ** 53n + 1n, 2n ** 63n - 100_000n])}}}`;
  }
  private store(segments = this.segments) {
    const w = new W().u32(this.t);
    putSchema(w, this.models);
    w.u32(1).bytes(utf8(`[${segments.join()}]`)).bytes(utf8(this.index)).u8(Number(this.levels !== null));
    return this.levels === null ? w : w.bytes(utf8(this.levels));
  }
  /** Runs a step of the writer over the objects of this store. */
  private write(op: number, w: W): In {
    this.writer.objects.clear();
    for (const [k, v] of this.objects) this.writer.objects.set(k, v);
    const x = this.writer.store(op, w.done());
    if (typeof x === "number") throw new Error(`seed ${seed}: step ${op} of a store failed (${x})`);
    for (const [k, v] of this.writer.objects) this.objects.set(k, v);
    return new In(x);
  }
  id() { const n = this.r.int(this.ids); return this.ids > 100 ? `r${n}` : ["", "a", "a\0", "b", "é", "\u{1F600}", "\uFFFD"][n] ?? `r${n}`; }
  /** A write to a row, over `old` and newer: of two versions as new it is not the later that counts. */
  change(old: Row | undefined, at: number): Row {
    const seq = Math.max(at, (old?.seq ?? 0) + 1);
    const r = this.r, fields = Object.fromEntries(NAMES.filter(() => r.next() < (old ? 0.5 : 0.85)).map((f) => [f, r.next() < 0.08 ? null : VALUES[f]!(r)]));
    const deleted = r.next() < 0.12, incomplete = !deleted && r.next() < 0.03;
    return { seq, deleted, incomplete, crdt: old?.crdt ?? (r.next() < 0.1 ? seq : undefined), groups: r.next() < 0.3 ? [] : ["g1", "g2", "g\x1f"].filter(() => r.next() < 0.5), fields: { ...old?.fields, ...fields } };
  }
  key() { return `${this.r.next() < 0.9 ? "M" : "N"}/${this.id()}`; }
  flush(n: number, seq: () => number) {
    const some: Rows = new Map();
    for (let i = 0; i < n; i++) { const k = this.key(); if (!some.has(k)) some.set(k, this.change(this.rows.get(k), seq())); }
    // A row that was complete stays so.
    for (const [k, x] of some) if (this.rows.has(k) && !this.rows.get(k)!.incomplete) x.incomplete = false;
    this.flushRows(some);
  }
  flushRows(some: Rows, model?: string) {
    const w = this.store().str(`s${this.n}`).str(`i${this.n++}`).u32(this.r.pick([512, 4096, 16384])).u32(some.size);
    for (const [k, x] of some) { const [m, id] = split(k); w.str(model ?? m).str(id); putRow(w, x); this.rows.set(k, x); }
    const x = this.write(8, w);
    this.segments.push(x.text()); x.text(); this.index = x.text();
    tally("flushes");
  }
  compact() {
    if (this.segments.length < 2) return;
    const x = this.write(9, this.store().u64(0).u8(0).u8(0).str(`s${this.n++}`).u8(1).u8(1));
    this.segments = [x.text()];
    tally("compactions");
  }
  merge() {
    const x = this.write(11, this.store().u32(2).u8(Number(this.r.next() < 0.3)).u64(this.r.pick([1, 2 ** 40])).u64(5000).str(`j${this.n++}`).u8(0));
    if (!x.u8() && !x.left) return;
    if (!x.left) return;
    x.text(); x.text(); x.u8();
    for (let k = x.u32(); k > 0; k--) x.text();
    const runs = x.text(), levels = x.u8() ? x.text() : null;
    this.index = this.index.replace(/^\{"runs":.*?,"levels":[^,]*,"nextDocId"/s, `{"runs":${runs},"levels":${levels === null ? "null" : '"l"'},"nextDocId"`);
    this.levels = levels;
    tally("index merges");
  }
  manifest(): Uint8Array {
    const w = new W().bytes(utf8(`[${this.segments.join()}]`)).bytes(utf8(this.index)).u8(Number(this.levels !== null));
    if (this.levels !== null) w.bytes(utf8(this.levels));
    return new In(ask("manifest", 3, w.u64(0).u32(1).done()) as Uint8Array).blob();
  }
  /** Gives both engines the objects, under this store's name. */
  load() { for (const e of engines) for (const [k, v] of this.objects) e.objects.set(this.at + k, v); }
}

const FT = (m: Model) => m.fields.filter((f) => f.text).map((f) => f.name);
const pickOf = <T>(r: Rng, xs: T[], other: T) => (xs.length ? r.pick(xs) : other);

/** Queries over the fields and values that rows have. */
function specs(r: Rng, m: Model, rows: Rows) {
  const mine = [...rows].filter(([k]) => k[0] === m.name), ids = mine.map(([k]) => k.slice(2));
  const value = (f: string): Json => {
    if (f === "_id") return tagged(pickOf(r, ids, "a"));
    if (r.next() < 0.05) return tagged(null);
    const v = r.next() < 0.7 && mine.length ? r.pick(mine)[1].fields[f] : (VALUES[f] ?? VALUES.n!)(r);
    return tagged(v === undefined || (typeof v === "number" && !Number.isFinite(v)) ? 5 : v);
  };
  const field = () => (r.next() < 0.03 ? r.pick(["votes", "nope"]) : r.next() < 0.1 ? "_id" : r.pick(NAMES));
  const text = (field: string | null = r.next() < 0.75 ? pickOf(r, FT(m), "title") : r.pick(["title", "tags", null])): Json => {
    const q = r.next() < 0.8 ? r.pick(WORDS) + (r.next() < 0.3 ? ` ${r.pick(WORDS)}` : "") : r.pick(["", " - ", "zzz", "fix fix", "fi", "cache ca", "sy"]), p = r.next() < 0.35;
    return { type: "text", field, query: p && r.next() < 0.6 ? q.slice(0, 1 + r.int(q.length)) + r.pick(["", "", " "]) : q, ...(p ? { prefix: true } : {}) };
  };
  const leaf = (): Json => {
    const f = field(), k = r.pick(["eq", "eq", "eq", "in", "range", "range", "text", "ne", "notIn", "exists", "prefix", "all"]);
    if (k === "text") return text();
    if (k === "all") return { type: k };
    if (k === "exists") return { type: k, field: f };
    // Longer than the keys of an ordered index, which are cut.
    if (k === "prefix" && r.next() < 0.3) return { type: k, field: "kind", prefix: `${LONG}s${r.pick(["", "a", "b", "x"])}`.slice(0, r.pick([1022, 1023, 1024])) };
    if (k === "prefix") { const g = r.pick(["kind", "team", "title", f]), v = value(g).v; return { type: k, field: g, prefix: typeof v === "string" ? [...v].slice(0, r.pick([0, 1, 2, 1022, 1023, 1024])).join("") : "b" }; }
    if (k === "in" || k === "notIn") return { type: k, field: f, values: Array.from({ length: r.int(5) }, () => value(f)) };
    if (k === "range") {
      const e: Json = { type: k, field: r.next() < 0.5 ? r.pick(["rank", "n", "at"]) : f };
      if (r.next() < 0.7) e[r.pick(["gt", "gte"])] = value(e.field);
      if (r.next() < 0.7) e[r.pick(["lt", "lte"])] = value(e.field);
      if (r.next() < 0.05) e.gt = e.gte = value(e.field);
      return e;
    }
    return { type: k, field: f, value: value(f) };
  };
  const filter = (d = 0): Json => {
    const k = d > 3 ? 1 : r.next();
    if (k < 0.3) return { type: r.pick(["and", "and", "or"]), clauses: Array.from({ length: r.pick([0, 1, 2, 2, 2, 3]) }, () => filter(d + 1)) };
    return k < 0.36 ? { type: "not", clause: filter(d + 1) } : leaf();
  };
  const bound = (x: { fields: string[] }): Json[] => x.fields.slice(0, -1).map((f) => ({ type: "eq", field: f, value: value(f) }));
  const sortField = (f = r.next() < 0.1 ? "_id" : r.pick(["rank", "n", "kind", "at", "team", "done", ...NAMES])) => ({ field: f, ...(r.next() < 0.5 ? { direction: r.pick(["asc", "desc"]) } : {}), ...(r.next() < 0.4 ? { nulls: r.pick(["first", "last"]) } : {}) });
  const query = (): Json => {
    const q: Json = { model: m.name, sort: Array.from({ length: r.pick([0, 1, 1, 1, 2, 3]) }, () => sortField()) };
    if (r.next() < 0.85) q.filter = filter();
    if (r.next() < 0.8) q.limit = r.pick([1, 1, 2, 3, 7, 50]);
    const kind = r.next();
    if (kind < 0.25) {
      // Ranked by text.
      const f = text(pickOf(r, FT(m), "title"));
      q.filter = r.next() < 0.4 ? f : { type: r.pick(["and", "and", "or"]), clauses: [f, r.next() < 0.5 ? leaf() : text()] };
      q.sort = [{ field: "_score", direction: r.pick(["desc", "desc", "desc", "asc"]) }, ...(r.next() < 0.4 ? [sortField()] : [])];
      if (r.next() < 0.1) q.sort.reverse();
      // Rows to check, which may push those that surely match down the page.
      if (r.next() < 0.3) { q.filter = { type: "and", clauses: [f, { type: "or", clauses: [leaf(), text(null)] }] }; q.sort = [q.sort[0], ...(r.next() < 0.5 ? [{ field: "_id" }] : [])]; q.offset = 1 + r.int(4); q.limit = r.pick([1, 2, 5]); }
    } else if (kind < 0.45 && m.indexes.some((x) => x.fields.length > 1)) {
      // What a compound index answers in its order.
      const x = r.pick(m.indexes.filter((i) => i.fields.length > 1)), last = x.fields[x.fields.length - 1]!, more = r.next() < 0.4 ? [{ type: "range", field: last, [r.pick(["gt", "lte"])]: value(last) }] : [];
      q.filter = { type: "and", clauses: [...bound(x), ...more] };
      q.sort = [sortField(last), ...(r.next() < 0.2 ? [sortField()] : [])];
      q.limit = r.pick([1, 2, 5]);
    } else if (kind < 0.55) {
      const id = { type: "in", field: "_id", values: Array.from({ length: 1 + r.int(5) }, () => value("_id")) };
      q.filter = r.next() < 0.5 ? id : { type: "and", clauses: [id, leaf()] };
    } else if (kind < 0.65) { q.filter = undefined; q.limit = r.pick([1, 3]); q.sort = [sortField(pickOf(r, m.fields.filter((f) => f.indexed && f.type !== "crdt").map((f) => f.name), "rank"))]; }
    if (r.next() < 0.2) q.offset ??= r.pick([0, 1, 3, 20]);
    if (r.next() < 0.4) q.includeTotal = true;
    if (r.next() < 0.25) q.select = Array.from({ length: r.int(4) }, field);
    if (r.next() < 0.12) q.distinctBy = r.pick(["_id", "kind", "team", "n", "done", "tags", field()]);
    return q;
  };
  const totals = (): Json => {
    const groups = Array.from({ length: r.pick([0, 1, 1, 1, 2, 3]) }, (_, i) => ({ name: `g${i}`, ...r.pick<Json>([{ form: "value" }, { form: "value" }, { form: "expand" }, { form: "bucket", bucket: r.pick(["hour", "day", "week", "month"]) }]) }))
      .map((g) => ({ ...g, field: g.form === "expand" ? r.pick(["tags", "kind", "n"]) : g.form === "bucket" ? r.pick(["at", "at", "rank"]) : r.pick(["team", "kind", "n", "done", "data", field()]) }));
    const only = r.next() < 0.4;
    const measures = [{ name: "all", kind: "countAll" }, ...Array.from({ length: only ? 0 : r.int(4) }, (_, i) => ({ name: `m${i}`, kind: r.pick(["count", "sum", "avg", "min", "max", "countAll"]), field: r.pick(["rank", "n", "tags", "kind", "at"]), ...(r.next() < 0.3 ? { elements: true } : {}) }))];
    const column = () => r.pick([...groups, ...measures]).name, a: Json = { groups, measures };
    if (r.next() < 0.4) a.having = r.pick<Json>([{ type: "range", field: "all", gte: { t: "I64", v: r.int(4) } }, { type: "not", clause: { type: "eq", field: column(), value: value("kind") } }, { type: "exists", field: column() }, { type: "text", field: null, query: "red" }, { type: "or", clauses: [{ type: "prefix", field: column(), prefix: "b" }, { type: "ne", field: column(), value: tagged(null) }] }, { type: "in", field: "all", values: [{ t: "F64", v: 1 }, { t: "I64", v: 2 }] }]);
    if (r.next() < 0.5) a.orderBy = Array.from({ length: 1 + r.int(2) }, () => ({ field: column(), ...(r.next() < 0.5 ? { direction: "desc" } : {}), ...(r.next() < 0.3 ? { nulls: "first" } : {}) }));
    if (r.next() < 0.4) a.limit = r.pick([1, 2, 5, 100]);
    return { model: m.name, ...(r.next() < 0.7 ? { filter: filter() } : {}), aggregate: a };
  };
  /** One that must be refused, or may be. */
  const wrong = (): Json => {
    const q = r.next() < 0.3 ? totals() : query();
    return r.pick<() => Json>([
      () => ({ ...q, model: "Nope" }), () => ({ ...q, model: "" }), () => ({ ...q, limit: r.pick([0, 100_001]) }), () => ({ ...q, distinctBy: r.pick(["_score", "", "votes", "nope"]) }),
      () => ({ ...q, filter: { type: "eq", field: "", value: value("n") } }), () => ({ ...q, filter: { type: "range", field: "n" } }),
      () => ({ ...q, filter: { type: "in", field: "n", values: Array.from({ length: 1025 }, () => ({ t: "I64", v: 1 })) } }), () => ({ ...q, sort: Array.from({ length: 16 }, () => sortField()) }),
      () => { let f: Json = leaf(); for (let i = 0; i < 33; i++) f = { type: "not", clause: f }; return { ...q, filter: f }; },
      () => ({ ...totals(), sort: [sortField()] }), () => ({ ...q, after: { version: 1, model: m.name, bindingHash: "0123456789abcdef", sortValues: [], lastId: "a" } }),
      () => ({ model: m.name, aggregate: { groups: [], measures: [] } }), () => ({ ...q, filter: { type: "eq", field: "_score", value: value("n") } }),
    ])();
  };
  return { query, totals, wrong, value, field };
}

/** A specification in JSON, with exact integers. */
const jsonBytes = (q: Json) => utf8(jsonText(JSON.parse(JSON.stringify(q, (_, v) => (typeof v === "bigint" ? `\u0001${v}` : v)), (_, v) => (typeof v === "string" && v[0] === "\u0001" ? BigInt(v.slice(1)) : v))));
const putFilter = (w: W, groups: string[] | null) => { w.u8(Number(!!groups)); if (groups) { w.u32(groups.length); for (const g of groups) w.str(g); } return w; };
const someGroups = (r: Rng) => r.pick([null, null, null, [], ["g1"], ["g1", "g2"], ["g2", "nope"], ["g\x1f"]]);
/** Limits so small that some queries exceed them. */
const putLimits = (w: W, r: Rng) => {
  if (r.next() < 0.93) return w.u8(0);
  w.u8(1);
  for (const n of [r.pick([1, 3, 32]), r.pick([2, 6, 1024]), r.pick([1, 3, 1024]), r.pick([1, 3]), r.pick([2, 100]), r.pick([1, 3, 1000]), r.pick([1, 3, 1000]), r.pick([1, 3, 1000])]) w.u32(n);
  tally("calls with small limits");
  return w;
};
const putCaches = (w: W, r: Rng) => r.pick([() => w.u8(1).u64(r.pick([0, 32 << 20])), () => w.u8(1).u64(32 << 20), () => w.u8(2).u64(r.pick([0, 3000])).u64(r.pick([0, 500])).u64(r.pick([0, 500, 4000])), () => w.u8(3).u64(r.pick([0, 4000, 64 << 20]))])();
const late = (r: Rng) => (r.next() < 0.3 ? 0n : BigInt(1 + r.int(2 ** 31)) * 0x1_0000_0001n);

const OPERATORS = /\b(List|SupersetList|Range|SupersetRange|RowLookup|Residual|And|Or|Not|All|Empty)\b/g;
/** Counts the plans and operators that ran. */
function countPlan(e: Json) {
  tally(`plan ${e.selection.replace(/\(.*/, "")}${e.selection.includes("counts from lists") ? " from lists" : ""}${e.selection.includes("OrderedWalk(__ordx") ? " of a compound index" : ""}`);
  for (const [op] of e.filter.replace(/"(?:[^"\\]|\\.)*"/g, "").matchAll(OPERATORS)) tally(`operator ${op}`);
}

/** Keeps integers that JSON numbers would round. */
const exactly = (s: string): Json => JSON.parse(s, function (this: Json, k, v, c?: { source: string }) { return k === "v" && this.t === "I64" ? BigInt(c?.source ?? v) : v; } as (k: string, v: Json) => Json);
const plainValue = (j: Json): Scalar => (j.t === "Null" ? null : j.t === "Json" ? { json: j.v } : j.t === "Bytes" ? Uint8Array.from(j.v) : j.t === "F64" && j.v === null ? NaN : j.v);
const near = (a: Scalar, b: Scalar) => (typeof a === "number" && typeof b === "number" ? Object.is(a, b) || a === b || Math.abs(a - b) <= 1e-9 * Math.max(Math.abs(a), Math.abs(b)) || (!Number.isFinite(a) && Number.isNaN(b)) : typeof a === typeof b && compare(a, b) === 0);

type Truth = { rows: [string, Row][]; model: Model };
const fault = (what: string, spec: Json, a: unknown, b: unknown): never => { throw new Error(`seed ${seed}: both engines differ from the plain evaluation: ${what}\n  ${jsonText(spec).slice(0, 1500)}\n  plain  ${String(a).slice(0, 700)}\n  engine ${String(b).slice(0, 700)}`); };

/** Compares pages of hits with a scan, filter and sort of all rows. */
function checkPages(truth: Truth, spec: Json, groups: string[] | null, pages: Json[], partitions = false) {
  const match = visible(truth.rows, truth.model, spec.filter, groups), scored = JSON.stringify(spec.sort ?? []).includes('"_score"');
  const got = pages.flatMap((p) => p.hits.map((h: Json) => h.id as string)), done = !pages[pages.length - 1].hasNext, offset = spec.offset ?? 0;
  for (const p of pages.slice(0, 1)) if (spec.includeTotal) {
    const n = spec.distinctBy ? (scored ? p.total : ordered(match, spec).total) : match.length;
    if (p.total !== n) fault("total", spec, n, p.total);
  }
  if (scored) {
    if (new Set(got).size !== got.length) fault("a hit comes twice", spec, "", got);
    const all = new Set(match.map((x) => x[0]));
    if (got.some((id) => !all.has(id))) fault("a hit does not match", spec, [...all], got);
    if (done && !spec.distinctBy && got.length !== Math.max(0, all.size - offset)) fault("hits by score", spec, all.size - offset, got.length);
    tally("queries by score checked against a scan");
  } else {
    const want = ordered(match, spec).ids.slice(offset);
    const cut = done ? want : want.slice(0, got.length);
    if (cut.join("|") !== got.join("|") || (!partitions && !done && got.length === want.length)) fault("hits", spec, cut.join("|"), got.join("|"));
    tally("queries checked against a scan");
  }
  if (spec.limit && !partitions) for (const p of pages) if (p.hits.length > spec.limit || (p.hasNext && p.hits.length !== spec.limit)) fault("page size", spec, spec.limit, p.hits.length);
  const byId = new Map(match);
  for (const h of pages[0].hits) {
    const row = byId.get(h.id)!, names = spec.select ?? Object.keys(row.fields);
    for (const f of names) {
      const v = f === "_id" ? h.id : row.fields[f], x = h.fields[f];
      if (v === undefined ? x !== undefined : x === undefined || !near(v, plainValue(x))) fault(`field ${f} of a hit`, spec, v, jsonText(x ?? null));
    }
  }
}

function checkGroups(truth: Truth, spec: Json, groups: string[] | null, x: Json) {
  const all = aggregate(visible(truth.rows, truth.model, spec.filter, groups), spec.aggregate), want = all.slice(0, spec.aggregate.limit ?? 1000);
  if (x.totalGroups !== all.length || x.hasNext !== all.length > want.length || x.groups.length !== want.length) fault("groups", spec, all.length, `${x.groups.length} of ${x.totalGroups}`);
  want.forEach((cols, i) => { for (const [k, v] of Object.entries(cols)) if (!near(v, plainValue(x.groups[i].columns[k]))) fault(`column ${k} of group ${i}`, spec, jsonText(tagged(v)), jsonText(x.groups[i].columns[k])); });
  tally("aggregates checked against a scan");
}

const ERRORS: Record<number, string> = { 2: "damage", 3: "misuse", 4: "transform", 5: "invalid", 6: "over a limit", 7: "unknown model" };
const failed = (x: In) => { const c = x.u8(); if (c === 1) return false; tally(`calls refused: ${ERRORS[c] ?? c}`); return true; };

/** One call of a program: how to say what it was, and what to do with its answer. */
type Call = { what: () => string; check: (x: In) => void };
/** Runs a program in both engines, compares it call by call and checks each answer. */
function run(op: number, input: Uint8Array, calls: Call[]) {
  const [a, b] = engines.map((e) => e.query(op, input)) as [Answer, Answer];
  if (typeof a === "number" || typeof b === "number") return same(`seed ${seed}: program ${op}`, a, b) ?? fault("the program failed", {}, a, b);
  const [x, y] = [new In(a), new In(b)];
  for (const c of calls) {
    const p = x.blob().slice(), q = y.blob().slice();
    if (Buffer.compare(p, q)) {
      let at = 0;
      while (p[at] === q[at] && at < p.length) at++;
      const show = (z: Uint8Array) => Buffer.from(z.subarray(Math.max(0, at - 150), at + 250)).toString("latin1").replace(/[^ -~]+/g, "·");
      throw new Error(`seed ${seed}: ${c.what()}\n  ${p.length} and ${q.length} bytes differ at ${at}\n  rust  ${show(p)}\n  blood ${show(q)}`);
    }
    c.check(new In(p));
  }
  same(`seed ${seed}: end of the answers`, x.left, y.left);
}

/** The pages in the answer of a query. */
function readPages(x: In): { pages: Json[]; texts: string[] } {
  const pages: Json[] = [], texts: string[] = [];
  while (x.left) { if (failed(x)) break; const s = x.text(); x.blob(); texts.push(s); pages.push(exactly(s)); }
  return { pages, texts };
}
/** What a run in steps wrote: requests until its result. */
function readSteps(x: In, each: boolean): number | null {
  let rounds = 0;
  for (;;) {
    let c = x.u8();
    if (c === 9) { if (!x.u8()) throw new Error(`seed ${seed}: a failed execution went on`); c = x.u8(); tally("steps that failed"); }
    if (c === 0) { rounds++; for (let n = x.u32(); n > 0; n--) { x.text(); x.skip(16); } if (each) x.blob(); continue; }
    if (c !== 1) { tally(`calls refused: ${ERRORS[c] ?? c}`); return null; }
    return rounds;
  }
}

const cursorOf = (s: string) => s.slice(s.lastIndexOf('"nextCursor":') + 13, -1);

/** Many calls on views of a store: files, two memtables and overlays. */
function views(r: Rng) {
  const t = r.pick([0, 0, 0, 1]), models = richSchema(r), big = r.next() < 0.04, f = new Files(r, models, t, "", big ? 2500 : r.pick([12, 40]));
  let seq = 1;
  const next = () => (r.next() < 0.9 ? ++seq : seq);
  if (r.next() < 0.93) f.flush(big ? 2000 : 1 + r.int(60), next);
  const w = new W().u32(t).bytes(schemaJson(models));
  putCaches(w, r);
  const states = 1 + r.int(3), checks: Call[] = [];
  w.u32(states);
  for (let s = 0; s < states; s++) {
    if (s && r.next() < 0.7) f.flush(1 + r.int(20), next);
    if (r.next() < 0.2) f.compact();
    if (r.next() < 0.3) f.merge();
    // Layers from below: a frozen and the active memtable, then overlays.
    const layers: { rows: Rows; w: W; n: number }[] = [], under = (k: string) => { for (let i = layers.length - 1; i >= 0; i--) { const x = layers[i]!.rows.get(k); if (x) return x; } return f.rows.get(k); };
    const only = r.next() < 0.01;
    const layer = (n: number, over = false) => {
      const l = { rows: new Map() as Rows, w: new W(), n };
      layers.push(l);
      for (let i = 0; i < n; i++) {
        const k = f.key(), [m, id] = split(k), c = l.rows.has(k) ? r.pick([0, 0, 1, 2]) : 0;
        l.w.u8(c).str(m).str(id);
        if (c) { l.rows.delete(k); continue; }
        const x = f.change(under(k), next());
        if (under(k) && !under(k)!.incomplete) x.incomplete = false;
        // An overlay takes the place of what is below, also where it lacks a field.
        const has = Object.keys(x.fields);
        if (over && under(k) && has.length && r.next() < 0.3) { delete x.fields[r.pick(has)]; tally("overlay rows without a field"); }
        putRow(l.w, x);
        l.rows.set(k, x);
      }
      return l;
    };
    const frozen = r.next() < 0.5 ? layer(r.int(12)) : null, active = layer(r.pick([0, 3, big ? 300 : 15])), overlays = Array.from({ length: r.pick([0, 0, 1, 2]) }, () => layer(1 + r.int(8), true));
    const put = (l: { w: W; n: number }, off = false) => w.u8(Number(off)).u32(l.n).raw(l.w.done());
    w.bytes(f.manifest()).u8(Number(!!frozen));
    if (frozen) put(frozen);
    put(active, only);
    w.u32(overlays.length);
    for (const l of overlays) put(l);
    tally("views"); if (frozen) tally("views with a frozen memtable"); if (overlays.length) tally("views with overlays"); if (overlays.length > 1) tally("views with several overlays");
    const now: Rows = new Map(f.rows);
    for (const l of layers) for (const [k, x] of l.rows) now.set(k, x);
    const truth = (m: Model): Truth => ({ model: m, rows: [...now].filter(([k]) => k[0] === m.name).map(([k, x]) => [k.slice(2), x]) });

    const calls = 1 + r.int(big ? 12 : 8);
    w.u32(calls);
    for (let i = 0; i < calls; i++) {
      const m = r.next() < 0.93 ? models[0]! : models[1]!, make = specs(r, m, now), groups = someGroups(r), kind = r.int(14), tr = truth(m);
      let what: () => string = () => `call ${kind}`;
      const add = (check: (x: In) => void) => { const now = what; checks.push({ what: () => `state ${s}, call ${i}, ${now()}`, check }); };
      const lead = (code: number, q: Json) => { w.u8(code).bytes(jsonBytes(q)); what = () => `${["query", "count", "aggregate", "explain"][code]} ${jsonText(q)} for ${groups}`; return putFilter(w, groups); };
      if (kind <= 4) {
        const q = r.next() < 0.08 ? make.wrong() : make.query(), pages = r.pick([1, 3, 12, 40]);
        const twist = r.next() < 0.9 ? 0 : 1 + r.int(5);
        lead(0, q).u32(pages).u8(twist);
        if (twist) tally("pages from a changed cursor");
        const plain = w.size; putLimits(w, r);
        const free = w.size === plain + 1;
        add((x) => { const { pages: p } = readPages(x); if (!p.length) return; tally("queries"); tally("pages", p.length); if (free && !only) checkPages(tr, q, groups, twist ? p.slice(0, 1) : p); });
      } else if (kind === 5) {
        const q = make.query(); lead(1, q); const plain = w.size; putLimits(w, r);
        const free = w.size === plain + 1;
        add((x) => { if (failed(x)) return; tally("counts"); const n = Number(x.u64()), rows = visible(tr.rows, m, q.filter, groups), want = q.distinctBy ? (JSON.stringify(q.sort).includes("_score") ? n : ordered(rows, q).total) : rows.length; if (free && n !== want) fault("count", q, want, n); });
      } else if (kind <= 7) {
        const q = r.next() < 0.05 ? make.wrong() : make.totals(); lead(2, q); const plain = w.size; putLimits(w, r);
        const free = w.size === plain + 1;
        add((x) => { if (failed(x)) return; tally("aggregates"); if (free) checkGroups(tr, q, groups, exactly(x.text())); });
      } else if (kind === 8) {
        const q = r.next() < 0.3 ? make.totals() : make.query(); lead(3, q).u8(Number(r.next() < 0.7)); putLimits(w, r);
        add((x) => { if (failed(x)) return; const e = JSON.parse(x.text()); tally("explains"); countPlan(e); });
      } else if (kind === 9) {
        const point = r.next() < 0.6, x = r.next() < 0.8 ? r.pick(m.fields) : null, form = r.int(4);
        const index = form === 0 ? "__sg" : x && form === 1 ? `__ord:${x.name}` : x && form === 2 ? `__ft:${x.name}` : x ? x.name : pickOf(r, m.indexes, { name: "pair", fields: ["team", "rank"] }).name;
        const text = (v: Json) => (v.t === "Null" ? "" : v.t === "Bytes" ? Buffer.from(v.v).toString("hex") : v.t === "Bool" ? String(Number(v.v)) : String(v.v));
        const key = () => {
          if (index === "__sg") return r.pick(["", "g1", "g2", "nope"]);
          if (index.startsWith("__ft")) return r.pick(["fix", "a", "cache", "é", "s"]);
          if (index.startsWith("__ord")) return r.pick(["s:bug", "s:red", "s:", "b:1", "n:", "n:c", "z:", "s:t"]);
          const fields = m.indexes.find((i) => i.name === index && !x)?.fields ?? [x?.name ?? "kind"];
          if (r.next() < 0.05 && x && !m.indexes.some((i) => i.name === x.name)) return r.pick(["NaN", "inf", "-inf", "infinity"]);
          return r.next() < 0.05 ? r.pick(["AB", "ab", "1", "0", "-0", "+5", "1e300", ""]) : fields.map((f) => text(make.value(f))).join("\x1f");
        };
        what = () => `scan of ${m.name} ${index} ${k}`;
        const k = key(), side = (p: string | null) => { w.u8(Number(p !== null)); if (p !== null) w.str(p).u8(Number(point || r.next() < 0.5)); };
        w.u8(4).str(m.name).str(index); side(point ? k : r.next() < 0.7 ? key() : null); side(point ? k : r.next() < 0.7 ? key() : null);
        const limit = r.next() < 0.3; w.u8(Number(limit)); if (limit) w.u32(r.pick([0, 1, 3]));
        w.u8(Number(r.next() < 0.3)); putFilter(w, groups);
        add((a) => { if (!failed(a)) tally(index.startsWith("__") ? `scans of ${index.replace(/:.*/, "")}` : x ? "scans of a field" : "scans of a compound index"); });
      } else if (kind === 10) {
        const ids = Array.from({ length: r.int(5) }, () => f.id()); w.u8(5).str(m.name).u32(ids.length); for (const id of ids) w.str(id);
        add((x) => { if (!failed(x)) tally("point reads", ids.length); });
      } else if (kind === 11) {
        if (r.next() < 0.3) { const one = r.next() < 0.5; w.u8(7).str(r.pick(["", "g1", "g2"])).u8(Number(one)); if (one) w.str(m.name); add((x) => { if (!failed(x)) tally("scans of a sync group"); }); continue; }
        w.u8(6).str(r.pick([m.name, m.name, "Nope"])); for (let e = 0; e < 2; e++) { const some = r.next() < 0.5; w.u8(Number(some)); if (some) w.str(f.id()); }
        const limit = r.next() < 0.4; w.u8(Number(limit)); if (limit) w.u32(r.int(6)); putFilter(w, groups);
        add((x) => { if (!failed(x)) tally("scans of ids"); });
      } else if (kind === 12 && s && r.next() < 0.5) {
        const q = [make.query(), make.query()]; w.u8(9).u32(q.length); for (const x of q) { w.bytes(jsonBytes(x)); putFilter(w, groups); }
        add(() => tally("lists read ahead"));
      } else {
        const job = r.pick([0, 0, 0, 1, 2, 3, 4]), shared = r.next() < 0.25;
        // With shared caches it depends on what they hold whether there is a request to spoil.
        const wrongly = shared || r.next() < 0.8 ? 0 : 1 + r.int(5);
        w.u8(8).u8(job).u8(Number(shared)).u64(late(r)).u8(wrongly).u8(r.pick([0, 0, 1, 2, 3]));
        if (wrongly) tally("runs a host spoils");
        const q = job === 2 ? make.totals() : make.query();
        what = () => `steps ${job} ${jsonText(q)} for ${groups}, shared ${shared}, fault ${wrongly}`;
        if (job >= 3) { const x = r.pick(NAMES), lo = r.next() < 0.5; w.str(m.name).str(r.pick([`__ord:${x}`, `__ft:title`, "__sg"])).u8(Number(lo)); if (lo) w.str(r.pick(["s:b", "n:", "fix", "g1"])).u8(1); w.u8(0).u8(0).u8(Number(r.next() < 0.5)); } else w.bytes(jsonBytes(q));
        putFilter(w, groups); w.u8(0);
        add((x) => {
          if (x.left === 1) { failed(x); return; }
          x.blob();
          const e = readSteps(x, true);
          if (e === null) return;
          tally(shared ? "stepped runs with shared caches" : "stepped runs"); tally("steps that asked for ranges", e);
          if (job === 0) { checkPages(tr, q, groups, [exactly(x.text())]); countPlan(JSON.parse(x.text())); }
          else if (job === 2) { checkGroups(tr, q, groups, exactly(x.text())); countPlan(JSON.parse(x.text())); }
          else if (job === 1) x.skip(8);
        });
      }
    }
  }
  for (const e of engines) e.objects.clear();
  f.load();
  run(1, w.done(), checks);
  tally(big ? "sessions over a large store" : "sessions");
}

/** The rows that a host holds over a store, as JSON. */
function tailJson(f: Files, rows: [string, Row][]): Uint8Array {
  const w = new W().u32(f.t).bytes(schemaJson(f.models)).bytes(f.manifest()).u32(rows.length);
  for (const [k, x] of rows) {
    // JSON has no NaN and no infinity: the rows of a host do not hold them.
    for (const [f, v] of Object.entries(x.fields)) if (typeof v === "number" && !Number.isFinite(v)) x.fields[f] = 0.25;
    const [m, id] = split(k); w.str(m).str(id); putRow(w, x);
  }
  const load = () => { for (const e of engines) { e.objects.clear(); for (const [k, v] of f.objects) e.objects.set(k, v); } };
  load();
  const x = ask("tail rows", 8, w.done());
  if (typeof x === "number") throw new Error(`seed ${seed}: tail rows failed (${x})`);
  const json = new In(x).blob().slice();
  if (rows.length < 20) same(`seed ${seed}: tail rows again`, json, new In(ask("tail rows again", 6, new W().bytes(json).done()) as Uint8Array).blob().slice());
  return json;
}

/** Of each id the live row of the partition whose name sorts first, among those that `groups` may see. */
function firstNamed(parts: Rows[], names: string[], m: Model, groups: string[] | null): Truth {
  const out = new Map<string, Row>();
  for (const i of names.map((_, i) => i).sort((a, b) => bytewise(names[a]!, names[b]!))) {
    const live = [...parts[i]!].filter(([k, x]) => k[0] === m.name && !x.deleted && !x.incomplete).map(([k, x]): [string, Row] => [k.slice(2), x]);
    for (const [id, x] of visible(live, m, undefined, groups)) if (out.has(id)) tally("rows hidden by another partition"); else out.set(id, x);
  }
  return { model: m, rows: [...out] };
}

/** Pages of a query over the partitions of a workspace, each with the rows a host holds. */
function partitions(r: Rng) {
  const models = richSchema(r), m = models[0]!, t = r.pick([0, 0, 0, 1]), n = r.pick([1, 2, 2, 3]), many = r.pick([10, 30]);
  let seq = 1;
  const next = () => ++seq, stores: Files[] = [], held: Rows[] = [], tails: { json: Uint8Array; removed: string[] | null }[][] = [];
  for (let i = 0; i < n; i++) {
    const f = new Files(r, models, t, `${i}/`, many), flushes = r.int(4), tail: Rows = new Map();
    for (let k = 0; k < flushes; k++) {
      f.flush(1 + r.int(25), next);
      // Rows on their way from one partition to another, at times the very same version.
      if (i && r.next() < 0.7) { const some = [...stores[i - 1]!.rows].filter(([k]) => r.next() < 0.3 && !f.rows.has(k)); if (some.length) { f.flushRows(new Map(some)); tally("rows in two partitions", some.length); } }
    }
    const steps: { json: Uint8Array; removed: string[] | null }[] = [], change = (count: number) => {
      const some = new Map<string, Row>();
      for (let j = 0; j < count; j++) { const k = f.key(), old = some.get(k) ?? tail.get(k) ?? f.rows.get(k), x = f.change(old, next()); if (old && !old.incomplete) x.incomplete = false; some.set(k, x); }
      return some;
    };
    const step = () => {
      const some = change(r.int(8)), gone = [...tail.keys()].filter(() => r.next() < 0.2);
      if (r.next() < 0.4) {
        // All rows anew: those that stay as they are, and others.
        for (const k of gone) tail.delete(k);
        for (const [k, x] of some) tail.set(k, x);
        for (const k of [...tail.keys()]) if (k[0] !== "M") tail.delete(k);
        steps.push({ json: tailJson(f, [...tail].sort(() => r.next() - 0.5)), removed: null });
        tally("tails replaced");
      } else {
        for (const k of gone) tail.delete(k);
        for (const [k, x] of some) if (k[0] === "M") tail.set(k, x);
        steps.push({ json: tailJson(f, [...some]), removed: [...gone, "M/none", "N/a"] });
        tally("tails changed");
      }
    };
    for (let k = r.int(4); k > 0; k--) step();
    // A row comes that names the flushed document of another one, and leaves again: the document stays hidden.
    const doc = /"flushedDocId":(\d+)/.exec(Buffer.from(tailJson(f, [...tail])).toString())?.[1];
    if (doc && r.next() < 0.5) {
      const twin = Buffer.from(tailJson(f, [["M/twin", f.change(undefined, next())]])).toString().replace(',"flushedDocId":null', "");
      steps.push({ json: Buffer.from(twin.replace(/\}\]$/, `,"flushedDocId":${doc}}]`)), removed: [] }, { json: Buffer.from("[]"), removed: ["M/twin"] });
      tally("documents two held rows name");
    }
    stores.push(f); held.push(tail); tails.push(steps);
  }
  const now = () => stores.map((f, i) => new Map([...f.rows, ...held[i]!])), before = now();
  const make = specs(r, m, new Map(before.flatMap((x) => [...x]))), kind = r.pick([0, 0, 0, 1, 2]), groups = someGroups(r);
  const q = kind === 2 ? make.totals() : make.query(), pages = kind ? 1 : r.pick([1, 5, 30]);
  const w = new W().u32(t).bytes(schemaJson(models)), shared = r.next() < 0.4;
  if (shared) putCaches(w, r); else w.u8(0);
  w.u8(kind).bytes(jsonBytes(q)); putFilter(w, groups); w.u8(0).u32(pages).u64(late(r)).u32(n);
  const put = (x: { json: Uint8Array; removed: string[] | null }, to: W) => {
    to.u8(Number(!x.removed));
    if (x.removed) { to.u32(x.removed.length); for (const k of x.removed) { const [a, id] = split(k); to.str(a).str(id); } }
    to.bytes(x.json);
  };
  const manifests = stores.map((f) => f.manifest()), names = ["p", "p1", "q", "é"].map((x) => ({ x, at: r.next() })).sort((a, b) => a.at - b.at).slice(0, n).map((x) => x.x);
  for (let i = 0; i < n; i++) { w.str(names[i]!).bytes(manifests[i]!).u32(tails[i]!.length); for (const x of tails[i]!) put(x, w); }
  // What changes a tail after the first page was begun does not change that page.
  const later = new W();
  let changed = false;
  for (let i = 0; i < n; i++) {
    const some = r.next() < 0.15;
    w.u8(Number(some));
    if (!some) continue;
    changed = true;
    put({ json: tailJson(stores[i]!, [["M/a", stores[i]!.change(before[i]!.get("M/a"), next())]]), removed: [...held[i]!.keys()].slice(0, 3) }, later);
  }
  w.raw(later.done());
  for (const e of engines) e.objects.clear();
  for (const f of stores) f.load();
  const what = `${["query", "count", "aggregate"][kind]} over ${n} partitions ${jsonText(JSON.parse(Buffer.from(jsonBytes(q)).toString()))} for ${groups}, ${shared ? "shared caches" : "no caches"}`;
  const a = ask(what, 2, w.done());
  if (typeof a === "number") throw new Error(`seed ${seed}: ${what} failed (${a})`);
  const x = new In(a), got: Json[] = [], truth = firstNamed(before, names, m, groups);
  tally(`${["queries", "counts", "aggregates"][kind]} over ${n > 1 ? "several partitions" : "one partition"}`);
  if (changed) tally("tails changed during a query");
  while (x.left) {
    if (x.left === 1) { failed(x); return; }
    x.blob();
    const rounds = readSteps(x, false);
    if (rounds === null) return;
    tally("steps of partitions", rounds);
    if (kind === 0) got.push(exactly(x.text()));
    else if (kind === 2) checkGroups(truth, q, groups, exactly(x.text()));
    else { const c = Number(x.u64()), rows = visible(truth.rows, m, q.filter, groups); if (!q.distinctBy && c !== rows.length) fault("count over partitions", q, rows.length, c); }
    countPlan(JSON.parse(x.text()));
    if (changed) break;
  }
  if (kind) return;
  tally("pages over partitions", got.length);
  // A score is that of its partition, and a short page goes on with the next.
  checkPages(truth, q, groups, got, n > 1);
}

/**
 * A query of a host without caches, over whole or damaged files. A key may come twice: the last row counts.
 */
function cold(r: Rng) {
  const models = richSchema(r), m = models[0]!, f = new Files(r, models, r.pick([0, 0, 1]) && 0, "", 20);
  let seq = 1;
  for (let k = 1 + r.int(3); k > 0; k--) f.flush(1 + r.int(25), () => ++seq);
  const rows = Array.from({ length: r.int(5) }, () => f.key()).map((k): [string, Row] => [k, f.change(f.rows.get(k), ++seq)]), all = new Map([...f.rows, ...rows]);
  const make = specs(r, m, all), hurt = r.next() < 0.6, manifest = f.manifest(), tail = tailJson(f, rows);
  if (hurt) {
    const key = r.pick([...f.objects.keys()]), x = f.objects.get(key)!.slice(), at = r.int(x.length);
    x[at]! ^= 1 << r.int(8);
    f.objects.set(key, x);
  }
  for (const e of engines) e.objects.clear();
  f.load();
  for (let i = 0; i < 4; i++) {
    const q = r.next() < 0.3 ? make.totals() : make.query(), groups = someGroups(r), w = new W().bytes(schemaJson(models)).bytes(manifest).bytes(jsonBytes(q));
    putFilter(w, groups);
    const x = new In(ask(`a query of a host ${jsonText(JSON.parse(Buffer.from(jsonBytes(q)).toString()))}`, 5, w.bytes(tail).u8(0).done()) as Uint8Array);
    if (failed(x)) continue;
    tally(hurt ? "queries that did not meet the damage" : "queries of a host");
    const truth: Truth = { model: m, rows: [...all].filter(([k]) => k[0] === "M").map(([k, v]) => [k.slice(2), v]) };
    if (q.aggregate) checkGroups(truth, q, groups, exactly(x.text())); else checkPages(truth, q, groups, [exactly(x.text())]);
  }
}

/** What scores are made of, to the last bit. */
function scores(r: Rng) {
  const bits = () => (BigInt(r.int(2 ** 32)) << 32n) | BigInt(r.int(2 ** 32)), n = 40, w = new W().u32(n);
  for (let i = 0; i < n; i++) w.u64(r.pick([bits, () => new BigUint64Array(Float64Array.of(1 + r.next() * 10 ** r.int(9)).buffer)[0]!, () => new BigUint64Array(Float64Array.of(1 + r.next() * 2 ** -r.int(50)).buffer)[0]!])());
  w.u32(n); for (let i = 0; i < n; i++) w.u32(r.pick([r.int(50), r.int(70_000), r.int(2 ** 32), 2 ** 32 - 1]));
  w.u32(n); for (let i = 0; i < n; i++) { const c = r.int(2 ** r.int(33)), k = r.int(2 ** r.int(20)); w.u64(r.next() < 0.1 ? bits() : c).u64(r.pick([k, c, Math.floor(c / 2)])).u64(r.next() < 0.1 ? bits() : Math.max(0, Math.floor((c * c) / Math.max(k, 1)) + r.int(3) - 1)); }
  w.u32(n); for (let i = 0; i < n; i++) { const docs = r.int(2 ** r.int(32)); w.u32(1 + r.int(2 ** r.int(20))).u32(r.int(2 ** r.int(24))).u64(r.int(docs + 10)).u64(docs).u64(docs * (1 + r.int(300))); }
  ask("scores", 4, w.done());
  tally("scores", n);
}

/** The vectors that pin the scores of Rust and of the TypeScript packages. */
function vectors() {
  const f = JSON.parse(readFileSync(new URL("../../crates/syncbase-core/tests/fixtures/bm25-vectors.json", import.meta.url), "utf8")), w = new W().u32(f.ln.length);
  for (const c of f.ln) w.u64(BigInt(`0x${c.xBits}`));
  w.u32(f.quantized.length); for (const [n] of f.quantized) w.u32(n);
  const terms = f.cases.flatMap((c: Json) => c.terms);
  w.u32(0).u32(terms.length); for (const t of terms) w.u32(t.tf).u32(t.len).u64(t.df).u64(t.docs).u64(t.tokens);
  const x = new In(ask("vectors", 4, w.done()) as Uint8Array);
  for (const c of f.ln) same("ln of a vector", BigInt(`0x${c.lnBits}`), x.u64());
  for (const [, q] of f.quantized) same("length of a vector", q, x.u32());
  for (const c of f.cases) { let sum = 0; for (const _ of c.terms) sum += new Float64Array(BigUint64Array.of(x.u64()).buffer)[0]!; same("score of a vector", c.scoreBits, new BigUint64Array(Float64Array.of(sum).buffer)[0]!.toString(16).padStart(16, "0")); }
  tally("vectors", f.cases.length);
}

/** Rust's own cases: what its tests assert must hold for the answers, which must be the same. */
function rustCases() {
  for (const c of cases()) {
    const other: Model = { name: "N", fields: [], indexes: [] }, f = new Files(rng(1), [c.model, other], 0, "", 0, 0), held: Rows = new Map(), over: Rows = new Map();
    let seq = 0;
    for (const s of c.steps) {
      if (s === "flush") { f.flushRows(new Map(held)); held.clear(); continue; }
      const key = `M/${s.put}`, old = (s.layer ? over.get(key) : undefined) ?? held.get(key) ?? f.rows.get(key), live = old && !old.deleted ? old : undefined;
      (s.layer ? over : held).set(key, { seq: ++seq, deleted: s.fields === null, groups: s.groups ?? live?.groups ?? [], fields: s.fields ? { ...live?.fields, ...s.fields } : {} });
    }
    const w = new W().u32(0).bytes(schemaJson([c.model, other])).u8(1).u64(32 << 20).u32(1).bytes(f.manifest()).u8(0), calls: Call[] = [];
    const layer = (x: Rows) => { w.u8(0).u32(x.size); for (const [k, row] of x) { w.u8(0).str("M").str(k.slice(2)); putRow(w, row); } };
    layer(held); w.u32(1); layer(over); w.u32(c.asks.length * 2);
    for (const { spec, groups, want } of c.asks) {
      const bad = (what: string, x: unknown): never => { throw new Error(`${c.name}: ${what}\n  ${jsonText(spec)}\n  ${jsonText(x as Json).slice(0, 1500)}`); }, what = () => `${c.name}: ${jsonText(spec)}`;
      const eq = (name: string, a: unknown, b: unknown) => { if (jsonText(a as Json) !== jsonText(b as Json)) bad(`${name}: ${jsonText(a as Json)} expected`, b); };
      w.u8(spec.aggregate ? 2 : 0).bytes(jsonBytes(spec)); putFilter(w, groups ?? null); if (!spec.aggregate) w.u32(100).u8(0); w.u8(0);
      calls.push({ what, check: (x) => {
        if (spec.aggregate && failed(x)) bad("refused", null);
        const pages = spec.aggregate ? [exactly(x.text())] : readPages(x).pages, p = pages[0] ?? bad("no page", null);
        if (want.pages) eq("pages", want.pages, pages.map((q) => q.hits.map((h: Json) => h.id)));
        if (want.ids) eq("ids", want.ids, p.hits.map((h: Json) => h.id));
        if (want.total !== undefined) eq("total", want.total, p.total);
        if (want.next !== undefined) eq("hasNext", want.next, p.hasNext);
        if (want.groups) eq("groups", want.groups.map((g) => Object.entries(g).sort().map(([k, v]) => [k, tagged(v)])), p.groups.map((g: Json) => Object.entries(g.columns).sort()));
        try { want.check?.(p, pages); } catch (e) { bad(String(e), p); }
      } });
      // Its plan and what it reads, with caches of its own.
      w.u8(8).u8(spec.aggregate ? 2 : 0).u8(0).u64(0).u8(0).u8(0).bytes(jsonBytes(spec)); putFilter(w, groups ?? null).u8(0);
      calls.push({ what, check: (x) => {
        x.blob(); readSteps(x, true); x.text();
        const e = JSON.parse(x.text()), n = { ...e.counts, ...e.io };
        countPlan(e);
        if (want.plan && !`${e.selection} ${e.text}`.includes(want.plan)) bad(`plan ${want.plan} expected`, e);
        if (want.explain && !e.text.includes(want.explain)) bad(`${want.explain} expected`, e);
        for (const [k, v] of Object.entries({ ...want.counts, ...want.io })) eq(k, v, n[k]);
        for (const [k, v] of Object.entries(want.atMost ?? {})) if (!(n[k] <= v)) bad(`${k} at most ${v}`, e);
      } });
      tally("Rust's own queries");
    }
    for (const e of engines) e.objects.clear();
    f.load();
    run(1, w.done(), calls);
    tally("Rust's own cases");
  }
  for (const c of merged()) {
    const models = [c.model, { name: "N", fields: [], indexes: [] }], stores = c.parts.map((p, i) => { const f = new Files(rng(1), models, 0, `${i}/`, 0, 0); if (p.flushed.length) f.flushRows(new Map(p.flushed)); return f; });
    const tails = stores.map((f, i) => tailJson(f, c.parts[i]!.held)), manifests = stores.map((f) => f.manifest());
    for (const e of engines) e.objects.clear();
    for (const f of stores) f.load();
    for (const { spec, groups, pages, total } of c.asks) {
      const w = new W().u32(0).bytes(schemaJson(models)).u8(0).u8(0).bytes(jsonBytes(spec));
      putFilter(w, groups ?? null).u8(0).u32(10).u64(0).u32(stores.length);
      stores.forEach((_, i) => w.str(`p${i}`).bytes(manifests[i]!).u32(1).u8(1).bytes(tails[i]!));
      for (const _ of stores) w.u8(0);
      const x = new In(ask(c.name, 2, w.done()) as Uint8Array), got: Json[] = [];
      while (x.left) { x.blob(); if (readSteps(x, false) === null) break; got.push(exactly(x.text())); x.text(); }
      same(`${c.name}: ${jsonText(spec)}`, JSON.stringify(pages), JSON.stringify(got.map((p) => p.hits.map((h: Json) => h.id))));
      if (total !== undefined) same(`${c.name}: total`, total, got[0].total);
      tally("Rust's own queries");
    }
    tally("Rust's own cases");
  }
}

const parts = { layers, views, partitions, cold, scores };
const only = arg("only", "").split(",").filter(Boolean);
const seeds = Number(arg("seeds", "200")), first = Number(arg("from", "1"));
vectors();
rustCases();
for (seed = first; seed < first + seeds; seed++) {
  for (const [name, run] of Object.entries(parts)) if (!only.length || only.includes(name)) run(rng(seed));
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(seen));

/** The reads of `bench:engine` (benchmarks/engine/src/scenario.ts) at its row counts, timed inside Wasm. */
async function bench() {
  const { generateValues, idOf, MODEL, schema, STATUSES, WORDS: words } = await import("../../benchmarks/engine/src/data");
  const count = Number(arg("rows", "50000")), values = generateValues(count), model = schema.models[MODEL] as Json;
  const described = utf8(JSON.stringify({ models: { Issue: { ...model, fields: model.fields.map((f: Json) => ({ fullText: false, ...f })) } } }));
  const issue: Model = { name: MODEL, fields: model.fields.map((f: Json) => ({ name: f.name, type: f.fieldType, indexed: f.indexed, text: !!f.fullText })), indexes: model.indexes };
  const f = new Files(rng(1), [issue], 0, "", count), rows: Rows = new Map(values.map((v, i) => [`${MODEL[0]}/${idOf(i)}`, { seq: 1, groups: [`team:${v.teamId}`], fields: v as Json }]));
  const layer = (some: Rows) => { const w = new W().u8(0).u32(some.size); for (const [k, x] of some) { w.u8(0).str(MODEL).str(k.slice(2)); putRow(w, x); } return w.done(); };
  const empty = f.manifest();
  f.flushRows(new Map(rows), MODEL);
  const flushed = f.manifest();
  for (const e of engines) e.objects.clear();
  f.load();
  const team = (i: number) => ({ type: "eq", field: "teamId", value: `t${(i % 4) * 5}` }), json = (x: Json) => JSON.stringify(tagSpec(x));
  const tagSpec = (x: Json): Json => (Array.isArray(x) ? x.map(tagSpec) : x && typeof x === "object" ? Object.fromEntries(Object.entries(x).map(([k, v]) => [k, k === "value" ? tagged(v as Scalar) : tagSpec(v)])) : x);
  const group = (i: number) => ({ model: MODEL, filter: { type: "and", clauses: [team(i), { type: "eq", field: "status", value: STATUSES[i % STATUSES.length] }] } });
  const ids = Array.from({ length: 5000 }, (_, i) => idOf((i * 7919 + 13) % count)), many = <T>(n: number, g: (i: number) => T) => Array.from({ length: n }, (_, i) => g(i));
  const sets: [string, number, [string, string][], number][] = [
    ["get, repeated", 3, ids.map((x) => [x, ""]), 5000],
    ["count 2,500", 1, many(20, (i) => [json({ model: MODEL, filter: team(i) }), ""]), 20],
    ["list 50 of 2,500, unsorted", 0, many(20, (i) => [json({ model: MODEL, filter: team(i), limit: 50 }), ""]), 20],
    ["list 50 of 2,500 by priority", 0, many(20, (i) => [json({ model: MODEL, filter: team(i), sort: [{ field: "priority", direction: "desc" }], limit: 50 }), ""]), 20],
    ["full text, top 20", 0, many(100, (i) => [json({ model: MODEL, filter: { type: "text", field: "title", query: words[(i * 13) % 300] }, sort: [{ field: "_score", direction: "desc" }], limit: 20 }), ""]), 100],
    ["page 100 of a group of 500", 0, many(40, (i) => [json({ ...group(i), sort: [{ field: "sortKey", direction: "asc" }], limit: 100 }), ""]), 40],
    ["count a group of 500", 1, many(40, (i) => [json(group(i)), ""]), 40],
    ["prefix search, 100 by key", 0, many(100, (i) => [json({ model: MODEL, filter: { type: "and", clauses: [team(i), { type: "text", field: "title", query: words[(i * 13) % 300]!.slice(0, 3), prefix: true }] }, sort: [{ field: "sortKey", direction: "asc" }], limit: 100 }), ""]), 100],
    ["scan an index, 2,500", 2, many(8, (i) => ["teamId", `t${(i % 4) * 5}`]), 8],
  ];
  const calls = new W().u32(sets.reduce((n, s) => n + s[2].length, 0));
  for (const [, code, list] of sets) for (const [a, b] of list) calls.u8(code).str(a).str(b);
  const least = (xs: number[]) => xs.reduce((a, b) => Math.min(a, b)), line = (name: string, us: number[][], n: number) => { const [a, b] = us.map((x) => (least(x) * 1000) / n) as [number, number]; console.log(`${name.padEnd(46)} rust ${a.toFixed(2).padStart(9)} us  blood ${b.toFixed(2).padStart(9)} us  blood/rust ${(b / a).toFixed(2)}`); };
  for (const [state, manifest, held] of [["loaded", empty, layer(rows)], ["flushed", flushed, layer(new Map())]] as const) {
    const input = new W().bytes(described).bytes(manifest).raw(held).raw(calls.done()).done();
    // Cold reads need a view of their own each time.
    const cold: number[][] = [[], []];
    for (let i = 0; i < 3 && !process.argv.includes("--timed"); i++) engines.forEach((e, k) => { const v = new Engine(e.name, arg(e.name)); for (const [key, x] of e.objects) v.objects.set(key, x); const view = v.view(input), t0 = performance.now(); view.run(0, 5000); cold[k]!.push(performance.now() - t0); });
    if (cold[0]!.length) line(`${state}: get, first`, cold, 5000);
    const views = engines.map((e) => e.view(input));
    let at = 0;
    for (const [name, , list] of sets) {
      const times: number[][] = [[], []], to = at + list.length;
      if (!`${state}: ${name}`.includes(arg("timed", ""))) { at = to; continue; }
      const [a, b] = views.map((v) => v.run(at, to)) as [number, number];
      if (a !== b || a <= 0) throw new Error(`bench ${name}: ${a} and ${b}`);
      const rounds = Number(arg("rounds", "15"));
      for (let i = 0; i < rounds; i++) for (const k of i % 2 ? [1, 0] : [0, 1]) {
        // The least of many runs: what else the machine does only adds to one.
        for (const end = performance.now() + 25; performance.now() < end;) { const t0 = performance.now(); views[k]!.run(at, to); times[k]!.push(performance.now() - t0); }
      }
      line(`${state}: ${name}`, times, list.length);
      at = to;
    }
  }
}
if (process.argv.includes("--bench")) await bench();
