/**
 * Sends the same random inputs to the stores, manifests and compactions of the Rust and the Blood
 * engine, and fails on the first different answer; then times both.
 *
 *   bun blood/compare/store.ts --rust <rust.wasm> --blood <blood.wasm> [--seeds 200] [--from 1] [--only objects,log] [--bench]
 */
import { arg, Engine, files, issueRow, rng, type Rng, same, utf8, W } from "./shared";

const rust = new Engine("rust", arg("rust")), blood = new Engine("blood", arg("blood"));
const engines = [rust, blood];
const seen: Record<string, number> = {};
const tally = (what: string, n = 1) => { seen[what] = (seen[what] ?? 0) + n; };
let seed = 0;
const { reseal } = files();

type Answer = Uint8Array | number;

/** The answer of both engines to one call. */
function ask(what: string, op: number, input: Uint8Array): Answer {
  const [a, b] = engines.map((e) => e.store(op, input)) as [Answer, Answer];
  same(`seed ${seed}: ${what}`, a, b);
  return a;
}

const sha = (x: Uint8Array) => `s${new Bun.CryptoHasher("sha256").update(x).digest("hex")}-${x.length.toString(16)}`;

/** Calls of an object store: one in memory, and one over the host's map. */
function objects(r: Rng) {
  const KEYS = ["", "a", "index/1", "index/10", "index/2", "segments/é", "segments/\u{1F600}", "segments/\uFFFD", "segments/x", "z!"];
  const PREFIXES = ["", "index/", "index/1", "segments/", "none", "segments/é"];
  const n = 1 + r.int(40), contents = [0, 1, 55, 56, 63, 64, 65, 300].map((k) => Uint8Array.from({ length: k }, () => r.int(256)));
  const host = r.next() < 0.5, w = new W().u32(n), data = new Map<string, Uint8Array>();
  let version = 0;
  for (let i = 0; i < n; i++) {
    const code = r.pick(host ? [0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9] : [0, 0, 1, 2, 3, 4, 5, 6, 6, 6, 7, 7, 8]), body = r.pick(contents);
    const key = r.pick(code === 5 || code === 8 ? PREFIXES : KEYS);
    const known = code === 8 ? r.pick(KEYS) : host && data.has(key) ? sha(data.get(key)!) : `v${Math.max(0, version - r.int(4))}`;
    const etag = r.next() < 0.6 ? known : r.next() < 0.3 ? "v01" : undefined;
    w.u8(code).str(key).u8(Number(etag !== undefined));
    if (etag !== undefined) w.str(etag);
    w.u64(code === 8 ? r.pick([2n ** 64n - 1n, 0, 1, 2]) : r.pick([0, 0, 1, 56, 300, 2 ** 32])).u64(r.pick([0, 1, 8, 65, 300, 2 ** 31]));
    w.bytes(body);
    if (code === 0 && !key.includes("!")) { data.set(key, body); version++; }
    if (code === 6 && !host) version++;
  }
  for (const e of engines) e.objects.clear();
  const x = ask(host ? "host objects" : "memory objects", host ? 1 : 0, w.done());
  if (typeof x === "number") throw new Error(`seed ${seed}: bad object program`);
  if (host) {
    const [a, b] = engines.map((e) => [...e.objects].map(([k, v]) => `${k}=${sha(v)}`).sort().join()) as [string, string];
    same(`seed ${seed}: what the host holds`, a, b);
    // Rust and Blood agree; so must the host, which may be the one to compute an etag.
    for (const v of data.values()) if (Buffer.from(x).includes(utf8(sha(v)))) tally("content etags the host computes too");
  }
  tally(host ? "calls of a host store" : "calls of a memory store", n);
}

function log(r: Rng) {
  const n = 1 + r.int(20), w = new W().u32(n);
  let next = r.pick([1n, 2n ** 32n, 2n ** 63n]);
  for (let i = 0; i < n; i++) {
    const code = r.int(5), back = next - BigInt(r.int(20)), k = r.int(5);
    w.u8(code).u64(code === 0 ? next : r.pick([0n, back < 0n ? 0n : back, next, 2n ** 64n - 1n])).u64(k);
    if (code === 0) next += BigInt(k + r.int(2));
  }
  if (typeof ask("log", 2, w.done()) === "number") throw new Error(`seed ${seed}: bad log program`);
  tally("log calls", n);
}

type Json = null | boolean | number | bigint | string | Json[] | { [k: string]: Json };
/** JSON text with bigints as integers, as serde_json writes them. */
const jsonText = (x: Json): string => {
  if (typeof x === "bigint") return String(x);
  if (Array.isArray(x)) return `[${x.map(jsonText).join()}]`;
  if (x === null || typeof x !== "object") return JSON.stringify(x);
  return `{${Object.entries(x).map(([k, v]) => `${JSON.stringify(k)}:${jsonText(v)}`).join()}}`;
};
const blob = (x: Json) => new W().bytes(utf8(jsonText(x))).done();

/** Random manifests, in the shapes Rust and the TypeScript hosts write. */
function shapes(r: Rng) {
  const NAMES = ["Issue", "Team", "é", "", "a\"b\\", "\u{1F600}", "tab\t\u0001\u007f\u2028", "10", "9", "__proto_"];
  const name = () => r.pick(NAMES), num = () => r.pick([0, 1, r.int(1e6), 2 ** 53 - 1, 2n ** 53n + 1n, 2n ** 63n, 2n ** 64n - 1n]);
  const list = <T>(n: number, f: (i: number) => T) => Array.from({ length: r.int(n) }, (_, i) => f(i));
  const map = (f: () => Json) => Object.fromEntries(list(4, () => [name(), f()]));
  const u32 = () => r.pick([0, 1, r.int(1000), 2 ** 32 - 1]);
  const footer = () => ({ offset: num(), len: u32(), crc32: u32() });
  const rowKey = () => r.pick([null, { model: name(), id: name() }, { model: name(), id: name() }]);
  const key = () => ({ model: name(), index_name: name(), key_value: name() });
  const ranges = () => map(() => [num(), num()]);
  /** Some defaulted fields left out, some unknown ones put in, and at times the fields in another order. */
  const loose = (x: { [k: string]: Json }, optional: string[]): Json => {
    let e = Object.entries(x).filter(([k]) => !optional.includes(k) || r.next() < 0.8);
    if (r.next() < 0.2) e.splice(r.int(e.length + 1), 0, [r.pick(["dedupMinKey", "partitionId", "Id", "x"]), r.pick<Json>([null, 1.5, -3, "s", [{ a: [] }], { id: 1 }])]);
    if (r.next() < 0.1) e = e.reverse();
    return Object.fromEntries(e);
  };
  let ids = 0;
  const segment = (): Json => loose({
    id: `s${ids++}`, level: r.pick([0, 0, 1, 2, 255]), minSeq: num(), maxSeq: num(), minKey: rowKey(), maxKey: rowKey(), byteSize: num(), rowCount: num(),
    syncGroups: list(3, name), schemaVersion: u32(), footer: footer(),
  }, ["minKey", "maxKey", "syncGroups", "schemaVersion"]);
  const file = (): Json => loose({
    id: name(), minKey: key(), maxKey: key(), docRanges: ranges(), docs: num(), deletes: num(), byteSize: num(), analyzers: map(name), footer: footer(),
  }, ["docRanges", "docs", "deletes", "analyzers"]);
  const run = (): Json => loose({
    id: name(), tier: r.pick([0, 1, 255]), docRanges: ranges(), docs: num(), dead: num(), deletes: num(), byteSize: num(), files: list(3, file),
  }, ["docRanges", "docs", "dead", "deletes", "byteSize", "files"]);
  const index = () => loose({ runs: list(3, run), nextDocId: map(num), stats: map(() => map(() => ({ docs: num(), tokens: num() }))) }, ["runs", "nextDocId", "stats"]);
  const manifest = () => loose({
    generation: r.int(5), headSeq: num(), flushedSeq: num(), tombstoneWatermark: num(), schemaVersion: u32(), segments: list(4, segment), index: index(),
    replay: list(3, () => ({ seq: num(), kind: r.pick(["rows", "evict", "checkpoint"]), object: name(), count: num() })), replica: r.next() < 0.5,
  }, ["schemaVersion", "index", "replay", "replica"]);
  const v2 = () => loose({
    formatVersion: r.next() < 0.95 ? 2 : r.pick([1, 3]), epoch: num(), flushedSeq: num(), l0: list(3, segment), levels: r.pick<Json>([null, "manifests/x.json", map(name)]),
    tombstoneWatermark: num(), schemaVersion: u32(),
  }, ["epoch", "flushedSeq", "l0", "levels", "tombstoneWatermark", "schemaVersion"]);
  return { manifest, v2, segment, list };
}

/** The same text with one thing wrong, or at least unusual. */
function twist(s: string, r: Rng): string {
  const at = r.int(s.length + 1), swap = (from: RegExp, to: string) => {
    const all = [...s.matchAll(from)];
    if (!all.length) return s;
    const m = r.pick(all);
    return s.slice(0, m.index) + to.replace("$", m[0]) + s.slice(m.index + m[0].length);
  };
  switch (r.int(9)) {
    case 0: return s.slice(0, at) + r.pick(["}", "]", ",", '"', "0", "\\", "\n", " ", "\u0001"]) + s.slice(at);
    case 1: return s.slice(0, at) + s.slice(at + 1);
    case 2: return swap(/(?<=[:[,])\d+/g, r.pick(["-1", "-0", "$.0", "1e3", "0$", "18446744073709551616", "4294967296", "256", "null", '"$"', "true", "$ "]));
    case 3: return swap(/"\w+":/g, r.pick(['"id":', '$0,$', '"x":', '"x":{"y":[1,{}]},$', "$ ", ' $', '"\\u0069d":']));
    // Not in unknown fields and variants: `core/json_form.blood` says where Blood is stricter.
    case 4: return swap(/(?<!"(?:dedupMinKey|partitionId|Id|x|kind)":)(?<=:)"[^"\\]*"/g, r.pick(["null", "7", '"\\ud800"', '"\\ud83d\\ude00"', '"\\/\\b\\u00e9"', '"\\q"', '{"rows":1}']));
    case 5: return swap(/\[[^[\]{}]*\]/g, r.pick(["null", "{}", "[1]", "[1,2,3]", "[1,2,]", '["a"]']));
    case 6: return swap(/null/g, r.pick(["{}", "0", '""', "nul"]));
    // Not "[]": serde takes it for a record without required fields, Blood takes no list for a record.
    case 7: return swap(/\{[^{}]*\}/g, r.pick(["null", "[true]", "{}", "$,"]));
    default: return s + r.pick([" ", "\n\t\r ", "x", "{}", "\u00a0"]);
  }
}

function manifests(r: Rng) {
  const f = shapes(r);
  for (const [op, make] of [[3, f.manifest], [4, f.v2]] as const) {
    let s = jsonText(make());
    if (r.next() < 0.6) { s = twist(s, r); tally("unusual manifests"); }
    // What a TypeScript host stores after reading it: large integers are rounded.
    else if (r.next() < 0.3) { s = JSON.stringify(JSON.parse(s)); tally("manifests through a TypeScript host"); }
    const x = ask(`manifest ${s}`, op, new W().bytes(utf8(s)).done());
    if (typeof x === "number") { tally("manifests refused"); continue; }
    tally("manifests");
    // Each reads its own (the same) output back to the same text, and so does a host if it keeps the numbers.
    same(`seed ${seed}: manifest again`, x, ask("manifest again", op, new W().bytes(x).done()));
    JSON.parse(Buffer.from(x).toString());
  }
  const w = new W().raw(blob(f.manifest())), n = 1 + r.int(5);
  w.u32(n);
  let id = 0;
  for (let i = 0; i < n; i++) {
    const add = f.list(3, f.segment), flush = r.next() < 0.5;
    w.u64(r.pick([0, 1, r.int(1000), 2n ** 63n])).raw(blob(add)).u8(Number(flush));
    if (flush) continue;
    const gone = f.list(4, () => `s${id++}`), names = new W().u32(gone.length);
    for (const g of gone) names.str(g);
    w.bytes(names.done()).u64(r.int(6));
  }
  if (typeof ask("manifest program", 5, w.done()) !== "number") tally("manifest changes", n);
}

const tagged = (r: Rng): Json => r.pick<() => Json>([
  () => ({ t: "Null" }), () => ({ t: "Bool", v: r.next() < 0.5 }), () => ({ t: "I64", v: r.pick([0, -1, 7, 2n ** 63n - 1n, -(2n ** 63n), 2 ** 53]) }),
  () => ({ t: "F64", v: r.pick([0, 1.5, -2.25e-7, 1e21, 5e-324, 1e16, 3, 2n ** 64n - 1n]) }), () => ({ t: "String", v: r.pick(["", "x", "é\n", "\u{1F600}"]) }),
  () => ({ t: "Bytes", v: Array.from({ length: r.int(4) }, () => r.int(256)) }), () => ({ t: "Json", v: '{"a":1}' }),
])();

/** Queries as clients send them: `store` answers what was read, and whether it is valid. */
function queries(r: Rng) {
  const name = () => r.pick(["title", "status", "teamId", "_id", "_score", "é", "", "a\0b", "title", "status"]), list = <T>(n: number, f: () => T) => Array.from({ length: r.int(n) }, f);
  const most = (x: { [k: string]: Json | undefined }) => Object.fromEntries(Object.entries(x).filter(([, v]) => v !== undefined)) as Json;
  const maybe = <T>(f: () => T, p = 0.5) => (r.next() < p ? f() : r.next() < 0.3 ? null : undefined), some = <T>(f: () => T, p = 0.5) => (r.next() < p ? f() : undefined);
  const filter = (d: number): Json => {
    const type = r.pick(["all", "eq", "eq", "ne", "in", "notIn", "range", "range", "exists", "prefix", "text", ...(d < 6 ? ["and", "or", "not", "and"] : [])]), field = name(), v = () => tagged(r);
    if (type === "and" || type === "or") return { type, clauses: list(4, () => filter(d + 1)) };
    if (type === "not") return { clause: filter(d + 1), type };
    if (type === "eq" || type === "ne") return { type, field, value: v() };
    if (type === "in" || type === "notIn") return { type, field, values: list(6, v) };
    if (type === "range") return most({ type, field, gt: maybe(v, 0.4), gte: maybe(v, 0.2), lt: maybe(v, 0.4), lte: maybe(v, 0.2) });
    if (type === "text") return most({ type, field: maybe(name), query: "some wor", prefix: some(() => r.next() < 0.5) });
    return type === "prefix" ? { type, field, prefix: "ab" } : type === "exists" ? { type, field } : { type, extra: [1] };
  };
  const sort = () => most({ field: name(), direction: some(() => r.pick(["asc", "desc"])), nulls: some(() => r.pick(["first", "last"])) });
  const stats = (): Json => most({ fields: some(() => ({ title: { docs: 3, tokens: 2n ** 60n } })), df: some(() => ({ title: { b: 1, a: 2 }, "": {} })) });
  const cursor = (): Json => most({ version: 1, model: "Issue", bindingHash: "h", sortValues: list(3, () => tagged(r)), lastId: "i", scoreStats: maybe(stats), partitionScoreStats: some(() => ({ p1: stats(), p0: stats() })) });
  const count = () => r.pick([0, 1, 100, 1001, 100_001, 2 ** 32 - 1]);
  const group = () => ({ name: name(), field: name(), ...r.pick<{ [k: string]: Json }>([{ form: "value" }, { form: "expand" }, { form: "bucket", bucket: r.pick(["hour", "day", "week", "month"]) }]) });
  const measure = () => most({ name: name(), kind: r.pick(["countAll", "count", "sum", "avg", "min", "max"]), field: maybe(name, 0.8), elements: some(() => r.next() < 0.3) });
  const spec = most({
    model: r.pick(["Issue", "Issue", "Issue", ""]), distinctBy: maybe(name, 0.1), filter: maybe(() => filter(0), 0.8), sort: some(() => list(4, sort)), limit: maybe(count), offset: maybe(count),
    after: maybe(cursor, 0.2), includeTotal: some(() => r.next() < 0.5), select: maybe(() => list(3, name)),
    aggregate: maybe(() => most({ groups: some(() => list(4, group)), measures: list(5, measure), having: maybe(() => filter(1)), orderBy: some(() => list(3, sort)), limit: maybe(count) }), 0.3),
  });
  let s = jsonText(spec);
  if (r.next() < 0.3) s = s.replace(r.pick([/"t":"\w+"/g, /"type":"\w+"/g, /"v":[^,}]*/g, /"(asc|last|value|sum)"/g, /"field":/g, /null/g]), (m) => (r.next() < 0.5 ? m : r.pick(['"t":"I64"', '"t":"F64"', '"type":"all"', '"v":1', '"v":null', '"x"', '"Field":', "[]"])));
  // serde takes "[]" for a record without required fields; Blood takes no list for a record.
  s = s.replaceAll('"scoreStats":[]', '"scoreStats":[1]');
  const x = ask(`query ${s}`, 6, new W().bytes(utf8(s)).done());
  if (typeof x === "number") { tally("queries refused"); return; }
  tally(["", "valid queries", "senseless queries", "queries over a limit"][x[x.length - 1]!]!);
}

function values(r: Rng) {
  const two = (n: number) => String(n).padStart(2, "0");
  const time = () => {
    const y = r.pick(["1970", "2024", "2000", "1900", "0000", "9999", "+202", "-001", "20x4"]), date = `${y}-${two(r.int(14))}-${two(r.pick([0, 1, 28, 29, 30, 31, 32]))}`;
    if (r.next() < 0.2) return date;
    const s = `${date}${r.pick(["T", "T", "t", " ", "x"])}${two(r.int(25))}:${two(r.int(61))}:${two(r.int(61))}`;
    const all = s + r.pick(["", "", ".", ".5", ".12", ".1239", ".999999999999999999999999"]) + r.pick(["", "Z", "z", "+02:00", "-14:00", "+14:01", "+-1:30", "+1:300", "Zz", "é"]);
    return r.next() < 0.1 ? all.slice(0, r.int(all.length)) + r.pick(["é", "+", ""]) + all.slice(r.int(all.length)) : all;
  };
  const w = new W(), n = 1 + r.int(4), str = (s: string) => { w.u8(r.pick([4, 4, 4, 6])).str(s); };
  w.u32(n);
  for (let i = 0; i < n; i++) {
    const k = r.int(6);
    if (k < 2) str(time());
    else if (k === 2) str(r.pick(["", "a\0b", "\0", "é".repeat(1022), "\u{1F600}".repeat(1023), "x".repeat(1024), "plain"]));
    else if (k === 3) w.u8(5).bytes(new Uint8Array(r.pick([0, 3, 2046, 2047, 2048])));
    else if (k === 4) w.u8(2).num(8, (d, a) => d.setBigInt64(a, r.pick([0n, -1n, 2n ** 53n + 1n, -(2n ** 63n), 2n ** 63n - 1n]), true));
    else w.u8(3).num(8, (d, a) => d.setFloat64(a, r.pick([0, -0, 1.5, NaN, Infinity, -Infinity, 1e300, -1e300, 2 ** 63, 5e-324]), true));
  }
  w.str(r.pick(["", "a", "a\u{10FFFF}", "\uD7FF", "\u{10FFFF}\u{10FFFF}", "é".repeat(1023), "é".repeat(1024), "x".repeat(1023) + "y", "\x7f"]));
  const ms = r.pick([0n, BigInt(r.int(2 ** 31)) * BigInt(r.int(2 ** 31)) - 2n ** 60n, BigInt(r.int(2 ** 31)) * 1000n, -(2n ** 63n) + BigInt(r.int(2 ** 31)), 2n ** 63n - 1n, -1n, -62167219200001n]);
  if (typeof ask("canonical values", 7, w.num(8, (d, a) => d.setBigInt64(a, ms, true)).done()) === "number") throw new Error(`seed ${seed}: bad values`);
  tally("canonical values", n);
}

type Field = { name: string; indexed: boolean; text: boolean; codec?: string };
type Schema = { name: string; fields: Field[]; indexes: { name: string; fields: string[] }[] }[];
/** A store as its manifest has it: segments in chains of disjoint keys, oldest first. */
type Store = { chains: string[][]; index: string; levels: string | null };

/** Reads the records of an answer. */
class In {
  private at = 0;
  private readonly d: DataView;
  constructor(readonly x: Uint8Array) { this.d = new DataView(x.buffer, x.byteOffset, x.length); }
  get left() { return this.x.length - this.at; }
  u8() { return this.x[this.at++]!; }
  u32() { this.at += 4; return this.d.getUint32(this.at - 4, true); }
  text() { const n = this.u32(); this.at += n; return Buffer.from(this.x.subarray(this.at - n, this.at)).toString(); }
  rest() { return this.x.slice(this.at); }
}

const ids = (s: Store) => s.chains.flat().map((x) => JSON.parse(x).id as string);
const runIds = (index: string) => ((JSON.parse(index).runs ?? []) as { id: string }[]).map((x) => x.id);

/** The life of one store in each engine: they do the same, and hand their stores to each other. */
function history(r: Rng) {
  const t = r.pick([0, 0, 0, 1]), target = r.pick([1, 2 ** 40, 2 ** 40, 3000]), exact = target !== 3000;
  const starts = r.pick([[0, 0], [2 ** 32 - 30, 7], [2n ** 53n + 1n, 0], [2n ** 63n - 3000n, 0]]);
  const start = `{"nextDocId":{"Issue":${starts[0]},"Task":1000000,"Team":${starts[1]}}}`;
  const stores: Store[] = engines.map(() => ({ chains: [], index: starts[0] ? start : '{"runs":[]}', levels: null }));
  for (const e of engines) e.objects.clear();
  let seq = 0, number = 0, version = 1, built = true;
  const name = (what: string) => `${what}${number++}`;
  const flag = (p = 0.5) => r.next() < p;

  const someSchema = (): Schema => ["Issue", "Task", "Team"].map((model) => ({
    name: model,
    fields: [
      ...["title", "body", "status", "rank", "headline"].map((f): Field => ({ name: f, indexed: flag(), text: f !== "rank" && flag() })),
      { name: "votes", indexed: false, text: false, codec: r.pick(["pn_counter", "PN-Counter"]) }, { name: "note", indexed: false, text: false, codec: "yjs" },
    ],
    indexes: [["by_rank", ["status", "rank"]], ["same", ["body"]], ["solo", ["rank"]]].filter(() => flag()).map(([n, fields]) => ({ name: n as string, fields: fields as string[] })),
  }));
  let schema = someSchema();
  const putSchema = (w: W) => {
    w.u32(schema.length);
    for (const m of schema) {
      w.str(m.name).u32(m.fields.length);
      for (const f of m.fields) { w.str(f.name).u8(Number(f.indexed)).u8(Number(f.text)).u8(Number(!!f.codec)); if (f.codec) w.str(f.codec); }
      w.u32(m.indexes.length);
      for (const i of m.indexes) { w.str(i.name).u32(i.fields.length); for (const f of i.fields) w.str(f); }
    }
    return w;
  };
  const schemaJson = () => ({ models: Object.fromEntries(schema.map((m) => [m.name, {
    name: m.name, fields: m.fields.map((f) => ({ name: f.name, fieldType: f.codec ? "crdt" : "string", indexed: f.indexed, ...(f.codec ? { crdtCodec: f.codec } : {}), fullText: f.text })), indexes: m.indexes,
  }])) });
  const putStore = (s: Store, segments = s.chains.flat()) => {
    const w = putSchema(new W().u32(t)).u32(version).bytes(utf8(`[${segments.join()}]`)).bytes(utf8(s.index)).u8(Number(s.levels !== null));
    return s.levels === null ? w : w.bytes(utf8(s.levels));
  };

  /** What a manifest entry says, but for what compression decides; and where files end, if that is left open. */
  const plain = (json: string) => exact ? json.replace(/"byteSize":\d+/g, "").replace(/"footer":\{[^}]*\}/g, "")
    : JSON.stringify(JSON.parse(json, (k, v) => (k === "byteSize" || k === "footer" || k === "files" ? undefined : v)));
  const both = (what: string, texts: string[], how = plain) => same(`seed ${seed}: ${what}`, how(texts[0]!), how(texts[1]!));
  /** Has both engines do a step on their stores. An error must be the same, and ends the step. */
  const step = (what: string, op: number, input: (s: Store) => W): In[] | number => {
    const [a, b] = engines.map((e, i) => e.store(op, input(stores[i]!).done())) as [Answer, Answer];
    if (typeof a === "number" || typeof b === "number") { same(`seed ${seed}: ${what}`, a, b); tally(`${what}: refused`); return a as number; }
    tally(what);
    return [new In(a), new In(b)];
  };
  /** The same, for a step that must not fail in a store that is whole. */
  const must = (what: string, op: number, input: (s: Store) => W): In[] => {
    const x = step(what, op, input);
    if (typeof x === "number") throw new Error(`seed ${seed}: ${what} failed (${x})`);
    return x;
  };
  const rest = (what: string, x: In[]) => same(`seed ${seed}: ${what}`, x[0]!.rest(), x[1]!.rest());

  const words = ["sync", "Search", "ΟΔΟΣ", "istanbul", "a", "é", "42", "the", "the"];
  const text = () => Array.from({ length: r.int(7) }, () => r.pick(words)).join(r.pick([" ", "-", ", "]));
  const counts = (of: string) => { const w = new W().raw(utf8("SBW\x01")).u8(9).u8(2); for (const k of ["p", "n"]) w.u8(1).raw(utf8(k)).u8(9).u8(1).u8(of.length).raw(utf8(of)).u8(4).u32(1 + r.int(9)); return w.done(); };
  const model = () => r.pick(["Issue", "Issue", "Issue", "Team", "Task", "__sb_dedup"]);
  const partitions = ["p0", "p1", "p2"];
  /** The change that one write makes to a row. */
  const change = (w: W, m: string, id: string) => {
    seq++;
    const kind = r.pick(["put", "put", "patch", "patch", "delete", "stray"]), put = kind === "put" || m === "__sb_dedup", gone = !put && kind === "delete";
    const partition = put && flag(0.6);
    w.str(m).str(id).u64(seq).u8(Number(gone) | (Number(kind === "stray" && !put) << 1) | (Number(partition) << 2));
    if (gone) w.u64(seq);
    if (partition) w.str(r.pick(partitions));
    w.u64(put ? seq : 0);
    const groups = put || flag(0.1) ? ["g:1", "g:2", "u:é"].filter(() => flag(0.4)) : null;
    w.u64(groups ? seq : 0).u32(groups?.length ?? 0);
    for (const g of groups ?? []) w.str(g);
    const fields: [string, () => void][] = m === "__sb_dedup" ? [
      ["createdAt", () => { w.u8(0).u8(3).num(8, (d, a) => d.setFloat64(a, r.pick([seq * 10, seq * 10, NaN, -1, 1e300]), true)); }],
      ["seq", () => { if (flag()) w.u8(0).u8(2).u64(seq); else w.u8(0).u8(4).str("none"); }],
    ] : gone ? [] : [
      ["body", () => { w.u8(0).u8(4).str(text()); }], ["headline", () => { w.u8(0).u8(4).str(text()); }],
      ["note", () => { w.u8(1).u64(0).bytes(new Uint8Array()).u32(2).u64(seq).bytes(Uint8Array.of(r.int(3))).u64(seq).bytes(Uint8Array.of(r.int(3))); }],
      ["rank", () => { if (flag()) w.u8(0).u8(2).u64(r.int(9)); else w.u8(0).u8(3).num(8, (d, a) => d.setFloat64(a, r.pick([1.5, -2, 7]), true)); }],
      ["status", () => { if (flag(0.1)) w.u8(0).u8(0); else w.u8(0).u8(4).str(r.pick(["todo", "done", "do\0ing"])); }],
      ["title", () => { w.u8(0).u8(4).str(text()); }],
      ["votes", () => { w.u8(1).u64(0).bytes(flag(0.2) ? counts("base") : new Uint8Array()).u32(1).u64(seq).bytes(counts(r.pick(["x", "y"]))); }],
    ];
    const some = fields.filter(() => flag(put ? 0.7 : 0.3));
    w.u32(some.length);
    for (const [f, write] of some) { w.str(f).u64(seq); write(); }
    tally(`rows ${put ? "put" : kind}`);
  };

  const flush = (what = "flushes") => {
    const n = r.pick([1, 3, 10, 40, flag(0.1) ? 300 : 5]), keys = new Map<string, [string, string]>();
    while (keys.size < n) { const m = model(), id = `${flag(0.1) ? "x" : "row-"}${r.int(n > 40 ? 400 : 50)}`; keys.set(`${m}/${id}`, [m, id]); }
    if (n === 3 && flag(0.05)) keys.set("again", [...keys.values()][0]!);
    const segment = name("s"), file = name("i"), block = r.pick([512, 4096, 16384]), rows = new W().u32(keys.size);
    for (const [m, id] of keys.values()) change(rows, m, id);
    const x = step(what, 8, (s) => putStore(s).str(segment).str(file).u32(block).raw(rows.done()));
    if (typeof x === "number") return;
    const metas = x.map((a) => a.text()), updates = x.map((a) => a.text()), next = x.map((a) => a.text());
    both("flushed segment", metas); both("index update", updates); both("index after a flush", next); rest("documents of a flush", x);
    stores.forEach((s, i) => { s.chains.push([metas[i]!]); s.index = next[i]!; });
    jsonOf(2, updates);
  };

  /** Both read what each wrote, and at times something unusual. */
  const jsonOf = (kind: number, texts: string[], complete = true, indexes?: string[]) => {
    texts.forEach((s, i) => {
      if (flag(0.7)) return;
      const read = (x: string) => { const w = new W().u8(kind); if (indexes) w.bytes(utf8(indexes[i]!)); return w.bytes(utf8(x)).done(); };
      const x = twist(s, r), a = ask(`index JSON ${kind} ${x}`, 18, read(x));
      tally(typeof a === "number" ? "index JSON refused" : "index JSON");
      const again = ask("index JSON again", 18, read(s)) as Uint8Array;
      if (complete) same(`seed ${seed}: index JSON again`, utf8(s), again.slice(4));
    });
  };

  const compact = (all = flag(0.4), migrations?: Json) => {
    const n = stores[0]!.chains.length, lo = all ? 0 : r.int(n), hi = all ? n : lo + 1 + r.int(n - lo), whole = lo === 0 && hi === n;
    if (!n) return;
    const id = name("c"), mark = whole ? r.int(seq + 1) : 0, stream = flag();
    const x = must(migrations ? "compactions that migrate" : "compactions", 9, (s) => {
      const w = putStore(s, s.chains.slice(lo, hi).flat()).u64(mark).u8(Number(!!migrations));
      if (migrations) w.u32(version);
      w.u8(Number(!!migrations));
      if (migrations) w.bytes(utf8(jsonText(migrations)));
      return w.str(id).u8(1).u8(Number(stream));
    });
    const metas = x.map((a) => a.text());
    both("compacted segment", metas);
    stores.forEach((s, i) => s.chains.splice(lo, hi - lo, [metas[i]!]));
  };

  const mergeRows = () => {
    const n = stores[0]!.chains.length;
    if (!n) return;
    if (flag(0.6)) share();
    const lo = flag(0.6) ? 0 : r.int(n), hi = lo + 1 + r.int(n - lo), prefix = name("m"), interrupt = flag();
    const range = (x: string) => { const m = JSON.parse(x); return m.minKey ? [m.minKey, m.maxKey] as { model: string; id: string }[] : null; };
    const block = r.pick([512, 16384]), ahead = r.pick([0, 1, 2000, 262_144]), groups = r.pick([64, 2]), located = flag(), known = flag(0.7), prune = flag(0.7) ? r.int(seq + 2) : null;
    const before = flag(0.4) ? r.int(seq + 1) : null, since = flag(0.4) ? r.int(seq * 10 + 1) : null, fold = flag();
    const alike = stores[0]!.chains.flat().join() === stores[1]!.chains.flat().join();
    const asJson = flag(), split = flag(0.3), odd = r.next();
    /** The spec as a host writes it. */
    const mergeJson = (chains: string[][], others: { model: string; id: string }[][], id = prefix, resume = {}) => {
      const file = (f: string) => {
        const m = JSON.parse(f), k = known ? range(f) : null;
        const keys = k ? (split ? { minKey: k[0], maxKey: k[0], dedupMinKey: k[1], dedupMaxKey: k[1] } : { minKey: k[0], maxKey: k[1] }) : odd < 0.5 ? { maxKey: null } : {};
        return { key: m.id, byteSize: m.byteSize, ...(located ? { footer: m.footer } : {}), ...keys };
      };
      return JSON.stringify({
        inputs: chains.map((c) => c.map(file)), targetLevel: 2, schemaVersion: version, blockSize: block, maxSegmentBytes: target, readAheadBytes: ahead, maxSyncGroups: groups, idPrefix: id, ...resume,
        ...(prune !== null ? { pruneTombstones: true, tombstoneWatermark: prune } : odd < 0.5 ? { tombstoneWatermark: seq } : {}), deeperRanges: others.map(([minKey, maxKey]) => ({ minKey, maxKey })),
        dedupBeforeSeq: before, dedupBeforeCreatedAtMs: since, compactBuiltinCrdts: fold, schema: schemaJson(), extra: 1,
      });
    };
    const some = stores[0]!.chains.slice(lo, hi).flat().map(range).filter((k) => !!k);
    if (asJson && some.length) {
      // A host goes on from a key and a number that it kept. Only the answers count, not the files.
      const resume = { resumeAfterKey: r.pick(r.pick(some)!), startOutputNum: r.int(3) };
      const x = must("row merges resumed from JSON", 10, (s) => new W().u32(t).u8(1).bytes(utf8(mergeJson(s.chains.slice(lo, hi), [], "resumed", resume))).u8(0));
      if (exact) for (;;) {
        const metas = x.map((a) => a.text());
        both("output of a resumed row merge", metas);
        if (!metas[0]) break;
      }
      for (const e of engines) for (const k of [...e.objects.keys()]) if (k.startsWith("resumed")) e.objects.delete(k);
    }
    if (asJson) tally("row merges from JSON");
    const x = must(interrupt ? "row merges, interrupted" : "row merges", 10, (s) => {
      const others = [...s.chains.slice(0, lo), ...s.chains.slice(hi)].flat().map(range).filter((k) => !!k);
      if (asJson) return new W().u32(t).u8(1).bytes(utf8(mergeJson(s.chains.slice(lo, hi), others))).u8(Number(interrupt));
      const w = putSchema(new W().u32(t).u8(0)).u8(2).u32(block).u32(version).str(prefix).u64(target).u64(ahead).u32(groups).u32(hi - lo);
      for (const chain of s.chains.slice(lo, hi)) {
        w.u32(chain.length);
        for (const f of chain) {
          const k = range(f);
          w.str(JSON.parse(f).id).u8(Number(located)).u8(Number(known && !!k));
          if (known && k) w.str(k[1]!.model).str(k[1]!.id);
        }
      }
      w.u8(Number(prune !== null)); if (prune !== null) w.u64(prune);
      w.u32(others.length);
      for (const k of others) for (const x of k!) w.str(x.model).str(x.id);
      w.u8(Number(before !== null)); if (before !== null) w.u64(before);
      w.u8(Number(since !== null)); if (since !== null) w.u64(since);
      return w.u8(Number(fold)).u8(Number(interrupt));
    });
    const metas = x.map((a) => { const out: string[] = []; for (let s = a.text(); s; s = a.text()) out.push(s); return out; });
    if (exact) same(`seed ${seed}: outputs of a row merge`, metas[0]!.length, metas[1]!.length);
    if (exact) metas[0]!.forEach((m, i) => both("output of a row merge", [m, metas[1]![i]!]));
    // Only over the same files are the ranges asked for the same.
    if (alike && exact) { rest("account of a row merge", x); tally("row merges with equal requests"); }
    tally("row merge outputs", metas[0]!.length);
    stores.forEach((s, i) => s.chains.splice(lo, hi - lo, ...(metas[i]!.length ? [metas[i]!] : [])));
  };

  const layout = (x: In[]) => {
    const runs = x.map((a) => a.text()), levels = x.map((a) => (a.u8() ? a.text() : null));
    both("layout", runs);
    if (exact) both("levels", levels.map(String));
    if (levels[0] !== null) jsonOf(1, levels as string[]);
    return { runs, levels };
  };
  /** Swap a finished job in, after what landed since it began. */
  const land = (what: string, base: Store[], replaced: string[][], l: { runs: string[]; levels: (string | null)[] }, stats?: string[]) => {
    const key = l.levels[0] === null ? null : name("levels");
    const x = step(what, 12, (s) => {
      const i = stores.indexOf(s), w = new W().bytes(utf8(base[i]!.index)).bytes(utf8(s.index)).bytes(utf8(`{"runs":${l.runs[i]}}`)).u32(replaced[i]!.length);
      for (const id of replaced[i]!) w.str(id);
      w.u8(Number(key !== null)); if (key !== null) w.str(key);
      w.u8(Number(!!stats)); if (stats) w.bytes(utf8(stats[i]!));
      return w;
    });
    if (typeof x === "number") return false;
    same(`seed ${seed}: ${what}: lost`, x[0]!.left, x[1]!.left ? x[0]!.left || -1 : 0);
    if (!x[0]!.left) { tally(`${what}: lost`); return false; }
    const next = x.map((a) => a.text());
    both(what, next);
    stores.forEach((s, i) => { s.index = next[i]!; s.levels = l.levels[i]!; });
    jsonOf(0, next);
    return true;
  };
  const snapshot = () => stores.map((s) => ({ ...s }));
  const indexJob = () => {
    const base = snapshot(), fan = r.pick([2, 2, 3, 8]), force = flag(0.2), prefix = name("j"), ahead = r.pick([1, 5000, 262_144]), interrupt = flag();
    const x = must("index steps", 11, (s) => putStore(s).u32(fan).u8(Number(force)).u64(target).u64(ahead).str(prefix).u8(Number(interrupt)));
    same(`seed ${seed}: a step is due`, x[0]!.u8(), x[1]!.u8());
    if (!x[0]!.left && !x[1]!.left) return;
    const jobs = x.map((a) => a.text()), specs = x.map((a) => a.text());
    both("job", jobs); both("merge spec", specs); jsonOf(4, specs);
    const at = `"resumeAfterKey":{"model":"Issue","index_name":"${r.pick(["", "status"])}","key_value":"a\\u0000"},"startOutputNum":${1 + r.int(9)}`;
    jsonOf(4, specs.map((s) => s.replace('"startOutputNum":0', at))); jsonOf(3, [JSON.stringify(schemaJson())], false);
    jsonOf(5, jobs, base[0]!.levels === null, base.map((s) => s.index));
    tally(`index steps ${["to merge", "to reclaim", "forced"][x[0]!.u8()]}${interrupt ? ", interrupted" : ""}`); x[1]!.u8();
    const inputs = x.map((a) => Array.from({ length: a.u32() }, () => a.text()));
    same(`seed ${seed}: inputs of a step`, inputs[0]!.join(), inputs[1]!.join());
    const l = layout(x);
    if (flag(0.5)) for (let i = r.int(3); i >= 0; i--) flush("flushes that land in a job");
    if (flag(0.1)) rebuild();
    land("index steps swapped in", base, inputs, l);
  };
  const rebuild = (landing = flag(0.4)) => {
    const base = snapshot(), budget = r.pick([1, 3000, 3000, 2 ** 30]), prefix = name("b"), interrupt = flag();
    const x = step("rebuilds", 13, (s) => putStore(s).u64(budget).u64(target).str(prefix).u8(Number(interrupt)));
    if (typeof x === "number") return false;
    same(`seed ${seed}: documents of a rebuild`, x[0]!.u32(), x[1]!.u32()); x.forEach((a) => a.u32());
    const l = layout(x), stats = x.map((a) => a.text());
    both("result of a rebuild", stats);
    if (landing) flush("flushes that land in a job");
    return land("rebuilds swapped in", base, base.map((s) => runIds(s.index)), l, stats);
  };
  const migrate = () => {
    const from = version++;
    schema = someSchema();
    const m = () => r.pick(["Issue", "Team", "Task"]), f = () => r.pick(["title", "body", "status", "rank", "headline"]);
    const steps = Array.from({ length: 1 + r.int(4) }, () => r.pick<() => Json>([
      () => ({ kind: "addField", model: m(), field: f(), defaultValue: r.pick<Json>(["new", 3, null]) }), () => ({ kind: "renameField", model: m(), from: f(), to: f() }),
      () => ({ kind: "dropField", model: m(), field: f() }), () => ({ kind: "castField", model: m(), field: f(), toKind: r.pick(["string", "int", "float", "bool"]) }),
      () => ({ kind: "renameModel", from: "Team", to: "Task" }), () => ({ kind: "dropModel", model: r.pick(["Task", "None"]) }),
      () => ({ kind: "recomputeSyncGroups", model: m(), templates: ["t:{status}", "{id}"] }),
    ])());
    built = false;
    compact(true, { irVersion: 1, schemaVersion: version, schemaHash: "h", models: [], commands: [], migrations: [{ fromVersion: from, toVersion: version, steps }] });
    // An index of the old schema: only that both say the same.
    if (flag(0.3)) { verify(); flush("flushes before a rebuild"); }
    built = rebuild(false);
  };
  const evict = () => {
    const p = r.pick(partitions), segment = name("e"), file = name("i");
    const x = must("evictions", 16, (s) => putStore(s).str(p).str(segment).str(file));
    const [old, metas, now, index, stats] = [0, 1, 2, 3, 4].map(() => x.map((a) => a.text())) as [string[], string[], string[], string[], string[]];
    both("deleted before", old, String); both("segment after an eviction", metas); both("deleted after", now, String); both("index after an eviction", index);
    both("recount", stats, String);
    stores.forEach((s, i) => { s.chains = [[metas[i]!]]; s.index = index[i]!; s.levels = null; });
  };
  const reads = () => {
    const all = stores.map(ids);
    if (!all[0]!.length || all[0]!.length !== all[1]!.length) return;
    const k = r.int(all[0]!.length), w = new W().u64(r.pick([0, 3000, 1e6])), n = 1 + r.int(12);
    w.u32(n);
    for (let i = 0; i < n; i++) {
      const id = () => `${r.pick(["row-", "row-", "x", ""])}${r.int(60)}`;
      if (flag(0.6)) { w.u8(1).str(model()).str(id()).u8(Number(flag(0.2))); continue; }
      w.u8(0).str(r.pick([model(), "J", ""]));
      for (let e = 0; e < 2; e++) { const some = flag(); w.u8(Number(some)); if (some) w.str(id()); }
    }
    if (exact) rest("reads of a segment", must("reads of a segment", 17, (s) => new W().u32(t).str(all[stores.indexOf(s)]![k]!).raw(w.done())));
  };

  /** Writing an index file in steps that stop after some work, at times with lists that want a step of their own. */
  const inSteps = () => {
    const times = r.pick([1, 1, 1, flag(0.2) ? 40 : 2]), budget = r.pick([1, 8, 100, 2 ** 40]);
    rest("index files written in steps", must("index files written in steps", 19, (s) => putStore(s).u32(times).u64(budget)));
  };

  /** Rows, index contents and the check of the store. */
  function verify() {
    rest("rows and lists", must("comparisons of whole stores", 15, putStore));
    const x = must(built ? "checks" : "checks with an old index", 14, (s) => putStore(s).u8(Number(built)));
    const report = Buffer.from(x[0]!.rest()).toString();
    // Without files the counts are the same; how many files there are depends on compression.
    const how = (a: In) => { const s = Buffer.from(a.rest()).toString(); return exact ? s : s.replace(/"(indexFiles|segments)":\d+/g, ""); };
    same(`seed ${seed}: check`, how(x[0]!), how(x[1]!));
    if (built && report[0] !== "{") throw new Error(`seed ${seed}: the store breaks rule ${report.charCodeAt(0)}`);
  }
  /** Drop every object that the manifests no longer name. */
  const collect = () => stores.forEach((s, i) => {
    const files = new Set([s.index, s.levels ?? "{}"].flatMap((x) => { const runs = JSON.parse(x).runs ?? {}; return (Array.isArray(runs) ? runs.map((q) => q.files ?? []) : Object.values(runs)).flat() as { id: string }[]; }).map((f) => `index/${f.id}.sbidx`));
    const keep = new Set([...ids(s), ...files]);
    for (const k of engines[i]!.objects.keys()) if (!keep.has(k)) engines[i]!.objects.delete(k);
  });
  const load = (e: Engine, files: Map<string, Uint8Array>) => { e.objects.clear(); for (const [k, v] of files) e.objects.set(k, v); };
  /** Both go on with the store of one. */
  function share() {
    const i = r.int(2);
    load(engines[1 - i]!, new Map(engines[i]!.objects));
    Object.assign(stores[1 - i]!, { ...stores[i]!, chains: stores[i]!.chains.map((c) => [...c]) });
    tally(`stores of ${engines[i]!.name} that both go on with`);
  }
  const swap = () => {
    const files = engines.map((e) => new Map(e.objects));
    engines.forEach((e, i) => load(e, files[1 - i]!));
    stores.reverse();
    tally("stores handed to the other engine");
  };

  flush();
  for (let i = 4 + r.int(14); i > 0; i--) {
    r.pick([flush, flush, flush, flush, compact, mergeRows, mergeRows, indexJob, indexJob, indexJob, rebuild, migrate, evict, reads, inSteps, swap, share, collect, verify])();
  }
  if (!built) built = rebuild(false);
  collect(); swap(); verify();
  tally("histories");
  const again = (s: Store) => { const w = putStore(s).str("again").str("again").u32(4096).u32(30); for (let i = 0; i < 30; i++) change(w, i < 15 ? "Issue" : "Team", `row-${i}`); return w; };
  const one = (key: string) => putSchema(new W().u32(t).u8(0)).u8(2).u32(512).u32(version).str("again").u64(1).u64(2000).u32(64).u32(1).u32(1).str(key).u8(0).u8(0).u8(0).u32(0).u8(0).u8(0).u8(1).u8(0);
  if (built) damage(r, t, stores, (s) => putStore(s).u8(1), again, one, share);
}

/** Checks of a store that is not whole: both must name the same rule. */
function damage(r: Rng, t: number, stores: Store[], input: (s: Store) => W, again: (s: Store) => W, one: (key: string) => W, share: () => void) {
  share();
  const store = stores[0]!, files = rust.objects;
  if (!files.size) return;
  /** Jobs that read the damaged segment `key`: both fail, or neither does. Blood may fail where Rust reads on or traps. */
  const work = (s: Store, key: string, refused: boolean) => {
    const all = input(s).done().slice(0, -1), merge = one(key).done();
    for (const [what, op, data] of [["compaction", 9, new W().raw(all).u64(0).u8(0).u8(0).str("again").u8(1).u8(r.int(2)).done()], ["row merge", 10, merge], ["rebuild", 13, new W().raw(all).u64(3000).u64(1).str("again").u8(0).done()]] as const) {
      let a: Answer | "trap" = "trap";
      try { a = rust.store(op, data); } catch { tally(`traps of Rust in a damaged ${what}`); }
      const b = blood.store(op, data);
      if (typeof b === "number" && (a === "trap" || (refused && typeof a !== "number"))) { tally(`damaged ${what}s that only Blood refuses`); continue; }
      if (typeof a === "number" || typeof b === "number") { same(`seed ${seed}: ${what} over damage fails`, typeof a, typeof b); tally(`damaged ${what}s that fail`); } else tally(`damaged ${what}s that succeed`);
    }
  };
  for (let i = 0; i < 6; i++) {
    const s: Store = { ...store, chains: store.chains.map((c) => [...c]) }, undo = new Map(files), key = r.pick([...files.keys()]), hurt = r.int(files.get(key)!.length);
    const num = (text: string, of: RegExp) => { const all = [...text.matchAll(of)]; if (!all.length) return text; const m = r.pick(all), at = m.index + m[0].length - m[1]!.length; return text.slice(0, at) + String(BigInt(m[1]!) + r.pick([1n, 1n, BigInt(m[1]!) ? -1n : 1n])) + text.slice(at + m[1]!.length); };
    let bad: Uint8Array | null = null;
    switch (r.int(9)) {
      case 0: for (const e of engines) e.objects.delete(key); break;
      case 1: case 2: bad = t ? files.get(key)!.map((x, at) => (at === hurt ? x ^ 8 : x)) : reseal(files.get(key)!, r); for (const e of engines) e.objects.set(key, bad); break;
      case 3: s.index = num(s.index, r.pick([/"(?:dead|docs|deletes|tokens)":(\d+)/g, /"tier":(\d+)/g, /"nextDocId":\{[^}]*?:(\d+)/g, /"docRanges":\{"\w+":\[(\d+)/g])); break;
      case 4: if (s.levels) s.levels = num(s.levels, /"(?:docs|deletes|byteSize)":(\d+)/g); break;
      case 5: s.chains.splice(r.int(s.chains.length), 1); break;
      case 6: { const x = JSON.parse(s.index); if (/\d{16}/.test(s.index)) break; if (r.next() < 0.5) x.runs.splice(r.int(x.runs.length), 1); else x.runs.reverse(); s.index = JSON.stringify(x); break; }
      case 7: {
        // An index that was lost with its counters: new documents get the numbers of old ones.
        const x = new In(rust.store(8, again({ ...s, index: '{"runs":[]}', levels: null }).done()) as Uint8Array), meta = x.text();
        x.text(); s.index = x.text(); s.levels = null; s.chains.push([meta]);
        for (const k of ["again", "index/again.sbidx"]) { const v = files.get(k); if (v) blood.objects.set(k, v); }
        break;
      }
      default: { const c = r.int(s.chains.length); if (s.chains[c]?.length) s.chains[c]![0] = num(s.chains[c]![0]!, /"byteSize":(\d+)/g); }
    }
    const [a, b] = engines.map((e) => e.store(14, input(s).done())) as [Answer, Answer];
    // `index.ts` establishes what Blood refuses on purpose: rows that contradict their footer.
    const id = new W().u32(0).str(key).str("").str("");
    const refused = bad && !t && key[0] !== "i" && b instanceof Uint8Array && b[0] === 2 && rust.index(1, id.bytes(bad).done()) === -5;
    if (refused) tally("damaged stores refused by design");
    else same(`seed ${seed}: check of a damaged store`, a, b);
    if (!refused && a instanceof Uint8Array) tally(a.length > 1 ? "damaged stores that pass" : `stores that break rule ${a[0]}`);
    if (typeof a === "number") tally("manifests that name no files");
    if (bad && key[0] !== "i") work(s, key, refused || (!t && rust.index(1, new W().u32(0).str(key).str("").str("").bytes(bad).done()) === -5));
    for (const e of engines) { e.objects.clear(); for (const [k, v] of undo) e.objects.set(k, v); }
  }
}

const parts = { objects, log, manifests, queries, values, history };
const only = arg("only", "").split(",").filter(Boolean);
const seeds = Number(arg("seeds", "200")), first = Number(arg("from", "1"));
for (seed = first; seed < first + seeds; seed++) {
  for (const [name, run] of Object.entries(parts)) if (!only.length || only.includes(name)) run(rng(seed));
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(seen));

if (process.argv.includes("--bench")) {
  // Five consolidations of an issue tracker, 100,000 rows in all, a fifth of which later ones change.
  const r = rng(7), none = new W().u32(0).u32(1).str("Issue").u32(8), each = 20_000;
  const fields: [string, number, number][] = [["assigneeId", 1, 0], ["createdAt", 1, 0], ["description", 0, 1], ["priority", 1, 0], ["status", 1, 0], ["teamId", 1, 0], ["title", 0, 1], ["votes", 0, 0]];
  for (const [f, indexed, text] of fields) none.str(f).u8(indexed).u8(text).u8(0);
  const schema = none.u32(1).str("team_status").u32(2).str("teamId").str("status").u32(1).done();
  const input = (segments: string[], index: string) => new W().raw(schema).bytes(utf8(`[${segments.join()}]`)).bytes(utf8(index)).u8(0);
  const segments: string[] = [];
  let index = '{"runs":[]}';
  for (const e of engines) e.objects.clear();
  for (let i = 0; i < 5; i++) {
    const ids = [...Array(each).keys()].map((k) => i * each + k), again = i ? Array.from({ length: each / 4 }, () => r.int(i * each)) : [];
    const all = [...new Set([...again, ...ids])], w = input(segments, index).str(`s${i}`).str(`i${i}`).u32(16384).u32(all.length);
    for (const k of all) w.raw(issueRow(r, k, i + 1));
    const x = new In(rust.store(8, w.done()) as Uint8Array);
    segments.push(x.text()); x.text(); index = x.text();
  }
  const kept = new Map(rust.objects), load = (e: Engine) => { e.objects.clear(); for (const [k, v] of kept) e.objects.set(k, v); };
  load(blood);
  const compaction = (stream: number) => input(segments, index).u64(0).u8(0).u8(0).str("c").u8(1).u8(stream).done();
  const whole = new In(rust.store(9, compaction(1)) as Uint8Array).text();
  kept.set("c", rust.objects.get("c")!);
  const merge = new W().raw(schema.subarray(0, 4)).u8(0).raw(schema.subarray(4, -4)).u8(1).u32(16384).u32(1).str("m").u64(16 << 20).u64(262_144).u32(64).u32(segments.length);
  for (const s of segments) { const m = JSON.parse(s); merge.u32(1).str(m.id).u8(1).u8(1).str("Issue").str(m.maxKey.id); }
  merge.u8(0).u32(0).u8(0).u8(0).u8(0).u8(0);
  const rows = JSON.parse(whole).rowCount.toLocaleString("en");
  const work: [string, number, Uint8Array][] = [
    [`compact 5 segments to ${rows} rows`, 9, compaction(1)],
    ["the same as a row merge job", 10, merge.done()],
    [`rebuild the index of ${rows} rows`, 13, input([whole], index).u64(8 << 20).u64(16 << 20).str("b").u8(0).done()],
  ];
  const median = (xs: number[]) => xs.sort((a, b) => a - b)[xs.length >> 1]!;
  for (const [name, op, data] of work) {
    // The most memory a new engine takes, above what it has before the call.
    const peaks = engines.map((e) => { const fresh = new Engine(e.name, arg(e.name)); load(fresh); const before = fresh.memory; fresh.store(op, data); return (fresh.memory - before) / 2 ** 20; });
    const times: number[][] = [[], []];
    for (let i = 0; i < 9; i++) for (const k of i % 2 ? [1, 0] : [0, 1]) {
      load(engines[k]!);
      const t0 = performance.now(), x = engines[k]!.store(op, data);
      if (i >= 2) times[k]!.push(performance.now() - t0);
      if (typeof x === "number") throw new Error(`bench ${name}: ${x}`);
    }
    const [a, b] = times.map(median) as [number, number];
    console.log(`${name.padEnd(40)} rust ${a.toFixed(0).padStart(5)} ms ${peaks[0]!.toFixed(1).padStart(6)} MB  blood ${b.toFixed(0).padStart(5)} ms ${peaks[1]!.toFixed(1).padStart(6)} MB  blood/rust ${(b / a).toFixed(2)}`);
  }
}
