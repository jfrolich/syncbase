/**
 * Sends the same random inputs to the stores, manifests and compactions of the Rust and the Blood
 * engine, and fails on the first different answer; then times both.
 *
 *   bun blood/compare/store.ts --rust <rust.wasm> --blood <blood.wasm> [--seeds 200] [--from 1] [--only objects,log] [--bench]
 */
import { arg, Engine, rng, type Rng, same, utf8, W } from "./shared";

const rust = new Engine("rust", arg("rust")), blood = new Engine("blood", arg("blood"));
const engines = [rust, blood];
const seen: Record<string, number> = {};
const tally = (what: string, n = 1) => { seen[what] = (seen[what] ?? 0) + n; };
let seed = 0;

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
const text = (x: Json): string => {
  if (typeof x === "bigint") return String(x);
  if (Array.isArray(x)) return `[${x.map(text).join()}]`;
  if (x === null || typeof x !== "object") return JSON.stringify(x);
  return `{${Object.entries(x).map(([k, v]) => `${JSON.stringify(k)}:${text(v)}`).join()}}`;
};
const blob = (x: Json) => new W().bytes(utf8(text(x))).done();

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
    case 7: return swap(/\{[^{}]*\}/g, r.pick(["null", "[]", "{}", "$,"]));
    default: return s + r.pick([" ", "\n\t\r ", "x", "{}", "\u00a0"]);
  }
}

function manifests(r: Rng) {
  const f = shapes(r);
  for (const [op, make] of [[3, f.manifest], [4, f.v2]] as const) {
    let s = text(make());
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
  let s = text(spec);
  if (r.next() < 0.3) s = s.replace(r.pick([/"t":"\w+"/g, /"type":"\w+"/g, /"v":[^,}]*/g, /"(asc|last|value|sum)"/g, /"field":/g, /null/g]), (m) => (r.next() < 0.5 ? m : r.pick(['"t":"I64"', '"t":"F64"', '"type":"all"', '"v":1', '"v":null', '"x"', '"Field":', "[]"])));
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

const parts = { objects, log, manifests, queries, values };
const only = arg("only", "").split(",").filter(Boolean);
const seeds = Number(arg("seeds", "200")), first = Number(arg("from", "1"));
for (seed = first; seed < first + seeds; seed++) {
  for (const [name, run] of Object.entries(parts)) if (!only.length || only.includes(name)) run(rng(seed));
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(seen));
