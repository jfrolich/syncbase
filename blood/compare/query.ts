/**
 * Sends the same random rows and queries to the read side of the Rust and the Blood engine, and
 * fails on the first different answer; then times both.
 *
 *   bun blood/compare/query.ts --rust <rust.wasm> --blood <blood.wasm> [--seeds 200] [--from 1] [--only layers] [--bench]
 */
import { arg, Engine, rng, type Rng, same, W } from "./shared";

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

type Field = { name: string; indexed: boolean; text: boolean };
type Model = { name: string; fields: Field[]; indexes: { name: string; fields: string[] }[] };
type Scalar = null | boolean | bigint | number | string | Uint8Array | { json: string };

function putSchema(w: W, models: Model[]) {
  w.u32(models.length);
  for (const m of models) {
    w.str(m.name).u32(m.fields.length);
    for (const f of m.fields) w.str(f.name).u8(Number(f.indexed)).u8(Number(f.text)).u8(0);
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

type Row = { seq: number; deleted?: boolean; groups: string[]; fields: Record<string, Scalar> };

function putRow(w: W, row: Row) {
  w.u64(row.seq).u8(Number(row.deleted ?? false));
  if (row.deleted) w.u64(row.seq);
  w.u64(0).u64(row.seq);
  const names = Object.keys(row.fields).sort();
  w.u32(row.groups.length);
  for (const g of [...row.groups].sort()) w.str(g);
  w.u32(names.length);
  for (const f of names) { w.str(f).u64(row.seq).u8(0); putValue(w, row.fields[f]!); }
}

const FIELDS = ["body", "kind", "n", "title"], WORDS = ["fix", "Fixes", "cache", "the", "É", "éa", "sync", "bug", "x1", "a", "ﬁ", "İ"];
const words = (r: Rng, n: number) => Array.from({ length: r.int(n) }, () => r.pick(WORDS)).join(r.pick([" ", ", ", "-"]));

function schema(r: Rng): Model[] {
  return ["M", "N"].map((name) => ({
    name,
    fields: FIELDS.map((f) => ({ name: f, indexed: r.next() < 0.6, text: r.next() < 0.6 })),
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

const parts = { layers };
const only = arg("only", "").split(",").filter(Boolean);
const seeds = Number(arg("seeds", "200")), first = Number(arg("from", "1"));
for (seed = first; seed < first + seeds; seed++) {
  for (const [name, run] of Object.entries(parts)) if (!only.length || only.includes(name)) run(rng(seed));
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(seen));
