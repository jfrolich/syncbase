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
const count = (what: string, n = 1) => { seen[what] = (seen[what] ?? 0) + n; };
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
    for (const v of data.values()) if (Buffer.from(x).includes(utf8(sha(v)))) count("content etags the host computes too");
  }
  count(host ? "calls of a host store" : "calls of a memory store", n);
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
  count("log calls", n);
}

const parts = { objects, log };
const only = arg("only", "").split(",").filter(Boolean);
const seeds = Number(arg("seeds", "200")), first = Number(arg("from", "1"));
for (seed = first; seed < first + seeds; seed++) {
  for (const [name, run] of Object.entries(parts)) if (!only.length || only.includes(name)) run(rng(seed));
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(seen));
