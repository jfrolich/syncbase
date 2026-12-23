/**
 * Sends the same rows, segments, reads and corrupted files to the Rust and the
 * Blood engine and fails on the first different answer; then times both.
 *
 *   bun blood/compare/compare.ts --rust <rust.wasm> --blood <blood.wasm> [--seeds 200] [--bench]
 *
 * `--blood` may name the Rust module too, to check the harness itself.
 */
import { readFileSync } from "node:fs";

const arg = (name: string, fallback?: string) => {
  const i = process.argv.indexOf(`--${name}`);
  const v = i >= 0 ? process.argv[i + 1] : fallback;
  if (v === undefined) throw new Error(`--${name} is required`);
  return v;
};

type Fn = (...args: (number | bigint)[]) => number | bigint;
const OUT = 48 << 20;

class Engine {
  private readonly e: Record<string, Fn> & { memory: WebAssembly.Memory };
  private readonly out: number;
  h = 0n;
  constructor(readonly name: string, file: string) {
    const mod = new WebAssembly.Module(readFileSync(file));
    const imports = WebAssembly.Module.imports(mod);
    if (imports.length) throw new Error(`${name} imports ${JSON.stringify(imports)}`);
    this.e = new WebAssembly.Instance(mod, {}).exports as never;
    this.e.__wasm_call_ctors?.();
    this.out = this.alloc(OUT);
    this.open();
  }
  private alloc(n: number): number {
    const p = Number(this.e.trial_alloc ? this.e.trial_alloc(n) : this.e.blood_alloc!(Math.max(n, 1), 16)) >>> 0;
    if (!p) throw new Error(`${this.name}: out of memory (${n} bytes)`);
    return p;
  }
  private free(p: number, n: number) {
    if (this.e.trial_free) this.e.trial_free(p, n);
    else this.e.blood_free!(p, Math.max(n, 1));
  }
  /** Calls `fn(...lead, ptr, len of each input, ...tail)`. */
  private call(fn: string, lead: (number | bigint)[], inputs: Uint8Array[], tail: (number | bigint)[] = []): number {
    const ptrs = inputs.map((b) => {
      const p = this.alloc(b.length);
      new Uint8Array(this.e.memory.buffer).set(b, p);
      return p;
    });
    try {
      return Number(this.e[fn]!(...lead, ...inputs.flatMap((b, i) => [ptrs[i]!, b.length]), ...tail));
    } finally {
      inputs.forEach((b, i) => this.free(ptrs[i]!, b.length));
    }
  }
  private result(n: number): Uint8Array | number {
    if (n > OUT) throw new Error(`${this.name}: result of ${n} bytes`);
    return n < 0 ? n : new Uint8Array(this.e.memory.buffer, this.out, n).slice();
  }
  open() {
    if (this.h) this.e.sb_close!(this.h);
    this.h = BigInt(this.e.sb_open!());
  }
  addSegment(b: Uint8Array) { return this.call("sb_add_segment", [this.h], [b]); }
  putRow(b: Uint8Array) { return this.call("sb_put_row", [this.h], [b]); }
  getLen(m: Uint8Array, id: Uint8Array) { return this.call("sb_get", [this.h], [m, id], [this.out, OUT]); }
  get(m: Uint8Array, id: Uint8Array) { return this.result(this.getLen(m, id)); }
  scanLen(m: Uint8Array, after: Uint8Array, limit: number) {
    return this.call("sb_scan", [this.h], [m, after], [limit, this.out, OUT]);
  }
  scan(m: Uint8Array, after: Uint8Array, limit: number) { return this.result(this.scanLen(m, after, limit)); }
  build(frame: Uint8Array, block: number): Uint8Array {
    const r = this.result(this.call("trial_build_segment", [], [frame], [block, this.out, OUT]));
    if (typeof r === "number") throw new Error("the generator wrote a rows frame Rust rejects");
    return r;
  }
  contradicts(segment: Uint8Array) { return this.call("trial_contradicts", [], [segment]) === 1; }
  get memory() { return this.e.memory.buffer.byteLength; }
}

const utf8 = (s: string) => new TextEncoder().encode(s);
const EMPTY = new Uint8Array();

/** The row codec of `crates/syncbase-core/src/value.rs`, written by hand here. */
class W {
  private b = new Uint8Array(1024);
  private n = 0;
  private room(k: number) {
    if (this.n + k <= this.b.length) return;
    const b = new Uint8Array(Math.max(this.b.length * 2, this.n + k));
    b.set(this.b);
    this.b = b;
  }
  raw(x: Uint8Array) { this.room(x.length); this.b.set(x, this.n); this.n += x.length; return this; }
  u8(v: number) { this.room(1); this.b[this.n++] = v; return this; }
  num(k: number, f: (d: DataView, at: number) => void) {
    this.room(k); f(new DataView(this.b.buffer), this.n); this.n += k; return this;
  }
  u32(v: number) { return this.num(4, (d, a) => d.setUint32(a, v, true)); }
  u64(v: number) { return this.num(8, (d, a) => d.setBigUint64(a, BigInt(v), true)); }
  bytes(x: Uint8Array) { return this.u32(x.length).raw(x); }
  str(s: string) { return this.bytes(utf8(s)); }
  done() { return this.b.slice(0, this.n); }
}

function rng(seed: number) {
  let x = (seed * 2654435761 + 1) >>> 0;
  const next = () => {
    x = (x + 0x6d2b79f5) >>> 0;
    let t = Math.imul(x ^ (x >>> 15), 1 | x);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  return { next, int: (n: number) => Math.floor(next() * n), pick: <T>(xs: readonly T[]) => xs[Math.floor(next() * xs.length)]! };
}
type Rng = ReturnType<typeof rng>;

const MODELS = ["Issue", "Issue2", "Team", "É", ""] as const;
const IDS = ["", "a", "a\0", "ab", "b", "é", "ê", "\u{1F600}", "\u{1F601}", "~", ...Array.from({ length: 40 }, (_, i) => `id-${i}`)];

function value(w: W, r: Rng) {
  const k = r.int(7);
  w.u8(k);
  if (k === 1) w.u8(r.int(2));
  else if (k === 2) w.num(8, (d, a) => d.setBigInt64(a, r.pick([0n, -1n, 7n, -(2n ** 63n), 2n ** 63n - 1n]), true));
  else if (k === 3) w.num(8, (d, a) => d.setFloat64(a, r.pick([0, -0, 1.5, NaN, Infinity, 5e-324]), true));
  else if (k === 4) w.str(r.pick(["", "x", "héllo", "z".repeat(r.int(300))]));
  else if (k === 5) w.bytes(Uint8Array.from({ length: r.int(20) }, () => r.int(256)));
  else if (k === 6) w.str('{"a":[1,2]}');
}

/** One row; small sequence numbers, so ties and stale writes are common. */
function row(r: Rng): Uint8Array {
  const seq = () => r.int(6);
  const w = new W().u64(seq());
  const deleted = r.next() < 0.25, partition = r.next() < 0.2;
  w.u8(Number(deleted) | (Number(r.next() < 0.15) << 1) | (Number(partition) << 2));
  if (deleted) w.u64(seq());
  if (partition) w.str(r.pick(["p0", "p1"]));
  w.u64(seq()).u64(seq());
  const groups = ["g:1", "g:2", "u:é"].filter(() => r.next() < 0.4);
  w.u32(groups.length);
  for (const g of groups) w.str(g);
  const fields = ["body", "n", "title", "tëxt"].filter(() => r.next() < 0.6);
  w.u32(fields.length);
  for (const f of fields) {
    w.str(f).u64(seq());
    if (r.next() < 0.7) { w.u8(0); value(w, r); continue; }
    const covered = r.int(3);
    w.u8(1).u64(covered).bytes(Uint8Array.from({ length: r.int(6) }, () => r.int(4)));
    const updates = Array.from({ length: r.int(4) }, (_, i) => covered + 1 + i);
    w.u32(updates.length);
    for (const s of updates) w.u64(s).bytes(Uint8Array.of(r.int(3)));
  }
  return w.done();
}

const keyed = (model: string, id: string, state: Uint8Array) => new W().str(model).str(id).raw(state).done();
function frame(rows: Uint8Array[]) {
  const w = new W().u32(rows.length);
  for (const x of rows) w.raw(x);
  return w.done();
}

/** Where each block's `u64` offset sits in a footer, as far as the footer can be read. */
function offsetFields(footer: Uint8Array): number[] {
  const f = new DataView(footer.buffer, footer.byteOffset, footer.length), found: number[] = [];
  try {
    for (let n = f.getUint32(28, true), at = 32; n > 0; n--, at += 21) {
      for (let i = 0; i < 4; i++) at += 4 + f.getUint32(at, true); // first and last key
      f.getBigUint64(at, true);
      found.push(at);
    }
  } catch (e) {
    if (!(e instanceof RangeError)) throw e;
  }
  return found;
}

/**
 * `segment` with one data block or its footer damaged and every checksum made right again, so
 * the damage reaches the decoders instead of stopping at the CRC.
 */
function resealed(segment: Uint8Array, r: Rng): Uint8Array {
  const d = new DataView(segment.buffer, segment.byteOffset, segment.length);
  const trailer = segment.length - 32, start = Number(d.getBigUint64(trailer, true)), len = d.getUint32(trailer + 8, true);
  const damage = (x: Uint8Array): Uint8Array => {
    const k = r.int(4), at = r.int(x.length);
    if (k === 0) return Uint8Array.from([...x, ...Array.from({ length: 1 + r.int(4) }, () => r.int(256))]);
    if (k === 1) return x.slice(0, at);
    const y = x.slice();
    if (k === 2) y[at] = r.int(256);
    else y[Math.min(at, r.int(8))]! += r.pick([1, 255]); // counts, sizes and the first tokens
    return y;
  };
  let footer = segment.slice(start, start + len), body = segment.slice(0, start);
  if (r.next() < 0.25) {
    const y = damage(footer), v = new DataView(y.buffer, y.byteOffset, y.length);
    // Rust's `MemoryObjectStore::get_range` casts the offset to `usize`, so its 32-bit build
    // wraps an offset of 2^32 or more and reads another place. Blood rejects it; do not compare those.
    if (offsetFields(y).every((at) => v.getBigUint64(at, true) < 2n ** 32n)) footer = y;
  } else {
    const f = new DataView(footer.buffer);
    const at = r.pick(offsetFields(footer));
    const off = Number(f.getBigUint64(at, true));
    const block = damage(body.slice(off, off + f.getUint32(at + 8, true)));
    // The damaged block goes at the end of the data, where it may be longer.
    f.setBigUint64(at, BigInt(body.length), true);
    f.setUint32(at + 8, block.length, true);
    f.setUint32(at + 12, Bun.hash.crc32(block), true);
    body = Uint8Array.from([...body, ...block]);
  }
  const t = segment.slice(trailer), td = new DataView(t.buffer);
  td.setBigUint64(0, BigInt(body.length), true);
  td.setUint32(8, footer.length, true);
  td.setUint32(12, Bun.hash.crc32(footer), true);
  return new Uint8Array(Buffer.concat([body, footer, t]));
}

const show = (x: unknown) => (x instanceof Uint8Array ? `${x.length} bytes ${Buffer.from(x).toString("hex").slice(0, 400)}` : String(x));
function same(what: string, a: unknown, b: unknown) {
  const eq = a instanceof Uint8Array && b instanceof Uint8Array ? Buffer.compare(a, b) === 0 : a === b;
  if (!eq) throw new Error(`${what}\n  rust  ${show(a)}\n  blood ${show(b)}`);
}

const rust = new Engine("rust", arg("rust"));
const blood = new Engine("blood", arg("blood"));
const both = [rust, blood];
const intact = new Engine("rust, undamaged", arg("rust"));
const seen = { gets: 0, live: 0, scans: 0, scanned: 0, corrupt: 0, rejected: 0, badReads: 0, lazyScans: 0, refused: 0 };

/**
 * Checks one read of a damaged file, where `whole()` is the answer from the undamaged one.
 * - Rust reads every block of a model before it applies a limit; Blood stops at the limit, so it
 *   may answer without meeting the damaged block. Its rows must then be the undamaged ones.
 * - Blood may refuse a file that contradicts itself (`trial_contradicts`), which Rust reads.
 */
function sameDamaged(what: string, a: Uint8Array | number, b: Uint8Array | number, limited: boolean, contradicts: boolean, whole: () => unknown) {
  if (contradicts && b === -2) seen.refused++;
  else if ((limited && a === -2 && b !== -2) || (contradicts && limited)) {
    if (a instanceof Uint8Array && b instanceof Uint8Array && Buffer.compare(a, b) === 0) return;
    same(`${what}, stopped early`, whole(), b);
    seen.lazyScans++;
  } else same(what, a, b);
}

function readAll(what: string, r: Rng, gets: number, contradicts?: boolean) {
  const check = (what: string, read: (e: Engine) => Uint8Array | number, limited: boolean) => {
    const a = read(rust), b = read(blood);
    if (contradicts === undefined) same(what, a, b);
    else sameDamaged(what, a, b, limited, contradicts, () => read(intact));
    if (a === -2) seen.badReads++;
    return a;
  };
  for (let i = 0; i < gets; i++) {
    const m = r.pick(MODELS), id = r.next() < 0.1 ? "absent" : r.pick(IDS);
    const a = check(`${what}: get ${JSON.stringify([m, id])}`, (e) => e.get(utf8(m), utf8(id)), false);
    seen.gets++;
    if (a instanceof Uint8Array) seen.live++;
  }
  for (const m of MODELS) for (const [after, limit] of [["", 1e6], [r.pick(IDS), 1 + r.int(5)], ["", 0]] as const) {
    const a = check(`${what}: scan ${JSON.stringify([m, after, limit])}`, (e) => e.scan(utf8(m), utf8(after), limit), limit < 1e6);
    seen.scans++;
    if (a instanceof Uint8Array) seen.scanned += new DataView(a.buffer).getUint32(0, true);
  }
}

const seeds = Number(arg("seeds", "200"));
for (let seed = 1; seed <= seeds; seed++) {
  const r = rng(seed);
  for (const e of both) e.open();
  const segment = () => {
    const rows = new Map<string, Uint8Array>();
    for (let i = r.int(80); i >= 0; i--) {
      const m = r.pick(MODELS), id = r.pick(IDS);
      rows.set(`${m}\n${id}`, keyed(m, id, row(r)));
    }
    return rust.build(frame([...rows.values()]), r.pick([64, 700, 16384]));
  };
  for (let i = r.int(4); i > 0; i--) {
    const s = segment();
    const [a, b] = both.map((e) => e.addSegment(s));
    same(`seed ${seed}: add segment`, a, b);
  }
  for (let i = r.int(40); i > 0; i--) {
    const k = keyed(r.pick(MODELS), r.pick(IDS), row(r));
    const bytes = r.next() < 0.1 ? k.slice(0, r.int(k.length)) : k;
    const [a, b] = both.map((e) => e.putRow(bytes));
    same(`seed ${seed}: put row`, a, b);
  }
  readAll(`seed ${seed}`, r, 60);

  // One damaged segment: the same acceptance, and the same answer from every read.
  const good = segment(), bad = good.slice();
  if (r.next() < 0.3) bad.fill(r.int(256), r.int(bad.length));
  else bad[r.int(bad.length)]! ^= 1 << r.int(8);
  const cut = r.next() < 0.6 ? resealed(good, r) : r.next() < 0.3 ? bad.slice(0, r.int(bad.length)) : bad;
  for (const e of both) e.open();
  const [a, b] = both.map((e) => e.addSegment(cut));
  const contradicts = rust.contradicts(cut);
  seen.corrupt++;
  if (contradicts && b === -1) seen.refused++;
  else same(`seed ${seed}: add damaged segment`, a, b);
  if (b === -1) seen.rejected++;
  else {
    intact.open();
    intact.addSegment(good);
    readAll(`seed ${seed} damaged`, r, 10, contradicts);
  }
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(seen));

if (process.argv.includes("--bench")) {
  const r = rng(99), N = 20_000, issue = utf8("Issue");
  const id = (i: number) => `issue-${String(i).padStart(8, "0")}`;
  const real = (i: number, seq: number) => {
    const w = new W().u64(seq).u8(0).u64(1).u64(1).u32(1).str(`team:${i % 20}`);
    const fields: [string, string | number][] = [
      ["assigneeId", `user-${r.int(200)}`], ["createdAt", 1.7e12 + i], ["description", "Investigate the flaky sync test and report. ".repeat(1 + r.int(8))],
      ["priority", r.int(5)], ["status", r.pick(["todo", "doing", "done"])], ["teamId", `team-${i % 20}`], ["title", `Issue number ${i} about ${r.pick(["sync", "search", "storage"])}`],
    ];
    w.u32(fields.length);
    for (const [k, v] of fields) {
      w.str(k).u64(seq).u8(0);
      if (typeof v === "string") w.u8(4).str(v);
      else w.u8(3).num(8, (d, a) => d.setFloat64(a, v, true));
    }
    return keyed("Issue", id(i), w.done());
  };
  const all = [...Array(N).keys()];
  const segments = [rust.build(frame(all.map((i) => real(i, 1))), 16384), rust.build(frame(all.filter((i) => i % 10 === 0).map((i) => real(i, 2))), 16384)];
  const writes = all.filter((i) => i % 40 === 3).map((i) => real(i, 3));
  const load = (e: Engine) => { e.open(); for (const s of segments) e.addSegment(s); for (const w of writes) e.putRow(w); };
  const ids = all.map(() => utf8(id(r.int(N)))).slice(0, 2000);
  const median = (xs: number[]) => xs.sort((a, b) => a - b)[xs.length >> 1]!;
  const work: Record<string, { warm: boolean; n: number; run: (e: Engine) => number }> = {
    "open + 500 writes": { warm: false, n: 1, run: (e) => (load(e), 0) },
    "point read, cold (2,000)": { warm: false, n: 2000, run: (e) => ids.reduce((s, x) => s + e.getLen(issue, x), 0) },
    "point read, warm (2,000)": { warm: true, n: 2000, run: (e) => ids.reduce((s, x) => s + e.getLen(issue, x), 0) },
    "scan 20,000 rows, cold": { warm: false, n: 1, run: (e) => e.scanLen(issue, EMPTY, N) },
    "scan 20,000 rows, warm": { warm: true, n: 1, run: (e) => e.scanLen(issue, EMPTY, N) },
    "scan 50 rows, warm": { warm: true, n: 1, run: (e) => e.scanLen(issue, utf8(id(9000)), 50) },
  };
  for (const [name, w] of Object.entries(work)) {
    const t: Record<string, number[]> = { rust: [], blood: [] };
    for (let i = 0; i < 24; i++) {
      const sums: number[] = [];
      for (const e of i % 2 ? [blood, rust] : [rust, blood]) {
        if (name[0] !== "o" && (!w.warm || i === 0)) load(e);
        if (w.warm && i === 0) w.run(e);
        const t0 = performance.now();
        sums.push(w.run(e));
        if (i >= 4) t[e.name]!.push(performance.now() - t0);
      }
      same(`bench ${name}`, sums[0], sums[1]);
    }
    const a = median(t.rust!), b = median(t.blood!);
    console.log(`${name.padEnd(28)} rust ${((a * 1000) / w.n).toFixed(1).padStart(9)} us  blood ${((b * 1000) / w.n).toFixed(1).padStart(9)} us  blood/rust ${(b / a).toFixed(2)}`);
  }
  // Fresh modules, so the numbers hold one engine and its caches only.
  for (const [name, file] of [["rust", arg("rust")], ["blood", arg("blood")]] as const) {
    const e = new Engine(name, file), empty = e.memory;
    load(e);
    const loaded = e.memory;
    e.scanLen(issue, EMPTY, N);
    const mb = (n: number) => ((n - empty) / 2 ** 20).toFixed(1);
    console.log(`${name} memory: ${mb(loaded)} MB loaded, ${mb(e.memory)} MB after a full scan (segments ${(segments.reduce((n, s) => n + s.length, 0) / 2 ** 20).toFixed(1)} MB)`);
  }
}
