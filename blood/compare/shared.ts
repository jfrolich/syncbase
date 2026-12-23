import { readFileSync } from "node:fs";

export { arg, Engine, EMPTY, frame, IDS, keyed, MODELS, rng, type Rng, row, same, utf8, W, value };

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
  values(op: number, data: Uint8Array) { return this.result(this.call("sb_values", [op], [data], [this.out, OUT])); }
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

const show = (x: unknown) => (x instanceof Uint8Array ? `${x.length} bytes ${Buffer.from(x).toString("hex").slice(0, 400)}` : String(x));
function same(what: string, a: unknown, b: unknown) {
  const eq = a instanceof Uint8Array && b instanceof Uint8Array ? Buffer.compare(a, b) === 0 : a === b;
  if (!eq) throw new Error(`${what}\n  rust  ${show(a)}\n  blood ${show(b)}`);
}
