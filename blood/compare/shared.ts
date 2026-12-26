import { readFileSync } from "node:fs";

export { arg, Engine, EMPTY, files, frame, IDS, issueId, In, issueRow, rid, type Json, jsonText, keyed, MODELS, reclaimedEarlier, rng, type Rng, row, same, transforms, utf8, W, value };

const arg = (name: string, fallback?: string) => {
  const i = process.argv.indexOf(`--${name}`);
  const v = i >= 0 ? process.argv[i + 1] : fallback;
  if (v === undefined) throw new Error(`--${name} is required`);
  return v;
};

type Fn = (...args: (number | bigint)[]) => number | bigint;
const OUT = 48 << 20;

/** Calls of the host's block transformer, and those it refused. */
const transforms = { calls: 0, refused: 0 };

/**
 * The host's block transformers, as an authenticated cipher behaves: 4 bytes that bind the
 * content to its place and the key `id`, then the content masked. Key 9 cannot write.
 * Arguments: id, write, kind, offset, object, data, out (the last three as pointer and length).
 */
function transform(memory: ArrayBuffer, a: (number | bigint)[]): bigint {
  const n = a.map((x) => Number(typeof x === "number" ? x >>> 0 : x));
  const at = (i: number) => new Uint8Array(memory, n[i]!, n[i + 1]!);
  const [id, write, kind] = n as [number, number, number], data = at(6), out = at(8);
  const place = Bun.hash.crc32(Buffer.concat([Uint8Array.of(id, kind), new Uint8Array(BigUint64Array.of(BigInt(n[3]!)).buffer), at(4)]));
  const from = write ? data : data.subarray(4), to = write ? out.subarray(4) : out;
  transforms.calls++;
  if (id !== 9 && (write || data.length >= 4)) {
    for (let i = 0; i < from.length; i++) to[i] = from[i]! ^ (place >>> (8 * (i & 3))) ^ i;
    const plain = write ? data : out.subarray(0, from.length);
    const tag = Uint32Array.of(Bun.hash.crc32(plain) ^ place), stored = new Uint8Array(tag.buffer);
    if (write) { out.set(stored); return BigInt(data.length + 4); }
    if (Buffer.compare(stored, data.subarray(0, 4)) === 0) return BigInt(from.length);
  }
  transforms.refused++;
  return -1n;
}

class Engine {
  private readonly e: Record<string, Fn> & { memory: WebAssembly.Memory };
  private readonly out: number;
  h = 0n;
  constructor(readonly name: string, file: string) {
    const mod = new WebAssembly.Module(readFileSync(file));
    const env = {
      host_transform: (...a: (number | bigint)[]) => transform(this.e.memory.buffer, a),
      host_object: (...a: (number | bigint)[]) => this.object(a),
    };
    this.e = new WebAssembly.Instance(mod, { env }).exports as never;
    this.e.__wasm_call_ctors?.();
    this.out = this.alloc(OUT);
    this.open();
  }
  /** The engine's objects, as a JS host keeps them. */
  readonly objects = new Map<string, Uint8Array>();
  // A write callback can refuse a write or save a crash image after it lands.
  beforeWrite?: (key: string) => boolean;
  afterWrite?: (key: string) => void;
  /** Fails a call to the store: before it does anything, or after its write landed. */
  fault?: (op: number, key: string) => "refuse" | "late" | undefined;
  private vanishing = "";
  /**
   * The host's object store: 0 put, 1 read a range, 2 size, 3 delete, 4 list, 5 delete `key` after the
   * next listing. Arguments: op, key, offset, len, data, out (key, data and out as pointer and length).
   * Answers a length or -1 not found, -2 bad range, -3 failed. Keys with "!" always fail.
   */
  private object(a: (number | bigint)[]): bigint {
    const n = a.map((x) => Number(typeof x === "number" ? x >>> 0 : x));
    const at = (i: number) => new Uint8Array(this.e.memory.buffer, n[i]!, n[i + 1]!);
    const [op] = n as [number], key = Buffer.from(at(1)).toString(), offset = n[3]!, len = n[4]!;
    const answer = (x: Uint8Array) => { if (x.length <= n[8]!) at(7).set(x); return BigInt(x.length); };
    if (op === 5) { this.vanishing = key; return 0n; }
    if (key.includes("!")) return -3n;
    const fault = this.fault?.(op, key);
    if (fault === "refuse") return -3n;
    if (op === 0 || op === 3) {
      if (this.beforeWrite?.(key) === false) return -3n;
      if (op === 0) this.objects.set(key, at(5).slice());
      else this.objects.delete(key);
      this.afterWrite?.(key);
      return fault ? -3n : 0n;
    }
    if (op === 4) {
      const keys = [...this.objects.keys()].filter((k) => k.startsWith(key)), w = new W().u32(keys.length);
      for (const k of keys) w.str(k);
      if (w.size <= n[8]! && this.vanishing) { this.objects.delete(this.vanishing); this.vanishing = ""; }
      return answer(w.done());
    }
    const data = this.objects.get(key);
    if (!data) return -1n;
    if (op === 2) return BigInt(data.length);
    return offset + len > data.length ? -2n : answer(data.subarray(offset, offset + len));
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
    return Number(this.callRaw(fn, lead, inputs, tail));
  }
  private callRaw(fn: string, lead: (number | bigint)[], inputs: Uint8Array[], tail: (number | bigint)[] = []) {
    const ptrs = inputs.map((b) => {
      const p = this.alloc(b.length);
      new Uint8Array(this.e.memory.buffer).set(b, p);
      return p;
    });
    try {
      return this.e[fn]!(...lead, ...inputs.flatMap((b, i) => [ptrs[i]!, b.length]), ...tail);
    } catch (e) {
      throw new Error(`${this.name} trapped in ${fn}(${lead})`, { cause: e });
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
  indexLen(op: number, data: Uint8Array) { return this.call("sb_index", [op], [data], [this.out, OUT]); }
  index(op: number, data: Uint8Array) { return this.result(this.indexLen(op, data)); }
  store(op: number, data: Uint8Array) { return this.result(this.call("sb_store", [op], [data], [this.out, OUT])); }
  engine(op: number, data: Uint8Array) { return this.result(this.call("sb_engine", [op], [data], [this.out, OUT])); }
  instance(schema: Uint8Array = EMPTY) {
    const h = BigInt(this.callRaw("sb_engine_open", [], [schema]));
    if (!h) return null;
    return {
      step: (op: number, data: Uint8Array = EMPTY) => this.result(this.call("sb_engine_step", [h, op], [data], [this.out, OUT])),
      drop: () => this.e.sb_engine_drop!(h),
    };
  }
  query(op: number, data: Uint8Array) { return this.result(this.call("sb_query", [op], [data], [this.out, OUT])); }
  values(op: number, data: Uint8Array) { return this.result(this.call("sb_values", [op], [data], [this.out, OUT])); }
  /** Loads the input of a timed run; `run` answers a number that depends on the result. */
  bench(op: number, data: Uint8Array) {
    const h = this.callRaw("sb_bench_open", [op], [data]); // 64 bits, more than a number holds
    return { run: () => Number(this.e.sb_bench_run!(h)), close: () => this.e.sb_bench_close!(h) };
  }
  /** A view and calls to time; `run` makes some of them. */
  view(data: Uint8Array) {
    const h = this.callRaw("sb_view_open", [], [data]);
    if (!h) throw new Error(`${this.name}: bad view`);
    return { run: (from: number, to: number) => Number(this.e.sb_view_run!(h, from, to)) };
  }
  get memory() { return this.e.memory.buffer.byteLength; }
}

type Json = null | boolean | number | bigint | string | Json[] | { [k: string]: Json };
/** JSON text with bigints as integers, as serde_json writes them. */
const jsonText = (x: Json): string => {
  if (typeof x === "bigint") return String(x);
  if (Array.isArray(x)) return `[${x.map(jsonText).join()}]`;
  if (x === null || typeof x !== "object") return JSON.stringify(x);
  return `{${Object.entries(x).map(([k, v]) => `${JSON.stringify(k)}:${jsonText(v)}`).join()}}`;
};

const utf8 = (s: string) => new TextEncoder().encode(s);
const EMPTY = new Uint8Array();

/** The row codec of `crates/syncbase-core/src/value.rs`, written by hand here. */
class W {
  private b = new Uint8Array(1024);
  private n = 0;
  get size() { return this.n; }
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
  u64(v: number | bigint) { return this.num(8, (d, a) => d.setBigUint64(a, BigInt(v), true)); }
  bytes(x: Uint8Array) { return this.u32(x.length).raw(x); }
  str(s: string) { return this.bytes(utf8(s)); }
  done() { return this.b.slice(0, this.n); }
}

/** Reads the records of an answer. */
class In {
  private at = 0;
  private readonly d: DataView;
  constructor(readonly x: Uint8Array) { this.d = new DataView(x.buffer, x.byteOffset, x.length); }
  get left() { return this.x.length - this.at; }
  u8() { return this.x[this.at++]!; }
  u32() { this.at += 4; return this.d.getUint32(this.at - 4, true); }
  blob() { const n = this.u32(); this.at += n; return this.x.subarray(this.at - n, this.at); }
  text() { return Buffer.from(this.blob()).toString(); }
  u64() { this.at += 8; return this.d.getBigUint64(this.at - 8, true); }
  skip(n: number) { this.at += n; }
  rest() { return this.x.slice(this.at); }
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

/** Taking files apart, to damage them behind right checksums. */
function files() {
  type Block = { field: number; flag: number; data: Uint8Array; packed: boolean };
  type Parsed = { footer: Uint8Array; blocks: Block[]; trailer: Uint8Array };

  function lz4Raw(x: Uint8Array): Uint8Array {
    const out = new Uint8Array(new DataView(x.buffer, x.byteOffset).getUint32(0, true));
    let i = 4, o = 0;
    const more = (n: number) => { if (n === 15) for (let b = 255; b === 255; n += b) b = x[i++]!; return n; };
    while (i < x.length) {
      const token = x[i++]!, lit = more(token >> 4);
      out.set(x.subarray(i, i + lit), o); i += lit; o += lit;
      if (i >= x.length) break;
      const from = o - (x[i]! | (x[i + 1]! << 8)); i += 2;
      for (let n = more(token & 15) + 4, k = 0; k < n; k++) out[o++] = out[from + k]!;
    }
    return out.slice(0, o);
  }

  function parseFile(file: Uint8Array): Parsed {
    const index = file[2] === 0x49; // SBIDX001, not SBSEG001
    const trailer = file.slice(-32), t = new DataView(trailer.buffer), start = Number(t.getBigUint64(0, true));
    const footer = file.slice(start, start + t.getUint32(8, true)), f = new DataView(footer.buffer);
    const blocks: Block[] = [];
    for (let at = index ? 4 : 32, n = f.getUint32(at - 4, true); n > 0; n--) {
      for (let i = 0; i < (index ? 6 : 4); i++) {
        at += 4 + f.getUint32(at, true);
        if (index && i % 3 === 2) at += 8; // document id
      }
      const field = at, off = Number(f.getBigUint64(at, true)), flag = field + (index ? 16 : 20);
      const data = file.slice(off, off + f.getUint32(at + 8, true));
      blocks.push({ field, flag, data, packed: (footer[flag]! & 1) === 1 });
      at = field + 21 + (index && footer[flag]! & 2 ? 5 : 0);
    }
    return { footer, blocks, trailer };
  }

  function damage(x: Uint8Array, r: Rng): Uint8Array {
    const k = r.int(7), at = r.int(x.length);
    if (k === 0) return Uint8Array.from([...x, ...Array.from({ length: 1 + r.int(4) }, () => r.int(256))]);
    if (k === 1) return x.slice(0, at);
    const y = x.slice();
    if (k === 2) y[at] = r.int(256);
    else if (k === 3) y[at]! += r.pick([1, 255]);
    else if (k === 4) y[at] = r.pick([0, 0x7f, 0x80, 0xff]);
    else if (k === 5) y[Math.min(at, r.int(12))]! += r.pick([1, 255]); // counts, sizes and first tokens
    else y[x.length - 1 - Math.min(at, r.int(3))]! ^= r.pick([1, 16, 128]); // the end, padded in bit-packed frames
    return y;
  }

  /** `file` with one block or its footer damaged, and every offset, length and checksum made right again. */
  function reseal(file: Uint8Array, r: Rng): Uint8Array {
    const { footer, blocks, trailer } = parseFile(file), f = new DataView(footer.buffer);
    const inFooter = r.next() < 0.3;
    if (!inFooter && blocks.length) {
      const b = r.pick(blocks), raw = b.packed && r.next() < 0.8;
      b.data = damage(raw ? lz4Raw(b.data) : b.data, r);
      if (raw) footer[b.flag]! &= 0xfe;
    }
    let at = 8;
    for (const b of blocks) {
      f.setBigUint64(b.field, BigInt(at), true);
      f.setUint32(b.field + 8, b.data.length, true);
      f.setUint32(b.field + 12, Bun.hash.crc32(b.data), true);
      at += b.data.length;
    }
    const last = inFooter ? damage(footer, r) : footer, t = new DataView(trailer.buffer);
    t.setBigUint64(0, BigInt(at), true);
    t.setUint32(8, last.length, true);
    t.setUint32(12, Bun.hash.crc32(last), true);
    if (r.next() < 0.05) trailer[r.int(32)]! ^= 1 << r.int(8);
    return new Uint8Array(Buffer.concat([file.subarray(0, 8), ...blocks.map((b) => b.data), last, trailer]));
  }
  return { lz4Raw, parseFile, reseal };
}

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

/** A row id that local writes accept, from a short name; such ids sort as their names do. */
function rid(name: string): string {
  const hex = Buffer.from(name).toString("hex").padEnd(32, "0");
  if (hex.length > 32) throw new Error(`long name ${name}`);
  return hex.replace(/^(.{8})(.{4})(.{4})(.{4})/, "$1-$2-$3-$4-");
}

/** One row; small sequence numbers, so ties and stale writes are common. */
function row(r: Rng, partitions: readonly string[] = ["p0", "p1"]): Uint8Array {
  const seq = () => r.int(6);
  const w = new W().u64(seq());
  const deleted = r.next() < 0.25, partition = r.next() < 0.2 && partitions.length > 0;
  w.u8(Number(deleted) | (Number(r.next() < 0.15) << 1) | (Number(partition) << 2));
  if (deleted) w.u64(seq());
  if (partition) w.str(r.pick(partitions));
  w.u64(seq()).u64(seq());
  const groups = ["g:1", "g:2", "u:é"].filter(() => r.next() < 0.4);
  w.u32(groups.length);
  for (const g of groups) w.str(g);
  const fields = ["body", "n", "title", "tëxt"].filter(() => r.next() < 0.6);
  w.u32(fields.length);
  for (const f of fields) {
    const at = seq(); w.str(f).u64(at);
    if (r.next() < 0.7) { w.u8(0); value(w, r); continue; }
    const covered = Math.min(r.int(3), at);
    w.u8(1).u64(covered).bytes(Uint8Array.from({ length: r.int(6) }, () => r.int(4)));
    const updates = Array.from({ length: r.int(4) }, (_, i) => covered + 1 + i).filter((s) => s <= at);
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

const issueId = (i: number) => `issue-${String(i).padStart(8, "0")}`;
/** A row of a realistic issue tracker, with its key. */
function issueRow(r: Rng, i: number, seq: number): Uint8Array {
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
  return keyed("Issue", issueId(i), w.done());
}

const show = (x: unknown) => (x instanceof Uint8Array ? `${x.length} bytes ${Buffer.from(x).toString("hex").slice(0, 400)}` : String(x));
/** Whether only Blood says that a call to reclaim (21) left nothing: its layers have fewer parts to free. */
function reclaimedEarlier(code: number, rust: unknown, blood: unknown) {
  return code === 21 && rust instanceof Uint8Array && blood instanceof Uint8Array && rust[0] === 0 && blood[0] === 1;
}

function same(what: string, a: unknown, b: unknown) {
  const eq = a instanceof Uint8Array && b instanceof Uint8Array ? Buffer.compare(a, b) === 0 : a === b;
  if (eq) return;
  let at = 0;
  if (a instanceof Uint8Array && b instanceof Uint8Array) while (a[at] === b[at] && at < a.length) at++;
  // What comes shortly before the first difference tells where it is.
  const near = (x: unknown) => (x instanceof Uint8Array && at > 200 ? `${show(x)}\n        at ${at}: ${JSON.stringify(Buffer.from(x.subarray(at - 120, at + 60)).toString("latin1"))}` : show(x));
  throw new Error(`${what}\n  rust  ${near(a)}\n  blood ${near(b)}`);
}
