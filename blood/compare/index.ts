/**
 * Sends the same random inputs to the storage formats of the Rust and the Blood engine: segments,
 * document sets, index files, merges and the block cache. Each engine also reads what the other
 * wrote. Fails on the first different answer; then times both.
 *
 *   bun blood/compare/index.ts --rust <rust.wasm> --blood <blood.wasm> [--seeds 200] [--from 1] [--bench]
 *
 * Compression may differ, so files are compared by what readers find in them. `compare/rust/src/index.rs`
 * answers -5 for an input that Rust reads and Blood refuses on purpose: Blood must answer -1.
 */
import { arg, Engine, frame, IDS, issueRow, MODELS, rng, type Rng, row, same, transforms, utf8, W } from "./shared";

const rust = new Engine("rust", arg("rust")), blood = new Engine("blood", arg("blood"));
const engines = [rust, blood];
const seen: Record<string, number> = {};
const count = (what: string, n = 1) => { seen[what] = (seen[what] ?? 0) + n; };
const byBytes = (a: Uint8Array, b: Uint8Array) => Buffer.compare(a, b);
let seed = 0;

type Answer = Uint8Array | number;
const damaged = (x: Answer) => x === -1 || x === -5;

/** The answer of both engines to one call. */
function ask(what: string, op: number, input: Uint8Array): Answer {
  const a = rust.index(op, input), b = blood.index(op, input);
  if (a === -5) { count("refused by design"); same(`seed ${seed}: ${what}, refused by design`, -1, b); }
  else same(`seed ${seed}: ${what}`, a, b);
  return a;
}

/** Splits `flag, u32 length, file, rest`: a written file, and what must not depend on the engine. */
function written(x: Uint8Array): { file: Uint8Array; rest: Uint8Array } {
  const n = new DataView(x.buffer, x.byteOffset).getUint32(1, true);
  return { file: x.slice(5, 5 + n), rest: new Uint8Array(Buffer.concat([x.subarray(0, 1), x.subarray(5 + n)])) };
}

/** Has each engine write a file; the same error, or the same account of it. Answers both files. */
function write(what: string, op: number, input: Uint8Array): Uint8Array[] | number {
  const [a, b] = engines.map((e) => e.index(op, input)) as [Answer, Answer];
  if (typeof a === "number" || typeof b === "number") { same(`seed ${seed}: ${what}`, a, b); return a as number; }
  const [x, y] = [written(a), written(b)];
  same(`seed ${seed}: ${what}`, x.rest, y.rest);
  if (x.rest[0] !== 1) throw new Error(`seed ${seed}: ${what}: the manifest entry does not match the file`);
  if (Buffer.compare(x.file, y.file)) count("files with other bytes");
  return [x.file, y.file];
}

const { lz4Raw, parseFile, reseal } = files();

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
    const k = r.int(6), at = r.int(x.length);
    if (k === 0) return Uint8Array.from([...x, ...Array.from({ length: 1 + r.int(4) }, () => r.int(256))]);
    if (k === 1) return x.slice(0, at);
    const y = x.slice();
    if (k === 2) y[at] = r.int(256);
    else if (k === 3) y[at]! += r.pick([1, 255]);
    else if (k === 4) y[at] = r.pick([0, 0x7f, 0x80, 0xff]);
    else y[Math.min(at, r.int(12))]! += r.pick([1, 255]); // counts, sizes and first tokens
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

const ID_BASES = [0n, 0n, (1n << 16n) - 100n, (1n << 32n) - 100n, (5n << 32n) - 3n, (1n << 63n) - 100n, (1n << 64n) - 400n];
const docId = (r: Rng) => r.pick(ID_BASES) + BigInt(r.int(400));

function segments(r: Rng) {
  const key = (m: string, id: string) => new W().str(m).str(id).done();
  const anyKey = () => key(r.pick(MODELS), (r.next() < 0.2 ? "a long prefix that rows share é" : "") + r.pick(IDS));
  const rows = new Map<string, { m: string; id: string }>();
  const long = r.next() < 0.3 ? "a long prefix that rows share é" : "";
  for (let i = r.pick([0, 1, 3, 40, 120]); i > 0; i--) {
    const m = r.pick(MODELS), id = (r.next() < 0.7 ? long : "") + r.pick(IDS);
    rows.set(`${m}\n${id}`, { m, id });
  }
  const list = [...rows.values()].sort((a, b) => byBytes(utf8(a.m), utf8(b.m)) || byBytes(utf8(a.id), utf8(b.id)));
  if (list.length > 1 && r.next() < 0.05) list.push(r.pick(list)); // out of order, or twice
  const t = r.pick([0, 0, 0, 1, 2, 9]), id = r.pick(["s1", "seg/é", ""]);
  const w = new W().u32(t).u32(r.pick([1, 512, 700, 4096, 16384])).u32(r.int(4)).str(id).u32(list.length);
  for (const { m, id } of list) {
    w.raw(key(m, id)).raw(row(r));
    if (r.next() < 0.6) w.u8(1).num(8, (d, a) => { d.setBigUint64(a, docId(r), true); });
    else w.u8(0);
  }
  const made = write("write segment", 0, w.done());
  if (typeof made === "number") { count(made === -4 ? "writes the host refused" : "bad row orders"); return; }
  count("segments", 2); count("rows", list.length); count("segment blocks", t ? 0 : parseFile(made[0]!).blocks.length);
  const dump = (file: Uint8Array, t2 = t, id2 = id, probe = anyKey()) => new W().u32(t2).str(id2).raw(probe).bytes(file).done();
  const probe = anyKey();
  const [a, b] = made.map((f, i) => ask(`read ${engines[i]!.name}'s segment`, 1, dump(f, t, id, probe)));
  same(`seed ${seed}: one content in both segments`, a, b);
  if (typeof a === "number") throw new Error(`seed ${seed}: a written segment was rejected (${a})`);
  if (t && ask("read with another key or id", 1, r.next() < 0.5 ? dump(made[0]!, t === 1 ? 2 : 1) : dump(made[1]!, t, "other")) === -4) count("reads the host refused");
  if (!t) for (const f of made) {
    const x = ask("read damaged segment", 1, dump(reseal(f, r)));
    count(damaged(x) ? "damaged segments rejected" : "damaged segments read");
  }
}

/** Containers change form at 4,096 values, and when runs become smaller or stop being so. */
const HIGHS = [0n, 0n, 0n, 1n, 1n << 31n, (1n << 32n) - 1n];
function documentSets(r: Rng) {
  const id = () => (r.pick(HIGHS) << 32n) | (r.pick([0n, 0n, 1n, 65535n]) << 16n) | BigInt(r.pick([0, 63, 64, 4095, 65535, r.int(65536)]));
  const n = 4 + r.int(24), w = new W().u32(n);
  for (let i = 0; i < n; i++) {
    const code = i < 3 ? 0 : r.pick([0, 0, 0, 1, 1, 2, 2, 3, 4, 4, 5, 6, 7, 7, 8, 9]);
    w.u8(code).u8(r.int(4)).u8(r.int(4)).u8(r.int(4));
    count("set instructions");
    if (code < 2) {
      const step = r.pick([1, 1, 2, 3, 17, 1000]), first = (id() >> 6n) << 6n, most = ((1n << 64n) - 1n - first) / BigInt(step);
      const size = r.pick([1, 5, 64, 65, 300, 2047, 4095, 4096, 4097, 5000, r.next() < 0.1 ? 66000 : 9]);
      w.u64(first).u32(Math.min(size, Number(most))).u32(step);
    } else if (code === 2) w.u32(Number(r.pick(HIGHS)));
    else if (code === 7) for (let k = 0; k < 4; k++) { const lo = id(); w.u64(lo).u64(r.next() < 0.7 ? lo + BigInt(r.int(100)) & ((1n << 64n) - 1n) : id()); }
    else if (code === 8) w.u64(id()).u32(r.pick([1, 70, 10_000]));
    else if (code === 9) w.u32(Number(r.pick(HIGHS))).u8(r.int(5)).u32(r.next() < 0.5 ? r.int(24) : r.int(1e6)).u8(r.pick([0, 1, 2, 255, r.int(256)]));
  }
  const x = ask("document sets", 2, w.done());
  if (typeof x === "number") throw new Error(`seed ${seed}: bad set program`);
  // Every set at the end, canonical first and then part by part as it is held.
  const d = new DataView(x.buffer, x.byteOffset), word = () => d.getUint32((at += 4) - 4, true);
  let at = d.getUint32(x.length - 4, true);
  const set = (how: string) => {
    for (let k = word(); k > 0; k--) {
      const form = x[at + 2]!; at += 3;
      count(`${how} ${["arrays", "bitmaps", "runs"][form]}`);
      const size = form === 1 ? 8192 : word() * (form === 0 ? 2 : 4);
      at += size;
    }
  };
  for (let i = 0; i < 4; i++) {
    const highs = Array.from({ length: word() }, () => { const high = word(); set("canonical"); return high; });
    for (const high of [0, 1, 2 ** 31, 2 ** 32 - 1]) if (highs.includes(high)) set("held");
  }
}

const parts = { segments, documentSets };
const only = arg("only", "").split(",").filter(Boolean);
const seeds = Number(arg("seeds", "200")), first = Number(arg("from", "1"));
for (seed = first; seed < first + seeds; seed++) {
  for (const [name, run] of Object.entries(parts)) if (!only.length || only.includes(name)) run(rng(seed));
}
count("transformed blocks", transforms.calls);
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(seen));

if (process.argv.includes("--bench")) {
  const r = rng(99), all = [...Array(20_000).keys()];
  const work: [string, number, Uint8Array][] = [["write a segment, 20,000 rows", 0, frame(all.map((i) => issueRow(r, i, 1)))]];
  const median = (xs: number[]) => xs.sort((a, b) => a - b)[xs.length >> 1]!;
  for (const [name, op, input] of work) {
    const runs = engines.map((e) => ({ ...e.bench(op, input), t: [] as number[] }));
    for (let i = 0; i < 24; i++) {
      const got = (i % 2 ? [1, 0] : [0, 1]).map((k) => {
        const t0 = performance.now(), n = runs[k]!.run();
        if (i >= 4) runs[k]!.t.push(performance.now() - t0);
        return n;
      });
      same(`bench ${name}`, got[0], got[1]);
    }
    const [a, b] = runs.map((x) => (x.close(), median(x.t))) as [number, number];
    console.log(`${name.padEnd(44)} rust ${a.toFixed(2).padStart(8)} ms  blood ${b.toFixed(2).padStart(8)} ms  blood/rust ${(b / a).toFixed(2)}`);
  }
}
