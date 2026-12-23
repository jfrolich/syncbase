/**
 * Sends the same rows, segments, reads and corrupted files to the Rust and the
 * Blood engine and fails on the first different answer; then times both.
 *
 *   bun blood/compare/compare.ts --rust <rust.wasm> --blood <blood.wasm> [--seeds 200] [--bench]
 *
 * `--blood` may name the Rust module too, to check the harness itself.
 */
import { arg, Engine, EMPTY, frame, IDS, keyed, MODELS, rng, type Rng, row, same, utf8, W } from "./shared";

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
