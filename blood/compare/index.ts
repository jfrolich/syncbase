/**
 * Sends the same random inputs to the storage formats of the Rust and the Blood engine: segments,
 * document sets, index files, merges and the block cache. Each engine also reads what the other
 * wrote. Fails on the first different answer; then times both.
 *
 *   bun blood/compare/index.ts --rust <rust.wasm> --blood <blood.wasm> [--seeds 200] [--from 1] [--only merges,segments] [--bench]
 *
 * Compression may differ, so files are compared by what readers find in them. `compare/rust/src/index.rs`
 * answers -5 for an input that Rust reads and Blood refuses on purpose: Blood must answer -1.
 */
import { arg, Engine, frame, IDS, issueId, issueRow, MODELS, rng, type Rng, row, same, transforms, utf8, W } from "./shared";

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

const MAX_DOC = (1n << 64n) - 1n;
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

type Post = { doc: bigint; tf: number; len: number; row: string };
type List = { model: string; index: string; key: string; posts: Post[] };
const INDEXES = ["__del", "__doc", "__ft:body", "__ft:é", "__sg", "status", "__ord:rank"] as const;
const LENGTHS = [1, 1, 1, 2, 127, 128, 129, 256, 257, 700];
const listKind = (index: string) => (index === "__doc" ? 2 : index.startsWith("__ft:") ? 1 : 0);
const byKey = (a: List, b: List) =>
  byBytes(utf8(a.model), utf8(b.model)) || byBytes(utf8(a.index), utf8(b.index)) || byBytes(utf8(a.key), utf8(b.key));
/** `n` ascending document ids of `lo..lo + width`. */
function someDocs(r: Rng, lo: bigint, width: bigint, n: number): bigint[] {
  if (lo + width > MAX_DOC) width = MAX_DOC - lo + 1n;
  if (width < BigInt(n)) n = Number(width);
  let step = width / BigInt(n);
  if (r.next() < 0.5) step = BigInt(Math.min(Number(step), r.pick([1, 2, 5, 300])));
  let from = lo + (r.next() < 0.5 ? 0n : width - step * BigInt(n));
  return Array.from({ length: n }, (_, i) => { const d = from + (step > 1n ? BigInt(Math.floor(r.next() * Number(step))) : 0n); from += step; return d; });
}

function someLists(r: Rng, most: number, lo: bigint, width: bigint): List[] {
  const lists = new Map<string, List>();
  for (let k = 1 + r.int(most); k > 0; k--) {
    const model = r.pick(["Issue", "Issue", "Issue2", "É"]), index = r.pick(INDEXES);
    const key = index === "__del" || index === "__doc" ? "" : r.pick(["", "a", "ab", "abc", "abd", "é", "ê", `key ${"long ".repeat(r.int(9))}${r.int(9)}`, `k${r.int(40)}`]);
    const n = r.next() < 0.03 ? 5000 + r.int(9000) : r.pick(LENGTHS), short = r.next() < 0.5;
    const posts = someDocs(r, lo, width, n).map((doc) => ({
      doc, tf: r.next() < 0.01 ? 2 ** 32 - 1 : 1 + r.int(short ? 2 : 40), len: r.next() < 0.02 ? r.pick([2 ** 31 - 1, 2 ** 31, 2 ** 32 - 1]) : r.int(short ? 25 : 5000),
      row: `${short ? "" : "é-row-"}${doc % 100000n}`,
    }));
    lists.set(`${model}\n${index}\n${key}`, { model, index, key, posts });
  }
  return [...lists.values()].sort(byKey);
}

function indexInput(lists: List[], t: number, block: number, id: string, analyzers: [string, string][] = [], kind = listKind) {
  const w = new W().u32(t).u32(block).str(id).u32(analyzers.length);
  for (const [k, v] of analyzers) w.str(k).str(v);
  w.u32(lists.length);
  for (const l of lists) {
    const k = kind(l.index);
    w.str(l.model).str(l.index).str(l.key).u32(l.posts.length);
    for (const p of l.posts) { w.u64(p.doc).u8(k); if (k === 1) w.u32(p.tf).u32(p.len); else if (k === 2) w.str(p.row); }
  }
  return w.done();
}

/** Lookups and a cursor program over one list, most often one the file has. */
function queries(r: Rng, lists: List[], file: Uint8Array, t: number, object: string) {
  const l = r.next() < 0.9 ? r.pick(lists) : { model: "Issue", index: r.pick(INDEXES), key: "ac", posts: [] };
  const doc = () => l.posts.length && r.next() < 0.9 ? BigInt.asUintN(64, r.pick(l.posts).doc + BigInt(r.pick([0, 0, 1, -1]))) : r.pick([0n, MAX_DOC, docId(r)]);
  const w = new W().u32(t).str(object).bytes(file).str(l.model).str(l.index).str(l.key);
  for (let i = 0; i < 2; i++) { const b = r.int(3); w.u8(b); if (b) w.str(r.next() < 0.3 ? l.key : r.pick(["", "a", "abc", "b", "k2", "ê"])); }
  const [lo, hi] = r.next() < 0.5 ? [0n, MAX_DOC] : [doc(), doc()];
  w.u64(lo).u64(hi);
  if (l.index === "__doc") w.u32(r.pick([1, 2, 7]));
  const n = r.int(12);
  w.u32(n);
  for (let i = 0; i < n; i++) {
    const op = r.int(3);
    count(["cursor walks", "cursor skips by document", "cursor skips by score"][op]!);
    w.u8(op);
    if (op === 0) w.u32(r.pick([1, 3, 130, 1000]));
    else if (op === 1) w.u64(doc());
    else w.u64(r.next() < 0.7 ? 0n : doc()).u32(r.int(42)).u8(r.next() < 0.5 ? 255 : r.int(60));
  }
  return ask("index queries", 5, w.done());
}

function indexFiles(r: Rng) {
  const t = r.pick([0, 0, 0, 1, 2, 9]), id = r.pick(["i1", "é/2"]), object = `index/${id}.sbidx`;
  const lists = someLists(r, 12, r.pick(ID_BASES), r.pick([400n, 400n, 70_000n, 1n << 33n, 1n << 62n]));
  let input = indexInput(lists, t, r.pick([1, 200, 2000, 32768]), id, r.next() < 0.3 ? [["title", "v2"], ["body", "v1"]] : []);
  const bad = r.next() < 0.06;
  if (bad) {
    const how = r.int(4), l = r.pick(lists);
    if (how === 0) l.posts.push(r.pick(l.posts));
    else if (how === 1) l.posts[0] = { ...l.posts[0]!, tf: 0 };
    else if (how === 2) lists.push(r.pick(lists));
    input = indexInput(how === 2 && r.next() < 0.3 ? [] : lists, t, 200, id, [], how === 3 ? (x) => (listKind(x) + 1) % 3 : listKind);
  }
  const made = write("write index file", 3, input);
  if (typeof made === "number") {
    if (!bad && made !== -4) throw new Error(`seed ${seed}: a good index file was refused (${made})`);
    count(made === -4 ? "writes the host refused" : "bad posting orders");
    return;
  }
  if (bad) return;
  count("index files", 2); count("lists", lists.length); count("postings", lists.reduce((n, l) => n + l.posts.length, 0));
  if (!t) {
    const { blocks } = parseFile(made[0]!), packed = blocks.filter((b) => b.packed).length;
    count("index blocks", blocks.length); count("index blocks compressed", packed);
  }
  const dump = (file: Uint8Array, key = t, name = object) => new W().u32(key).str(name).bytes(file).done();
  const [a, b] = made.map((f, i) => ask(`read ${engines[i]!.name}'s index file`, 4, dump(f)));
  same(`seed ${seed}: one content in both index files`, a, b);
  if (typeof a === "number") throw new Error(`seed ${seed}: a written index file was rejected (${a})`);
  if (t && ask("read with another key or id", 4, r.next() < 0.5 ? dump(made[0]!, t === 1 ? 2 : 1) : dump(made[1]!, t, "other")) === -4) count("reads the host refused");
  for (const f of made) for (let i = 0; i < 3; i++) if (typeof queries(r, lists, f, t, object) === "number") throw new Error(`seed ${seed}: queries failed`);
  if (!t) for (const f of made) {
    const hurt = reseal(f, r);
    count(damaged(ask("read damaged index file", 4, dump(hurt))) ? "damaged index files rejected" : "damaged index files read");
    if (damaged(queries(r, lists, hurt, t, object))) count("queries that met damage");
  }
}

type Run = { lo: bigint; files: { lists: List[]; bytes: Uint8Array; object: string }[] };
const MODEL_NAMES = ["Issue", "Issue2", "É"];

/** Runs of index files, oldest first, whose delete lists name documents of older runs. */
function someRuns(r: Rng, t: number, interleave: boolean): Run[] {
  const many = r.next() < 0.03, n = many ? 14 : r.pick([1, 2, 2, 3, 4]), width = r.pick([400n, 400n, 3000n, 70_000n]);
  const base = r.pick([0n, (1n << 16n) - 500n, (1n << 32n) - 500n, (1n << 63n) - 500n, (1n << 64n) - (1n << 21n)]);
  const older = new Map<string, bigint[]>(), runs: Run[] = [];
  for (let i = 0; i < n; i++) {
    let lo = base + (interleave ? 0n : width * BigInt(i));
    if (!interleave && i && r.next() < 0.01) lo -= width; // documents out of order
    const lists = someLists(r, many ? 5 : 10, lo, width).filter((l) => l.index !== "__del" || interleave);
    if (interleave) for (const l of lists) for (const p of l.posts) p.doc = base + (p.doc - base) * BigInt(n) + (r.next() < 0.0005 ? 0n : BigInt(i));
    if (!interleave) for (const model of MODEL_NAMES) {
      if (r.next() < 0.4) continue;
      const known = older.get(model) ?? [], docs = new Set([docId(r)]);
      for (let k = r.pick([0, 1, 5, 200, known.length]); k > 0 && known.length; k--) docs.add(r.pick(known));
      if (known.length && r.next() < 0.3) for (const d of known.slice(0, r.pick([1, 128, 129, 400]))) docs.add(d);
      lists.push({ model, index: "__del", key: "", posts: [...docs].sort((a, b) => (a < b ? -1 : 1)).map((doc) => ({ doc, tf: 1, len: 1, row: "" })) });
    }
    lists.sort(byKey);
    for (const l of lists) if (l.index !== "__del") older.set(l.model, [...(older.get(l.model) ?? []), ...l.posts.map((p) => p.doc)]);
    const files: Run["files"] = [];
    for (let at = 0; at < lists.length;) {
      const end = r.next() < 0.5 ? lists.length : at + 1 + r.int(lists.length - at), id = `r${i}-${files.length}`, part = lists.slice(at, end);
      const made = write("write merge input", 3, indexInput(part, t, r.pick([1, 300, 4096, 32768]), id)) as Uint8Array[];
      files.push({ lists: part, bytes: r.pick(made), object: `index/${id}.sbidx` });
      at = end;
    }
    if (files.length) runs.push({ lo, files });
  }
  return runs;
}

/** Splits the answer of a merge into its files and the account that follows them. */
function merged(x: Uint8Array) {
  const d = new DataView(x.buffer, x.byteOffset), files: { file: Uint8Array; meta: Uint8Array }[] = [];
  let at = 4;
  const blob = () => { const n = d.getUint32(at, true); at += 4 + n; return x.slice(at - n, at); };
  for (let n = d.getUint32(0, true); n > 0; n--) {
    if (x[at++] !== 1) throw new Error(`seed ${seed}: the manifest entry of a merged file does not match it`);
    files.push({ file: blob(), meta: blob() });
  }
  return { files, account: x.slice(at) };
}

function putFiles(w: W, files: { object: string; bytes: Uint8Array; lists?: List[] }[], maxKey = () => false) {
  w.u32(files.length);
  for (const f of files) {
    w.str(f.object).bytes(f.bytes);
    const last = f.lists?.at(-1);
    if (last && maxKey()) w.u8(1).str(last.model).str(last.index).str(last.key); else w.u8(0);
  }
  return w;
}

/**
 * Has both engines merge. Where an output file is cut depends on compressed sizes: only
 * when a file holds one list or all of them (`exact`) must files and requests be the same.
 */
function merge(what: string, op: number, input: Uint8Array, t: number, exact: boolean, sameAccount: boolean, hurt: boolean): number {
  const [a, b] = engines.map((e) => e.index(op, input)) as [Answer, Answer];
  if (typeof a === "number" || typeof b === "number") { same(`seed ${seed}: ${what}`, a, b); return a as number; }
  const out = [merged(a), merged(b)];
  if (sameAccount) same(`seed ${seed}: ${what}: account`, out[0]!.account, out[1]!.account);
  if (exact) same(`seed ${seed}: ${what}: files`, out[0]!.files.length, out[1]!.files.length);
  if (exact) out[0]!.files.forEach((f, i) => same(`seed ${seed}: ${what}: entry of file ${i}`, f.meta, out[1]!.files[i]!.meta));
  const lists = out.map((o) => ask(`read ${what}`, 8, putFiles(new W().u32(t), o.files.map((f, i) => ({ object: `index/m-${i + 1}.sbidx`, bytes: f.file }))).done()));
  same(`seed ${seed}: ${what}: lists`, lists[0], lists[1]);
  // Merges copy frames without reading them, so damage in one lives on.
  if (hurt && damaged(lists[0]!)) count("damaged frames copied");
  else if (typeof lists[0] === "number") throw new Error(`seed ${seed}: ${what}: a merged file was rejected (${lists[0]})`);
  const d = new DataView(out[0]!.account.buffer, out[0]!.account.byteOffset), n = out[0]!.files.length;
  if (op === 7) ["frames copied", "frames decoded", "deleted postings dropped", "delete entries dropped"].forEach((k, i) => count(k, Number(d.getBigUint64(i * 8, true))));
  count("merged files", n);
  return n;
}

function merges(r: Rng) {
  const t = r.pick([0, 0, 0, 1]), interleave = r.next() < 0.25, runs = someRuns(r, t, interleave);
  if (!runs.length) return;
  const keep = r.pick([0, 0, 1, 2]), target = r.pick([1, 1, 2 ** 40, 2 ** 40, 3000, 20_000]), exact = target === 1 || target === 2 ** 40;
  const options = (w: W) => {
    w.u32(t).u64(target).u32(r.pick([1, 500, 32768])).u8(Number(interleave)).u32(1).str("body").str("v1").u8(Number(keep > 0));
    if (keep) {
      const ranges = keep === 1 ? [] : MODEL_NAMES.flatMap((m) => Array.from({ length: r.int(3) }, () => ({ m, lo: r.pick(runs).lo })));
      w.u32(ranges.length);
      for (const { m, lo } of ranges) w.str(m).u64(lo).u64(lo + BigInt(r.int(500)));
    }
    return w;
  };
  const hurt = !t && r.next() < 0.15;
  if (hurt) { const f = r.pick(r.pick(runs).files); f.bytes = reseal(f.bytes, r); count("merges of damaged files"); }
  const verdict = (what: string, x: number) => count(x >= 0 ? what : x === -3 ? "merges of bad document orders" : "merges that met damage");

  const flat = runs.flatMap((run) => run.files), whole = putFiles(options(new W()), flat);
  const gone = MODEL_NAMES.map((m) => ({ m, docs: flat.flatMap((f) => f.lists.filter((l) => l.model === m && (l.index === "__del" || r.next() < 0.1)).flatMap((l) => l.posts.map((p) => p.doc))) }));
  whole.u32(gone.length);
  for (const { m, docs } of gone) { whole.str(m).u32(docs.length); for (const d of docs) whole.u64(d); }
  verdict("merges", merge("merge", 7, whole.done(), t, exact, true, hurt));

  // The same as a job; files of one run follow each other, and jobs stop to be resumed.
  const number = new Map(flat.map((f, i) => [f, i])), stops = r.pick([0, 1, 2, 50]), ahead = r.pick([1, 700, 5000, 262_144]);
  const w = putFiles(options(new W()), flat, () => r.next() < 0.7).u32(r.pick([0, 0, 1, 2])).u32(runs.length);
  for (const run of runs) { w.u32(run.files.length); for (const f of run.files) w.u32(number.get(f)!); }
  const sources = interleave && r.next() < 0.95 ? [] : flat.filter(() => r.next() < 0.95);
  w.u32(sources.length);
  for (const f of sources) w.u32(number.get(f)!);
  const models = MODEL_NAMES.filter(() => r.next() < 0.8);
  w.u32(models.length);
  for (const m of models) w.str(m);
  w.u64(ahead).u64(r.pick([1, 5000, 2 ** 40])).u32(stops).u32(r.pick([1, 1, 3]));
  const n = merge("merge job", 9, w.done(), t, exact, exact || stops === 0, hurt);
  verdict("merge jobs", n);
  if (n > 1 && stops) count("interrupted jobs");
  if (flat.length + sources.length > 32) count("jobs that drop footers");
}

function runPolicy(r: Rng) {
  let ids = 0;
  const metas = (w: W, i: number, n: number) => {
    w.u32(n);
    for (let k = 0; k < n; k++) {
      const key = () => { w.str(r.pick(MODEL_NAMES)).str(r.pick(INDEXES)).str(`k${ids}`); };
      w.str(`f${ids++}`); key(); key();
      const models = MODEL_NAMES.filter(() => r.next() < 0.7);
      w.u32(models.length);
      for (const m of models) { const lo = i * 1000 + r.int(500); w.str(m).u64(lo).u64(lo + r.int(500)); }
      w.u64(r.int(200)).u64(r.next() < 0.5 ? 0 : r.int(50)).u64(r.int(1e6)).u32(1).str(r.pick(["title", "body"])).str(r.pick(["v1", "v2"]));
    }
  };
  const n = r.int(24), w = new W().u32(n);
  let tier = r.pick([0, 1, 2, 3, 255]);
  for (let i = 0; i < n; i++) {
    if (r.next() < 0.15 && tier) tier = tier === 255 ? 3 : tier - 1;
    w.u8(tier); metas(w, i, r.next() < 0.05 ? 0 : 1 + r.int(3)); w.u64(r.next() < 0.5 ? 0 : r.int(150));
  }
  const gone = r.int(20);
  w.u32(gone);
  for (let i = 0; i < gone; i++) w.str(r.pick(MODEL_NAMES)).u64(r.int(n * 1000 + 1)).u64(r.int(n * 1000 + 1));
  const steps = 1 + r.int(5);
  w.u32(steps);
  for (let i = 0; i < steps; i++) { w.u32(r.pick([0, 2, 3, 4, 8])).u8(Number(r.next() < 0.15)); metas(w, r.int(n + 1), r.int(3)); }
  if (typeof ask("run policy", 6, w.done()) === "number") throw new Error(`seed ${seed}: bad runs`);
  count("compaction picks", steps);
}

function blockCache(r: Rng) {
  const n = 20 + r.int(300), w = new W().u64(r.pick([0, 100, 400, 1000, 5000])).u32(n), spread = r.pick([4, 12, 32]);
  for (let i = 0; i < n; i++) {
    const code = r.next() < 0.03 ? 3 + r.int(4) : r.pick([0, 0, 1, 1, 1, 2]);
    w.u8(code).u8(r.int(4)).u8(r.int(spread)).u8(r.pick([0, 0, 0, 1, 2, 3])).u64(code === 3 ? r.pick([0, 2, 100]) : code === 4 ? r.pick([0, 90, 300, 2000]) : r.pick([1, 40, 40, 41, 100, 401]));
  }
  const x = ask("block cache", 10, w.done());
  if (typeof x === "number") throw new Error(`seed ${seed}: bad cache program`);
  const d = new DataView(x.buffer, x.byteOffset), at = (i: number) => Number(d.getBigUint64(x.length - 104 + i * 8, true));
  count("cache hits", at(0) + at(3) + at(6) + at(9)); count("cache misses", at(1) + at(4) + at(7) + at(10)); count("cache evictions", at(12));
}

const parts = { segments, documentSets, indexFiles, merges, runPolicy, blockCache };
const only = arg("only", "").split(",").filter(Boolean);
const seeds = Number(arg("seeds", "200")), first = Number(arg("from", "1"));
for (seed = first; seed < first + seeds; seed++) {
  for (const [name, run] of Object.entries(parts)) if (!only.length || only.includes(name)) run(rng(seed));
}
count("transformed blocks", transforms.calls);
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(seen));

if (process.argv.includes("--bench")) {
  const r = rng(99), all = [...Array(20_000).keys()], rows = all.map((i) => issueRow(r, i, 1));
  const post = (doc: number): Post => ({ doc: BigInt(doc), tf: 1 + r.int(5), len: 5 + r.int(200), row: issueId(doc) });
  // The index of an issue tracker: every document in some lists, few in most.
  const list = (index: string, key: string, docs: number[]): List => ({ model: "Issue", index, key, posts: docs.map(post) });
  const tracker = (from: number) => {
    const docs = all.map((i) => from + i), some = (share: number) => docs.filter(() => r.next() < share);
    return [
      list("__doc", "", docs), ...Array.from({ length: 1500 }, (_, i) => list("__ft:body", `term${i}`, some(3 / (i + 3)))),
      ...Array.from({ length: 200 }, (_, i) => list("assigneeId", `user-${i}`, some(1 / 200))), ...["doing", "done", "todo"].map((s) => list("status", s, some(1 / 3))),
    ].filter((l) => l.posts.length).sort(byKey);
  };
  const file = (lists: List[]) => (write("bench file", 3, indexInput(lists, 0, 32768, "i")) as Uint8Array[])[0]!;
  const long = new W().u32(1).bytes(file([list("__ft:body", "the", Array.from({ length: 400_000 }, (_, i) => i * 3 + r.int(3)))])).done();
  const total = (lists: List[]) => lists.reduce((n, l) => n + l.posts.length, 0).toLocaleString("en"), first = tracker(0);
  // Eight consolidations, each of which replaced documents of those before.
  const runs = Array.from({ length: 8 }, (_, i) => {
    const lists = i ? [...tracker(i * 20_000), list("__del", "", all.filter(() => r.next() < 0.02).map((d) => d * i))] : tracker(0);
    return file(lists.sort(byKey));
  });
  const many = runs.reduce((w, f) => w.bytes(f), new W().u32(runs.length)).done();
  const work: [string, number, Uint8Array][] = [
    ["write a segment, 20,000 rows", 0, frame(rows)],
    [`build an index file, ${total(first)} postings`, 1, indexInput(first, 0, 0, "").slice(16)],
    ["walk a list of 400,000", 2, long],
    ["skip through it by 500 documents", 3, long],
    ["merge 8 index files, 2% of documents deleted", 4, many],
  ];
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
