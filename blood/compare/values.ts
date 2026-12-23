/** bun blood/compare/values.ts --rust <rust.wasm> --blood <blood.wasm> --seeds 20000 */
import { arg, Engine, frame, IDS, keyed, MODELS, rng, row, same, utf8, value, W } from "./shared";

const rust = new Engine("rust", arg("rust")), blood = new Engine("blood", arg("blood"));
const seeds = Number(arg("seeds", "200"));
const ops = ["values", "json", "merges", "frames", "crdt", "unicode", "tokenize", "indexes"];
const counts: Record<string, number> = { rejected: 0 };
let seed = 0;
function check(op: number, data: Uint8Array) {
  try {
    const a = rust.values(op, data), b = blood.values(op, data);
    same(`seed ${seed}, op ${op}`, a, b);
    const name = typeof a === "number" ? "rejected" : ops[op]!;
    counts[name] = (counts[name] ?? 0) + 1;
  } catch (err) {
    console.error(`seed ${seed}, op ${op}, input ${Buffer.from(data.subarray(0,512)).toString("hex")}`);
    throw err;
  }
}

const special = [0, -0, 1, 1e21, 1e-5, 1e-6, 1e16, 5e-324, Number.MAX_VALUE, 2 ** 63, -(2 ** 63),
  1000000000000000.25, Infinity, -Infinity, NaN];
const json = ["-0", "01", "1.", "[]", "0.0", "1e400", "1e-400", "1e9999999999999", "18446744073709551615",
  "-9223372036854775809", "123456789012345678901234567890.0001", '"\\ud800"', '"\\udc00"', '"\\ud83d\\ude00"',
  '{"\\ud800":1}', '{"z":1,"a":2,"\\u0061":3}', '[1e-5,1e-6,1e16,1.0,1,-0,18446744073709551615]',
  JSON.stringify("\u0000\b\f\t\n\r\u001fİstanbul ΟΔΟΣ \u007f\u0080\u07ff\u0800\uffff😀"),
  ...[127, 128].map(n => "[".repeat(n) + "0" + "]".repeat(n))];
for (const s of json) {
  check(1, utf8(s));
  check(0, new W().u8(6).str(s).u8(0).done());
}
for (const x of special) check(0, new W().u8(3).num(8, (d, a) => d.setFloat64(a, x, true)).u8(2).u64(1).done());

const words = ["lower", "MiXeD", "İstanbul", "ΟΔΟΣ", "ΣΣ", "Σ́Σ", "中文", "𐐀", "😀", "\0", "123", "\ue000"];
for (let cp = 0; cp < 0x110000; cp += 4096) {
  let s = "";
  for (let i = cp; i < cp + 4096; i++) if (i < 0xd800 || i >= 0xe000) s += String.fromCodePoint(i);
  check(5, utf8(s));
}
function indexed(text: string, n: Uint8Array, name: string) {
  return new W().str(name).u64(1).u8(0).u64(1).u64(1).u32(0).u32(3)
    .str("body").u64(1).u8(0).u8(4).str("hello").str("n").u64(1).u8(0).raw(n)
    .str("title").u64(1).u8(0).u8(4).str(text).done();
}
for (seed = 1; seed <= seeds; seed++) {
  const r = rng(seed);
  const bits = new W().u32(r.int(2 ** 32)).u32(r.int(2 ** 32)).done();
  const x = new DataView(bits.buffer).getFloat64(0, true);
  const pair = new W().u8(3).raw(bits);
  value(pair, r);
  check(0, pair.done());
  const other = new W();
  value(other, r);
  check(0, other.u8(r.pick([2, 3])).raw(bits).done());
  const j = utf8(`{"z":${r.pick(json)},"a":[${x},${r.int(20)}],"z":${x}}`);
  check(1, j);
  check(1, utf8(`${r.int(1e9)}.${r.int(1e9)}e${r.int(700) - 350}`));
  const a = row(r), b = row(r);
  const merge = new W().raw(a).raw(b).done();
  check(2, merge);
  const rows = frame([a, b, row(r)].map(state => keyed(r.pick(MODELS), r.pick(IDS), state)));
  check(3, rows);
  const op = r.int(4), damaged = [pair.done(), j, merge, rows][op]!;
  const at = r.int(damaged.length);
  damaged[at]! ^= 0xff;
  check(op, r.int(2) ? damaged : damaged.slice(0, at));
  // Test insertion directly: merge_from's final retain can hide a covered update.
  const covered = r.int(3);
  const crdt = new W().u64(covered).str("base").u32(0).u64(0).str("").u32(6);
  for (const seq of [covered, covered + 1, covered + 1, r.int(5), r.int(5), r.int(5)]) {
    crdt.u64(seq).bytes(Uint8Array.of(r.int(2)));
  }
  check(4, crdt.done());
  const text = Array.from({length:r.int(12)}, () => r.pick(words)).join(r.pick([" ", "-", "", "\0"]));
  check(6, new W().str(text).str(r.pick([text, r.pick(words), "Σ ", "lower lower"])).u8(r.int(2)).done());
  const name = r.pick(["__ordx:both", "__ord:n", "__ft:title", "eq", "missing"]);
  check(7, seed % 3 ? indexed(seed % 101 ? text : "😀".repeat(1024), new W().u8(r.pick([2,3])).raw(bits).done(), name) : new W().str(name).raw(a).done());
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(counts));
