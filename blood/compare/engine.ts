/** bun compare/engine.ts --rust rust.wasm --blood trial.wasm --seeds 20000 */
import { arg, Engine, rng, row, same, W } from "./shared";

const rust = new Engine("Rust", arg("rust")), blood = new Engine("Blood", arg("blood"));
const seeds = Number(arg("seeds", "200"));
const counts: Record<string, number> = {};
function count(name: string, n = 1) { counts[name] = (counts[name] ?? 0) + n; }
function check(seed: number, kind: string, op: number, bytes: Uint8Array) {
  const a = rust.engine(op, bytes), b = blood.engine(op, bytes);
  same(`seed ${seed} ${kind}`, a, b);
  if (typeof a === "number" && kind !== "truncated") throw Error(`seed ${seed}: invalid ${kind} fixture`);
  count(kind);
}

for (let seed = 1; seed <= seeds; seed++) {
  const r = rng(seed);
  const budget = new W().u8(r.int(12)).u8(seed % 2).u8(32);
  for (let i = 0; i < 32; i++) budget.u8(r.pick([0, 1, 2, 3, 4, 5, 10, 11, 12, 255]));
  check(seed, seed % 2 ? "timed" : "units", 0, budget.done());

  const id = r.pick(["a", "😀", "\u0000", "İ", ""]), key = {model:"m", id};
  const view = r.pick([undefined,"draft","__confirmed"]), n = r.int(5);
  const header = {
    epoch: seed, appliedLocalSeq: r.int(20), confirmed: [r.int(8)],
    rejects: [{localSeq: 1,clientEventId:id,error:"rejected"}],
    results: [{subId: 1,ids:[id],total:r.int(4),scores:[null,0,0.125],hasNext:!!(seed%2)},
      {subId:2,count:seed},{subId:3,error:"gone"}],
    reads: [{reqId:1,found:[key]}], removed:[{...key,view}], rowViews:[{view,count:n}],
    crdtDeltas: [{...key,view,fields:[{field:"f",drop:[0,2]},{field:"g",drop:[]}]}],
  };
  const frame = new W().str(JSON.stringify(header)).u32(n);
  for (let i=0;i<n;i++) frame.u32(r.int(4096)); // decoder ignores offsets, encoder recomputes them
  for (let i=0;i<n;i++) frame.str("m").str(`${id}${i}`).raw(row(r));
  check(seed,"frames",1,frame.done());
  check(seed,"truncated",1,frame.done().subarray(0,r.int(frame.size)));
}
console.log(`same answers over ${seeds} seeds:`, JSON.stringify(counts));
