/** Cases of live queries that `engine.ts` runs. */
import { type Engine, frame, keyed, W } from "./shared";

export { manyRemote, repeatedKey, repeatedResult, unknownInBatch };

type Count = (name: string, n?: number) => void;
const json = (x: unknown) => JSON.stringify(x);

const SCHEMA = (() => {
  const w = new W().u32(2);
  for (const model of ["m", "p"]) {
    w.str(model).u32(4).str("title").u8(1).u8(1).u8(0).str("n").u8(1).u8(0).u8(0).str("body").u8(0).u8(1).u8(0).str("c").u8(0).u8(0).u8(1).str("pn_counter");
    w.u32(1).str("both").u32(2).str("title").str("n");
  }
  return w.done();
})();

type Live = NonNullable<ReturnType<Engine["instance"]>>;
const put = (id: string, fields: object) => ({ op: "put", model: "m", id, fields });
function connected(e: Engine): Live { e.objects.clear(); const x = e.instance(SCHEMA)!; x.step(30, new W().u32(1).done()); return x; }
const subscribe = (x: Live, q: string) => x.step(32, new W().u32(1).str(q).done());
const write = (x: Live, seq: number, op: object) => x.step(36, new W().u32(1).u64(seq).str(`w${seq}`).str("").str(json(op).replace('"NEG"', "-0.0")).done());
/** The header of the next update, if there is one. */
function update(x: Live) {
  const a = x.step(34, new W().u32(1).u32(0).done()) as Uint8Array;
  return a.length > 1 ? JSON.parse(new TextDecoder().decode(a.subarray(5, 5 + new DataView(a.buffer, a.byteOffset).getUint32(1, true)))) : undefined;
}

/** A query that has a key twice is refused. */
function repeatedKey(engines: [Engine, Engine], count: Count) {
  for (const e of engines) {
    const x = connected(e), q = json({ subId: 1, mode: "ids", spec: { model: "m", filter: { type: "text", query: "word" } } });
    if (typeof subscribe(x, q) === "number") throw Error(`${e.name}: a query was refused`);
    if (typeof subscribe(x, q.replace('"query"', '"query":"two","query"')) !== "number") throw Error(`${e.name}: a query with a repeated key was accepted`);
    x.drop();
  }
  count("repeatedKey");
}

/** The answer to a batch names the command in it that nobody registered. */
function unknownInBatch(engines: [Engine, Engine], count: Count) {
  for (const e of engines) {
    const x = connected(e), base = { model: "m", id: "a" };
    write(x, 1, { ...base, op: "batch", ops: [put("a", {}), { ...base, op: "batch", ops: [{ ...base, op: "command", name: "gone", payload: { t: "Null" } }] }] });
    const error = update(x)?.rejects?.[0]?.error;
    if (error !== "unknown command: gone") throw Error(`${e.name}: a batch with an unknown command answers ${error}`);
    x.drop();
  }
  count("unknownInBatch");
}

/** A rerun that finds the same result does not send it, also if -0 took the place of 0 or, in Blood, if it has a NaN. */
function repeatedResult(engines: [Engine, Engine], count: Count) {
  for (const e of engines) {
    const x = connected(e), f64 = (v: number) => ({ n: { t: "F64", v } });
    write(x, 1, put("a", f64(0))); write(x, 2, put("b", f64(1)));
    subscribe(x, json({ subId: 1, mode: "ids", spec: { model: "m", sort: [{ field: "n" }], limit: 1 } }));
    subscribe(x, json({ subId: 2, mode: "aggregate", spec: { model: "m", aggregate: { groups: [], measures: [{ name: "min", kind: "min", field: "n" }] } } }));
    if (update(x)?.results?.length !== 2) throw Error(`${e.name}: no first results`);
    write(x, 3, { op: "patch", model: "m", id: "a", fields: { n: { t: "F64", v: "NEG" } } } as object);
    if (update(x)?.results?.length) throw Error(`${e.name}: a result was sent again for -0`);
    x.drop();
  }
  const blood = engines[1], x = connected(blood), nan = new W().u64(1).u8(0).u64(1).u64(1).u32(0).u32(1).str("n").u64(1).u8(0).u8(3).num(8, (d, a) => d.setFloat64(a, NaN, true)).done();
  const hydrated = x.step(38, new W().u32(1).bytes(frame(["a", "b"].map((id) => keyed("m", id, nan)))).done());
  subscribe(x, json({ subId: 1, mode: "ids", spec: { model: "m", sort: [{ field: "n" }], limit: 1 } }));
  if (typeof hydrated === "number" || !update(x)?.results?.[0]?.nextCursor) throw Error("no cursor with a NaN");
  x.step(48, new W().u32(1).done());
  if (update(x)?.results?.length) throw Error("a result with a NaN was sent again");
  x.drop();
  count("repeatedResult");
}

/** Answers of the server for many queries in one tab take time in proportion to their rows. */
function manyRemote(engines: [Engine, Engine], count: Count) {
  const [rust, blood] = engines.map((e) => {
    const x = connected(e), empty = new W().u64(1).u8(0).u64(1).u64(1).u32(0).u32(0).done();
    let ms = 0;
    for (let id = 1; id <= 24; id++) {
      subscribe(x, json({ subId: id, mode: "rows", spec: { model: "m" } }));
      x.step(43, new W().u32(1).u32(id).done());
      const ids = Array.from({ length: 500 }, (_, i) => `row-${id}-${i}`);
      const answer = new W().u32(1).u32(id).str(json({ subId: id, ids })).bytes(frame(ids.map((k) => keyed("m", k, empty)))), from = performance.now();
      if (typeof x.step(45, answer.done()) === "number") throw Error(`${e.name}: an answer was refused`);
      ms += performance.now() - from;
    }
    x.drop();
    return ms;
  });
  if (blood! > 200 + 8 * rust!) throw Error(`answers for many queries took ${Math.round(blood!)} ms, in Rust ${Math.round(rust!)} ms`);
  count("manyRemote");
}

