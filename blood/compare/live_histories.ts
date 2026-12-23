/** Cases of live queries that `engine.ts` runs. */
import { type Engine, W } from "./shared";

export { repeatedKey, unknownInBatch };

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

