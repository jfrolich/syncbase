/** Histories of whole engines that `engine.ts` runs beside its own: calls that hosts make less
 * often, failing stores, crashes, damage, and rows enough for several chunks and files. */
import { type Engine, files, frame, keyed, rng, type Rng, row, same, utf8, W } from "./shared";

export { flushCursor };

type Count = (name: string, n?: number) => void;
type Input = Uint8Array | W;
const { reseal } = files();
const bytesOf = (x: Input) => (x instanceof W ? x.done() : x);
const json = (x: unknown) => new W().str(JSON.stringify(x));

/** Titles and bodies, a counter, a set and a field with a codec of the host, and a composite index. */
const SCHEMA = (() => {
  const w = new W().u32(2);
  for (const model of ["m", "p"]) {
    w.str(model).u32(5).str("title").u8(1).u8(1).u8(0).str("n").u8(1).u8(0).u8(0);
    for (const [field, codec] of [["c", "pn_counter"], ["s", "lww_set"], ["j", "joined_text"]] as const) w.str(field).u8(0).u8(0).u8(1).str(codec);
    w.u32(1).str("both").u32(2).str("title").str("n");
  }
  return w.done();
})();
/** Opens an engine whose blocks go through the host's transformer `id`. */
const opened = (id: number) => new W().raw(Uint8Array.of(0xff, 0xff, 0xff, 0xfe)).u32(id).raw(SCHEMA).done();

const titled = (seq: number, id: string, title: string) => keyed("m", id,
  new W().u64(seq).u8(0).u64(seq).u64(0).u32(0).u32(1).str("title").u64(seq).u8(0).u8(4).str(title).done());

/** A counter's update: SBW1 of `{n:{},p:{x:1}}`. */
const counter = (r: Rng) => new W().raw(utf8("SBW\x01")).u8(9).u8(2).u8(1).raw(utf8("n")).u8(9).u8(0).u8(1).raw(utf8("p")).u8(9).u8(1).u8(1)
  .raw(utf8(r.pick(["x", "y"]))).u8(4).u32(r.int(9)).done();

function mutation(r: Rng, id: string, ids: string[], depth = 0): object {
  const base = { model: r.int(5) ? "m" : "p", id };
  const v = r.pick([{ t: "String", v: r.pick(["", "word two", "x", "😀"]) }, { t: "I64", v: r.int(5) }, { t: "Null" }, { t: "F64", v: 1.5 },
    { t: "Bool", v: true }, { t: "Json", v: '{"a":1}' }, { t: "Bytes", v: [1, 2] }]);
  const sync_groups = r.pick([undefined, ["g"], ["h"], ["g", "h"], []]);
  const fields = r.pick([{ title: v }, { n: v }, { title: v, n: { t: "I64", v: 3 } }, {}]);
  return r.pick([
    { ...base, op: "put", fields, sync_groups }, { ...base, op: "put", fields, sync_groups },
    { ...base, op: "patch", fields, sync_groups }, { ...base, op: "patch", fields }, { ...base, op: "delete" },
    { ...base, op: "command", name: "append", payload: { t: "String", v: "+" } },
    { ...base, op: "crdtUpdate", field: r.pick(["c", "title"]), update: r.int(6) ? [...counter(r)] : [1, 2] },
    { ...base, op: "crdtUpdate", field: "j", update: [r.pick([1, 2, 3, 3, 3, 255])] },
    { ...base, op: "crdtCheckpoint", field: "c", checkpoint: [...counter(r)], covered_seq: r.int(12) },
    depth < 2 ? { ...base, op: "batch", ops: Array.from({ length: r.int(4) }, () => mutation(r, r.pick([...ids.slice(0, 2), id]), ids, depth + 1)), sync_groups } : { ...base, op: "delete" },
    { ...base, op: "command", name: "nope", payload: v },
  ]);
}

const migrations = (r: Rng) => ({ irVersion: 1, schemaVersion: 3, schemaHash: "v3", models: [], commands: [], migrations: [1, 2].map((fromVersion) => ({
  fromVersion, toVersion: fromVersion + 1, steps: Array.from({ length: r.int(3) }, () => r.pick([
    { kind: "addField", model: "m", field: "added", defaultValue: 1 }, { kind: "renameField", model: "m", from: "n", to: "title" },
    { kind: "dropField", model: "m", field: "title" }, { kind: "castField", model: "m", field: "n", toKind: r.pick(["string", "int", "bool"]) },
    { kind: "renameModel", from: "p", to: "m" }, { kind: "dropModel", model: "p" }, { kind: "reindex", model: "m" },
    { kind: "recomputeSyncGroups", model: "m", templates: ["g", "t:{n}"] },
  ])) })) });

/** A flush stopped at any row while the frozen layer is rebuilt: ascending ids split its chunks
 * where a rebuild does not, descending ones the other way round. */
function flushCursor(engines: [Engine, Engine], count: Count, seed: number) {
  const r = rng(seed), many = 65 + r.int(200), at = 1 + r.int(many), down = r.int(3) > 0;
  const ids = Array.from({ length: many }, (_, i) => `k${String(down ? many - i : i).padStart(4, "0")}`);
  const states = engines.map((e) => {
    e.objects.clear();
    const first = e.instance()!;
    for (const id of ids) first.step(3, new W().bytes(frame([titled(1, id, "t")])).u64(1).done());
    first.step(16, new W().u8(0).done());
    first.step(17, new W().u64(at).done());
    first.step(60, new W().u8(1).done());
    first.step(19);
    first.drop();
    const again = e.instance()!, state = again.step(0);
    again.drop();
    return state;
  });
  same(`flush cursor ${seed}: ${many} rows ${down ? "down" : "up"}, stop after ${at}`, states[0], states[1]);
  count("flushCursor");
}
