/** Inputs that `values.ts` runs beside its own: random programs over the epoch log, JSON of the
 * wrong shape, and numbers as text. */
import { rng, type Rng, W } from "./shared";

export { epochProgram, misshapen, numberTexts };

const digits = (n: number) => String(n).padStart(10, "0");

/** Appends, takeovers, trims, leases and swaps in any order, each perhaps with a failing store
 * call, over objects that are sometimes damaged. */
function epochProgram(seed: number): Uint8Array {
  const r = rng(seed ^ 0x51ed270b), steps: Uint8Array[] = [], damaged = seed % 2 === 1;
  let epoch = 1, num = 1, seq = 1, flushed = 0;
  const step = (op: number, a: number, b: number, c = 0, data = "", key?: string) => {
    const fails = r.int(3) === 0 && op !== 6 && op !== 7;
    const w = new W().u8(op).u64(a).u64(b).u64(c).str(data).u32(fails ? 1 + r.int(9) : 0).u32(r.int(4));
    if (key !== undefined) w.str(key);
    steps.push(w.done());
  };
  const batch = (first: number, count: number, id: string) => JSON.stringify({ batchId: id, epoch, batchNum: num, firstSeq: first, lastSeq: first + count - 1,
    events: Array.from({ length: count }, (_, i) => ({ seq: first + i, clientEventId: null, op: { op: "delete", model: "m", id: "x" } })) });
  step(1, 1, 0);
  for (let i = 0, n = 6 + r.int(18); i < n; i++) {
    switch (r.int(damaged ? 17 : 15)) {
      case 0: case 1: case 2: case 3: case 4: {
        const count = 1 + r.int(3);
        step(0, epoch, num, 0, batch(seq, count, `b${i}`));
        if (r.int(12)) { num++; seq += count; }
        break;
      }
      case 5: case 6: {
        const next = epoch + r.pick([0, 1, 1, 1, 2, 3]), from = r.pick([epoch, epoch, epoch, 0, 1]);
        step(1, next, from, flushed);
        if (r.int(3)) step(1, next, from, flushed);
        if (next !== epoch) { epoch = next; num = 2; }
        break;
      }
      case 7: flushed = Math.min(seq - 1, flushed + r.int(5)); step(5, r.pick([0, 0, 0, epoch]), flushed); break;
      case 8: step(2, epoch - r.int(2), r.pick([flushed, flushed, seq])); break;
      case 9: step(3, Math.max(1, epoch - r.int(2)), r.int(num + 1)); break;
      case 10: step(4, epoch, 0); break;
      case 11: step(8, r.pick([epoch, epoch - 1]), flushed); break;
      case 12: step(9, r.int(50), r.int(30), 0, r.pick(["a", "b"])); break;
      case 13: step(10, r.int(60), r.int(2), 0, r.pick(["a", "b", "c"])); break;
      case 14: step(r.pick([11, 12, 13]), r.int(4), r.int(60), r.int(20)); break;
      case 15: {
        const dir = `ws/wal/e${digits(epoch)}/`, good = batch(seq, 1, "z");
        step(6, 0, 0, 0, r.pick(["", "{}", "null", good, good.slice(0, 40), good.replace('"epoch"', '"epoc"'), "[]", " "]),
          r.pick([`${dir}${digits(num)}.sbwal`, `${dir}+${num}.sbwal`, `${dir}${num}.sbwal`, `${dir}x.sbwal`, `${dir}trim-+3`, `${dir}trim-18446744073709551616`,
            `${dir}trim-1x`, "ws/own.json", "nodes/a.json", "ws/manifest.json", "ws/wal/ex/trim-1", "ws/wal/e+1/trim-1", "ws/wal/e1"]));
        break;
      }
      default: step(7, 0, 0, 0, r.pick([`ws/wal/e${digits(epoch)}/${digits(1 + r.int(num))}.sbwal`, "ws/own.json", "nodes/a.json", "ws/manifest.json"]));
    }
  }
  const w = new W().u32(steps.length);
  for (const s of steps) w.bytes(s);
  return w.done();
}

/** `x` as JSON with one member dropped, replaced, repeated, renamed or joined by one unknown. */
function misshapen(x: unknown, r: Rng): string {
  const values = ["null", "true", "0", "-1", "1.0", "1e3", "18446744073709551615", "18446744073709551616", '""', '"x"', "[]", "[null]", "{}", "[256]", "[-1]", "4294967296", '[["a"]]'];
  const how = r.int(5);
  let at = 0, pick = -1;
  const text = (v: unknown): string => {
    if (Array.isArray(v)) return `[${v.map(text).join()}]`;
    if (v === null || typeof v !== "object") return JSON.stringify(v);
    return `{${Object.entries(v).filter(([, y]) => y !== undefined).flatMap(([k, y]) => {
      const mine = at++ === pick, name = JSON.stringify(k), whole = `${name}:${text(y)}`;
      if (!mine) return [whole];
      if (how === 0) return [];
      if (how === 1) return [`${name}:${r.pick(values)}`];
      if (how === 2) return [whole, `${name}:${r.pick(values)}`];
      if (how === 3) return [whole, `"zz":${r.pick(values)}`];
      return [`${JSON.stringify(k.replace(/([A-Z])/g, "_$1").toLowerCase())}:${text(y)}`];
    }).join()}}`;
  };
  text(x);
  pick = r.int(at);
  at = 0;
  // Inside a nested value serde also takes the number of a variant for its name, and an array for
  // an object, which the engine refuses.
  return text(x).replace(/"(op|t|type|kind)":0\b/g, '"$1":"0"').replace(/"route":\[[^\]]*\]/g, '"route":{}');
}

const texts = ["inf", "-inf", "+inf", "nan", "NaN", "-nan", "+nan", "infinity", "INFINITY", "infinit", "+5", "++5", ".5", "5.", ".", "-.", "+.e1", "1_0", "0x10", "1e400", "-1e400",
  "1e-400", "1e", "1e+", "1e+5", "1E5", "00012", " 7\u2003", "\ufeff7", "\u00a07", "\u20287", "1e99999999999999999999", "0e99999999999999999999", "9223372036854775807",
  "9223372036854775808", `1${"0".repeat(400)}`, `0.${"0".repeat(400)}1`, "٣", "1,5", "TRUE", "False", " FALSE ", "-0", "\u0130"];

/** Casts of texts and numbers by a migration, for op 16, and as the payload of a command, for op 15. */
function* numberTexts(): Generator<[number, Uint8Array]> {
  const schema = (kind: string, toKind: string) => JSON.stringify({ irVersion: 1, schemaVersion: 3, schemaHash: "v3",
    models: [{ name: "m", loadStrategy: "instant", syncGroups: ["x:{n}"], fields: [{ name: "n", kind: "int", indexed: false, optional: true }], crdtFields: [] }],
    commands: [{ name: "cmd", model: "m", payload: [], op: { kind, field: "n", byPayloadField: "value", fromPayloadField: "value" } }],
    migrations: [{ fromVersion: 1, toVersion: 2, steps: [{ kind: "castField", model: "m", field: "title", toKind }] }, { fromVersion: 2, toVersion: 3, steps: [{ kind: "reindex", model: "m" }] }] });
  const cast = (toKind: string, value: (w: W) => W) => value(new W().str(schema("set", toKind)).u64(1).u8(0).u64(1).u64(1).u32(0).u32(1).str("title").u64(1).u8(0))
    .u8(0).str("title").u8(0).u8(0).u8(3).str("title").u8(0).u8(0).bytes(new Uint8Array()).done();
  for (const kind of ["string", "int", "float", "bool"]) {
    for (const t of texts) yield [16, cast(kind, (w) => w.u8(4).str(t))];
    for (const x of [NaN, Infinity, -Infinity, 1e21, -1e21, 1e20, 9.3e18, -9.3e18, 1.7e38, 1e300, 5e-324, 0.1, -0, 123456789.5, 2 ** 53 + 2]) yield [16, cast(kind, (w) => w.u8(3).num(8, (d, a) => d.setFloat64(a, x, true)))];
    for (const j of ['{"a":[1,2]}', "[1.0]", "not json", "", "[1", "null", '"x"', "1e999", "[".repeat(201)]) yield [16, cast(kind, (w) => w.u8(6).str(j))];
  }
  for (const kind of ["increment", "append", "set", "setAdd", "setRemove"]) for (const t of texts) for (const value of [t, [t], [[t]], [null], [t, t]])
    yield [15, new W().str(schema(kind, "int")).str('{"n":1}').str(JSON.stringify({ value })).done()];
}

/** A local write that names its partition, looks for it, or had a number before. */
export function routed(r: Rng, op: object, seqs: number): object {
  const name = () => r.pick(["p0", "p1", "p2", null, undefined]);
  return { ...op, ...(r.int(4) ? {} : { partition: name() }), ...(r.int(3) ? {} : { route: r.int(8) ? { partition: name(), dataPartition: name() } : null }), ...(r.int(4) ? {} : { localSeq: r.int(seqs) }) };
}
