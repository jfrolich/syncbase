/**
 * Gives the WebAssembly package of an earlier version and the current one the same random calls, as a
 * JavaScript host makes them: answers, thrown texts and the client's forms of a row must be the same.
 * The other comparisons call the engines below the bindings, so they see none of these.
 *
 *   bun blood/compare/binding.ts --prior <old packages/wasm> [--prior-module old.wasm] [--module new.wasm] [--seeds 200] [--start 0]
 */
import { readFileSync } from "node:fs";
import path from "node:path";
import * as current from "../../packages/wasm/binding.js";
import { misshapen, routed } from "./programs";
import { arg, frame, keyed, rid, rng, type Rng, row, same } from "./shared";

const before = path.resolve(arg("prior"));
const prior: typeof current = await import(path.join(before, "binding.js"));
const pkg = (dir: string) => path.join(dir, "pkg/syncbase_wasm_bg.wasm");
prior.initSync({ module: readFileSync(arg("prior-module", pkg(before))) });
current.initSync({ module: readFileSync(arg("module", pkg(path.join(import.meta.dir, "../../packages/wasm")))) });
const both = [prior, current] as const;
const counts: Record<string, number> = {};
const count = (what: string) => { counts[what] = (counts[what] ?? 0) + 1; };

const field = (name: string, fieldType: string, more = {}) => ({ name, fieldType, ...more });
const SCHEMA = JSON.stringify({ models: Object.fromEntries(["m", "p"].map((name) => [name, { name, fields: [field("title", "string", { indexed: true, fullText: true }), field("n", "number"), field("c", "crdt", { crdtCodec: "pn_counter" })] }])) });

/** Texts of refusals that hosts show or test. Of other failures only that they fail must be the same. */
const NAMED = /^(validation error: (invalid (row ID|CRDT field|write)|duplicate_id|partition_required|unexpected completion|missing event|event outside|ambiguous evic|missing evic|eviction outside|a \w+ job|a frozen|command on)|unknown command|unknown model|overlay |no ingest|an ingest|stale: )/;
type Outcome = { value: unknown } | { thrown: string };
function outcome(run: () => unknown): Outcome {
  try { return { value: run() }; } catch (e) { return { thrown: typeof e === "string" ? e : `${(e as Error).name}: ${(e as Error).message}` }; }
}
const text = (x: unknown): string => (x instanceof Uint8Array ? `bytes ${Buffer.from(x).toString("latin1")}` : typeof x === "bigint" ? `${x}n` : JSON.stringify(x) ?? String(x));
/** An update without the reasons that only some failures have. */
function said(x: Outcome): string {
  if ("thrown" in x) return `throws ${NAMED.test(x.thrown) ? x.thrown : "something"}`;
  return text(x.value).replace(/"error":"((?:[^"\\]|\\.)*)"/g, (whole, why: string) => (NAMED.test(why) || why.startsWith("no:") ? whole : '"error":"failed"'));
}
/** An update as its header and its rows: the reasons in the header change its length. */
function update(x: Outcome): string {
  if ("thrown" in x || !(x.value instanceof Uint8Array)) return said(x);
  const n = new DataView(x.value.buffer, x.value.byteOffset).getUint32(0, true);
  return `${said({ value: new TextDecoder().decode(x.value.subarray(4, 4 + n)) }).replace(/\\"error\\":\\"(.*?)\\"/g, (whole, why: string) => (NAMED.test(why) || why.startsWith("no:") ? whole : "failed"))} ${text(x.value.subarray(4 + n))}`;
}

function history(seed: number) {
  const r = rng(seed ^ 0x6d2b79f5), ids = ["a", "b", "c", "d"].map(rid), partitions = ["p0", "p1", "é"], log: string[] = [];
  const pair = both.map((m) => new m.WasmEngine(SCHEMA));
  const cursor: Record<string, number> = {}, tab = 1;
  let n = 0, head = 0, given = "", load: current.WasmEngine[] | undefined, token = 0n;
  /** A load, and its engine, work on after the other is freed. */
  const free = () => { const all = r.int(2) ? [...pair, ...(load ?? [])] : [...(load ?? []), ...pair]; for (const e of all) e.free(); };
  function call(name: string, run: (e: current.WasmEngine, i: number) => unknown, form = said, on = pair): Outcome {
    log.push(name);
    const [a, b] = on.map((e, i) => outcome(() => run(e, i)));
    const texts = [a!, b!].map((x) => ("thrown" in x ? x.thrown : "an answer")).join("\n  ");
    same(`binding history ${seed}: ${name} after ${log.slice(-12).join(" ")}\n  ${texts}\n  given ${given.slice(0, 1500)}`, form(a!), form(b!));
    const answered = "value" in a! && a.value !== undefined;
    count(`${name}${"thrown" in a! ? (NAMED.test(a.thrown) ? ":refused" : ":failed") : answered ? "" : ":none"}`);
    if ("thrown" in a! && NAMED.test(a.thrown)) count(a.thrown.replace(/[':0-9].*/, "").trim() === "validation error" ? a.thrown.slice(18, 46) : a.thrown.slice(0, 16));
    return a!;
  }
  // A command that writes a row its op does not name, one that refuses, and one that answers no JSON.
  for (const e of pair) {
    e.registerCommand("twin", (model: string, id: string) => JSON.stringify([id, ids[0]].map((x) => ({ op: "patch", model, id: x, fields: { title: { t: "String", v: "twin" } } }))));
    e.registerCommand("angry", () => { throw "no thanks"; });
    e.registerCommand("odd", () => 7);
  }
  const value = () => r.pick([{ t: "String", v: r.pick(["word", "", "é"]) }, { t: "I64", v: r.int(5) }, { t: "F64", v: 1.5 }, { t: "Null" }]);
  function op(depth = 0): Record<string, unknown> {
    const base = { model: r.int(9) ? r.pick(["m", "m", "p"]) : "gone", id: r.int(12) ? r.pick(ids) : r.pick(["x", ids[0]!.toUpperCase()]) }, fields = r.int(12) ? { title: value(), n: value() } : { c: value() };
    return r.pick([{ ...base, op: "put", fields, sync_groups: ["g"] }, { ...base, op: "put", fields }, { ...base, op: "patch", fields }, { ...base, op: "delete" }, { ...base, op: "crdtUpdate", field: r.pick(["c", "title"]), update: [1] },
      { ...base, op: "command", name: r.pick(["twin", "twin", "angry", "odd", "gone"]), payload: { t: "Null" } }, ...(depth ? [] : [{ ...base, op: "batch", ops: [op(1), op(1)] }])]);
  }
  // At the last sequence number of all the engine does not predict what a command writes: nothing can follow it.
  const shaped = (x: unknown) => (given = r.int(15) ? JSON.stringify(x) : misshapen(x, r).replace(/"(seq|headSeq)":18446744073709551615\b/g, '"$1":9'));
  const write = () => shaped(routed(r, op(), n + 2)), some = () => ids.filter(() => r.int(2));
  const rows = (keys = some()) => frame(keys.map((id) => keyed(r.pick(["m", "p"]), id, row(r, partitions))));
  function batch() {
    const events = Array.from({ length: r.int(4) }, () => ({ seq: ++head, clientEventId: r.pick([null, `w${n}`]), op: op(), partitionId: r.pick([undefined, ...partitions]), syncGroups: r.pick([undefined, ["g"]]) }));
    let partitionSeqs: Record<string, number> | undefined;
    if (r.int(2)) {
      partitionSeqs = {};
      for (const e of events) { const pid = r.int(9) ? (e.partitionId ??= r.pick(partitions)) : e.partitionId; if (pid) { e.seq = (cursor[pid] = (cursor[pid] ?? 0) + 1); partitionSeqs[pid] = e.seq + r.pick([0, 0, 0, 1, -1]); } }
    }
    const evictedKeys = r.int(3) ? undefined : some().slice(0, 2).map((id) => ({ model: "m", id, partitionId: r.pick([undefined, ...partitions]), seq: r.int(20) ? r.pick([Math.max(0, head - 2), head, head, head + 3]) : undefined }));
    const read = events.filter(() => r.int(2)).map((e) => keyed(e.op.model as string, r.int(9) ? (e.op.id as string) : ids[0]!, row(r, partitions)));
    return { json: shaped({ events, headSeq: head, rejected: r.int(4) ? undefined : [{ clientEventId: `w${n}`, reason: "no: denied" }], partitionSeqs, evictedKeys, sourceFiltered: r.pick([undefined, true]) }),
      completions: r.pick([undefined, null, frame(read), frame([]), new Uint8Array(0), rows()]) };
  }
  const some3 = () => r.pick([["m", "title", "word"], ["p", "title", "é"], ["m", "gone", "x"], ["m", "id", ids[0]!]] as [string, string, string][]);
  const groups = () => JSON.stringify(r.pick([["g"], ["h", "g", "g"], ["g:1"], []]));
  const cursors = () => ({ workspace: r.int(9), partitions: { p1: 3, é: r.int(4) }, scopes: r.pick([{}, { "r:1": 2 }]) });
  /** What an engine, or a load, says it holds. */
  function covered(on = pair, of = "") {
    const g = groups(), slice = some3();
    call(`${of}covered`, (e) => JSON.stringify([e.coverage(), e.groups(), e.cursors(), e.slices(), e.isComplete(), e.instantModels(), e.missingModels(), e.lacksGroups(g), e.coversGroups(g), e.holdsSlice(...slice), e.pendingVersion(), String(e.readToken())]), said, on);
    call(`${of}storedManifestJson`, (e) => e.storedManifestJson()?.replace(/"(byteSize|offset|crc32|length)":\d+/g, ""), said, on);
  }
  function cover(on = pair, of = "") {
    const g = shaped(JSON.parse(groups())), c = shaped(cursors()), slice = some3(), gone = shaped([some3(), some3()]);
    r.pick([() => call(`${of}complete`, (e) => e.complete(g), said, on), () => call(`${of}setCursors`, (e) => e.setCursors(c), said, on), () => call(`${of}setNote`, (e) => e.setNote("né"), said, on),
      () => call(`${of}coverSlice`, (e) => e.coverSlice(...slice), said, on), () => call(`${of}dropSlices`, (e) => e.dropSlices(gone), said, on)])();
  }
  /** A step of a load beside the engine. */
  function loadStep() {
    if (!load) { call("beginLoad", (e, i) => { (load ??= [])[i] = e.beginLoad(); }); if (r.int(3)) { const g = groups(); call("load.complete", (e) => e.complete(g), said, load); } return; }
    const on = load;
    switch (r.int(7)) {
      case 0: { const x = rows(); return call("load.hydrateRows", (e) => e.hydrateRows(x, BigInt(head)), said, on); }
      case 1: { const x = batch(); return call("load.applyServerBatch", (e) => e.applyServerBatch(x.json, x.completions), said, on); }
      case 2: return call("load.flushL0", (e) => (e.flushL0() === undefined ? undefined : "a segment"), said, on);
      case 3: return cover(on, "load.");
      case 4: call("load.exportConfirmedRows", (e) => e.exportConfirmedRows(true), said, on); return covered(on, "load.");
      case 5: load = undefined; return call("discardLoad", (e) => e.discardLoad(), said, on);
      default: load = undefined; return call("finishLoad", (e, i) => e.finishLoad(on[i]!));
    }
  }
  if (r.int(2)) for (const e of pair) e.setReplica(true);
  if (r.int(4) === 0) for (const e of pair) e.setUnlogged(true);
  for (; n < 40; n++) {
    switch (r.int(27)) {
      case 0: case 1: { const x = write(); call("applyLocal", (e) => e.applyLocal(`w${n}`, x)); break; }
      case 2: { const x = write(); call("applyLocalToOverlay", (e) => e.applyLocalToOverlay("d", `w${n}`, x)); break; }
      case 3: { const x = write(), to = r.pick([undefined, undefined, null, "d"]); call("liveMutate", (e) => e.liveMutate(tab, BigInt(n), `w${n}`, x, to)); break; }
      case 4: case 5: case 6: { const x = batch(); call("applyServerBatch", (e) => e.applyServerBatch(x.json, x.completions)); break; }
      case 7: { const x = batch(); call("beginServerBatch", (e) => e.beginServerBatch(x.json)); for (let i = 0; i < 9; i++) { const o = call("ingestStep", (e) => e.ingestStep(0, 1)); if ("thrown" in o || o.value !== undefined) break; } break; }
      case 8: { const x = rows(), at = r.pick([undefined, null, BigInt(head)]); call("hydrateRows", (e) => e.hydrateRows(x, at)); break; }
      case 9: call("takeIdClashes", (e) => e.takeIdClashes()); break;
      case 10: call("takeDroppedWrites", (e) => e.takeDroppedWrites()); break;
      case 11: { const slices = shaped(some().map((id) => r.pick([["m", "title", "word"], ["p", "id", id], ["gone", "x", "y"]]))), models = shaped(["m", "p", "gone"]); call("uncoveredRows", (e) => e.uncoveredRows(models, slices)); break; }
      case 12: { const x = JSON.stringify(r.pick([["g"], ["g:1"], ["g", "g:1", "g:2"], []])); call("purgeUnauthorizedRows", (e) => e.purgeUnauthorizedRows(x)); break; }
      case 13: { const x = JSON.stringify([{ model: "m", id: r.pick(ids) }]); call("evictRows", (e) => e.evictRows(x)); break; }
      case 14: call("createOverlay", (e) => e.createOverlay("d", true)); break;
      case 15: call("promoteOverlay", (e) => e.promoteOverlay("d")); break;
      case 16: { const q = JSON.stringify({ subId: 1 + r.int(3), mode: r.pick(["rows", "ids", "count"]), spec: { model: r.pick(["m", "m", "p", "gone"]), limit: r.pick([undefined, 2]), includeTotal: true }, shown: r.pick([undefined, null, some()]) }); given = q; call("liveSubscribe", (e) => e.liveSubscribe(tab, q)); break; }
      case 17: {
        const id = 1 + r.int(4);
        call("liveKeep", (e) => e.liveKeep(tab, id));
        if (r.int(2)) call("liveAsked", (e) => e.liveAsked(tab, id));
        if (r.int(2)) call("liveUnanswered", (e) => e.liveUnanswered(tab, id));
        break;
      }
      case 18: case 19: case 20: case 21: loadStep(); break;
      case 22: cover(); break;
      case 23: { const g = groups(); call("confirmGroups", (e) => e.confirmGroups(g)); break; }
      case 24: { const x = shaped({ groups: r.pick([null, ["g"]]), instant: ["m"], slices: [some3()], cursors: r.pick([undefined, cursors()]), note: "n" }); call("restoreCoverage", (e) => e.restoreCoverage(x)); break; }
      case 25: r.int(3) ? call("liveReject", (e) => e.liveReject(tab, BigInt(n), `w${n}`, "no: not here")) : call("clear", (e) => e.clear()); break;
      default: call("flushL0", (e) => (e.flushL0() === undefined ? undefined : "a segment"));
    }
    call("pendingMutations", (e) => e.pendingMutations());
    call("checkRead", (e) => e.checkRead(token));
    if (r.int(4) === 0) token = pair[0]!.readToken();
    if (r.int(4) === 0) covered();
    if (r.int(6) === 0) call("overlayPending", (e) => e.overlayPending("d"));
    if (r.int(2)) call("liveTakeUpdate", (e) => e.liveTakeUpdate(tab), update);
    if (r.int(4) === 0) call("exportConfirmedRows", (e) => e.exportConfirmedRows(true));
  }
  const confirmed = pair[0]!.exportConfirmedRows(true);
  free();
  clientRows(seed, confirmed);
}

/** The rows as a client gets them, in the JSON and in the bytes of an HTTP answer. */
function clientRows(seed: number, confirmed: Uint8Array) {
  const segment = new current.WasmEngine(SCHEMA);
  segment.hydrateRows(confirmed, undefined);
  const meta = segment.flushL0();
  if (meta === undefined) return segment.free();
  // JavaScript would read such an integer as a float, and JSON has no NaN.
  const stored = JSON.parse(current.readAllSegmentRows(segment.exportSegment(JSON.parse(meta).id)).replace(/"v":(-?\d{16,}|null)/g, '"v":1')) as [object, { partition?: string }][];
  segment.free();
  if (stored.some(([, x]) => x.partition)) count("client rows with a partition");
  const tail = JSON.stringify(stored.map(([key, x]) => ({ key, row: x, flushedDocId: null, flushedLens: {} })));
  for (const form of ["setClientJson", "setClientWire"] as const) for (const kind of ["query", "count"]) {
    const answers = both.map((m) => outcome(() => {
      const x = new m.WasmIndexExecution(kind, SCHEMA, JSON.stringify({ model: "m", sort: [{ field: "title" }] })), cache = new m.WasmFooterCache();
      x[form](7);
      x.addPartition("p0", m.indexExecutorManifest("[]", "{}", "null", 0, 0), tail, cache);
      const answer = x.step("[]", []) as [string, unknown];
      x.free();
      cache.free();
      return answer.map(text).join(" ");
    }));
    if ("thrown" in answers[0]!) throw Error(`no client rows: ${answers[0].thrown}`);
    same(`binding history ${seed}: ${form} of a ${kind}`, said(answers[0]!), said(answers[1]!));
    count(form);
  }
}

const seeds = Number(arg("seeds", "200")), first = Number(arg("start", "0"));
for (let seed = first; seed < first + seeds; seed++) history(seed);
console.log(`same answers over ${seeds} seeds: ${JSON.stringify(counts)}`);
