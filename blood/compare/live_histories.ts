/** Random histories of live queries that `engine.ts` runs beside its own: any query, window and
 * overlay in any order, over failing writes, jobs, incomplete rows and numbers at the edges. */
import { type Engine, frame, keyed, rid, rng, type Rng, row, same, utf8, W } from "./shared";
import { misshapen, routed } from "./programs";

export { liveHistories, manyRemote, manyWritten, repeatedKey, repeatedResult, unknownInBatch };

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

/** The engines say why a query or a write failed in words of their own. */
function plain(answer: Uint8Array | number, at: number): Uint8Array | number {
  if (typeof answer === "number" || answer.length <= at) return answer;
  const n = new DataView(answer.buffer, answer.byteOffset).getUint32(at, true), header = JSON.parse(new TextDecoder().decode(answer.subarray(at + 4, at + 4 + n)));
  for (const x of [...(header.results ?? []), ...(header.rejects ?? [])]) if (x.error !== undefined && !/^(overlay not found|unknown command|no:|validation error: (invalid (row ID|CRDT field|write)|duplicate_id|partition_required))/.test(x.error)) x.error = "failed";
  return new W().raw(answer.subarray(0, at)).str(json(header)).raw(answer.subarray(at + 4 + n)).done();
}

const number = (r: Rng) => r.pick([{ t: "I64", v: r.int(4) }, { t: "F64", v: r.int(4) }, { t: "F64", v: r.pick([-0, 0.1, 1.5, 1e21, 5e-324, 0.1 + 0.2, 2 ** 53 + 2]) }, { t: "F64", v: r.next() * 10 ** (r.int(40) - 20) }]);
const text = (r: Rng) => ({ t: "String", v: r.pick(["", "word", "word two", "two two word", "x", "😀", "İ"]) });
const scalar = (r: Rng) => r.pick([text(r), text(r), number(r), number(r), { t: "Null" }, { t: "Bool", v: true }]);

function filter(r: Rng, ids: string[], depth = 0): object {
  const field = r.pick(["title", "n", "n", "_id", "body", "gone"]), value = field === "_id" ? { t: "String", v: r.pick(ids) } : field === "n" ? number(r) : scalar(r);
  const clauses = () => Array.from({ length: r.int(3) }, () => filter(r, ids, depth + 1));
  return r.pick([
    { type: "eq", field, value }, { type: "eq", field, value }, { type: "ne", field, value }, { type: "range", field, [r.pick(["gt", "gte", "lt", "lte"])]: value },
    { type: "in", field, values: [value, scalar(r)] }, { type: "exists", field }, { type: "text", field: r.pick(["title", "body"]), query: r.pick(["word", "two", "wo", "word two"]) },
    { type: "text", query: "word" }, ...(depth < 2 ? [{ type: "and", clauses: clauses() }, { type: "or", clauses: clauses() }, { type: "not", clause: filter(r, ids, depth + 1) }] : []),
  ]);
}

function spec(r: Rng, ids: string[], mode: string, cursor: unknown): Record<string, unknown> {
  const q: Record<string, unknown> = { model: r.int(6) ? "m" : r.pick(["p", "gone"]) };
  if (r.int(3)) q.filter = filter(r, ids);
  if (mode === "aggregate") {
    q.aggregate = { groups: r.pick([[], [], [{ field: "title" }], [{ field: "n" }]]), measures: [{ name: "all", kind: "countAll" }, ...["sum", "avg", "min", "max", "count"].filter(() => r.int(2)).map((kind) => ({ name: kind, kind, field: "n" }))] };
    return q;
  }
  if (r.int(2)) q.sort = Array.from({ length: 1 + r.int(2) }, () => ({ field: r.pick(["title", "n", "_id", "_score"]), ...(r.int(2) ? { direction: "desc" } : {}) }));
  if (r.int(2)) q.limit = r.int(4);
  if (r.int(6) === 0) q.offset = r.int(3);
  if (r.int(3) === 0) q.includeTotal = true;
  if (r.int(5) === 0) q.distinctBy = r.pick(["title", "n"]);
  if (cursor && r.int(2)) q.after = cursor;
  if (r.int(8) === 0) q.select = ["title"];
  return q;
}

/** `q` without what only one engine reads: Rust takes an array for a struct. */
const readAlike = (q: string) => q.replace('"sort":[["a"]]', '"sort":[]');

type Live = NonNullable<ReturnType<Engine["instance"]>>;
const put = (id: string, fields: object) => ({ op: "put", model: "m", id: rid(id), fields });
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
    const x = connected(e), base = { model: "m", id: rid("a") };
    write(x, 1, { ...base, op: "batch", ops: [put("a", {}), { ...base, op: "batch", ops: [{ ...base, op: "command", name: "gone", payload: { t: "Null" } }] }] });
    const error = update(x)?.rejects?.[0]?.error;
    if (error !== "unknown command: gone") throw Error(`${e.name}: a batch with an unknown command answers ${error}`);
    x.drop();
  }
  count("unknownInBatch");
}

/** A rerun that finds the same result does not send it, also if -0 took the place of 0 or if it has a NaN. */
function repeatedResult(engines: [Engine, Engine], count: Count) {
  for (const e of engines) {
    const x = connected(e), f64 = (v: number) => ({ n: { t: "F64", v } });
    write(x, 1, put("a", f64(0))); write(x, 2, put("b", f64(1)));
    subscribe(x, json({ subId: 1, mode: "ids", spec: { model: "m", sort: [{ field: "n" }], limit: 1 } }));
    subscribe(x, json({ subId: 2, mode: "aggregate", spec: { model: "m", aggregate: { groups: [], measures: [{ name: "min", kind: "min", field: "n" }] } } }));
    if (update(x)?.results?.length !== 2) throw Error(`${e.name}: no first results`);
    write(x, 3, { op: "patch", model: "m", id: rid("a"), fields: { n: { t: "F64", v: "NEG" } } } as object);
    if (update(x)?.results?.length) throw Error(`${e.name}: a result was sent again for -0`);
    x.drop();
    repeatedNaN(e);
  }
  count("repeatedResult");
}
function repeatedNaN(e: Engine) {
  const x = connected(e), nan = new W().u64(1).u8(0).u64(1).u64(1).u32(0).u32(1).str("n").u64(1).u8(0).u8(3).num(8, (d, a) => d.setFloat64(a, NaN, true)).done();
  const hydrated = x.step(38, new W().u32(1).bytes(frame(["a", "b"].map((id) => keyed("m", id, nan)))).done());
  subscribe(x, json({ subId: 1, mode: "ids", spec: { model: "m", sort: [{ field: "n" }], limit: 1 } }));
  if (typeof hydrated === "number" || !update(x)?.results?.[0]?.nextCursor) throw Error(`${e.name}: no cursor with a NaN`);
  x.step(48, new W().u32(1).done());
  if (update(x)?.results?.length) throw Error(`${e.name}: a result with a NaN was sent again`);
  x.drop();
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

/** A write of more rows than are probed ends the wait of the kept results on its model alone. */
function manyWritten(engines: [Engine, Engine], count: Count) {
  const said = engines.map((e) => {
    const x = connected(e), out: string[] = [], step = (code: number, w: W) => out.push(String(plain(x.step(code, w.done()), code === 34 ? 1 : Infinity)));
    ["m", "m", "p"].forEach((model, i) => {
      subscribe(x, json({ subId: i + 1, mode: i ? "ids" : "rows", spec: { model, limit: 3 }, shown: [rid("a")] }));
      step(54, new W().u32(1).u32(i + 1));
    });
    write(x, 1, { op: "batch", model: "m", id: rid("a"), ops: Array.from({ length: 4097 }, (_, i) => ({ op: "put", model: "m", id: rid(`k${i}`), fields: {} })) });
    for (const id of [1, 2, 3]) step(59, new W().u32(1).u32(id));
    if (out.slice(3).join() !== "0,0,1") throw Error(`${e.name}: after a write of many rows the queries wait: ${out.slice(3)}`);
    step(34, new W().u32(1).u32(0));
    step(53, new W().u32(1));
    x.drop();
    return out.join("\n");
  });
  same("a write of many rows", said[0], said[1]);
  count("manyWritten");
}

function liveHistories(engines: [Engine, Engine], count: Count, seed: number) {
  const r = rng(seed ^ 0x2545f491), ids = ["a", "b", "c", "d", "e", "😀"].map(rid), log: string[] = [];
  for (const e of engines) e.objects.clear();
  const pair = engines.map((e) => e.instance(SCHEMA)!), tabs = [1, 2, 3], overlays = ["d", "e"], pending: string[] = [];
  const subs = new Map<string, Record<string, unknown>>(), cursors: Record<string, unknown>[] = [];
  let head = 0, writes = 0;
  const tab = () => new W().u32(r.pick(tabs)), sub = () => 1 + r.int(5), partitions = ["p0", "p1", "p2"], cursor: Record<string, number> = {};
  const bounded = r.int(2) === 1;
  /** The tab and number of a query, mostly of one that runs. */
  const target = () => { const known = [...subs.keys()], [t, id] = known.length && r.int(6) ? r.pick(known).split("/").map(Number) : [r.pick(tabs), sub()]; return { t: t!, id: id!, w: new W().u32(t!).u32(id!) }; };
  function run(name: string, code: number, input: W, at = -1) {
    log.push(name);
    const data = input.done(), fault = at < 0 && r.int(12) === 0 ? r.int(4) : -1, late = r.int(2) === 1;
    const got = pair.map((x, i) => {
      const e = engines[i]!;
      let k = 0;
      e.fault = (op, key) => ((op === 0 || op === 3) && k++ === fault ? (late ? "late" : "refuse") : undefined);
      try { return plain(x.step(code, data), at < 0 ? Infinity : at); } finally { delete e.fault; }
    });
    same(`live history ${seed} ${name} after ${log.slice(-14).join(" ")}\n  ${new TextDecoder().decode(data).slice(0, 700)}`, got[0], got[1]);
    count(`live:${name}${typeof got[0] === "number" ? ":error" : (name === "waits" || name === "keep") && got[0]![0] ? ":yes" : ""}`);
    return got[0]!;
  }
  function op(depth = 0): object {
    const base = { model: r.int(6) ? "m" : "p", id: r.pick(ids) }, sync_groups = r.pick([undefined, ["g"], ["h"], []]);
    const fields = r.pick([{ title: text(r) }, { n: number(r) }, { title: text(r), n: number(r) }, { n: scalar(r), body: text(r) }, {}]);
    const counter = [...utf8("SBW\x01"), 9, 2, 1, 110, 9, 0, 1, 112, 9, 1, 1, 120, 4, r.int(9), 0, 0, 0];
    return r.pick([{ ...base, op: "put", fields, sync_groups }, { ...base, op: "put", fields, sync_groups }, { ...base, op: "patch", fields }, { ...base, op: "patch", fields, sync_groups }, { ...base, op: "delete" },
      { ...base, op: "command", name: r.pick(["append", "append", "gone"]), payload: { t: "String", v: " two" } }, { ...base, op: "crdtUpdate", field: r.pick(["c", "c", "title"]), update: counter },
      { ...base, op: "crdtCheckpoint", field: "c", checkpoint: counter, covered_seq: r.int(head + 2) }, ...(depth < 2 ? [{ ...base, op: "batch", ops: Array.from({ length: r.int(4) }, () => op(depth + 1)) }] : [])]);
  }
  function take(t: number, limit = r.int(4)) {
    const answer = run("take", 34, new W().u32(t).u32(limit), 1) as Uint8Array;
    if (answer.length > 5) {
      const header = JSON.parse(new TextDecoder().decode(answer.subarray(5, 5 + new DataView(answer.buffer).getUint32(1, true))));
      for (const x of header.results ?? []) { if (x.nextCursor) cursors.push(x.nextCursor); if (x.scores) count("live:scores"); if (x.error) count("live:failed"); }
    }
    return answer[0] === 1;
  }
  function result(id: number) {
    return { subId: id, ids: some(), ...(r.int(2) ? { total: r.int(9) } : {}), ...(r.int(2) ? { hasNext: true } : {}), ...(r.int(2) ? { count: r.int(9) } : {}),
      ...(r.int(4) === 0 ? { scores: [null, 0.1, 1] } : {}), ...(cursors.length && r.int(2) ? { nextCursor: r.pick(cursors) } : {}),
      ...(r.int(4) === 0 ? { aggregate: { groups: [{ columns: { sum: number(r) } }], totalGroups: 1, hasNext: false } } : {}) };
  }
  const some = () => ids.filter(() => r.int(3) === 0);
  const rows = () => frame(ids.filter(() => r.int(2)).map((id) => keyed(r.int(6) ? "m" : "p", id, row(r))));
  /** A page with the cursors of partitions, rows that leave the reader's audience, or rows read whole. */
  function page(events: { seq: number; partitionId?: string; op: { model: string; id: string } }[], rejected: object[]) {
    let partitionSeqs: Record<string, number> | undefined;
    if (r.int(2)) {
      partitionSeqs = {};
      for (const e of events) {
        const pid = (e.partitionId ??= r.pick(partitions));
        e.seq = Math.max(1, (cursor[pid] ?? 0) + r.pick([1, 1, 1, 2, 0]));
        partitionSeqs[pid] = Math.max(partitionSeqs[pid] ?? 0, e.seq);
        if (r.int(20)) cursor[pid] = partitionSeqs[pid]!;
      }
      if (r.int(4) === 0) { const pid = r.pick(partitions); partitionSeqs[pid] = cursor[pid] = Math.max(partitionSeqs[pid] ?? 0, cursor[pid] ?? 0) + r.int(3); }
    }
    const evictedKeys = r.int(2) ? undefined : some().slice(0, 2).map((id) => ({ model: r.int(6) ? "m" : "p", id, partitionId: partitionSeqs && r.int(6) ? r.pick(Object.keys(partitionSeqs)) : undefined, seq: r.int(30) ? Math.max(0, (partitionSeqs ? Object.values(partitionSeqs)[0] ?? 0 : head) - r.pick([0, 0, 1])) : undefined }));
    const read = (r.int(10) ? events : [...events, { op: { model: "m", id: r.pick(ids) } }]).filter(() => r.int(2)).map((e) => keyed(e.op.model, e.op.id, row(r)));
    run("page", 58, new W().u32(1).str(json({ events, headSeq: head, rejected, partitionSeqs, evictedKeys, sourceFiltered: r.int(6) ? undefined : true })).bytes(frame(r.int(2) ? [] : read)));
  }
  /** A tab on a new host: it asks again for what it showed, and keeps that until something as new comes. */
  function rebound(t: number) {
    run("reconnect", 30, new W().u32(t));
    for (const [key, q] of subs) {
      if (Number(key[0]) !== t || r.int(5) === 0) continue;
      const w = new W().u32(t).u32(q.subId as number);
      run("subscribe", 32, new W().u32(t).str(json({ ...q, shown: some() })));
      if (r.int(3)) run("keep", 54, w);
      if (r.int(3) === 0) run("hold", 43, w);
      if (r.int(3) === 0) run("asked", 55, w);
    }
  }
  /** A page that the host asks the server for again, while rows leave and enter it, until something ends the wait. */
  function shortPage() {
    const t = r.pick(tabs), id = sub(), w = () => new W().u32(t).u32(id), all = 1 + r.int(4);
    const q = { subId: id, mode: r.pick(["rows", "rows", "ids", "count"]), spec: { model: "m", sort: [{ field: "n" }], limit: all, includeTotal: r.int(2) === 1 } };
    run("subscribe", 32, new W().u32(t).str(json(q)));
    subs.set(`${t}/${id}`, q);
    const facts = () => json({ ...result(id), total: r.int(9), count: r.int(9), hasNext: r.int(4) > 0, nextCursor: undefined });
    run("window", 44, w().str(facts()));
    while (take(t, 0));
    for (let i = 1 + r.int(3); i > 0; i--) {
      if (r.int(5)) run("asked", 55, w());
      if (r.int(4) === 0) run("hold", 43, w());
      const at = r.pick(ids), base = { model: "m", id: at };
      const leaves = r.pick([{ ...base, op: "delete" }, { ...base, op: "patch", fields: { n: number(r) } }, { ...base, op: "put", fields: { n: number(r) } }]);
      if (r.int(3)) run("server", 37, new W().u32(1).str(json({ events: [{ seq: ++head, clientEventId: null, op: leaves }], headSeq: head, rejected: [] }))); else server();
      take(t, 0);
      run("waits", 59, w());
      r.pick([() => run("unanswered", 56, w()), () => run("window", 44, w().str(facts())), () => run("mutate", 36, new W().u32(t).u64(++writes).str(`w${writes}`).str("").str(json(op()))), () => run("goLocal", 46, w()),
        () => run("page", 58, new W().u32(1).str(json({ events: [], headSeq: ++head, rejected: [], evictedKeys: [{ model: "m", id: at, seq: head }] })).bytes(frame([]))), () => run("purge", 57, new W().u32(t).u8(1).str("g")), () => {}])();
      take(t, 0);
    }
  }
  function server() {
    const many = r.int(150) === 0 ? 4097 : 0; // more keys than are probed
    const events = many ? [{ seq: ++head, clientEventId: null, op: { op: "batch", model: "m", id: ids[0], ops: Array.from({ length: many }, (_, i) => ({ op: "put", model: "m", id: `k${i}`, fields: {} })) } }]
      : Array.from({ length: 1 + r.int(3) }, () => ({ seq: ++head, clientEventId: r.pick([...pending.slice(-3), null]), op: op(), partitionId: r.pick([undefined, "p0", "p1"]), syncGroups: r.pick([undefined, undefined, ["g"]]) }));
    if (many) count("live:many");
    const rejected = r.int(3) ? [] : pending.slice(-1).map((clientEventId) => ({ clientEventId, reason: "no: denied" }));
    if (many || r.int(3)) run("server", 37, new W().u32(1).str(json({ events, headSeq: head + r.pick([0, 0, 1]), rejected })));
    else page(events as { seq: number; partitionId?: string; op: { model: string; id: string } }[], rejected);
    head = Number(new DataView((pair[0]!.step(0) as Uint8Array).buffer).getBigUint64(0, true));
  }
  /** A load that fills beside the engine, with the server's answers to writes that wait. */
  let loading = false;
  function loadStep() {
    if (!loading) {
      loading = run("beginLoad", 200, new W()) instanceof Uint8Array;
      if (loading) run("load.complete", 512, new W().u64(r.int(8) ? head : r.int(head + 1)).u8(0).u8(1).str("g"));
      return;
    }
    switch (r.int(6)) {
      case 0: case 1: return run("load.rows", 510, new W().bytes(rows()));
      case 2: {
        const events = Array.from({ length: r.int(3) }, () => ({ seq: ++head, clientEventId: r.pick([...pending.slice(-3), null]), op: op() }));
        const rejected = r.int(2) ? [] : pending.slice(-2, -1).map((clientEventId) => ({ clientEventId, reason: "no: denied" }));
        return run("load.page", 302, new W().str(json({ events, headSeq: head, rejected })));
      }
      case 3: loading = false; return run("discardLoad", 203, new W());
      default: loading = false; return run("finishLoad", 202, new W());
    }
  }
  for (const t of tabs) run("connect", 30, new W().u32(t));
  if (bounded) run("bound", 42, new W().u32(1).u32(1 + r.int(4)).u32(1 + r.int(3)));
  for (let i = 0, n = 30 + r.int(40); i < n; i++) {
    switch (r.int(40)) {
      case 0: case 1: case 2: case 3: {
        const t = r.pick(tabs), mode = r.pick(["rows", "rows", "ids", "count", "aggregate", "get"]);
        const q = { subId: sub(), mode, spec: spec(r, ids, mode, cursors.at(-1)), ...(mode === "get" ? { ids: ids.filter(() => r.int(3) === 0) } : {}), ...(r.int(4) === 0 ? { confirmed: true } : {}),
          ...(r.int(4) === 0 ? { overlay: r.pick(overlays) } : {}), ...(r.int(5) === 0 ? { syncFilter: { syncGroups: ["g"], subscriptions: [] } } : {}), ...(r.int(5) === 0 ? { shown: some() } : {}) };
        const bad = r.int(12) === 0;
        const answer = run(bad ? "subscribe~" : "subscribe", 32, new W().u32(t).str(bad ? readAlike(misshapen(q, r)) : json(q)));
        if (!bad && answer instanceof Uint8Array) subs.set(`${t}/${q.subId}`, q);
        break;
      }
      case 4: case 5: case 6: pending.push(`w${writes}`); run("mutate", 36, tab().u64(++writes).str(r.int(9) ? pending.at(-1)! : pending[0]!).str(r.int(4) ? "" : r.pick(overlays)).str(json(routed(r, op(), writes + 2)))); break;
      case 7: case 8: case 9: server(); break;
      case 10: run("hydrate", 38, tab().bytes(rows())); break;
      case 11: run("evict", 39, tab().str("m").str(r.pick(ids))); break;
      case 12: run("start", 16, r.int(2) ? new W().u8(r.int(2)) : new W().u8(4).str("m").str(r.pick(ids))); break;
      case 13: case 14: run("step", 52, tab().u64(r.pick([1, 2, 5, 10000]))); break;
      case 15: run("overlay", 49, tab().str(r.pick(overlays))); break;
      case 16: { const name = r.pick(overlays); r.int(2) ? run("discard", 50, tab().str(name)) : run("promote", 51, tab().str(name)); break; }
      case 17: run("read", 40, tab().u32(i).str("m").str(r.pick(ids))); break;
      case 18: run("release", 41, tab().str("m").str(r.pick(ids))); break;
      case 19: case 24: { const { t, id, w } = target(); run("hold", 43, w); if (r.int(2)) run("remote", 45, new W().u32(t).u32(id).str(json(result(id))).bytes(rows())); break; }
      case 20: case 25: { const { id, w } = target(); run("window", 44, w.str(r.int(9) ? json(result(id)) : misshapen(result(id), r))); break; }
      case 21: r.int(2) ? run("goLocal", 46, target().w) : run("localFirst", 47, target().w); break;
      case 26: { const { w } = target(); run("asked", 55, w); if (r.int(2)) { server(); take(r.pick(tabs)); run("waits", 59, w); } break; }
      case 27: run("unanswered", 56, target().w); break;
      case 28: run("keep", 54, target().w); break;
      case 29: { const groups = r.pick([["g"], ["g", "g:1"], ["h", "g:2"], ["g", "h", "g:1", "g:2", "u:é"], []]), w = tab().u8(groups.length); for (const g of groups) w.str(g); run("purge", 57, w); break; }
      case 30: rebound(r.pick(tabs)); break;
      case 31: case 32: shortPage(); break;
      case 33: case 34: case 35: case 36: loadStep(); break;
      case 37: { const groups = r.pick([["g"], ["g", "h"], ["q"], []]), w = new W().u8(groups.length); for (const g of groups) w.str(g); run("confirmGroups", 206, w); break; }
      case 38: run("reject", 207, tab().u64(++writes).str(`w${writes}`).str("no: not here")); break;
      case 39: if (r.int(3) === 0) run("clear", 205, new W()); break;
      case 22: r.int(3) ? run("unsubscribe", 33, tab().u32(sub())) : r.int(3) ? run("invalidate", 48, tab()) : run("reconnect", 30, tab()); break;
      default: run("stats", 53, tab());
    }
    if (r.int(2)) take(r.pick(tabs));
    if (subs.size && r.int(4) === 0) run("waits", 59, target().w);
    if (i % 8 === 0) same(`live history ${seed} state after ${log.slice(-12).join(" ")}`, pair[0]!.step(0), pair[1]!.step(0));
  }
  for (const t of tabs) for (let i = 0; take(t); i++) if (i > 200) throw Error(`live history ${seed}: no end of updates`);
  for (const [key, q] of subs) run("fresh", 35, new W().u32(Number(key[0])).str(json(q)), 0);
  run("stats", 53, new W().u32(1));
  for (const x of pair) x.drop();
}
