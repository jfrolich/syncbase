/** Histories of whole engines that `engine.ts` runs beside its own: calls that hosts make less
 * often, failing stores, crashes, damage, and rows enough for several chunks and files. */
import { misshapen, routed } from "./programs";
import { type Engine, files, frame, keyed, reclaimedEarlier, rid, rng, type Rng, row, same, utf8, W } from "./shared";

export { cachedReads, editOverReplaced, failedCommits, flushCursor, histories, keptFooters, lateAnswers, lateSaves, loggedCommands, oddPages, refusedSave, refusedLoads, reusedImport, startedOver };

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

/** SBW1 of `{[none]:{},[one]:{x:1}}`: with `n` and `p` an update of a counter, with `removes` and `adds` of a set. */
const state = (r: Rng, none: string, one: string) => new W().raw(utf8("SBW\x01")).u8(9).u8(2).u8(none.length).raw(utf8(none)).u8(9).u8(0).u8(one.length).raw(utf8(one)).u8(9).u8(1).u8(1)
  .raw(utf8(r.pick(["x", "y"]))).u8(4).u32(r.int(9)).done();
const counter = (r: Rng) => state(r, "n", "p");
/** What a client sends for a counter or a set: most of the time an update of its codec, or none at all, or a damaged one. */
function sent(r: Rng, good: Uint8Array): number[] {
  switch (r.int(24)) {
    case 0: return [1, 2];
    case 1: return [];
    case 2: return [...good.slice(0, r.int(good.length))];
    case 3: return [...state(r, r.pick(["n", "removes", "q"]), r.pick(["p", "adds", "q"]))];
    case 4: case 5: { const bad = [...good]; bad[r.int(bad.length)] = r.pick([0, 1, 4, 5, 6, 8, 9, 255, r.int(256)]); return bad; }
    default: return [...good];
  }
}

function mutation(r: Rng, id: string, ids: string[], depth = 0): object {
  const base = { model: r.int(5) ? "m" : "p", id };
  const v = r.pick([{ t: "String", v: r.pick(["", "word two", "x", "😀"]) }, { t: "I64", v: r.int(5) }, { t: "Null" }, { t: "F64", v: 1.5 },
    { t: "Bool", v: true }, { t: "Json", v: '{"a":1}' }, { t: "Bytes", v: [1, 2] }]);
  const sync_groups = r.pick([undefined, ["g"], ["h"], ["g", "h"], []]);
  const fields = r.pick([{ title: v }, { n: v }, { title: v, n: { t: "I64", v: 3 } }, {}, r.int(4) ? { title: v } : { c: v }]);
  if (!r.int(60)) base.id = r.pick([id.toUpperCase(), `${id} `, "x", ""]);
  return r.pick([
    { ...base, op: "put", fields, sync_groups }, { ...base, op: "put", fields, sync_groups },
    { ...base, op: "patch", fields, sync_groups }, { ...base, op: "patch", fields }, { ...base, op: "delete" },
    { ...base, op: "command", name: "append", payload: { t: "String", v: "+" } },
    { ...base, op: "crdtUpdate", field: r.pick(["c", "c", "title"]), update: sent(r, counter(r)) },
    { ...base, op: "crdtUpdate", field: "s", update: sent(r, state(r, "removes", "adds")) },
    { ...base, op: "crdtUpdate", field: "j", update: [r.pick([1, 2, 3, 3, 3, 254, 255])] },
    { ...base, op: "crdtCheckpoint", field: "c", checkpoint: sent(r, counter(r)), covered_seq: r.int(12) },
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

/** How a history goes wrong, by its seed. */
const KINDS = ["crash", "faults", "reads", "damage", "wide"] as const;

function histories(engines: [Engine, Engine], count: Count, seed: number) {
  const r = rng(seed ^ 0x3c6ef372), kind = KINDS[seed % KINDS.length]!, [rust] = engines;
  // Late in a history: opening is also tried with another key, and with one that cannot write.
  const transformer = r.int(4) ? 0 : r.pick([5, 5, 9]);
  const ids = kind === "wide" ? Array.from({ length: 400 }, (_, i) => rid(`k${String((i * 7919) % 1000).padStart(4, "0")}`)) : ["a", "b", "c", "d", "e", "😀"].map(rid);
  const log: string[] = [];
  for (const e of engines) e.objects.clear();
  let instances = engines.map((e) => e.instance(opened(transformer))!), head = 0, n = 0, loading = false, token = 0n, cursors: Record<string, number> = {};
  /** The highest head that the last call may leave: events after it would be skipped. */
  let most = Infinity;
  const pending: string[] = [], unlike = (what: string) => `history ${seed} (${kind}) ${what} after ${log.slice(-12).join(" ")}`;
  /** Some histories have no partitions, some have them in every row and event. */
  const parted = r.int(3), partitions = parted ? ["p0", "p1", "p2"] : [], place = () => (parted === 0 || (parted === 1 && r.int(2)) ? undefined : r.pick(partitions));
  const rows = () => frame(Array.from({ length: kind === "wide" ? 1 + r.int(300) : r.int(6) }, () => oneRow(r.int(5) ? "m" : "p", r.pick(ids))));
  function oneRow(model: string, id: string) {
    if (!r.int(3)) return keyed(model, id, row(r, partitions));
    const own = place(), seq = 1 + r.int(head + 4), w = new W().u64(seq).u8(own ? 4 : 0), groups = r.pick([[], ["g"], ["h"]]), crdt = r.int(4) === 0;
    if (own) w.str(own);
    w.u64(seq).u64(0);
    w.u32(groups.length);
    for (const g of groups) w.str(g);
    w.u32(crdt ? 2 : 1);
    if (crdt) w.str("c").u64(seq).u8(1).u64(r.int(seq)).bytes(r.int(2) ? counter(r) : new Uint8Array()).u32(1).u64(seq).bytes(counter(r));
    return keyed(model, id, w.str("title").u64(seq).u8(0).u8(4).str(r.pick(["scope", "word", "x y"])).done());
  }
  const images: Map<string, Uint8Array>[][] = [[], []];
  /** One call in both engines, perhaps with a failing store. */
  function run(name: string, code: number, input: Input = new W(), quiet = false) {
    let data = bytesOf(input);
    if (kind === "damage" && !quiet && data.length && r.int(6) === 0) {
      if (r.int(2)) { data = data.slice(); data[r.int(data.length)] = r.int(256); } else data = data.slice(0, r.int(data.length));
      name += "~";
    }
    const failing = !quiet && r.int(4) === 0, at = r.int(5), late = r.int(2) === 1, writes: string[][] = [[], []];
    if (failing && kind === "faults") name += late ? `!late${at}` : `!${at}`;
    if (failing && kind === "reads") name += "!read";
    log.push(name);
    const got = instances.map((instance, i) => {
      const e = engines[i]!;
      let k = 0;
      e.fault = (op, key) => {
        if (op === 0 || op === 3) {
          writes[i]!.push(`${op}${key}`);
          if (failing && kind === "faults" && k++ === at) return late ? "late" : "refuse";
        } else if (failing && kind === "reads" && op !== 4 && !key.startsWith("@")) return "refuse";
        return undefined;
      };
      if (kind === "crash" && !quiet) e.afterWrite = () => images[i]!.push(new Map(e.objects));
      try { return instance.step(code, data); } finally { delete e.fault; delete e.afterWrite; }
    });
    // Blood refuses some damaged segments that Rust reads: those that contradict themselves.
    if (name.startsWith("import~") && got[0] instanceof Uint8Array && got[1] === -1) { count("wide:stricter"); return null; }
    // Blood's jobs read blocks again that Rust finds in its cache. And where both fail, one can have come
    // further, such as to the end of the job that ran before: Rust opens some segments earlier.
    // A timed step tells in its answer that it failed.
    const failedStep = name === "timed!read" && got.every((x) => x instanceof Uint8Array) && (got[0] as Uint8Array)[0] === 1 && (got[1] as Uint8Array)[0] === 0;
    if (failedStep || name.endsWith("!read") && got[1] === -2 && (got[0] !== -2 || writes[0]!.length !== writes[1]!.length)) { count("wide:uncached"); return null; }
    // And of a damaged segment that opened, Blood finds these rows without decoding all of each.
    if (kind === "damage" && /^(uncovered|heldSlices|trim)/.test(name) && got[0] === -1 && got[1] instanceof Uint8Array && log.some((x) => /~(seg|imp)/.test(x))) { count("wide:laxer"); return null; }
    if (reclaimedEarlier(code, got[0], got[1])) count("wide:reclaimedEarlier");
    else same(unlike("answer"), got[0], got[1]);
    // After a failed read the counters in the names of files can differ: the engines had come as far, but not by the same reads.
    const names = writes.map((w) => (kind === "reads" ? JSON.stringify(w).replace(/-\d{6}-/g, "-") : JSON.stringify(w)));
    same(unlike("writes"), names[0], names[1]);
    count(`wide:${name.replace(/[~!].*/, "")}${name.includes("!") ? "!" : name.includes("~") ? "~" : ""}${typeof got[0] === "number" ? `:${got[0] === -2 ? "store" : "error"}` : ""}`);
    return got[0]!;
  }
  function state(what: string) {
    const s = instances.map((x) => x.step(0));
    // Blood also refuses such a segment only when it reads the rows.
    if (kind === "damage" && log.some((x) => /^(reopen|stored)~(seg|imp)/.test(x)) && s[0] instanceof Uint8Array && s[1] === -1) { count("wide:stricter"); return false; }
    same(unlike(`state ${what}`), s[0], s[1]);
    const held = instances.map((x) => coverageOf(x));
    same(unlike(`cursors ${what}`), held[0], held[1]);
    cursors = JSON.parse(held[0]!.split("\n")[1]!);
    if (loading) for (const code of [300, 517]) {
      const of = instances.map((x) => x.step(code));
      same(unlike(`state ${code} of the load ${what}`), of[0], of[1]);
    }
    if (s[0] instanceof Uint8Array) head = Math.min(1e9, Number(new DataView(s[0].buffer).getBigUint64(0, true)));
    if (head > most) throw Error(unlike(`head ${head}, above ${most},`));
    most = Infinity;
    return true;
  }
  const load = (e: Engine, image: Map<string, Uint8Array>) => { e.objects.clear(); for (const [k, v] of image) e.objects.set(k, v); };
  const key = () => new W().str(r.int(5) ? "m" : "p").str(r.pick(ids));
  const view = () => new W().u8(r.int(3)).str("d");
  /** Models, and lists of theirs by a field, by an index of two, and by id. */
  const slice = (w: W) => { const [index, key] = r.pick([["title", r.pick(["word", "scope", "x", "+"])], ["n", "3"], ["both", "word two\u001f3"], ["id", r.pick(ids)], ["gone", "x"]]) as [string, string]; return w.str(r.int(3) ? "p" : "m").str(index).str(key); };
  const uncovered = () => { const w = new W().u8(3).str("p").str("m").str("gone"), k = r.int(5); w.u8(k); for (let i = 0; i < k; i++) slice(w); return w; };
  const budget = () => new W().u64(r.pick([0, 1, 2, 7, 50, 150, 100000]));
  /** Close and open again: as it is, or only what a host that keeps no log stores, or damaged. */
  function reopen() {
    let name = "reopen", id = transformer;
    if (r.int(4) === 0) {
      const stored = instances.map((x) => x.step(24) as Uint8Array);
      // Without one, the segments are not a whole replica: such a host flushes first.
      if (stored[0]!.length > 4) {
        engines.forEach((e, i) => { e.objects.set("@manifest", stored[i]!); for (const key of e.objects.keys()) if (/^@(wal|pending)/.test(key)) e.objects.delete(key); });
        name = "stored";
      } else count("wide:noStored");
    }
    for (const x of instances) x.drop();
    instances = [];
    if (kind === "damage" && r.int(2)) {
      const at = r.pick([...rust.objects.keys()]);
      if (at) {
        const file = /^(seg|imp|index)/.test(at), whole = rust.objects.get(at)!;
        let bad = file && !transformer ? reseal(whole, r) : whole.slice();
        if (!file || transformer) { if (r.int(2)) bad[r.int(bad.length)] = r.int(256); else bad = bad.slice(0, r.int(bad.length)); }
        const image = new Map(rust.objects).set(at, bad);
        for (const e of engines) load(e, image);
        name += `~${at.replace(/[-0-9].*/, "")}`;
      }
    } else if (transformer && r.int(8) === 0) { id = r.pick([0, 6]); name += "~key"; }
    log.push(name);
    const next = engines.map((e) => e.instance(opened(id)));
    count(`wide:${name}${next[0] ? "" : ":error"}`);
    // The same stricter reading of damaged files.
    if (name.includes("~") && next[0] && !next[1]) { count("wide:stricter"); next[0].drop(); return false; }
    same(unlike("open"), !!next[0], !!next[1]);
    if (!next[0]) return false;
    instances = next as typeof instances;
    loading = false;
    return true;
  }
  /** Open what one of the last call's writes left, perhaps the store of the other engine, and perhaps go on from there. */
  function crash() {
    same(unlike("write count"), images[0]!.length, images[1]!.length);
    const at = r.int(images[0]!.length), now = engines.map((e) => new Map(e.objects)), other = Number(r.int(3) === 0);
    const next = engines.map((e, i) => { load(e, images[i ^ other]![at]!); return e.instance(opened(transformer)); });
    same(unlike(`crash after write ${at + 1}${other ? " of the other" : ""}`), next[0]?.step(0) ?? -1, next[1]?.step(0) ?? -1);
    if (next[0] && next[1]) same(unlike(`cursors after write ${at + 1}`), coverageOf(next[0]), coverageOf(next[1]));
    if (other) count("wide:crossOpen");
    count(`wide:crash${next[0] ? "" : ":error"}`);
    if (next[0] && r.int(4) === 0) {
      for (const x of instances) x.drop();
      instances = next as typeof instances;
      loading = false;
      log.push(`crashed${at + 1}`);
    } else {
      for (const x of next) x?.drop();
      engines.forEach((e, i) => load(e, now[i]!));
    }
  }
  /** A page of the server, perhaps with evictions, cursors of partitions, or rows read whole. */
  function page(events: { seq: number; op: { model?: string; id?: string }; partitionId?: string }[], headSeq: number, rejected: object[]) {
    const evictions = r.int(3) ? 0 : 1 + r.int(3), whole = r.int(5) === 0;
    let partitionSeqs: Record<string, number> | undefined;
    if (parted && r.int(2)) {
      partitionSeqs = {};
      for (const e of events) if (e.partitionId || r.int(15)) {
        const pid = (e.partitionId ??= r.pick(partitions));
        e.seq = Math.max(0, (partitionSeqs[pid] ?? cursors[pid] ?? 0) + r.pick([1, 1, 1, 2, 0, -1]));
        partitionSeqs[pid] = Math.max(partitionSeqs[pid] ?? 0, e.seq);
      }
      for (const pid of partitions) if (!r.int(3)) partitionSeqs[pid] = Math.max(0, (partitionSeqs[pid] ?? cursors[pid] ?? 0) + r.pick([0, 1, 5, r.int(8) ? 0 : -1]));
    }
    const evictedKeys = evictions ? Array.from({ length: evictions }, () => {
      const pid = partitionSeqs && r.int(8) ? r.pick(Object.keys(partitionSeqs)) : place(), end = (partitionSeqs ? (pid ? partitionSeqs[pid] : Object.values(partitionSeqs)[0]) : headSeq) ?? 1;
      return { model: r.int(5) ? "m" : "p", id: r.pick(ids), partitionId: pid, seq: r.int(30) === 0 ? undefined : Math.max(0, end - r.pick([0, 0, 1, 2, r.int(4) ? 0 : -1])) };
    }) : undefined;
    const batch = new W().str(JSON.stringify({ events, headSeq, rejected, partitionSeqs, evictedKeys, sourceFiltered: r.int(4) ? undefined : true }));
    // Rows of it can be newer: from a slice, or read whole.
    if (kind !== "damage") most = Math.max(head, headSeq, ...events.map((e) => e.seq));
    const read = (r.int(8) ? events : [...events, { op: { model: "m", id: r.pick(ids) } }]).filter(() => r.int(2));
    const answer = whole && read.length ? run("page", 84, new W().raw(batch.done()).bytes(frame(read.map((e) => oneRow(e.op.model!, e.op.id!))))) : run("server", 2, batch);
    if (answer !== -1 || kind === "damage") return answer;
    const why = instances.map((x) => x.step(85, batch.done())).map((x) => (typeof x === "number" ? "not a page" : new TextDecoder().decode(x)));
    if (why[0]) { same(unlike("page refusal"), why[0], why[1]); count("wide:pageRefusal"); }
    return answer;
  }
  /** Rows of a slice, perhaps newer than the head. */
  function part(name: string, code: number, input: W) {
    if (kind !== "damage") most = head;
    return run(name, code, input);
  }
  /** The writes that went with their row, and the rows of other partitions. */
  function taken() {
    const list = run("taken", 83, new W(), true) as Uint8Array;
    if (list[0]) count("wide:someDropped");
    else if (list.length > 4) count("wide:someClashes");
    return list;
  }
  const positions = () => ({ workspace: Math.max(0, head + r.pick([0, 0, -1, 2])), partitions: Object.fromEntries(partitions.filter(() => r.int(2)).map((pid) => [pid, r.int(head + 3)])), scopes: r.int(3) ? {} : { "r:1": r.int(9) } });
  function readToken() {
    const answer = run("readToken", 208, new W(), true);
    if (answer instanceof Uint8Array) token = new DataView(answer.buffer).getBigUint64(0, true);
    return answer;
  }
  /** What a client does to load everything anew beside the rows it shows. */
  function loadStep() {
    if (!loading) {
      const answer = run("beginLoad", 200);
      loading = answer instanceof Uint8Array;
      if (loading && r.int(5)) { // the snapshot comes first
        const w = new W().u64(Math.max(0, r.int(6) ? head + r.pick([0, 0, 1, 5, -2]) : r.int(head + 1))), some = partitions.filter(() => r.int(2)), groups = r.pick([["g"], ["h", "g"], [], ["g", "g"]]);
        w.u8(some.length);
        for (const pid of some) w.str(pid).u64(r.int(head + 3));
        w.u8(groups.length);
        for (const g of groups) w.str(g);
        return run("load.complete", 512, w);
      }
      return answer;
    }
    const events = () => Array.from({ length: r.int(4) }, (_, i) => ({ seq: Math.max(0, head + 1 + i + r.pick([0, 0, 1, -2])), clientEventId: r.pick([...pending.slice(-3), null]), op: mutation(r, r.pick(ids), ids), partitionId: place() }));
    switch (r.int(12)) {
      case 0: case 1: case 2: return run("load.rows", 510, new W().bytes(rows()));
      case 3: return run("load.slice", 511, slice(new W()).bytes(rows()));
      case 4: case 5: { // events that came meanwhile, some the answers to pending writes
        const own = events(), partitionSeqs = parted && r.int(2) ? Object.fromEntries(own.map((e) => [(e.partitionId ??= r.pick(partitions)), 0])) : undefined;
        if (partitionSeqs) for (const e of own) partitionSeqs[e.partitionId!] = Math.max(partitionSeqs[e.partitionId!]!, e.seq);
        const evictedKeys = r.int(3) ? undefined : [{ model: r.pick(["m", "p"]), id: r.pick(ids), partitionId: partitionSeqs ? Object.keys(partitionSeqs)[0] : place(), seq: r.int(head + 3) }];
        return run("load.page", 302, json({ events: own, headSeq: head + own.length, rejected: r.int(3) ? [] : pending.slice(-1).map((clientEventId) => ({ clientEventId, reason: "no" })), partitionSeqs, evictedKeys, sourceFiltered: r.int(3) ? undefined : true }));
      }
      case 6: return run(...r.pick<[string, number, W?]>([["load.flush", 311], ["load.startFlush", 316, new W().u8(0)], ["load.step", 317, budget()], ["load.cursors", 513, json(positions())], ["load.note", 514, new W().str("loaded")]]));
      case 7: loading = false; return run("discardLoad", 203);
      default: loading = false; return run("finishLoad", 201);
    }
  }
  function step() {
    const id = r.pick(ids), event = () => mutation(r, r.pick(ids), ids);
    switch (r.int(43)) {
      case 0: case 1: pending.push(`e${n}`); {
        // A batch for a partition can name rows of others.
        const two = [id, r.pick(ids)].map((x) => ({ model: "m", id: x, op: r.pick(["put", "patch"]), fields: { title: { t: "String", v: "mine" } } }));
        const op = parted && r.int(4) === 0 ? { model: "m", id, op: "batch", ops: two, partition: r.pick(partitions) } : r.int(2) ? mutation(r, id, ids) : routed(r, mutation(r, id, ids), n + 2);
        const write = new W().str(JSON.stringify(op));
        const answer = run("local", 1, new W().str(`e${n}`).raw(write.done()));
        return answer === -1 && kind !== "damage" ? run("refusal", 76, write, true) : answer;
      }
      case 2: case 3: case 4: case 5: { // gaps, repeats, disorder, and a head above or below the events
        const events = Array.from({ length: r.int(5) }, (_, i) => ({ seq: Math.max(0, head + 1 + i + r.pick([0, 0, 0, 1, 5, -1, -3])), clientEventId: r.pick([...pending.slice(-3), null, "zz"]), op: event(),
          partitionId: place(), syncGroups: r.pick([undefined, ["g"], ["q"]]) }));
        if (r.int(4) === 0) events.reverse();
        return page(events, Math.max(0, head + events.length + r.pick([0, 0, 0, 3, -2])), r.int(3) ? [] : pending.slice(-1).map((clientEventId) => ({ clientEventId, reason: "no" })));
      }
      case 6: case 7: return run("hydrate", 3, new W().bytes(rows()).u64(Math.max(0, head + r.pick([0, 1, -1]))));
      case 8: return r.int(2) ? run("hydrateAsIs", 69, new W().bytes(rows())) : part("hydratePart", 210, new W().bytes(rows()));
      case 9: case 10: return run("commit", 4, new W().str(`c${n}`).str(JSON.stringify(mutation(r, id, ids))));
      case 11: case 12: return run("flush", 11);
      case 13: {
        if (r.int(4)) return run("evict", 13, key());
        // A row goes with a pending write that a draft has too.
        pending.push(`e${n}`);
        const write = new W().str(`e${n}`).str(JSON.stringify({ model: "m", id, op: "put", fields: { title: { t: "String", v: "x" } } }));
        const calls: [string, number, W][] = [["local", 1, write], ["fork", 5, new W().str("d").u8(1)], ["evict", 13, new W().str("m").str(id)]];
        return calls.some((call) => run(...call) === null) ? null : taken();
      }
      case 14: return run("compact", 15, new W().u64(r.int(head + 2)));
      case 15: return run("checkpoint", 12);
      case 16: { const job = r.int(4), w = new W().u8(job); if (job === 2) w.u64(r.int(head + 2)); if (job === 3) w.u8(r.int(2)); return run(`start${job}`, 16, w); }
      case 17: { const w = new W(); if (r.int(2)) w.u8(1).str("g"); else w.u8(0); const k = 1 + r.int(4); w.u32(k); for (let i = 0; i < k; i++) w.raw(key().done()); return run("startEvict", 66, w); }
      case 18: case 19: return run("step", 17, budget());
      case 20: return run("timed", 67, new W().u64(1 + r.int(6)));
      case 21: case 22: return run("rowsOnly", 60, new W().u8(r.int(2)));
      case 23: return run("scope", 62, new W().str("title").str("scope").bytes(frame(Array.from({ length: r.int(3) }, () => titled(1 + r.int(head + 3), r.pick(ids), "scope")))));
      case 24: {
        const damaged = kind === "damage" && r.int(2) === 1, segment = rust.build(rows(), 512);
        return run(damaged ? "import~" : "import", 23, new W().bytes(damaged ? reseal(segment, r) : segment).str(`imp-${n}`), true);
      }
      case 25: return run(...r.pick<[string, number, W?]>([["abandon", 18], ["finish", 19], ["reclaim", 21, new W().u32(r.pick(kind === "wide" ? [0, 10000000] : [0, 1, 100, 100000])) /* what one unit frees of a layer differs */], ["defer", 20, new W().u8(r.int(2))]]));
      case 26: return r.int(3) ? run("purge", 22, new W().str("g")) : run("reset", 14);
      case 27: return run(...r.pick<[string, number, W]>([["replica", 9, new W().u8(r.int(2))], ["schema", 10, new W().u32(r.int(3))], ["unlogged", 61, new W().u8(Number(r.int(4) === 0))]]));
      case 28: return run(...r.pick<[string, number, W]>([["fork", 5, new W().str("d").u8(r.int(2))], ["draft", 6, new W().str("d").str(`d${n}`).str(JSON.stringify(r.int(2) ? event() : routed(r, event(), n + 2)))], ["promote", 7, new W().str("d")]]));
      case 29:
        run("tailRows", 63, view(), true);
        run("opKeys", 64, view().str(JSON.stringify(event())), true);
        run("overBase", 65, view().raw(key().done()).raw(row(r, partitions)), true);
        run("due", 68, new W(), true);
        run("uncovered", 75, uncovered(), true);
        return run("garbage", 72, new W(), true);
      case 30: // Rust finishes a running compaction with its own mergers, Blood with those of the engine.
        run("finish", 19, new W(), true);
        return run("compactHost", 73, r.int(2) ? new W().u64(r.int(head + 2)).u8(0) : new W().u64(0).u8(1).str(JSON.stringify(migrations(r))));
      case 31: case 32: case 37: case 38: return loadStep();
      case 33: case 39: { // rows that a client asked for a while ago, or just now
        if (r.int(4) === 0) return readToken();
        if (r.int(3) === 0 && readToken() === null) return null;
        return part("hydrateSlice", 209, slice(new W().u64(token)).bytes(rows()));
      }
      case 40: return run("clear", 204);
      case 41: return run(...r.pick<[string, number, W]>([["setCursors", 213, json(positions())], ["setNote", 214, new W().str(r.pick(["", "n", "é"]))], ["dropSlices", 215, slice(new W().u8(1))],
        ["restoreCoverage", 216, json({ groups: r.pick([null, ["g"], ["h", "g"]]), instant: r.pick([[], ["m"], ["m", "p"]]), slices: [["p", "title", "x"], ["m", "title", "x"], ["p", "gone", "x"], ["p", "id", ids[0]]].filter(() => r.int(2)), cursors: r.int(2) ? positions() : undefined, note: r.pick([undefined, "kept"]) })]]));
      case 34: { const groups = r.pick([["g"], ["g", "h"], [], ["q", "g"]]), w = new W().u8(groups.length); for (const g of groups) w.str(g); return run("confirmGroups", 79, w); }
      case 35: return run("trim", 81, new W().u8(r.int(3)).u8(r.int(4)));
      case 36: {
        run("heldSlices", 82, new W(), true);
        return taken();
      }
      default: return reopen() ? 0 : null;
    }
  }
  const steps = 14 + r.int(26);
  for (; n < steps; n++) {
    images[0] = []; images[1] = [];
    if (step() === null) break;
    if (!state("")) break;
    if (images[0].length) { crash(); state("crash"); }
    if (n % 6 === 5 && kind !== "damage" && kind !== "reads" && kind !== "faults") run("check", 28, new W(), true);
  }
  if (n === steps) taken();
  for (const x of instances) x.drop();
}

/** What the replica covers and its cursors of partitions, a line each, with all that the engine tells of
 * them, now (`code` 217, or 517 for the copy of a load) and in the manifest that a reopen finds. */
function coverageOf(x: NonNullable<ReturnType<Engine["instance"]>>, code = 217): string {
  return Buffer.from(x.step(code) as Uint8Array).toString("latin1");
}

/** Pages with a member of the wrong shape, on a store that has some rows. */
function oddPages(engines: [Engine, Engine], count: Count, seed: number) {
  const r = rng(seed ^ 0x19f3c1), put = (id: string, partitionId?: string) => ({ op: { model: "m", id: rid(id), op: "put", fields: { title: { t: "String", v: id } } }, partitionId });
  const page = { events: [{ seq: 3, ...put("a", "p0") }, { seq: 4, ...put("b", "p1") }], headSeq: 4, sourceFiltered: seed % 2 === 0, partitionSeqs: { p0: 3, p1: 4 },
    evictedKeys: [{ model: "m", id: rid("c"), partitionId: "p1", seq: 4 }, { model: "m", id: rid("d"), partitionId: "p0" }], rejected: [] };
  const odd = new W().str(misshapen(page, r)).done();
  const answers = engines.map((e) => {
    e.objects.clear();
    const x = e.instance()!;
    if (seed % 3 === 0) x.step(61, Uint8Array.of(1));
    x.step(2, json({ events: [{ seq: 1, ...put("a", "p1") }, { seq: 2, ...put("c", "p1") }], headSeq: 2, rejected: [] }).done());
    const out = [x.step(2, odd), x.step(0), new TextEncoder().encode(coverageOf(x))];
    x.drop();
    return out;
  });
  for (let i = 0; i < 3; i++) same(`odd page ${seed} ${new TextDecoder().decode(odd.slice(4))} ${["answer", "state", "cursors"][i]}`, answers[0]![i], answers[1]![i]);
  count(typeof answers[0]![0] === "number" ? "oddPage:error" : "oddPage");
}

/** The server takes rows of p0 away at 5, and then an answer with rows of these IDs arrives: only an
 * older version from p0 stays out, also when p1 has a row of the same ID. */
function lateAnswers(engines: [Engine, Engine], count: Count) {
  const rows = ["p0", "p1", undefined].flatMap((partition) => [4, 5, 6].map((seq) => ({ id: rid(`${partition}-${seq}`), partition, seq })));
  const states = engines.map((e) => {
    e.objects.clear();
    const x = e.instance()!, evictedKeys = rows.map(({ id }) => ({ model: "m", id, partitionId: "p0", seq: 5 }));
    x.step(2, json({ events: [], headSeq: 6, rejected: [], partitionSeqs: { p0: 5 }, evictedKeys }).done());
    x.step(210, new W().bytes(frame(rows.map(({ id, partition, seq }) => {
      const w = new W().u64(seq).u8(partition ? 4 : 0);
      if (partition) w.str(partition);
      return keyed("m", id, w.u64(seq).u64(0).u32(0).u32(1).str("title").u64(seq).u8(0).u8(4).str("late").done());
    }))).done());
    const state = x.step(0) as Uint8Array, text = Buffer.from(state).toString("latin1");
    for (const { id, partition, seq } of rows) if (text.includes(id) !== (partition === "p1" || seq >= 5)) throw Error(`a late row of ${partition} at ${seq} is ${text.includes(id) ? "" : "not "}there`);
    x.drop();
    return state;
  });
  same("late answers", states[0], states[1]);
  count("lateAnswers");
}

/** An edit of a row whose version in memory does not contain the deleted one on file. An event of another
 * partition was skipped while the row was live; as a reopened store replays it, an import has deleted
 * the row, so the event replaces it. A version without a partition then takes that name away again. */
function editOverReplaced(engines: [Engine, Engine], count: Count) {
  const id = rid("a"), version = (seq: number, flags: number, recreated: number, field: string) => {
    const w = new W().u64(seq).u8(flags);
    if (flags & 1) w.u64(seq);
    if (flags & 4) w.str("p0");
    return frame([keyed("m", id, w.u64(recreated).u64(0).u32(0).u32(1).str(field).u64(seq).u8(0).u8(4).str(field).done())]);
  };
  const patch = (title: string) => ({ model: "m", id, op: "patch", fields: { title: { t: "String", v: title } } });
  const states = engines.map((e) => {
    e.objects.clear();
    let x = e.instance()!;
    for (const [code, data] of [
      [9, new W().u8(1)], [210, new W().bytes(version(1, 4, 1, "n"))],
      [2, json({ events: [{ seq: 2, clientEventId: null, partitionId: "p1", op: patch("skipped") }], headSeq: 2, rejected: [] })],
      [23, new W().bytes(engines[0].build(version(3, 5, 1, "n"), 512)).str("import")], [210, new W().bytes(version(2, 0, 1, "body"))],
      [1, new W().str("l").str(JSON.stringify(patch("mine")))],
    ] as const) if (typeof x.step(code, data.done()) === "number") throw Error(`${e.name}: call ${code} failed`);
    x.drop();
    x = e.instance()!;
    const state = x.step(0) as Uint8Array;
    x.drop();
    return state;
  });
  same("an edit of a row that replaced another", states[0], states[1]);
  count("editOverReplaced");
}

/** A load that is given up, or refused because the app took a row away, leaves no files. */
function refusedLoads(engines: [Engine, Engine], count: Count) {
  for (const refused of [false, true]) for (const e of engines) {
    e.objects.clear();
    const x = e.instance()!, rows = (...ids: string[]) => new W().bytes(frame(ids.map((id) => titled(1, id, "t"))));
    x.step(3, rows("a", "b").u64(1).done());
    x.step(200);
    const before = new Set(e.objects.keys());
    x.step(510, rows("a", "c").done());
    x.step(311);
    const added = [...e.objects.keys()].filter((key) => !before.has(key));
    if (!added.length) throw Error("a flushed load has no files");
    if (refused) x.step(13, new W().str("m").str("a").done());
    if ((typeof x.step(refused ? 201 : 203) === "number") !== refused) throw Error(`a load was ${refused ? "not " : ""}refused`);
    const left = added.filter((key) => e.objects.has(key));
    if (left.length) throw Error(`a load that was ${refused ? "refused" : "given up"} leaves ${left}`);
    x.drop();
    count("refusedLoads");
  }
}

/** A server that lost its data has a lower head, which a load takes. One write of that load fails, or all
 * from it on, and it lands or not: a restart finds the old replica, the new one, or an empty
 * one that covers nothing. Then the load goes in: nothing old comes back or keeps a new row out, and
 * an unsent edit stays. */
function startedOver(engines: [Engine, Engine], count: Count) {
  const put = (id: string) => ({ model: "m", id: rid(id), op: "put", fields: { title: { t: "String", v: id } }, sync_groups: ["g"] });
  const server = (seq: number, id: string) => json({ events: [{ seq, clientEventId: null, op: put(id) }], headSeq: seq, rejected: [] }).done();
  for (const flushed of [false, true]) for (const how of ["late", "refuse"] as const) for (const once of [false, true]) for (let k = 0, whole = false; !whole; k++) {
    const states = engines.map((e) => {
      const what = `${e.name}: a lower head ${flushed ? "over a flushed event " : ""}with ${once ? "only " : ""}a ${how} write ${k}`, answers: (Uint8Array | string)[] = [];
      e.objects.clear();
      let x = e.instance()!;
      const load = (id: string, seq: number, head: number) => [[200], [510, new W().bytes(frame([titled(seq, rid(id), "t")])).done()], [512, new W().u64(head).u8(0).u8(1).str("g").done()], [201]]
        .every(([code, data]) => typeof x.step(code as number, data as Uint8Array | undefined) !== "number");
      const reopen = () => { x.drop(); x = e.instance()!; if (!x) throw Error(`${what}: it does not open`); };
      const found = () => {
        const text = Buffer.from(x.step(0) as Uint8Array).toString("latin1"), covers = coverageOf(x);
        answers.push(x.step(0) as Uint8Array, covers);
        if (!text.includes(rid("mine"))) throw Error(`${what}: the unsent edit is gone`);
        return `${["old", "event", "new", "next"].filter((id) => text.includes(rid(id)))}${covers.includes('"groups":["g"]') ? "" : " covers nothing"}`;
      };
      x.step(9, Uint8Array.of(1));
      if (!load("old", 4, 5) || typeof x.step(2, server(6, "event")) === "number") throw Error(`${what}: no old replica`);
      if (flushed) x.step(11);
      if (typeof x.step(1, new W().str("l").str(JSON.stringify(put("mine"))).done()) === "number") throw Error(`${what}: no edit`);
      let writes = 0;
      e.fault = (op) => ((op === 0 || op === 3) && writes++ >= k ? (writes === k + 1 ? how : once ? undefined : "refuse") : undefined);
      const done = load("new", 1, 1);
      delete e.fault;
      whole = writes <= k;
      reopen();
      const now = found();
      if (now !== "new" && (done || (now !== "old,event" && now !== " covers nothing"))) throw Error(`${what}: ${now} after a load that ${done ? "succeeded" : "failed"}`);
      // The old server took the new row away, late in its life, and answers to a list are on their way.
      const gone = json({ events: [], headSeq: 100, rejected: [], evictedKeys: [{ model: "m", id: rid("new"), seq: 90 }] }).done();
      if (typeof x.step(2, gone) === "number") throw Error(`${what}: no eviction`);
      const list = (token: Uint8Array) => x.step(209, new W().raw(token).str("p").str("id").str("x").bytes(frame([titled(1, rid("new"), "t")])).done());
      const token = x.step(208) as Uint8Array;
      if (!load("new", 1, 1) || typeof x.step(2, server(2, "next")) === "number") throw Error(`${what}: no new replica`);
      if (typeof list(token) !== "number") throw Error(`${what}: rows of the old server went in`);
      if (typeof list(x.step(208) as Uint8Array) === "number") throw Error(`${what}: rows of the new server did not`);
      reopen();
      if (found() !== "new,next") throw Error(`${what}: ${found()} at last`);
      x.drop();
      return answers;
    });
    states[0]!.forEach((a, i) => same(`a lower head, ${once ? "only " : ""}${how} write ${k}, answer ${i}`, a, states[1]![i]!));
    count("startedOver");
  }
}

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

/** The files of a manifest that was saved although the save reported a failure are kept. */
function lateSaves(engines: [Engine, Engine], count: Count) { for (const e of engines) lateSavesOf(e, count); }
function lateSavesOf(e: Engine, count: Count) {
  const hydrate = (seq: number, ...ids: string[]) => new W().bytes(frame(ids.map((id) => titled(seq, id, `t${seq}`)))).u64(seq).done();
  const jobs: [string, number, W][] = [["flush", 11, new W()], ["checkpoint", 12, new W()], ["evict", 13, new W().str("m").str("a")],
    ["compact", 15, new W().u64(0)], ["merge", 16, new W().u8(3).u8(1)]];
  for (const [name, code, input] of jobs) for (const failed of [1, 2]) {
    e.objects.clear();
    let x = e.instance()!, saves = 0;
    for (const seq of [1, 2]) { x.step(3, hydrate(seq, "a", "b", `c${seq}`)); if (seq === 1 || code > 12) x.step(11); }
    e.fault = (op, key) => (op === 0 && key === "@manifest" && ++saves === failed ? "late" : undefined);
    const answer = x.step(code, input.done()), end = code === 16 ? x.step(19) : answer;
    delete e.fault;
    const rows = rowsOf(x);
    x.drop();
    if (saves < failed) continue;
    if (typeof end !== "number") throw Error(`${name}: the failed save ${failed} was not reported`);
    const again = e.instance();
    if (!again) throw Error(`${name}: refused to open after save ${failed} landed and failed`);
    x = again;
    // The eviction took effect in the store, which the engine could not know.
    if (name !== "evict") same(`${name}: rows after save ${failed}`, rows, rowsOf(x));
    x.drop();
    count(`late:${name}`);
  }
}

/** A reset that stops part way leaves a stored manifest newer than the engine's. A flush whose save is
 * then refused still deletes the files it wrote. */
function refusedSave(engines: [Engine, Engine], count: Count) {
  const rows = (seq: number) => new W().bytes(frame([titled(seq, "a", `t${seq}`)])).u64(seq).done();
  for (const landed of [1, 2]) {
    const left = engines.map((e) => {
      e.objects.clear();
      const x = e.instance()!;
      x.step(3, rows(1)); x.step(11); x.step(3, rows(2));
      let saves = 0;
      e.fault = (op, key) => (op === 0 && key.startsWith("@") && ++saves > landed ? "refuse" : undefined);
      if (typeof x.step(14) !== "number") throw Error(`${e.name}: a reset without its write ${landed + 1} succeeded`);
      delete e.fault;
      const before = [...e.objects.keys()].sort().join();
      e.fault = (op, key) => (op === 0 && key === "@manifest" ? "refuse" : undefined);
      if (typeof x.step(11) !== "number") throw Error(`${e.name}: a flush without its save succeeded`);
      delete e.fault;
      const after = [...e.objects.keys()].sort().join();
      if (after !== before) throw Error(`${e.name}: a refused flush after ${landed} writes of a reset left files: ${after}, before ${before}`);
      x.drop();
      return after;
    });
    same("files after a refused flush", left[0], left[1]);
  }
  count("refusedSave");
}

/** A commit whose events may be in the log although it failed. If they are, writes fail until the store is
 * opened again, which replays them once; if not, the commit can be made again. */
function failedCommits(engines: [Engine, Engine], count: Count) {
  const put = (id: string) => JSON.stringify({ model: "m", id: rid(id), op: "put", fields: { title: { t: "String", v: id } } });
  const commit = (id: string) => ["commit", 4, new W().str(id).str(put(id)).done()] as const;
  const server = (id: string, seq: number) => ["server", 2, json({ events: [{ seq, op: JSON.parse(put(id)) }], headSeq: seq, rejected: [] }).done()] as const;
  for (const failing of ["@wal", "@manifest"]) for (const how of ["late", "refuse"] as const) for (const kind of ["commit", "server"]) {
    const write = (id: string, seq: number) => (kind === "commit" ? commit(id) : server(id, seq)), logged = failing === "@manifest" || how === "late";
    const states = engines.map((e) => {
      e.objects.clear();
      let x = e.instance()!;
      const fail = (why: string) => { throw Error(`${e.name}: ${kind} with a ${how} ${failing}: ${why}`); };
      const step = ([, code, data]: readonly [string, number, Uint8Array]) => typeof x.step(code, data) !== "number";
      if (!step(write("a", 1))) fail("the first write failed");
      e.fault = (op, key) => (op === 0 && key === failing ? how : undefined);
      if (step(write("b", 2))) fail("the failure was not reported");
      delete e.fault;
      // An empty bootstrap, which would leave the logged event to replay over it.
      if (logged && step(["beginLoad", 200, new Uint8Array()]) && step(["finishLoad", 201, new Uint8Array()])) fail("a load did not see the logged event");
      if (step(write("c", 2)) === logged) fail(logged ? "a second event took the number of the logged one" : "the write could not be made again");
      if (!step(["local", 1, new W().str("l").str(put("d")).done()]) || !step(["reject", 2, json({ events: [], headSeq: 0, rejected: [{ clientEventId: "l", reason: "no" }] }).done()]) !== logged) fail("local writes");
      x.drop();
      x = e.instance()!;
      const rows = rowsOf(x, logged ? 1 : 0); // the local write that nothing could refuse
      if (!step(write("e", 3))) fail("no write after a reopen");
      x.drop();
      return rows;
    });
    same(`${kind} with a ${how} ${failing}`, states[0], states[1]);
    count("failedCommits");
  }
}

/** A log of an earlier version holds commands. Opening replays up to the first without a handler, and the
 * handler, registered after that, goes on. While one is missing every write fails. */
function loggedCommands(engines: [Engine, Engine], count: Count) {
  const op = (id: string, more: object) => ({ model: "m", id: rid(id), ...more }), title = (v: string) => ({ op: "put", fields: { title: { t: "String", v } } });
  const command = (name: string) => op("a", { op: "command", name, payload: { t: "String", v: " two" } });
  for (const name of ["append", "gone"]) for (const nested of [false, true]) {
    const events = [op("a", title("one")), nested ? op("b", { op: "batch", ops: [op("b", title("three")), command(name)] }) : command(name), op("c", title("four"))];
    const states = engines.map((e) => {
      e.objects.clear();
      e.objects.set("@wal", utf8(events.map((x, i) => `${JSON.stringify({ seq: i + 1, op: x })}\n`).join("")));
      const x = e.instance();
      if (!x) throw Error(`${e.name}: a log with the command ${name} does not open`);
      const rows = rowsOf(x), held = new TextDecoder().decode(rows);
      if (held.includes("one two") !== (name === "append") || held.includes("four") !== (name === "append")) throw Error(`${e.name}: wrong rows after a log with ${name}`);
      const wrote = [["commit", 4, new W().str("w").str(JSON.stringify(op("d", title("x"))))], ["local", 1, new W().str("l").str(JSON.stringify(op("d", title("x"))))], ["flush", 11, new W()], ["evict", 13, new W().str("m").str("a")], ["start", 16, new W().u8(1)]] as const;
      const answers = wrote.map(([, code, data]) => x.step(code, data.done()));
      if (answers.some((a) => (typeof a === "number") !== (name === "gone"))) throw Error(`${e.name}: writes after a log with ${name} answered ${answers.map((a) => typeof a)}`);
      if (typeof x.step(14) === "number" || typeof x.step(4, new W().str("w").str(JSON.stringify(op("d", title("x")))).done()) === "number") throw Error(`${e.name}: no write after a reset`);
      x.drop();
      return rows;
    });
    same(`rows of a log with ${name}`, states[0], states[1]);
    count("loggedCommands");
  }
}

/** An import under an id that is taken, which is refused, or that waits for its release. */
function reusedImport(engines: [Engine, Engine], count: Count) { for (const e of engines) reusedImportOf(engines[0], e, count); }
function reusedImportOf(rust: Engine, e: Engine, count: Count) {
  e.objects.clear();
  let x = e.instance()!;
  const segment = (seq: number, ...ids: string[]) => new W().bytes(rust.build(frame(ids.map((id) => titled(seq, id, `t${seq}`))), 512)).str("x").done();
  x.step(20, new W().u8(1).done());
  x.step(23, segment(1, "a", "b"));
  const rows = rowsOf(x); // its blocks are in the cache now
  if (x.step(23, segment(2, "c")) !== -1) throw Error("an import took the id of a live segment");
  same("rows after a refused import", rows, rowsOf(x));
  x.step(27, new W().u32(2).str("m").str("a").str("m").str("b").done());
  if (typeof x.step(23, segment(3, "a", "c")) === "number") throw Error("an import after an eviction was refused");
  const imported = rowsOf(x);
  while ((x.step(21, new W().u32(1000000).done()) as Uint8Array)[0] !== 1);
  same("rows after the release", imported, rowsOf(x));
  x.drop();
  x = e.instance()!;
  same("rows of a reused id after a reopen", imported, rowsOf(x));
  x.drop();
  count("reusedImport");
}

/** The confirmed rows in the state of an engine, after its pending writes, which are `pending`. */
function rowsOf(x: NonNullable<ReturnType<Engine["instance"]>>, pending = 0) {
  const s = x.step(0) as Uint8Array, d = new DataView(s.buffer, s.byteOffset);
  const at = 17 + d.getUint32(13, true) + 1; // after the phase of a job, and whether a layer is frozen
  if (d.getUint32(at, true) !== pending) throw Error(`${d.getUint32(at, true)} pending writes`);
  return s.slice(at);
}

/** Reads of the store by calls whose footers and blocks the engine holds. */
function cachedReads(engines: [Engine, Engine], count: Count) {
  const calls: [string, number, W][] = [
    ["evict", 13, new W().str("m").str("zz")], ["fork", 5, new W().str("d").u8(0)],
    ["local", 1, new W().str("w").str(JSON.stringify({ model: "m", id: rid("a1"), op: "patch", fields: { title: { t: "String", v: "y" } } }))],
    ["draft", 6, new W().str("d").str("v").str(JSON.stringify({ model: "m", id: rid("a2"), op: "patch", fields: { title: { t: "String", v: "y" } } }))],
    ["reject", 2, json({ events: [], headSeq: 2, rejected: [{ clientEventId: "w", reason: "no" }] })],
    ["promote", 7, new W().str("d")], ["compact", 16, new W().u8(2).u64(0)],
  ];
  const reads = engines.map((e) => {
    e.objects.clear();
    const x = e.instance()!;
    for (let i = 1; i < 3; i++) { x.step(3, new W().bytes(frame([titled(i, rid(`a${i}`), "x")])).u64(i).done()); x.step(11); }
    const counted = calls.map(([name, code, data]) => {
      let n = 0;
      e.fault = (op) => { if (op === 1) n++; return undefined; };
      if (typeof x.step(code, data.done()) === "number") throw Error(`${name} failed`);
      delete e.fault;
      return `${name} ${n}`;
    });
    x.drop();
    return counted.join();
  });
  same("reads of what is cached", reads[0], reads[1]);
  count("cachedReads");
}

/** Footers that the engine keeps after their files are gone. */
function keptFooters([, e]: [Engine, Engine], count: Count) {
  e.objects.clear();
  const x = e.instance()!;
  for (let i = 1; i <= 60; i++) { x.step(3, new W().bytes(frame([titled(i, `a${i}`, "x")])).u64(i).done()); x.step(11); if (i % 10 === 0) { x.step(15, new W().u64(0).done()); x.step(21, new W().u32(1000000).done()); } }
  const kept = new DataView((x.step(80) as Uint8Array).buffer);
  x.drop();
  const [held, live] = [0, 8].map((at) => Number(kept.getBigUint64(at, true))) as [number, number];
  if (held > 2 * live + 16) throw Error(`the engine keeps ${held} footers for ${live} files`);
  count("keptFooters");
}
