/**
 * The main-thread cache of RFC 0004 Phase 2 (`HostCache` behind a host-backed
 * `SyncedStore`): identity, the patch layer, update cost, and a named test for
 * each bug the differential suite (`host-live.test.ts`) found.
 */
import { describe, expect, test } from "bun:test";
import { autorun } from "@syncbase/reactive";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  type BootstrapResult,
  type InMemoryServerBackend,
  type MutationOp,
  type RustWasmModule,
  type ServerBatch,
  InMemorySyncHub,
  type CrdtFieldController,
  type SimpleTextDoc,
  Model,
  SimpleTextCrdtCodec,
  SimpleTextDoc as SimpleTextDocImpl,
  SyncedStore,
  createInProcessHost,
  crdtField,
  field,
  model,
  opToRustJson,
} from "../src/index.ts";
import { rid } from "./rid.ts";

@model({ name: "Issue", loadStrategy: "instant" })
class Issue extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
  @field({ indexed: true }) accessor prio = 0;
  @field() accessor note = "";
}

/**
 * A model with a CRDT field: the host sends its rows to a tab that holds them as deltas. Its
 * field names differ from `Issue`'s: Bun shares the decorator state of two classes in one file.
 */
@model({ name: "Doc", loadStrategy: "instant" })
class Doc extends Model {
  @field({ indexed: true }) accessor rank = 0;
  @field() accessor memo = "";
  @crdtField(SimpleTextCrdtCodec) accessor body!: CrdtFieldController<SimpleTextDoc>;
}

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

function setup(opts: { maxCachedModels?: number; liveUpdateBudgetMs?: number } = {}) {
  const host = createInProcessHost({
    models: [Issue, Doc],
    wasm,
    opfsOptions: { getOpfsRoot: async () => null },
    ...(opts.liveUpdateBudgetMs !== undefined ? { liveUpdateBudgetMs: opts.liveUpdateBudgetMs } : {}),
  });
  const store = new SyncedStore({
    userId: "u", models: [Issue, Doc],
    host,
    ...(opts.maxCachedModels !== undefined ? { maxCachedModels: opts.maxCachedModels } : {}),
  });
  let seq = 0;
  const engine = () => host.host.opfsHost!.engine!;
  /** A server batch, applied on the host (as its upstream would), and its live update delivered. */
  const server = async (ops: MutationOp[], rejected: Array<{ clientEventId: string; reason: string }> = [], confirms: string[] = []) => {
    if (!host.host.opfsHost) await store.settled();
    // `confirms[i]`: the server commits op i as that pending write of the host.
    const events = ops.map((op, i) => ({ seq: ++seq, clientEventId: confirms[i] ?? null, op: opToRustJson(op) }));
    const opfs = host.host.opfsHost!;
    const batchJson = JSON.stringify({ events, rejected, headSeq: seq });
    await opfs.asOneChange(() => opfs.applyServerBatch(batchJson));
    await settle();
  };
  const settle = async () => {
    for (let i = 0; i < 3; i++) {
      await host.host.settled();
      await store.settled();
    }
  };
  /** The server rejects every write the host has pending. */
  const rejectAll = async () => {
    const pend = JSON.parse(engine().pendingMutations!()) as Array<{ clientEventId: string }>;
    await server([], pend.map((p) => ({ clientEventId: p.clientEventId, reason: "denied" })));
  };
  const put = (id: string, fields: Record<string, unknown>): MutationOp => ({ op: "put", model: "Issue", id, fields, syncGroups: [] }) as MutationOp;
  return { host, store, server, settle, rejectAll, put, engine };
}

/** Until `cond` holds (messages between a raw client and the host take macrotasks). */
async function until(cond: () => boolean, what: string): Promise<void> {
  for (let i = 0; i < 200 && !cond(); i++) await new Promise((r) => setTimeout(r, 1));
  if (!cond()) throw new Error(`${what} never happened`);
}

/** Resolves, or rejects after `ms` (a host or cache that never settles). */
function within<T>(p: Promise<T>, ms: number, what: string): Promise<T> {
  return Promise.race([p, new Promise<T>((_, rej) => setTimeout(() => rej(new Error(`${what} did not settle in ${ms} ms`)), ms))]);
}

describe("main-thread cache: identity (RFC 0004 section 10.1)", () => {
  test("an unchanged result keeps its array, an unchanged row keeps its object, a changed row keeps its instance", async () => {
    const { store, server, settle, put } = setup();
    await server([put(rid("a"), { title: "A", status: "todo" }), put(rid("b"), { title: "B", status: "todo" }), put("c", { title: "C", status: "done" })]);
    const q = store.query(Issue).where("status", "todo").orderBy("title");
    const seen: Issue[][] = [];
    const stop = autorun(() => {
      seen.push(q.all());
    });
    await settle();
    const first = seen.at(-1)!;
    expect(first.map((i) => i.id)).toEqual([rid("a"), rid("b")]);
    const runs = seen.length;

    // A row outside the result changes: no new result, no re-run.
    await server([put("c", { title: "C2", status: "done" })]);
    expect(seen.length).toBe(runs);
    expect(q.all()).toBe(first);

    // A field of a row in the result changes: the instance is updated in place, the array kept.
    await server([put(rid("a"), { title: "A2", status: "todo" })]);
    expect(q.all()).toBe(first);
    expect(first[0]!.title).toBe("A2");

    // Membership changes: a new array, the same instances.
    await server([put("d", { title: "D", status: "todo" })]);
    const next = q.all();
    expect(next).not.toBe(first);
    expect(next.map((i) => i.id)).toEqual([rid("a"), rid("b"), "d"]);
    expect(next[0]).toBe(first[0]!);
    expect(next[1]).toBe(first[1]!);
    stop();
  });

  test("a field edit re-runs only the views that read that row's field", async () => {
    const { store, server, settle, put } = setup();
    await server(Array.from({ length: 50 }, (_, i) => put(`r${i}`, { title: `t${i}`, status: "todo", prio: i })));
    const rows = store.query(Issue).where("status", "todo").orderBy("prio").all();
    await settle();
    const list = store.query(Issue).where("status", "todo").orderBy("prio");
    let listRuns = 0;
    const stopList = autorun(() => {
      list.all();
      listRuns++;
    });
    await settle();
    const rowRuns = new Map<string, number>();
    const stops = list.all().map((it) =>
      autorun(() => {
        void it.title;
        rowRuns.set(it.id, (rowRuns.get(it.id) ?? 0) + 1);
      }),
    );
    void rows;
    const listBefore = listRuns;
    await server([put("r7", { title: "edited", status: "todo", prio: 7 })]);
    expect(listRuns).toBe(listBefore);
    expect([...rowRuns].filter(([, n]) => n > 1).map(([id]) => id)).toEqual(["r7"]);
    stopList();
    for (const s of stops) s();
  });
});

describe("main-thread cache: update cost (RFC 0004 section 10.8)", () => {
  test("an update decodes the rows views read, not every row a result list watches", async () => {
    const { store, server, settle, put } = setup();
    await server(Array.from({ length: 300 }, (_, i) => put(`r${i}`, { title: `t${i}`, status: "todo", prio: i })));
    const list = store.query(Issue).where("status", "todo").orderBy("prio");
    const stopList = autorun(() => void list.all());
    await settle();
    // A result list wraps every item and watches its lifecycle (the React snapshot proxy);
    // three rows are on screen and read their fields.
    const deletedSeen = new Map<string, boolean>();
    const stops = list.all().map((it) => autorun(() => void deletedSeen.set(it.id, it.isDeleted)));
    const shown = list.all().slice(0, 3);
    stops.push(...shown.map((it) => autorun(() => void it.title)));
    const before = store.cache.stats.modelsHydrated;
    // A server batch changes every row; membership stays.
    await server(Array.from({ length: 300 }, (_, i) => put(`r${i}`, { title: `t${i}`, status: "todo", prio: i, note: "n" })));
    // It decoded every watched row (300) before: an update of a 2,500-row page cost 13 to 17 ms.
    expect(store.cache.stats.modelsHydrated - before).toBe(3);
    // A stale row shows the update when read.
    expect(list.all()[200]!.note).toBe("n");
    // A delete still reaches a row only its lifecycle is watched on.
    await server([{ op: "delete", model: "Issue", id: "r150" } as MutationOp]);
    expect(deletedSeen.get("r150")).toBe(true);
    expect(deletedSeen.get("r151")).toBe(false);
    stopList();
    for (const s of stops) s();
  });

  test("an update visits only instances read now: one watched by its lifecycle decodes its change when read, one the store created too", async () => {
    const { store, server, settle, put, engine } = setup();
    await server(Array.from({ length: 20 }, (_, i) => put(`r${i}`, { title: `t${i}`, status: "todo", prio: i })));
    await store.load(Issue, "r3");
    const r3 = store.get(Issue, "r3")!;
    expect(r3.title).toBe("t3");
    // Only the lifecycle is watched (a list's wrapper): no field reader.
    const seen: boolean[] = [];
    const stop = autorun(() => void seen.push(r3.isDeleted));
    const stats = store.cache.stats;
    const [hydrated, stale] = [stats.modelsHydrated, stats.modelsMarkedStale];
    await server([put("r3", { title: "t3b", status: "todo", prio: 3 })]);
    // The update did not visit the instance (it used to mark it stale there, RFC 0004 10.12).
    expect([stats.modelsHydrated - hydrated, stats.modelsMarkedStale - stale]).toEqual([0, 0]);
    expect(r3.title).toBe("t3b");
    expect(stats.modelsMarkedStale - stale).toBe(1);
    expect(seen).toEqual([false]);
    // An instance this store created (not made by the cache) reads the host's row after a change.
    const mine = new Issue(store, { title: "mine", status: "todo", prio: 99 });
    await mine.save();
    await settle();
    const stopMine = autorun(() => void mine.isDeleted);
    // The server commits the create, then changes the row.
    const [created] = JSON.parse(engine().pendingMutations!()) as Array<{ clientEventId: string }>;
    await server([put(mine.id, { title: "mine", status: "todo", prio: 99, note: "" })], [], [created!.clientEventId]);
    await server([{ op: "patch", model: "Issue", id: mine.id, fields: { title: "server" } } as MutationOp]);
    expect(mine.title).toBe("server");
    stop();
    stopMine();
  });

  test("the cache watches only instances something reads now: none after rows leave a list and its view unmounts; a row back after a deleted look shows again", async () => {
    const { store, server, settle, put, rejectAll } = setup();
    await server(Array.from({ length: 6 }, (_, i) => put(rid(`w${i}`), { title: `t${i}`, status: "todo", prio: i })));
    const list = store.query(Issue).where("status", "todo").orderBy("prio");
    const shown: string[][] = [];
    const stop = autorun(() => void shown.push(list.all().map((i) => i.title + (i.isDeleted ? "!" : ""))));
    await settle();
    expect(store.cache.watchedCount).toBe(6);
    // A local delete (shown deleted until the server answers), two server deletes, two rows that
    // leave by a change; one row stays.
    const w0 = list.all().find((i) => i.id === rid("w0"))!;
    await w0.delete();
    await server([
      { op: "delete", model: "Issue", id: rid("w1") } as MutationOp,
      { op: "delete", model: "Issue", id: rid("w2") } as MutationOp,
      { op: "patch", model: "Issue", id: rid("w3"), fields: { status: "done" } } as MutationOp,
      { op: "patch", model: "Issue", id: rid("w4"), fields: { status: "done" } } as MutationOp,
    ]);
    expect(shown.at(-1)).toEqual(["t5"]);
    stop();
    await settle();
    expect(store.cache.watchedCount).toBe(0);
    // The server refuses the delete: the row shows again in a mounted view and on a plain read.
    const again: string[][] = [];
    const stopAgain = autorun(() => void again.push(list.all().map((i) => i.title + (i.isDeleted ? "!" : ""))));
    await rejectAll();
    expect(again.at(-1)).toEqual(["t0", "t5"]);
    const w0back = store.get(Issue, rid("w0"))!;
    expect([w0back.isDeleted, w0back.title]).toEqual([false, "t0"]);
    // And a server delete of a row a mounted list shows, then the row back.
    await server([{ op: "delete", model: "Issue", id: rid("w5") } as MutationOp]);
    expect(again.at(-1)).toEqual(["t0"]);
    await server([put(rid("w5"), { title: "t5b", status: "todo", prio: 5 })]);
    expect(again.at(-1)).toEqual(["t0", "t5b"]);
    expect(store.get(Issue, rid("w5"))?.title).toBe("t5b");
    stopAgain();
    await settle();
    expect(store.cache.watchedCount).toBe(0);
  });
});

describe("main-thread cache: patch layer (RFC 0004 section 6.5)", () => {
  test("a local edit shows at once, server changes show under it, a reject leaves no trace", async () => {
    const { store, server, settle, rejectAll, put } = setup();
    await server([put(rid("a"), { title: "A", status: "todo", prio: 1 })]);
    await store.load(Issue, rid("a"));
    const a = store.get(Issue, rid("a"))!;
    const titles: string[] = [];
    const stop = autorun(() => {
      titles.push(`${a.title}/${a.prio}`);
    });
    a.title = "mine";
    const saved = a.save();
    // At once, in the same turn.
    expect(a.title).toBe("mine");
    expect(store.cache!.pendingPatches).toBeGreaterThan(0);
    await settle();
    // The host has it; the patch was dropped at `appliedLocalSeq`.
    expect(store.cache!.pendingPatches).toBe(0);
    await saved;

    // A server change to another field shows under the pending write.
    await server([{ op: "patch", model: "Issue", id: rid("a"), fields: { prio: 5 } } as MutationOp]);
    expect(`${a.title}/${a.prio}`).toBe("mine/5");

    // The server rejects the write: the server's title, no trace of "mine".
    await rejectAll();
    expect(`${a.title}/${a.prio}`).toBe("A/5");
    expect(store.cache!.pendingPatches).toBe(0);
    // Never a value other than the old one, the patched one and the final one.
    expect(new Set(titles)).toEqual(new Set(["A/1", "mine/1", "mine/5", "A/5"]));
    stop();
  });

  test("a patched row does not move between results until the host says so; a delete leaves at once", async () => {
    const { store, server, settle, put } = setup();
    await server([put(rid("a"), { title: "A", status: "todo" }), put(rid("b"), { title: "B", status: "todo" })]);
    const todo = store.query(Issue).where("status", "todo").orderBy("title");
    const done = store.query(Issue).where("status", "done");
    const stop = autorun(() => {
      todo.all();
      done.all();
    });
    await settle();
    const a = store.get(Issue, rid("a"))!;
    a.status = "done";
    const p = a.save();
    // The cache evaluates no filter: membership is the host's.
    expect(todo.all().map((i) => i.id)).toEqual([rid("a"), rid("b")]);
    expect(done.all().map((i) => i.id)).toEqual([]);
    await settle();
    await p;
    expect(todo.all().map((i) => i.id)).toEqual([rid("b")]);
    expect(done.all().map((i) => i.id)).toEqual([rid("a")]);

    const b = store.get(Issue, rid("b"))!;
    const del = b.delete();
    expect(todo.all().map((i) => i.id)).toEqual([]);
    await settle();
    await del;
    expect(todo.all().map((i) => i.id)).toEqual([]);
    stop();
  });

  test("a field a row lacks shows its initializer after a reject, observed or not", async () => {
    const { store, server, settle, rejectAll, put } = setup();
    await server([put(rid("a"), { status: "todo" })]);
    await store.load(Issue, rid("a"));
    const a = store.get(Issue, rid("a"))!;
    const stop = autorun(() => {
      void a.title;
    });
    a.title = "mine";
    a.note = "n";
    const p = a.save().catch(() => undefined);
    await settle();
    await rejectAll();
    await p;
    // `title` is observed (its signal is reset), `note` is not (read again from the initializer).
    expect({ title: a.title, note: a.note, status: a.status, prio: a.prio }).toEqual({ title: "", note: "", status: "todo", prio: 0 });
    stop();
  });
});

describe("main-thread cache: bounds and updates in parts", () => {
  test("the cache bound waits for the end of an update in parts (no release loop)", async () => {
    // Bug: rows of a result held for the last part were not pinned yet; with a small bound the
    // cache released them, the host re-ran the subscription and sent them again, forever.
    const { store, server, settle, put } = setup({ maxCachedModels: 1, liveUpdateBudgetMs: 0 });
    await server([put(rid("a"), { status: "todo", prio: 1 }), put(rid("b"), { status: "done", prio: 2 })]);
    const todo = store.query(Issue).where("status", "todo");
    const done = store.query(Issue).where("status", "done");
    const byPrio = store.query(Issue).orderBy("prio").limit(1);
    const stop = autorun(() => {
      todo.all();
      done.all();
      byPrio.all();
    });
    await within(settle(), 5_000, "first results");
    await within(server([put("c", { status: "done", prio: 0 }), put(rid("a"), { status: "done", prio: 1 })]), 5_000, "an update in parts");
    expect(todo.all().map((i) => i.id)).toEqual([]);
    expect(done.all().map((i) => i.id).sort()).toEqual([rid("a"), rid("b"), "c"]);
    expect(byPrio.all().map((i) => i.id)).toEqual(["c"]);
    stop();
  });

  test("no part of a commit shows before the rest of it", async () => {
    // Bug (sync seed 2318564686): rows applied part by part, so a list showed one row of a commit
    // next to the other row from before it.
    const { store, server, settle, put } = setup({ liveUpdateBudgetMs: 0 });
    const write = (note: string) => server(Array.from({ length: 300 }, (_, i) => put(rid(`r${i}`), { status: "todo", prio: i, note })));
    await write("old");
    const list = store.query(Issue).where("status", "todo");
    const stop = autorun(() => void list.all());
    await settle();
    const client = store.cache.client;
    const before = client.updates;
    const shown: string[] = [];
    const off = client.onUpdate(() => shown.push([...new Set(list.all().map((i) => i.note))].join(" and ")));
    await write("new");
    expect(client.updates - before).toBeGreaterThan(1);
    expect([...new Set(shown)]).toEqual(["old", "new"]);
    off();
    stop();
  });

  test("an update in parts of a few rows each decodes no row nothing reads", async () => {
    // Each part of a 2,500-row update had fewer than `EAGER_DECODE_ROWS` rows and was decoded in
    // full as it arrived (RFC 0004 section 10.8).
    const { store, server, settle, put } = setup({ liveUpdateBudgetMs: 0 });
    await server(Array.from({ length: 300 }, (_, i) => put(`r${i}`, { title: `t${i}`, status: "todo", prio: i })));
    const list = store.query(Issue).where("status", "todo").orderBy("prio");
    const stop = autorun(() => void list.all());
    await settle();
    const client = store.cache.client;
    const updates = client.updates;
    const decoded = client.rowsDecoded;
    await server(Array.from({ length: 300 }, (_, i) => put(`r${i}`, { title: `t${i}`, status: "todo", prio: i, note: "n" })));
    expect(client.updates - updates).toBeGreaterThan(1);
    expect(client.rowsDecoded - decoded).toBe(0);
    expect(list.all()[250]!.note).toBe("n");
    stop();
  });

  test("rows that come as CRDT deltas are decoded when read, with the delta applied", async () => {
    // A row with a CRDT field comes as a delta against the held row; every such row of a
    // 2,500-row update was decoded as it arrived (RFC 0004 section 10.8).
    const { store, server, settle } = setup({ liveUpdateBudgetMs: 0 });
    const doc = (id: string, fields: Record<string, unknown>): MutationOp => ({ op: "put", model: "Doc", id, fields, syncGroups: [] }) as MutationOp;
    await server(Array.from({ length: 300 }, (_, i) => doc(`d${i}`, { rank: i })));
    // Ops of one writer are told apart by their time.
    const body = (id: string, text: string, ts = 1): MutationOp =>
      ({ op: "crdtUpdate", model: "Doc", id, field: "body", update: new SimpleTextDocImpl().append("srv", text, ts) }) as unknown as MutationOp;
    await server(Array.from({ length: 300 }, (_, i) => body(`d${i}`, `hello ${i}`)));
    const list = store.query(Doc).orderBy("rank");
    const stop = autorun(() => void list.all());
    await settle();
    const client = store.cache.client;
    await new Promise((r) => setTimeout(r, 50));
    // One update: nothing reads the rows, nothing is decoded.
    let decoded = client.rowsDecoded;
    await server(Array.from({ length: 300 }, (_, i) => doc(`d${i}`, { rank: i, memo: "n1" })));
    expect(client.rowsDecoded - decoded).toBe(0);
    // A second one chains a delta on each: the chains are decoded in idle time, not in the update.
    decoded = client.rowsDecoded;
    await server(Array.from({ length: 300 }, (_, i) => doc(`d${i}`, { rank: i, memo: "n2" })));
    const inUpdate = client.rowsDecoded - decoded;
    for (let i = 0; i < 40 && client.rowsDecoded - decoded < 900; i++) await new Promise((r) => setTimeout(r, 10));
    expect(inUpdate).toBeLessThan(300);
    // Each chain held three undecoded rows: the body's update and the two updates.
    expect(client.rowsDecoded - decoded).toBe(900);
    await server(Array.from({ length: 300 }, (_, i) => doc(`d${i}`, { rank: i, memo: "n3" })));
    await server([body("d250", " world", 2)]);
    expect(list.all()[250]!.memo).toBe("n3");
    expect(list.all()[250]!.body.doc.toString()).toBe("hello 250 world");
    expect(list.all()[7]!.body.doc.toString()).toBe("hello 7");
    stop();
  });

  test("an update whose last part is empty still applies the results its earlier parts held", async () => {
    // Bug: the last part re-ran a subscription whose result did not change, so the host had no
    // frame to send and the tab kept the earlier part's results held (`liveUpdateEnd`).
    const { host, server, settle, put } = setup({ liveUpdateBudgetMs: 0 });
    await server([put(rid("a"), { status: "todo", prio: 0 }), put(rid("b"), { status: "todo", prio: 9 })]);
    const t = host.connectClient();
    const s1 = t.subscribe({ spec: { model: "Issue", filter: { type: "eq", field: "status", value: "done" } }, mode: "rows" });
    const s2 = t.subscribe({ spec: { model: "Issue", sort: [{ field: "prio", direction: "asc" }], limit: 1 }, mode: "rows" });
    await until(() => t.result(s1) !== undefined && t.result(s2) !== undefined, "first results");
    expect(t.result(s1)?.ids ?? []).toEqual([]);
    expect(t.result(s2)?.ids).toEqual([rid("a")]);
    // `x` enters s1; s2 re-runs (prio 5 is a candidate) with the same result (`hasNext` was true).
    const before = t.updates;
    await server([put("x", { status: "done", prio: 5 })]);
    await until(() => t.updates > before && !t.midUpdate, "the update");
    expect(t.result(s1)?.ids).toEqual(["x"]);
    expect(t.result(s2)?.ids).toEqual([rid("a")]);
    t.dispose();
  });

  test("rows of one commit show together when the release of one was in flight", async () => {
    // Bug (sync seed 1373118761): a result naming a row came in an update the host took before
    // it processed the tab's release of that row, so the tab dropped the row and the view's items
    // left it out: the view showed part of the commit until the host sent the row again (seed
    // 7700283), or for good, as that comes with no change to the result.
    const { host, store, server, settle, put } = setup();
    await server([put(rid("a"), { status: "todo", prio: 0 })]);
    const list = store.query(Issue).where("status", "todo").orderBy("prio");
    const shown: string[][] = [];
    const stop = autorun(() => void shown.push(list.all().map((i) => i.id)));
    await settle();
    expect(shown.at(-1)).toEqual([rid("a")]);
    // The tab releases `x` (a row it held before); the host takes an update naming `x` (with
    // its row) before the release reaches it: the release message is held back until then.
    const client = store.cache.client as unknown as { send(m: unknown): void };
    const send = client.send.bind(client);
    const held: unknown[] = [];
    client.send = (m) => void held.push(m);
    store.cache.client.release([{ model: "Issue", id: "x" }]);
    client.send = send;
    const before = store.cache.client.updates;
    const applied = server([put("x", { status: "todo", prio: 1 }), put("y", { status: "todo", prio: 2 })]);
    await until(() => store.cache.client.updates > before, "the update naming `x`");
    expect(list.all().map((i) => i.id)).toEqual([rid("a")]);
    for (const m of held) send(m);
    await applied;
    expect(list.all().map((i) => i.id)).toEqual([rid("a"), "x", "y"]);
    expect(shown.filter((ids) => ids.length > 0)).toEqual([[rid("a")], [rid("a"), "x", "y"]]);
    stop();
  });

  test("a tab that reaches a restarted host accepts its epochs from 0", async () => {
    // Bug: the client kept the old host's epoch, so every update of the new host threw.
    const a = setup();
    await a.server([a.put(rid("a"), { status: "todo" })]);
    const t = a.host.connectClient();
    const s = t.subscribe({ spec: { model: "Issue" }, mode: "rows" });
    await until(() => t.result(s) !== undefined, "first result");
    for (let i = 0; i < 5; i++) {
      const n = t.updates;
      await a.server([a.put(`n${i}`, { status: "todo" })]);
      await until(() => t.updates > n, "an update");
    }
    expect(t.epoch).toBeGreaterThan(2);
    const b = setup();
    await b.server([b.put("z", { status: "todo" })]);
    t.rebind(b.host.connect());
    await until(() => t.result(s)?.ids?.[0] === "z", "the new host's result");
    expect(t.result(s)?.ids).toEqual(["z"]);
    t.dispose();
  });
});

describe("InMemorySyncTransport", () => {
  test("a batch committed while the catch-up is fetched is delivered after it, once", async () => {
    // Bug: the live batch overtook the catch-up delta, whose head then covered it; the engine
    // skipped the delta's events at or below its head (a lost write, client.test votes).
    const log: ServerBatch["events"] = [];
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const backend: InMemoryServerBackend = {
      submitMutations: async () => ({ events: [], rejected: [], headSeq: log.length }),
      fetchBootstrap: async () => ({ rows: [], headSeq: 0 }) as unknown as BootstrapResult,
      fetchPartial: async () => ({ rows: [], headSeq: 0 }) as never,
      fetchDelta: async (after) => {
        const events = log.filter((e) => e.seq > after);
        const headSeq = log.length;
        await gate;
        return { events, rejected: [], headSeq };
      },
    };
    const hub = new InMemorySyncHub(backend);
    const t = hub.createTransport();
    const got: number[] = [];
    let connectedAt = -1;
    t.onServerBatch((b) => got.push(...b.events.map((e) => e.seq)));
    t.onConnectionState((s) => {
      if (s === "connected") connectedAt = got.length;
    });
    const ev = (seq: number) => ({ seq, clientEventId: null, op: { op: "delete", model: "Issue", id: `i${seq}` } as never });
    log.push(ev(1));
    const connecting = t.connect({ clientId: "c", userId: "u", syncGroups: [], lastSeq: 0, subscriptions: [] });
    await Promise.resolve();
    log.push(ev(2));
    hub._broadcast({ events: [ev(2)], rejected: [], headSeq: 2 });
    release();
    await connecting;
    expect(got).toEqual([1, 2]);
    // "connected" fires once caught up.
    expect(connectedAt).toBe(2);
  });
});
