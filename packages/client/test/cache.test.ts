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
  Model,
  SyncedStore,
  createInProcessHost,
  field,
  model,
  opToRustJson,
} from "../src/index.ts";

@model({ name: "Issue", loadStrategy: "instant" })
class Issue extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
  @field({ indexed: true }) accessor prio = 0;
  @field() accessor note = "";
}

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

function setup(opts: { maxCachedModels?: number; liveUpdateBudgetMs?: number } = {}) {
  const host = createInProcessHost({
    models: [Issue],
    wasm,
    opfsOptions: { getOpfsRoot: async () => null },
    ...(opts.liveUpdateBudgetMs !== undefined ? { liveUpdateBudgetMs: opts.liveUpdateBudgetMs } : {}),
  });
  const store = new SyncedStore({
    models: [Issue],
    host,
    ...(opts.maxCachedModels !== undefined ? { maxCachedModels: opts.maxCachedModels } : {}),
  });
  let seq = 0;
  const engine = () => host.host.opfsHost!.engine!;
  /** A server batch, applied on the host (as its upstream would), and its live update delivered. */
  const server = async (ops: MutationOp[], rejected: Array<{ clientEventId: string; reason: string }> = []) => {
    if (!host.host.opfsHost) await store.settled();
    const events = ops.map((op) => ({ seq: ++seq, clientEventId: null, op: opToRustJson(op) }));
    const res = await host.host.opfsHost!.handle({ id: 0, type: "applyServerBatch", batchJson: JSON.stringify({ events, rejected, headSeq: seq }) });
    if (!res.ok) throw new Error(res.error);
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
    await server([put("a", { title: "A", status: "todo" }), put("b", { title: "B", status: "todo" }), put("c", { title: "C", status: "done" })]);
    const q = store.query(Issue).where("status", "todo").orderBy("title");
    const seen: Issue[][] = [];
    const stop = autorun(() => {
      seen.push(q.all());
    });
    await settle();
    const first = seen.at(-1)!;
    expect(first.map((i) => i.id)).toEqual(["a", "b"]);
    const runs = seen.length;

    // A row outside the result changes: no new result, no re-run.
    await server([put("c", { title: "C2", status: "done" })]);
    expect(seen.length).toBe(runs);
    expect(q.all()).toBe(first);

    // A field of a row in the result changes: the instance is updated in place, the array kept.
    await server([put("a", { title: "A2", status: "todo" })]);
    expect(q.all()).toBe(first);
    expect(first[0]!.title).toBe("A2");

    // Membership changes: a new array, the same instances.
    await server([put("d", { title: "D", status: "todo" })]);
    const next = q.all();
    expect(next).not.toBe(first);
    expect(next.map((i) => i.id)).toEqual(["a", "b", "d"]);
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

describe("main-thread cache: patch layer (RFC 0004 section 6.5)", () => {
  test("a local edit shows at once, server changes show under it, a reject leaves no trace", async () => {
    const { store, server, settle, rejectAll, put } = setup();
    await server([put("a", { title: "A", status: "todo", prio: 1 })]);
    await store.load(Issue, "a");
    const a = store.get(Issue, "a")!;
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
    await server([{ op: "patch", model: "Issue", id: "a", fields: { prio: 5 } } as MutationOp]);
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
    await server([put("a", { title: "A", status: "todo" }), put("b", { title: "B", status: "todo" })]);
    const todo = store.query(Issue).where("status", "todo").orderBy("title");
    const done = store.query(Issue).where("status", "done");
    const stop = autorun(() => {
      todo.all();
      done.all();
    });
    await settle();
    const a = store.get(Issue, "a")!;
    a.status = "done";
    const p = a.save();
    // The cache evaluates no filter: membership is the host's.
    expect(todo.all().map((i) => i.id)).toEqual(["a", "b"]);
    expect(done.all().map((i) => i.id)).toEqual([]);
    await settle();
    await p;
    expect(todo.all().map((i) => i.id)).toEqual(["b"]);
    expect(done.all().map((i) => i.id)).toEqual(["a"]);

    const b = store.get(Issue, "b")!;
    const del = b.delete();
    expect(todo.all().map((i) => i.id)).toEqual([]);
    await settle();
    await del;
    expect(todo.all().map((i) => i.id)).toEqual([]);
    stop();
  });

  test("a field a row lacks shows its initializer after a reject, observed or not", async () => {
    const { store, server, settle, rejectAll, put } = setup();
    await server([put("a", { status: "todo" })]);
    await store.load(Issue, "a");
    const a = store.get(Issue, "a")!;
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
    await server([put("a", { status: "todo", prio: 1 }), put("b", { status: "done", prio: 2 })]);
    const todo = store.query(Issue).where("status", "todo");
    const done = store.query(Issue).where("status", "done");
    const byPrio = store.query(Issue).orderBy("prio").limit(1);
    const stop = autorun(() => {
      todo.all();
      done.all();
      byPrio.all();
    });
    await within(settle(), 5_000, "first results");
    await within(server([put("c", { status: "done", prio: 0 }), put("a", { status: "done", prio: 1 })]), 5_000, "an update in parts");
    expect(todo.all().map((i) => i.id)).toEqual([]);
    expect(done.all().map((i) => i.id).sort()).toEqual(["a", "b", "c"]);
    expect(byPrio.all().map((i) => i.id)).toEqual(["c"]);
    stop();
  });

  test("an update whose last part is empty still applies the results its earlier parts held", async () => {
    // Bug: the last part re-ran a subscription whose result did not change, so the host had no
    // frame to send and the tab kept the earlier part's results held (`liveUpdateEnd`).
    const { host, server, settle, put } = setup({ liveUpdateBudgetMs: 0 });
    await server([put("a", { status: "todo", prio: 0 }), put("b", { status: "todo", prio: 9 })]);
    const t = host.connectClient();
    const s1 = t.subscribe({ spec: { model: "Issue", filter: { type: "eq", field: "status", value: "done" } }, mode: "rows" });
    const s2 = t.subscribe({ spec: { model: "Issue", sort: [{ field: "prio", direction: "asc" }], limit: 1 }, mode: "rows" });
    await until(() => t.result(s1) !== undefined && t.result(s2) !== undefined, "first results");
    expect(t.result(s1)?.ids ?? []).toEqual([]);
    expect(t.result(s2)?.ids).toEqual(["a"]);
    // `x` enters s1; s2 re-runs (prio 5 is a candidate) with the same result (`hasNext` was true).
    const before = t.updates;
    await server([put("x", { status: "done", prio: 5 })]);
    await until(() => t.updates > before && !t.midUpdate, "the update");
    expect(t.result(s1)?.ids).toEqual(["x"]);
    expect(t.result(s2)?.ids).toEqual(["a"]);
    t.dispose();
  });

  test("a tab that reaches a restarted host accepts its epochs from 0", async () => {
    // Bug: the client kept the old host's epoch, so every update of the new host threw.
    const a = setup();
    await a.server([a.put("a", { status: "todo" })]);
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
