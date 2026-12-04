/**
 * Remote-first views (RFC 0004 section 6.8): a view of a partial slice the host has not loaded
 * is answered by the server (`POST /sync/query`) while the slice loads, then by the replica,
 * without a visible change. Offline, with the slice missing, the view stays pending.
 */
import { describe, expect, test } from "bun:test";
import { autorun } from "@syncbase/reactive";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import { ScriptedServer, memoryOpfs } from "./scripted-server.ts";
import {
  Model,
  SyncedStore,
  buildSchemaDescriptor,
  createInProcessHost,
  field,
  model,
  type MutationOp,
  type PartialLoadRequest,
  type PartialLoadResult,
  type RustWasmModule,
} from "../src/index.ts";

@model({ name: "Team", loadStrategy: "instant" })
class Team extends Model {
  @field() accessor name = "";
}

@model({ name: "Issue", loadStrategy: "partial" })
class Issue extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field() accessor title = "";
  @field({ type: "number", indexed: true }) accessor prio = 0;
}

const schema = buildSchemaDescriptor([Team, Issue]);
const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

const put = (id: string, teamId: string, prio: number, title = `t-${id}`): { op: MutationOp } => ({
  op: { op: "put", model: "Issue", id, fields: { teamId, title, prio }, syncGroups: ["g:1"] } as MutationOp,
});

function setup(rows = 30) {
  const srv = new ScriptedServer(wasm, schema);
  srv.commit([{ op: { op: "put", model: "Team", id: "eng", fields: { name: "Eng" }, syncGroups: ["g:1"] } as MutationOp }]);
  srv.commit(Array.from({ length: rows }, (_, i) => put(`i${String(i).padStart(3, "0")}`, i % 3 === 0 ? "des" : "eng", i % 4)));
  const transport = srv.transport();
  // Slice loads wait for `releasePartials` (a slow `/sync/partial`), so the server's answer comes first.
  let partialsHeld = true;
  const waiting: Array<() => void> = [];
  const fetchPartialBatch = transport.fetchPartialBatch.bind(transport);
  const fetchPartial = transport.fetchPartial.bind(transport);
  const held = () => (partialsHeld ? new Promise<void>((r) => waiting.push(r)) : Promise.resolve());
  transport.fetchPartialBatch = async (reqs: PartialLoadRequest[]): Promise<PartialLoadResult[]> => {
    await held();
    return fetchPartialBatch(reqs);
  };
  transport.fetchPartial = async (req: PartialLoadRequest): Promise<PartialLoadResult> => {
    await held();
    return fetchPartial(req);
  };
  const releasePartials = () => {
    partialsHeld = false;
    for (const r of waiting.splice(0)) r();
  };
  const host = createInProcessHost({
    schema,
    wasm,
    dbName: "remote-first",
    transport,
    opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 },
  });
  const store = new SyncedStore({ models: [Team, Issue], host: { connect: () => host.connect(), dbName: "remote-first", upstream: true }, syncGroups: ["g:1"] });
  return { srv, transport, host, store, releasePartials };
}

/** Every value a view showed, `pending` while it had none. */
function watch(read: () => unknown) {
  const values: unknown[] = [];
  const stop = autorun(() => {
    try {
      values.push(read());
    } catch (err) {
      values.push(err instanceof Promise ? "pending" : `error: ${err instanceof Error ? err.message : String(err)}`);
    }
  });
  return { values, stop };
}

const engView = (store: SyncedStore) => () =>
  store
    .query(Issue)
    .where("teamId", "eng")
    .orderBy("prio")
    .orderBy("id" as never)
    .limit(10)
    .page({ suspend: true })
    .items.map((i) => `${i.id}:${i.prio}:${i.title}`);

describe("remote-first views (RFC 0004 section 6.8)", () => {
  test("a view of a slice not loaded shows the server's answer, then the replica's, unchanged", async () => {
    const { transport, host, store, releasePartials } = setup();
    await store.connect();
    const view = watch(engView(store));
    await host.settled();
    await store.settled();
    // The slice has not come yet: the view shows the server's rows.
    expect(transport.calls.query).toBeGreaterThan(0);
    const remote = view.values.at(-1);
    expect(Array.isArray(remote) && remote.length === 10).toBe(true);
    const engine = host.host.opfsHost!.engine!;
    for (const shown of remote as string[]) expect(engine.getRawConfirmed!("Issue", shown.split(":")[0]!)).toBeUndefined();
    releasePartials();
    await host.settled();
    await store.settled();
    expect(host.host.sync.slices().map((s) => s.keyValue)).toEqual(["eng"]);
    // Local now, and nothing on screen changed: no value after the server's answer differs from it.
    const after = view.values.slice(view.values.indexOf(remote));
    for (const v of after) expect(v).toEqual(remote);
    // The local answer is the replica's own (a fresh read of the replica agrees).
    expect(engView(store)()).toEqual(remote as string[]);
    view.stop();
    store.dispose?.();
    host.host.dispose();
  }, 60_000);

  test("a large slice reaches the engine in parts of a bootstrap chunk, and the view does not change", async () => {
    // A 16,700-row slice went to the engine as one 20 MB frame, copied into WebAssembly memory
    // (which never shrinks) twice (RFC 0004 section 10.8).
    const { host, store, releasePartials } = setup(1500);
    await store.connect();
    const view = watch(engView(store));
    await host.settled();
    await store.settled();
    const engine = host.host.opfsHost!.engine!;
    const parts: number[] = [];
    const begin = engine.beginHydrate!.bind(engine);
    engine.beginHydrate = (rows: Uint8Array, head?: bigint) => {
      parts.push(new DataView(rows.buffer, rows.byteOffset).getUint32(0, true));
      return begin(rows, head);
    };
    const remote = view.values.at(-1);
    releasePartials();
    await host.settled();
    await store.settled();
    // 1,000 rows of team eng: two parts.
    expect(parts).toEqual([512, 488]);
    const ids = Array.from({ length: 1500 }, (_, i) => i).filter((i) => i % 3 !== 0);
    expect(ids.filter((i) => engine.getRawConfirmed!("Issue", `i${String(i).padStart(3, "0")}`) !== undefined).length).toBe(1000);
    for (const v of view.values.slice(view.values.indexOf(remote))) expect(v).toEqual(remote);
    view.stop();
    store.dispose?.();
    host.host.dispose();
  }, 60_000);

  test("a count of a slice not loaded is the server's count, then the replica's", async () => {
    const { host, store, releasePartials } = setup();
    await store.connect();
    const view = watch(() => store.query(Issue).where("teamId", "des").count({ suspend: true }));
    await host.settled();
    await store.settled();
    expect(view.values.at(-1)).toBe(10);
    releasePartials();
    await host.settled();
    await store.settled();
    expect(view.values.filter((v) => v !== "pending")).toEqual(view.values.filter((v) => v !== "pending").map(() => 10));
    view.stop();
    store.dispose?.();
    host.host.dispose();
  }, 60_000);

  test("offline, a view of a slice the replica lacks stays pending (never the replica's part of it)", async () => {
    const { host, store } = setup();
    // Never connected: no server answer and no slice.
    const view = watch(engView(store));
    await host.settled();
    await store.settled();
    expect(view.values.every((v) => v === "pending")).toBe(true);
    view.stop();
    store.dispose?.();
    host.host.dispose();
  }, 60_000);

  test("a server write while the view shows the server's answer reaches it, and survives going local", async () => {
    const { srv, host, store, releasePartials } = setup();
    await store.connect();
    const view = watch(engView(store));
    await host.settled();
    await store.settled();
    const first = view.values.at(-1) as string[];
    // A server write to a row of the answer (the host does not hold the row yet).
    const id = first[0]!.split(":")[0]!;
    srv.commit([{ op: { op: "patch", model: "Issue", id, fields: { title: "edited" }, syncGroups: ["g:1"] } as MutationOp }]);
    await host.settled();
    await store.settled();
    expect((view.values.at(-1) as string[])[0]).toBe(`${id}:${first[0]!.split(":")[1]}:edited`);
    releasePartials();
    await host.settled();
    await store.settled();
    expect((view.values.at(-1) as string[])[0]).toBe(`${id}:${first[0]!.split(":")[1]}:edited`);
    // From the server's answer on, the view showed the old row, then only the edited one.
    const shown = view.values.filter((v) => v !== "pending").map((v) => (v as string[])[0]);
    const firstEdited = shown.findIndex((s) => s!.endsWith(":edited"));
    expect(firstEdited).toBeGreaterThan(-1);
    for (const s of shown.slice(firstEdited)) expect(s!.endsWith(":edited")).toBe(true);
    view.stop();
    store.dispose?.();
    host.host.dispose();
  }, 60_000);

  test("a local write while the view shows the server's answer shows at once and stays", async () => {
    const { host, store, releasePartials } = setup();
    await store.connect();
    const view = watch(engView(store));
    await host.settled();
    await store.settled();
    const first = view.values.at(-1) as string[];
    const [id, prio] = first[0]!.split(":") as [string, string];
    const it = store.query(Issue).where("teamId", "eng").orderBy("prio").orderBy("id" as never).limit(10).page().items[0]!;
    it.title = "mine";
    void it.save();
    await host.settled();
    await store.settled();
    expect((view.values.at(-1) as string[])[0]).toBe(`${id}:${prio}:mine`);
    releasePartials();
    await host.settled();
    await store.settled();
    expect((view.values.at(-1) as string[])[0]).toBe(`${id}:${prio}:mine`);
    view.stop();
    store.dispose?.();
    host.host.dispose();
  }, 60_000);

  test("a slice that loads before the server answers: the view shows the replica's answer only", async () => {
    const { transport, host, store, releasePartials } = setup();
    transport.holdQueries = true;
    await store.connect();
    const view = watch(engView(store));
    await host.settled();
    releasePartials();
    await host.settled();
    await store.settled();
    // The answer that comes late is dropped: the replica answered.
    transport.releaseQueries();
    await host.settled();
    await store.settled();
    const shown = view.values.filter((v) => v !== "pending");
    expect(new Set(shown.map((v) => JSON.stringify(v))).size).toBe(1);
    expect(shown.at(-1)).toEqual(engView(store)());
    view.stop();
    store.dispose?.();
    host.host.dispose();
  }, 60_000);

  test("a tab's cache entries of a loaded slice going away leave the slice in the replica: the next visit is local, with no fetch", async () => {
    const { transport, host, store, releasePartials } = setup();
    releasePartials();
    await store.connect();
    // The app loads the team's slice (a `where` collection, as `trackSlice` / `preload` do).
    await store.where(Issue, "teamId", "eng").load();
    const first = watch(engView(store));
    await host.settled();
    await store.settled();
    expect(host.host.sync.slices().map((s) => s.keyValue)).toEqual(["eng"]);
    const shown = first.values.at(-1);
    first.stop();
    // Retention ran out (or memory pressure): every unwatched entry of the tab goes.
    const cache = (store as unknown as { _cache: { entries(): unknown[]; drop(e: unknown): void } })._cache;
    // One at a time, as their timers run out, the view's own entry first.
    for (const e of cache.entries().reverse()) {
      cache.drop(e);
      await host.settled();
      await store.settled();
    }
    expect(cache.entries()).toHaveLength(0);
    await host.settled();
    await store.settled();
    // The replica keeps the slice and its rows (RFC 0004 section 9): only an explicit request
    // (dehydrateSlice, a collection's dehydrateAfterMs, a group shrink) unloads it.
    expect(host.host.sync.slices().map((s) => s.keyValue)).toEqual(["eng"]);
    const engine = host.host.opfsHost!.engine!;
    for (const v of shown as string[]) expect(engine.getRawConfirmed!("Issue", v.split(":")[0]!)).toBeDefined();
    const partials = transport.calls.partial;
    const queries = transport.calls.query;
    const again = watch(engView(store));
    await host.settled();
    await store.settled();
    expect(again.values.at(-1)).toEqual(shown);
    expect(transport.calls.partial).toBe(partials);
    expect(transport.calls.query).toBe(queries);
    again.stop();
    store.dispose?.();
    host.host.dispose();
  }, 60_000);
});
