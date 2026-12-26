/**
 * Views of partial models (RFC 0004 section 6.8, "windows"): a query never makes the host
 * download its slice. The server answers the query, the rows it names join the replica, and
 * the engine runs the query over the part of the slice the replica holds, with what only the
 * server knows (count, total, more rows) from the answer. The view follows the tab's writes at
 * once and other clients' through the server; answered once, it shows again offline.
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
  decodeRow,
  DEFAULT_PAGE_SIZE,
  field,
  model,
  modelSubscriptionHash,
  subscriptionHash,
  type MutationOp,
  type OpfsWorkerHostOptions,
  type SyncTransport,
  type RustWasmModule,
} from "../src/index.ts";
import { createMultiTabEnv } from "./multi-tab-env.ts";
import { modelSlice } from "../src/host-sync.ts";
import { rid } from "./rid.ts";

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

function setup(rows = 30, opfs = memoryOpfs(), opfsOptions: OpfsWorkerHostOptions = {}) {
  const srv = new ScriptedServer(wasm, schema);
  srv.commit([{ op: { op: "put", model: "Team", id: "eng", fields: { name: "Eng" }, syncGroups: ["g:1"] } as MutationOp }]);
  srv.commit(Array.from({ length: rows }, (_, i) => put(rid(`i${String(i).padStart(3, "0")}`), i % 3 === 0 ? "des" : "eng", i % 4)));
  return { srv, opfs, ...open(srv, opfs, opfsOptions) };
}

/** A host on `opfs` (a new session of the app when the replica was saved there) and its tab. */
function open(srv: ScriptedServer, opfs: ReturnType<typeof memoryOpfs>, opfsOptions: OpfsWorkerHostOptions = {}, syncGroups = ["g:1"]) {
  const transport = srv.transport();
  const host = createInProcessHost({
    schema,
    wasm,
    dbName: "remote-first",
    transport,
    retryBaseDelayMs: 15,
    opfsOptions: { getOpfsRoot: async () => opfs, idleFlushMs: 0, ...opfsOptions },
  });
  const store = new SyncedStore({ userId: "u", models: [Team, Issue], host: { connect: () => host.connect(), dbName: "remote-first", upstream: true }, syncGroups });
  const quiet = async () => {
    for (let i = 0; i < 3; i++) {
      await host.settled();
      await store.settled();
    }
  };
  /** Rows of the model the replica holds (complete ones). */
  const held = (teamId?: string) =>
    srv
      .rowIds("Issue")
      .filter((id) => {
        const raw = host.host.opfsHost!.engine!.getRawConfirmed!("Issue", id);
        return raw !== undefined;
      })
      .filter((id) => teamId === undefined || srv.field("Issue", id, "teamId") === teamId);
  const close = () => {
    store.dispose?.();
    host.host.dispose();
  };
  return { transport, host, store, quiet, held, close };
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

const engPage = (store: SyncedStore) => store.query(Issue).where("teamId", "eng").orderBy("prio").orderBy("id" as never).limit(10).withTotal();
/** What the server would answer the view's query now. */
const serverEng = (srv: ScriptedServer, limit = 10) =>
  srv
    .rowIds("Issue")
    .filter((id) => srv.field("Issue", id, "teamId") === "eng")
    .map((id) => ({ id, prio: srv.field("Issue", id, "prio") as number, title: srv.field("Issue", id, "title") as string }))
    .sort((a, b) => a.prio - b.prio || (a.id < b.id ? -1 : 1))
    .slice(0, limit)
    .map((r) => `${r.id}:${r.prio}:${r.title}`);
/** Rows a page asks for after its own, for when some leave (`SPARE_ROWS` in the host). */
const SPARE = 5;
const shown = (view: { values: unknown[] }) => view.values.filter((v) => v !== "pending") as string[][];

describe("views of partial models never download their slice (RFC 0004 section 6.8)", () => {
  const slice = { model: "Issue", indexName: "teamId", keyValue: "eng" };
  const params = { clientId: "c", userId: "u", schemaVersion: 1, syncGroups: ["g:1"] };

  test("a list loads although its last tab leaves meanwhile", async () => {
    const { host, transport, held, close } = setup(3);
    const sync = host.host.sync;
    await sync.connect("tab", params);
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const fetch = transport.fetchPartial.bind(transport);
    transport.fetchPartial = async req => {
      const result = await fetch(req);
      started.resolve();
      await release.promise;
      return result;
    };
    const load = sync.loadPartial([slice]);
    await started.promise;
    sync.detach("tab");
    release.resolve();
    await load;
    expect(held()).toHaveLength(2);
    expect(sync.sliceLoaded(host.host.opfsHost!, slice)).toBeTrue();
    close();
  });

  test("closing a list frees this tab's memory only: its rows stay on every other screen, and it opens again without a fetch", async () => {
    const { srv, transport, host, store, quiet, held, close } = setup(12);
    await store.connect();
    const other = new SyncedStore({ userId: "u", models: [Team, Issue], host: { connect: () => host.connect(), dbName: "remote-first", upstream: true }, syncGroups: ["g:1"] });
    await other.connect();
    const list = store.where(Issue, "teamId", "eng", { pageSize: 50 });
    const stop = autorun(() => void list.current);
    await list.load();
    await quiet();
    const rows = serverEng(srv, 50).map((r) => r.split(":")[0]!);
    const [one] = rows;
    // On screen: one row by id, and a list by another field, here and in a second tab.
    const byId = watch(() => store.get(Issue, one!)?.title);
    const views = [store, other].map((st) => watch(() => st.query(Issue).where("prio", 1).page({ suspend: true }).items.map((i) => i.id).sort()));
    const byIdThere = watch(() => other.getSuspense(Issue, one!)?.title);
    await quiet();
    await other.settled();
    const before = [byId, byIdThere, ...views].map((v) => v.values.at(-1));
    const fetched = { ...transport.calls };
    store.createOverlay("draft");
    await store.applyLocalToOverlay("draft", { op: "patch", model: "Issue", id: one!, fields: { title: "drafted" } });
    stop();
    expect(store.dehydrateSlice(list)).toBeGreaterThan(0);
    await quiet();
    await other.settled();
    expect(list.isHydrated).toBeFalse();
    expect(held("eng").sort()).toEqual(rows.sort());
    expect([byId, byIdThere, ...views].map((v) => v.values.at(-1))).toEqual(before);
    for (const v of [byId, byIdThere, ...views]) v.stop();
    expect((await list.load()).map((i) => i.id).sort()).toEqual(rows);
    expect({ ...transport.calls }).toEqual(fetched);
    await store.promoteOverlay("draft");
    await quiet();
    srv.process(() => "commit");
    expect(srv.field("Issue", one!, "title")).toBe("drafted");
    other.dispose();
    close();
  });

  test.each(["the app starts", "a tab comes from the host before", "another build hands over"])("only an app start drops the lists and rows used longest ago (%s)", async (how) => {
    const opfs = memoryOpfs();
    const srv = new ScriptedServer(wasm, schema);
    const list = (i: number) => ({ model: "Issue", indexName: "teamId", keyValue: `l${i}` });
    const byId = (id: string) => ({ model: "Issue", indexName: "id", keyValue: id });
    // Past the limit of 1,000 rows only where some go. Most of them name no row.
    const ids = Array.from({ length: how === "the app starts" ? 1_002 : 4 }, (_, i) => rid(`x${i}`));
    srv.commit([
      ...[0, 1, 2, 3, 4, 201].map((i) => put(rid(`in-l${i}`), `l${i}`, 0)),
      put(rid("shared"), "l1", 3), put(rid("edited"), "l2", 0),
      ...[0, 1, 2, ids.length - 1].map((i) => put(ids[i]!, "none", 0)),
    ]);
    const locks = createMultiTabEnv();
    const lock = () => ({ databaseLock: { ...locks, ackMs: 30 }, onDatabaseTakeover: () => first.host.host.opfsHost!.flushL0().then(() => {}) });
    const first = open(srv, opfs, lock());
    await first.store.connect();
    const sync = first.host.host.sync;
    await sync.loadPartial([...Array.from({ length: 202 }, (_, i) => list(i)), ...ids.map(byId)]);
    // Used after all the others.
    await sync.loadPartial([{ model: "Issue", indexName: "prio", keyValue: "3" }, list(0)]);
    first.store.disconnect();
    for (const id of [rid("edited"), ids[0]!]) {
      const row = (await first.store.load(Issue, id))!;
      row.title = "waits";
      await row.save();
    }
    await first.quiet();
    if (how === "the app starts") {
      await first.store.flushPersistence();
      first.close();
    }
    const next = open(srv, opfs, how === "another build hands over" ? lock() : {});
    if (how === "a tab comes from the host before") {
      await first.store.flushPersistence();
      first.host.host.dispose();
      first.store._rebindHost(next.host.connect());
      await first.store.settled();
    }
    await next.store.restoreLocal();
    const all = [...srv.rowIds("Issue")].sort();
    const gone = how === "the app starts" ? [rid("in-l1"), rid("in-l2"), rid("in-l3"), ids[1]!] : [];
    expect(all.filter((id) => !next.held().includes(id))).toEqual(gone.sort());
    expect(next.host.host.sync.slices()).toHaveLength(gone.length ? 200 + 1_000 + 2 : 203 + ids.length + 1);
    // The waiting writes go out, and what stayed is followed.
    await next.store.connect();
    await next.quiet();
    srv.process(() => "commit");
    expect([rid("edited"), ids[0]!].map((id) => srv.field("Issue", id, "title"))).toEqual(["waits", "waits"]);
    next.close();
    if (how !== "the app starts") first.close();
  });

  test("a composite slice fetches a row a patch moves in", async () => {
    const composite = structuredClone(schema);
    composite.models.Issue!.indexes = [{ name: "teamPrio", fields: ["teamId", "prio"] }];
    const srv = new ScriptedServer(wasm, composite);
    srv.commit([put("enters", "des", 1)]);
    const { host } = createInProcessHost({ schema: composite, wasm, dbName: "composite", transport: srv.transport(),
      opfsOptions: { getOpfsRoot: async () => memoryOpfs(), idleFlushMs: 0 } });
    await host.sync.connect("tab", params);
    await host.sync.loadPartial([{ model: "Issue", indexName: "teamPrio", keyValue: "eng\x1f1" }]);
    const title = (id: string) => {
      const row = host.opfsHost!.engine!.get("Issue", id);
      return row && (decodeRow(row).fields.title as { value: unknown }).value;
    };
    expect(title("enters")).toBeUndefined();
    srv.commit([{ op: { op: "patch", model: "Issue", id: "enters", fields: { teamId: "eng" } } as MutationOp }]);
    await host.sync.idle();
    expect(title("enters")).toBe("t-enters");
    host.dispose();
  });

  test("a failed first load never gates socket reconnect", async () => {
    const { store, transport, close } = setup(0);
    await store.connect();
    let attempts = 0;
    transport.fetchPartial = async () => { attempts++; throw Error("unavailable"); };
    await expect(store.load(Issue, "x")).rejects.toThrow("unavailable");
    store.disconnect();
    await store.connect();
    expect(transport.calls.connect).toBe(2);
    expect(attempts).toBe(1);
    close();
  });

  test.each(["load", "rebootstrap"])("a row a patch moves into a slice while it is being fetched is in it (%s)", async (how) => {
    const { srv, host, transport, close } = setup(0);
    srv.commit([put("enters", "des", 1), put("in", "eng", 1)]);
    const sync = host.host.sync;
    await sync.connect("tab", params);
    if (how === "rebootstrap") await sync.loadPartial([slice]);
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const fetch = transport.fetchPartial.bind(transport);
    transport.fetchPartial = async req => {
      const result = await fetch(req);
      if (req.indexName === "teamId") {
        started.resolve();
        await release.promise;
      }
      return result;
    };
    const load = how === "load" ? sync.loadPartial([slice]) : sync.rebootstrapNow();
    await started.promise;
    srv.commit([{ op: { op: "patch", model: "Issue", id: "enters", fields: { teamId: "eng" } } as MutationOp }]);
    if (how === "load") await sync.idle();
    release.resolve();
    await load;
    await sync.idle();
    expect(sync.sliceLoaded(host.host.opfsHost!, slice)).toBeTrue();
    const row = host.host.opfsHost!.engine!.get("Issue", "enters");
    expect(row && (decodeRow(row).fields.title as { value: unknown }).value).toBe("t-enters");
    close();
  });

  test("a list answer goes in without the row the server took away meanwhile", async () => {
    const { srv, host, transport, held, close } = setup(0);
    const sync = host.host.sync;
    srv.commit([put("x", "eng", 1)]);
    await sync.connect("tab", params);
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const fetch = transport.fetchPartial.bind(transport);
    transport.fetchPartial = async req => {
      const result = await fetch(req);
      started.resolve();
      await release.promise;
      return result;
    };
    const load = sync.loadPartial([slice]);
    await started.promise;
    srv.commit([{ op: { op: "patch", model: "Issue", id: "x", fields: {}, syncGroups: ["other"] } }]);
    await sync.idle();
    release.resolve();
    await load;
    expect(transport.calls.partial).toBe(1);
    expect(held()).toEqual([]);
    expect(sync.sliceLoaded(host.host.opfsHost!, slice)).toBeTrue();
    close();
  });

  test("rows the app evicts stay out of a read that is on its way", async () => {
    const { srv, store, transport, held, close } = setup(0);
    srv.commit([put("x", "eng", 1)]);
    await store.connect();
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const fetch = transport.fetchPartial.bind(transport);
    transport.fetchPartial = async req => {
      const result = await fetch(req);
      started.resolve();
      await release.promise;
      return result;
    };
    const load = store.load(Issue, "x");
    await started.promise;
    // The app knows of the lost access before the server's own event arrives.
    transport.holding = true;
    srv.commit([{ op: { op: "patch", model: "Issue", id: "x", fields: {}, syncGroups: ["other"] } }]);
    expect(await store.evictRows([{ model: "Issue", id: "x" }], srv.seq)).toBe(0);
    release.resolve();
    expect(await load).toBeUndefined();
    expect(held()).toEqual([]);
    close();
  });

  test.each(["query", "reconnect"])("a list loaded while a catch-up for a %s is on its way misses no change of its rows", async (why) => {
    const { srv, host, transport, store, quiet, close } = setup(0);
    srv.commit([put(rid("n"), "des", 1, "old")]);
    // Its hello names no head, so nothing says how far a catch-up must go.
    srv.headless = true;
    await store.connect();
    await quiet();
    // Of a list nobody follows: the client does not hear of it, and its cursor stays behind.
    srv.commit([put(rid("q"), "ops", 1)]);
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const fetch = transport.fetchDelta.bind(transport);
    let held = true;
    transport.fetchDelta = async (...args) => {
      if (held) { held = false; started.resolve(); await release.promise; }
      return fetch(...args);
    };
    let view = { stop() {} };
    if (why === "query") view = watch(() => store.query(Issue).where("teamId", "ops").orderBy("prio").limit(5).all());
    else { transport.drop(); transport.restore(); }
    await started.promise;
    const load = host.host.sync.loadPartial([{ model: "Issue", indexName: "teamId", keyValue: "des" }]);
    await Bun.sleep(5);
    srv.commit([{ op: { op: "patch", model: "Issue", id: rid("n"), fields: { title: "new" } } as MutationOp }]);
    release.resolve();
    await load;
    for (let i = 0; i < 200 && !transport.connected; i++) await Bun.sleep(1);
    await quiet();
    expect((decodeRow(host.host.opfsHost!.engine!.get("Issue", rid("n"))!).fields.title as { value: unknown }).value).toBe("new");
    view.stop();
    close();
  });

  test("a load after the user lost a group waits for the connection being made, and offline says to connect", async () => {
    const srv = new ScriptedServer(wasm, schema, [], { access: ["g:1", "g:2"] });
    srv.commit([put(rid("x"), "eng", 1)]);
    const { host, transport, quiet, close, store } = open(srv, memoryOpfs(), {}, ["g:1", "g:2"]);
    await store.connect();
    await quiet();
    store.disconnect();
    await quiet();
    srv.access!.delete("g:2");
    const load = () => [store.load(Issue, rid("x")).then(Boolean, String), host.host.sync.loadPartial([slice]).then(() => true, String)];
    for (const answer of await Promise.all(load())) expect(answer).toContain("connect to load these rows");
    const connect = transport.connect.bind(transport), release = Promise.withResolvers<void>();
    transport.connect = async (p) => { await release.promise; return connect(p); };
    const online = store.connect();
    await Bun.sleep(5);
    const loads = load();
    await Bun.sleep(5);
    release.resolve();
    await online;
    expect(await Promise.all(loads)).toEqual([true, true]);
    close();
  });

  test("a replacement that cannot fetch the kept slices changes nothing", async () => {
    const { host, transport, held, close } = setup(3);
    const sync = host.host.sync;
    await sync.connect("tab", params);
    await sync.loadPartial([slice]);
    const fetch = transport.fetchPartial.bind(transport);
    transport.fetchPartial = async () => { throw Error("interrupted"); };
    await expect(sync.rebootstrapNow()).rejects.toThrow("interrupted");
    expect(held().sort()).toEqual([rid("i001"), rid("i002")]);
    transport.fetchPartial = fetch;
    await sync.rebootstrapNow();
    expect(sync.sliceLoaded(host.host.opfsHost!, slice)).toBeTrue();
    expect(held().sort()).toEqual([rid("i001"), rid("i002")]);
    close();
  });

  test("a rebootstrap shows its snapshot and the lists read after it as of one moment, with a commit in between", async () => {
    const { srv, transport, host, store, quiet, close } = setup(0);
    const both = (v: string) => srv.commit([{ op: { op: "patch", model: "Team", id: "eng", fields: { name: v } } as MutationOp }, put(rid("i"), "eng", 1, v)]);
    both("one");
    await store.connect();
    await host.host.sync.loadPartial([slice]);
    const view = watch(() => [store.query(Team).page({ suspend: true }).items[0]?.name, store.query(Issue).where("teamId", "eng").page({ suspend: true }).items[0]?.title]);
    await quiet();
    const fetch = transport.fetchBootstrap.bind(transport);
    transport.fetchBootstrap = async (groups) => {
      const boot = await fetch(groups);
      both("three");
      return boot;
    };
    transport.drop();
    both("two");
    srv.trimmedBelow = srv.seq;
    transport.restore();
    await quiet();
    expect(shown(view).filter(([a, b]) => a && b)).toEqual([["one", "one"], ["three", "three"]]);
    view.stop();
    close();
  });

  test("a row followed because this tab wrote it is still there, and still followed, after a rebootstrap", async () => {
    const { srv, host, store, quiet, held, close } = setup(0);
    await store.connect();
    await store.create(Issue, { teamId: "ops", title: "mine" }, { id: rid("mine"), syncGroups: ["g:1"] } as never).save();
    srv.process();
    await quiet();
    expect(store.pendingCount).toBe(0);
    expect(held()).toEqual([rid("mine")]);
    await host.host.sync.rebootstrapNow();
    expect(held()).toEqual([rid("mine")]);
    srv.commit([{ op: { op: "patch", model: "Issue", id: rid("mine"), fields: { title: "theirs" } } as MutationOp }]);
    await quiet();
    const row = decodeRow(host.host.opfsHost!.engine!.getRawConfirmed!("Issue", rid("mine"))!);
    expect((row.fields.title as { value: unknown }).value).toBe("theirs");
    close();
  });

  test("a rebootstrap brings a row a waiting write moves into a list, which the replica lacked, with the list", async () => {
    // Bug (`sync loop, regression seed 631403699`): the row came after the replica was replaced,
    // so the list went empty in between.
    const { srv, transport, host, store, quiet, close } = setup(0);
    const one = rid("one"), two = rid("two");
    srv.commit([put(one, "solo", 1), put(two, "ops", 2)]);
    await store.connect();
    await host.host.sync.loadPartial([{ model: "Issue", indexName: "teamId", keyValue: "solo" }]);
    const view = watch(() => store.query(Issue).where("teamId", "solo").page({ suspend: true }).items.map((i) => i.id));
    await quiet();
    transport.drop();
    store.cache!.client.mutate({ op: "patch", model: "Issue", id: two, fields: { teamId: "solo" } });
    await quiet();
    srv.commit([{ op: { op: "patch", model: "Issue", id: one, fields: { teamId: "ops" } } as MutationOp }]);
    srv.trimmedBelow = srv.seq;
    transport.restore();
    await quiet();
    expect(shown(view)).toEqual([[one], [two]]);
    view.stop();
    close();
  });

  test("a failed point read leaves the cursor behind and repair completes the entering row", async () => {
    const { srv, host, transport, close } = setup(0);
    srv.commit([put("x", "des", 1)]);
    const sync = host.host.sync;
    const upstream: SyncTransport = transport;
    let repair!: NonNullable<Parameters<SyncTransport["connect"]>[0]["repair"]>;
    upstream.connect = async p => { repair = p.repair!; };
    await sync.connect("tab", params);
    await sync.loadPartial([slice]);
    // The host follows the model, so the event comes as it was written, without the rest of the row.
    await sync.trackWindow(modelSlice("Issue"));
    const before = srv.seq;
    srv.commit([{ op: { op: "patch", model: "Issue", id: "x", fields: { teamId: "eng" } } }]);
    const fetch = transport.fetchPartial.bind(transport);
    transport.fetchPartial = async () => { throw Error("offline"); };
    await expect(repair(params.syncGroups, { headSeq: srv.seq })).rejects.toThrow("offline");
    const replica = host.host.opfsHost!;
    expect(replica.workspaceCursor).toBe(before);
    transport.fetchPartial = fetch;
    await repair(params.syncGroups, { headSeq: srv.seq });
    expect(replica.workspaceCursor).toBe(srv.seq);
    expect(replica.engine!.get("Issue", "x")).toBeDefined();
    close();
  });

  test("a partial response from before a shrink is refetched before the slice is marked loaded", async () => {
    const { srv, host, transport, held, close } = setup(0);
    srv.commit([{ op: { op: "put", model: "Issue", id: "b", fields: { teamId: "eng" }, syncGroups: ["B"] } }]);
    const sync = host.host.sync;
    await sync.connect("tab", { clientId: "c", userId: "u", syncGroups: ["A", "B"], schemaVersion: 1 });
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const requests: string[][] = [];
    transport.fetchPartial = async req => {
      requests.push(req.syncGroups as string[]);
      const page = srv.partial(req);
      started.resolve();
      await release.promise;
      return page;
    };
    const slice = { model: "Issue", indexName: "teamId", keyValue: "eng" };
    const load = sync.loadPartial([slice]);
    await started.promise;
    await sync.setSyncGroups("tab", ["A"]);
    expect(sync.sliceLoaded(host.host.opfsHost!, slice)).toBeFalse();
    release.resolve();
    await load;
    expect(requests).toEqual([["A", "B"], ["A"]]);
    expect(held()).toEqual([]);
    expect(sync.sliceLoaded(host.host.opfsHost!, slice)).toBeTrue();
    close();
  });

  test.each(["shrink", "eviction"])("a stale window answer cannot rehydrate a revoked row or publish its page after %s", async reason => {
    const { transport, store, held, quiet, close, srv, host } = setup(3);
    await store.connect();
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const query = transport.remoteQuery.bind(transport);
    transport.remoteQuery = async (...args) => {
      const page = await query(...args);
      started.resolve();
      await release.promise;
      return page;
    };
    const view = watch(engView(store));
    await started.promise;
    if (reason === "shrink") await store.setSyncGroups(["other"]);
    else {
      srv.commit(srv.rowIds("Issue").map(id => ({ op: { op: "patch", model: "Issue", id, fields: {}, syncGroups: ["other"] } })));
      await host.host.sync.idle();
    }
    release.resolve();
    await quiet();
    expect(transport.calls.query).toBeGreaterThan(1);
    expect(held()).toBeEmpty();
    expect(shown(view).at(-1)).toEqual([]);
    expect(shown(view).flat()).toBeEmpty();
    view.stop();
    close();
  });

  test("a view shows the server's answer; the replica holds the rows it names, not the slice", async () => {
    const { srv, transport, host, store, quiet, held, close } = setup();
    let subscribed: number[] = [];
    (transport as { updateSubscriptions(hashes: number[]): Promise<void> }).updateSubscriptions = async (hashes) => void (transport.subscriptions = subscribed = hashes);
    await store.connect();
    const view = watch(engView(store));
    await quiet();
    expect(shown(view)).toEqual([serverEng(srv)]);
    // The host follows the slice's changes (the server sends it the slice's events).
    expect(subscribed).toContain(subscriptionHash("Issue", "teamId", "eng"));
    const page = watch(() => {
      const p = engPage(store).page({ suspend: true });
      return `${p.total}:${p.hasNext}:${p.nextCursor?.lastId}`;
    });
    await quiet();
    expect(page.values.at(-1)).toBe(`20:true:${serverEng(srv).at(-1)!.split(":")[0]}`);
    page.stop();
    // No slice was fetched; the replica has the page's 10 rows of the team's 20, and the spare ones.
    expect(transport.calls.partial).toBe(0);
    expect(held("eng").sort()).toEqual(serverEng(srv, 10 + SPARE).map((s) => s.split(":")[0]!).sort());
    expect(host.host.sync.slices()).toEqual([]);
    view.stop();
    close();
  }, 60_000);

  test("a count is the server's, and no row is fetched for it", async () => {
    const { transport, store, quiet, held, close } = setup();
    await store.connect();
    const view = watch(() => store.query(Issue).where("teamId", "des").count({ suspend: true }));
    await quiet();
    expect(view.values.filter((v) => v !== "pending")).toEqual([10]);
    expect(transport.calls.partial).toBe(0);
    expect(held()).toEqual([]);
    view.stop();
    close();
  }, 60_000);

  test("offline, a view never answered stays pending (never the replica's part of the slice)", async () => {
    const { store, quiet, close } = setup();
    // Never connected: no server answer.
    const view = watch(engView(store));
    await quiet();
    expect(view.values.every((v) => v === "pending")).toBe(true);
    view.stop();
    close();
  }, 60_000);

  test("regression: a view whose request failed is asked again (it stayed pending until a reload)", async () => {
    const { store, transport, quiet, close } = setup();
    // The server restarts: its first answer is an error, as a 502 is to the transport.
    const remoteQuery = transport.remoteQuery.bind(transport);
    let failures = 1;
    transport.remoteQuery = async (...args) => {
      if (failures-- > 0) throw new Error("Remote query failed (502)");
      return remoteQuery(...args);
    };
    await store.connect();
    const q = store.query(Issue).where("teamId", "eng").orderBy("prio").limit(5);
    q.all();
    await quiet();
    expect(store.queryStatus(q)).toBe("pending");
    // No change and no reconnect: the host asks again by itself.
    for (let i = 0; i < 100 && store.queryStatus(q) === "pending"; i++) {
      await new Promise((r) => setTimeout(r, 20));
      await quiet();
    }
    expect(store.queryStatus(q)).toBe("ready");
    expect(q.all()).toHaveLength(5);
    close();
  });

  test("another client's changes reach the view: a field of a shown row, a row entering, a row leaving", async () => {
    const { srv, transport, store, quiet, close } = setup();
    await store.connect();
    const view = watch(engView(store));
    const count = watch(() => store.query(Issue).where("teamId", "eng").count({ suspend: true }));
    await quiet();
    const first = serverEng(srv);
    const id = first[0]!.split(":")[0]!;
    // A field the query neither filters nor sorts by: the row changes, the server is not asked.
    const asked = transport.calls.query;
    srv.commit([{ op: { op: "patch", model: "Issue", id, fields: { title: "edited" }, syncGroups: ["g:1"] } as MutationOp }]);
    await quiet();
    expect(shown(view).at(-1)![0]).toBe(`${id}:0:edited`);
    expect(transport.calls.query).toBe(asked);
    // A row the replica never held moves to the top of the page; one of the page leaves the team.
    const hidden = srv.rowIds("Issue").find((x) => srv.field("Issue", x, "teamId") === "eng" && !first.some((f) => f.startsWith(`${x}:`)))!;
    srv.commit([{ op: { op: "patch", model: "Issue", id: hidden, fields: { prio: -1 }, syncGroups: ["g:1"] } as MutationOp }]);
    srv.commit([{ op: { op: "patch", model: "Issue", id, fields: { teamId: "des" }, syncGroups: ["g:1"] } as MutationOp }]);
    await quiet();
    expect(shown(view).at(-1)).toEqual(serverEng(srv));
    expect(shown(view).at(-1)![0]).toBe(`${hidden}:-1:t-${hidden}`);
    expect(count.values.at(-1)).toBe(19);
    expect(transport.calls.query).toBeGreaterThan(asked);
    expect(transport.calls.partial).toBe(0);
    view.stop();
    count.stop();
    close();
  }, 60_000);

  test("a page keeps its rows until the server sends the ones that follow, but for a row this tab deletes", async () => {
    const { srv, transport, store, quiet, close } = setup();
    await store.connect();
    const view = watch(engView(store));
    await quiet();
    const [mine, ...rows] = shown(view)[0]!.map((r) => r.split(":")[0]!);
    const gone = (ids: string[]) => srv.commit(ids.map((id) => ({ op: { op: "delete", model: "Issue", id } })));
    // This tab's own delete shows at once, and the next row moves up with it.
    transport.holdQueries = true;
    await store.get(Issue, mine!)!.delete();
    await quiet();
    expect(shown(view).at(-1)).toEqual(serverEng(srv, 11).slice(1));
    const from = shown(view).length - 1;
    // A slow server: another client deletes one row, then more than the page has spare rows for.
    for (const ids of [rows.slice(0, 1), rows.slice(1, 7)]) {
      transport.holdQueries = true;
      gone(ids);
      await quiet();
      transport.releaseQueries();
      await quiet();
    }
    srv.process(() => "commit");
    await quiet();
    expect(shown(view).slice(from).filter((v) => v.length !== 10)).toEqual([]);
    expect(shown(view).at(-1)).toEqual(serverEng(srv));
    view.stop();
    close();
  });

  test.each(["online", "offline"])("a new host shows nothing older than what the tab shows (%s)", async (how) => {
    // The host before this one goes without saving its last rows.
    const first = setup();
    await first.store.connect();
    await first.store.where(Issue, "teamId", "other").load();
    await first.host.host.opfsHost!.flushL0();
    const views = [
      watch(engView(first.store)),
      watch(() => first.store.where(Issue, "teamId", "des").current.map((i) => i.id)),
      watch(() => first.store.query(Issue).orderBy("prio").limit(4).page({ suspend: true }).items.map((i) => i.id)),
      watch(() => first.store.where(Issue, "teamId", "other").current.map((i) => i.id)),
    ];
    await first.quiet();
    // An edit the server has not taken, which moves a row into a list the replica holds whole.
    const edited = first.store.where(Issue, "teamId", "des").current[0]!;
    edited.teamId = "other";
    await edited.save();
    await first.quiet();
    expect(views[3]!.values.at(-1)).toEqual([edited.id]);
    if (how === "offline") first.store.disconnect();
    const before = views.map((v) => v.values.length);
    first.host.host.dispose();
    const next = open(first.srv, first.opfs);
    first.store._rebindHost(next.host.connect());
    for (let i = 0; i < 3; i++) {
      await next.quiet();
      await first.store.settled();
    }
    for (const [i, v] of views.entries()) for (const now of v.values.slice(before[i]! - 1)) expect(now).toEqual(v.values[before[i]! - 1]);
    for (const v of views) v.stop();
    first.close();
    next.close();
  });

  test("the tab's own writes move rows and counts at once, before the server has taken them", async () => {
    const { srv, store, quiet, close } = setup();
    await store.connect();
    const view = watch(engView(store));
    const count = watch(() => store.query(Issue).where("teamId", "eng").count({ suspend: true }));
    const des = watch(() => store.query(Issue).where("teamId", "des").count({ suspend: true }));
    await quiet();
    const first = serverEng(srv);
    expect(count.values.at(-1)).toBe(20);
    // A new issue that sorts first, and the page's first row moved to another team. The server
    // has not processed either (`srv.process` below).
    const created = store.create(Issue, { teamId: "eng", prio: -5, title: "mine" }, { id: rid("mine"), syncGroups: ["g:1"] });
    void created.save();
    const moved = store.query(Issue).where("teamId", "eng").orderBy("prio").orderBy("id" as never).limit(10).page().items.find((i) => i.id === first[0]!.split(":")[0])!;
    moved.teamId = "des";
    void moved.save();
    await quiet();
    const now = shown(view).at(-1)!;
    expect(now[0]).toBe(`${rid("mine")}:-5:mine`);
    expect(now).toEqual([`${rid("mine")}:-5:mine`, ...first.slice(1)]);
    expect(count.values.at(-1)).toBe(20);
    expect(des.values.at(-1)).toBe(11);
    // The server takes the writes: nothing the view shows goes back, and it ends as the server has it.
    srv.process();
    await quiet();
    expect(srv.field("Issue", rid("mine"), "teamId")).toBe("eng");
    for (const v of shown(view).slice(shown(view).indexOf(now))) expect(v[0]).toBe(`${rid("mine")}:-5:mine`);
    expect(shown(view).at(-1)).toEqual(serverEng(srv));
    expect(count.values.at(-1)).toBe(20);
    expect(des.values.at(-1)).toBe(11);
    view.stop();
    count.stop();
    des.stop();
    close();
  }, 60_000);

  test("a view answered before shows at once in a new session, offline too, from the rows the replica holds", async () => {
    const first = setup();
    await first.store.connect();
    const view = watch(engView(first.store));
    const count = watch(() => first.store.query(Issue).where("teamId", "eng").count({ suspend: true }));
    const paged = watch(() => engPage(first.store).page({ suspend: true }).total);
    await first.quiet();
    const answered = shown(view).at(-1)!;
    await first.host.host.opfsHost!.flushL0();
    view.stop();
    count.stop();
    paged.stop();
    first.close();
    // A new session with the server unreachable: the saved replica answers.
    first.srv.down = true;
    const next = open(first.srv, first.opfs);
    void next.store.connect().catch(() => {});
    const again = watch(engView(next.store));
    const total = watch(() => engPage(next.store).page({ suspend: true }).total);
    const countAgain = watch(() => next.store.query(Issue).where("teamId", "eng").count({ suspend: true }));
    await next.quiet();
    expect(shown(again)).toEqual([answered]);
    expect(total.values.at(-1)).toBe(20);
    expect(countAgain.values.at(-1)).toBe(20);
    expect(next.transport.calls.partial).toBe(0);
    // A view of the same slice the server never answered stays pending: the replica has a part of it.
    const other = watch(() => next.store.query(Issue).where("teamId", "eng").orderBy("prio", "desc").limit(3).page({ suspend: true }).items.length);
    await next.quiet();
    expect(other.values.every((v) => v === "pending")).toBe(true);
    again.stop();
    total.stop();
    countAgain.stop();
    other.stop();
    next.close();
  }, 60_000);

  test("a larger page asks the server for it; the rows between are not skipped", async () => {
    const { srv, transport, store, quiet, held, close } = setup(90);
    await store.connect();
    const q = (limit: number) => () =>
      store.query(Issue).where("teamId", "eng").orderBy("prio", "desc").orderBy("id" as never).limit(limit).page({ suspend: true }).items.map((i) => i.id);
    const top = watch(q(5));
    await quiet();
    // Another view of the team brought rows from the far end of this order.
    const far = watch(engView(store));
    await quiet();
    expect(held("eng").length).toBe(15 + 2 * SPARE);
    // A row of the top page leaves: the far rows never move up over the rows the replica lacks.
    const gone = (top.values.at(-1) as string[])[1]!;
    const allowed = new Set(srv.rowIds("Issue").filter((id) => srv.field("Issue", id, "prio") === 3));
    srv.commit([{ op: { op: "delete", model: "Issue", id: gone, syncGroups: ["g:1"] } as MutationOp }]);
    await quiet();
    for (const v of top.values) if (v !== "pending") for (const id of v as string[]) expect(allowed.has(id)).toBe(true);
    expect((top.values.at(-1) as string[]).length).toBe(5);
    expect(top.values.at(-1)).not.toContain(gone);
    expect(transport.calls.partial).toBe(0);
    top.stop();
    far.stop();
    close();
  }, 60_000);

  test("a larger page of a view asks the server only for the rows after the ones the replica holds", async () => {
    // 60 issues of the team, in an order that is not the order of their ids.
    const { srv, transport, store, quiet, held, close } = setup(90);
    const asked: Array<{ limit: number | null | undefined; after: string | undefined }> = [];
    const remote = transport.remoteQuery.bind(transport);
    transport.remoteQuery = (spec, ...rest) => {
      asked.push({ limit: spec.limit, after: spec.after?.lastId });
      return remote(spec, ...rest);
    };
    await store.connect();
    const q = (limit: number) => () =>
      store.query(Issue).where("teamId", "eng").orderBy("prio").orderBy("id" as never).limit(limit).page({ suspend: true }).items.map((i) => i.id);
    const ids = (limit: number) => serverEng(srv, limit).map((r) => r.split(":")[0]!);
    const small = watch(q(10));
    await quiet();
    const larger = watch(q(25));
    await quiet();
    expect(larger.values.at(-1)).toEqual(ids(25));
    // The first page from its first row; the larger one, the rows after the first answer's last.
    expect(asked).toEqual([
      { limit: 10 + SPARE, after: undefined },
      { limit: 15, after: ids(10 + SPARE).at(-1) },
    ]);
    expect(held("eng").sort()).toEqual(ids(25 + SPARE).sort());

    // A row the replica never held moves to the top: both pages are asked again from their first
    // row (the rows after a cursor would not include it), and show it.
    asked.length = 0;
    const far = ids(60).at(-1)!;
    srv.commit([{ op: { op: "patch", model: "Issue", id: far, fields: { prio: -1 }, syncGroups: ["g:1"] } as MutationOp }]);
    await quiet();
    expect(ids(10)[0]).toBe(far);
    expect(small.values.at(-1)).toEqual(ids(10));
    expect(larger.values.at(-1)).toEqual(ids(25));
    expect(asked.length).toBeGreaterThan(0);
    expect(asked.every((a) => a.after === undefined)).toBe(true);

    // The next larger page continues from the largest one answered, as the server has it now.
    asked.length = 0;
    const largest = watch(q(40));
    await quiet();
    expect(largest.values.at(-1)).toEqual(ids(40));
    expect(asked).toEqual([{ limit: 15, after: ids(25 + SPARE).at(-1) }]);

    // A page larger than the team: the rows that are left, and nothing follows them.
    asked.length = 0;
    const all = watch(q(100));
    await quiet();
    expect(all.values.at(-1)).toEqual(ids(60));
    expect(asked).toEqual([{ limit: 60, after: ids(40 + SPARE).at(-1) }]);
    expect(transport.calls.partial).toBe(0);
    for (const v of [small, larger, largest, all]) v.stop();
    close();
  }, 60_000);

  test("a query without .limit() reads a page: the slice is never downloaded for it", async () => {
    const { srv, transport, store, quiet, held, close } = setup(400);
    // (It warns once per model in development that the list was cut short.)
    const warn = console.warn;
    console.warn = () => {};
    await store.connect();
    const eng = srv.rowIds("Issue").filter((id) => srv.field("Issue", id, "teamId") === "eng").sort();
    expect(eng.length).toBeGreaterThan(2 * DEFAULT_PAGE_SIZE);
    const view = watch(() => {
      const p = store.query(Issue).where("teamId", "eng").orderBy("id" as never).page({ suspend: true });
      return `${p.items.map((i) => i.id).join(",")}|${p.hasNext}`;
    });
    // `all()` is that page too.
    const all = watch(() => store.query(Issue).where("teamId", "eng").orderBy("id" as never).all({ suspend: true }).length);
    await quiet();
    expect(view.values.at(-1)).toBe(`${eng.slice(0, DEFAULT_PAGE_SIZE).join(",")}|true`);
    expect(all.values.at(-1)).toBe(DEFAULT_PAGE_SIZE);
    expect(held("eng").length).toBe(DEFAULT_PAGE_SIZE + SPARE);
    expect(transport.calls.partial).toBe(0);
    // A JS predicate filters that page, and says rows follow that it did not see.
    const odd = (id: string) => Number(id.slice(1)) % 2 === 1;
    const filtered = watch(() => {
      const p = store.query(Issue).where("teamId", "eng").orderBy("id" as never).filter((i) => odd(i.id)).page({ suspend: true });
      return `${p.items.map((i) => i.id).join(",")}|${p.hasNext}`;
    });
    await quiet();
    expect(filtered.values.at(-1)).toBe(`${eng.slice(0, DEFAULT_PAGE_SIZE).filter(odd).join(",")}|true`);
    expect(held("eng").length).toBe(DEFAULT_PAGE_SIZE + SPARE);
    expect(transport.calls.partial).toBe(0);
    console.warn = warn;
    for (const v of [view, all, filtered]) v.stop();
    close();
  }, 60_000);

  test("a query that names no slice shows the rows the replica holds, then the server's answer, and follows the model", async () => {
    const { srv, transport, store, quiet, close } = setup();
    let subscribed: number[] = [];
    (transport as { updateSubscriptions(hashes: number[]): Promise<void> }).updateSubscriptions = async (hashes) => void (transport.subscriptions = subscribed = hashes);
    await store.connect();
    // The replica holds the rows of a view of one team.
    const team = watch(engView(store));
    await quiet();
    const heldRows = serverEng(srv, 10 + SPARE);
    const top = (n: number) =>
      srv
        .rowIds("Issue")
        .map((id) => ({ id, prio: srv.field("Issue", id, "prio") as number }))
        .sort((a, b) => a.prio - b.prio || (a.id < b.id ? -1 : 1))
        .slice(0, n)
        .map((r) => r.id);
    transport.holdQueries = true;
    const all = watch(() => store.query(Issue).orderBy("prio").orderBy("id" as never).limit(15).page({ suspend: true }).items.map((i) => i.id));
    const count = watch(() => store.query(Issue).count({ suspend: true }));
    await quiet();
    // Before the server answered: the rows the replica holds; the count waits (a part would be wrong).
    expect(all.values.at(-1)).toEqual(heldRows.map((r) => r.split(":")[0]));
    expect(count.values.every((v) => v === "pending")).toBe(true);
    transport.releaseQueries();
    await quiet();
    expect(all.values.at(-1)).toEqual(top(15));
    expect(count.values.at(-1)).toBe(30);
    // The host follows the model: another client's row of a team no view names reaches the list.
    expect(subscribed).toContain(modelSubscriptionHash("Issue"));
    srv.commit([put("new", "ops", -3)]);
    await quiet();
    expect((all.values.at(-1) as string[])[0]).toBe("new");
    expect(all.values.at(-1)).toEqual(top(15));
    expect(count.values.at(-1)).toBe(31);
    // A `where` on a field without an index names no slice either: the server answers it all the same.
    const titled = watch(() => store.query(Issue).where("title", "t-new").page({ suspend: true }).items.map((i) => i.id));
    await quiet();
    expect(titled.values.at(-1)).toEqual(["new"]);
    expect(subscribed).not.toContain(subscriptionHash("Issue", "title", "t-new"));
    expect(transport.calls.partial).toBe(0);
    for (const v of [team, all, count, titled]) v.stop();
    close();
  }, 60_000);

  test("a query that names no slice stays pending while the replica holds no row of it: never an empty list first", async () => {
    const { transport, store, quiet, close } = setup();
    await store.connect();
    transport.holdQueries = true;
    const view = watch(() => store.query(Issue).orderBy("prio").limit(5).page({ suspend: true }).items.length);
    await quiet();
    expect(view.values.every((v) => v === "pending")).toBe(true);
    transport.releaseQueries();
    await quiet();
    // (The rows show when they are in the replica, and again with the server's "more follow".)
    expect([...new Set(view.values.filter((v) => v !== "pending"))]).toEqual([5]);
    view.stop();
    close();
  }, 60_000);

  test("a search of a slice shows the matches the replica holds at once, then the server's page; its count waits", async () => {
    const { srv, transport, store, quiet, close } = setup();
    // Titles the search finds: three of them among the rows the team's view holds, two not.
    const eng = srv.rowIds("Issue").filter((id) => srv.field("Issue", id, "teamId") === "eng");
    const heldIds = serverEng(srv, 10 + SPARE).map((r) => r.split(":")[0]!);
    const others = eng.filter((id) => !heldIds.includes(id));
    const named = [heldIds[1]!, heldIds[4]!, heldIds[7]!, others[0]!, others[3]!];
    srv.commit(named.map((id) => put(id, "eng", srv.field("Issue", id, "prio") as number, `crash ${id}`)));
    await store.connect();
    const team = watch(engView(store));
    await quiet();
    const search = (text: string) => store.query(Issue).where("teamId", "eng").whereExpr({ type: "text", field: "title", query: text }).orderBy("id" as never).limit(10);
    transport.holdQueries = true;
    const found = watch(() => search("crash").page({ suspend: true }).items.map((i) => i.id));
    const count = watch(() => search("crash").count({ suspend: true }));
    const none = watch(() => search("nothing has this").page({ suspend: true }).items.length);
    await quiet();
    // Before the server answered: the three matches among the rows the replica holds.
    expect(found.values.at(-1)).toEqual([heldIds[1]!, heldIds[4]!, heldIds[7]!].sort());
    // A count of a part of the rows would be wrong, and so would "no match" from a part.
    expect(count.values.every((v) => v === "pending")).toBe(true);
    expect(none.values.every((v) => v === "pending")).toBe(true);
    transport.releaseQueries();
    await quiet();
    expect(found.values.at(-1)).toEqual([...named].sort());
    expect(count.values.at(-1)).toBe(5);
    expect(none.values.at(-1)).toBe(0);
    // Never a list that shrank on the way: the matches held, then all of them.
    expect(shown(found).every((v) => v.length === 3 || v.length === 5)).toBe(true);
    for (const v of [team, found, count, none]) v.stop();
    close();
  }, 60_000);

  test.each(["two seconds", "an own edit"])("a view the server does not answer after a rebootstrap shows what the replica has after %s, then the answer at once", async (after) => {
    // The two seconds, at once.
    const timeout = globalThis.setTimeout;
    let waits: Array<() => void> = [];
    globalThis.setTimeout = ((run: () => void, ms?: number, ...rest: unknown[]) =>
      ms === 2_000 ? (waits.push(run), 0) : (timeout as (...args: unknown[]) => unknown)(run, ms, ...rest)) as typeof setTimeout;
    try {
      const { srv, transport, store, quiet, held, close } = setup(60, undefined, { ingestDirectBytes: 0, ingestSlice: 1, stepBudgetMs: 0 });
      await store.connect();
      // Its answer, with no rows, comes first, and updates the views while the other one goes in.
      const none = watch(() => store.query(Issue).where("teamId", "none").limit(10).page({ suspend: true }).items.length);
      const view = watch(engView(store));
      // Queries that never end: neither does `settled`.
      const turn = async () => { for (let i = 0; i < 20; i++) await Bun.sleep(0); };
      await quiet();
      const before = view.values.at(-1) as string[];
      expect(before).toEqual(serverEng(srv));
      const gone = before[0]!.split(":")[0]!;
      transport.drop();
      srv.commit([{ op: { op: "delete", model: "Issue", id: gone } as MutationOp }]);
      srv.trimmedBelow = srv.seq;
      transport.holdQueries = true;
      waits = [];
      transport.restore();
      await turn();
      expect(view.values.at(-1)).toEqual(before);
      if (after === "an own edit") await store.create(Issue, { teamId: "eng", title: "mine", prio: -1 }, { id: rid("mine"), syncGroups: ["g:1"] }).save();
      else for (const run of waits.splice(0)) run();
      await turn();
      const now = view.values.at(-1) as string[];
      if (after === "an own edit") expect(now[0]).toBe(`${rid("mine")}:-1:mine`);
      expect(now.filter((row) => row.startsWith(gone))).toEqual([]);
      expect(now).toHaveLength(Math.min(10, held("eng").length + (after === "an own edit" ? 1 : 0)));
      const asked = view.values.length;
      transport.releaseQueries();
      await quiet();
      if (after === "two seconds") expect(view.values.slice(asked)).toEqual([serverEng(srv)]);
      srv.process();
      await quiet();
      expect(view.values.at(-1)).toEqual(serverEng(srv));
      none.stop();
      view.stop();
      close();
    } finally {
      globalThis.setTimeout = timeout;
    }
  });

  test("rows only queries of the whole model brought in leave the replica as the app starts, past the 1,000 changed last", async () => {
    const opfs = memoryOpfs();
    const srv = new ScriptedServer(wasm, schema);
    srv.commit(Array.from({ length: 1_010 }, (_, i) => put(rid(`i${i}`), i < 5 ? "kept" : "none", i)));
    const first = open(srv, opfs);
    await first.store.connect();
    await first.host.host.sync.loadPartial([{ model: "Issue", indexName: "teamId", keyValue: "kept" }]);
    const view = watch(() => first.store.query(Issue).orderBy("prio").limit(1_010).page({ suspend: true }).items.length);
    await first.quiet();
    expect(view.values.at(-1)).toBe(1_010);
    view.stop();
    await first.store.flushPersistence();
    first.close();
    const next = open(srv, opfs);
    await next.store.restoreLocal();
    const all = srv.rowIds("Issue").sort((a, b) => Number(srv.field("Issue", a, "prio")) - Number(srv.field("Issue", b, "prio")));
    const held = new Set(next.held());
    expect(all.filter((id) => !held.has(id))).toEqual(all.slice(5, 10));
    next.close();
  });

  test("a view of the model mounted offline keeps its rows while a rebootstrap replaces the replica", async () => {
    const { transport, store, quiet, close } = setup();
    await store.connect();
    const team = watch(engView(store));
    await quiet();
    team.stop();
    // Offline, the view runs on the rows the replica holds: the server was never asked for it.
    store.disconnect();
    const view = watch(() => store.query(Issue).orderBy("prio").orderBy("id" as never).limit(5).page({ suspend: true }).items.length);
    await quiet();
    expect(view.values.at(-1)).toBe(5);
    // One sync group more: a rebootstrap clears the replica.
    await store.setSyncGroups(["g:1", "g:2"]);
    await quiet();
    expect(transport.calls.bootstrap).toBe(2);
    await store.connect();
    await quiet();
    // Never the cleared replica's empty list between the rows it showed and the server's.
    expect([...new Set(view.values.filter((v) => v !== "pending"))]).toEqual([5]);
    view.stop();
    close();
  }, 60_000);

  test("a view keeps its rows while the new host of an offline tab loads the replica again", async () => {
    const { srv, opfs, host, store, quiet, close } = setup();
    await store.connect();
    await quiet();
    const view = watch(() => engView(store)().length);
    await quiet();
    await store.flushPersistence();
    store.disconnect();
    await quiet();
    // The server's log no longer reaches back to the replica.
    srv.commit([put(rid("later"), "des", 9)]);
    srv.trimmedBelow = srv.seq;
    host.host.dispose();
    const next = open(srv, opfs);
    store._rebindHost(next.host.connect());
    await next.quiet();
    await next.host.host.sync.loadPartial([{ model: "Issue", indexName: "teamId", keyValue: "des" }]);
    for (let i = 0; i < 3; i++) {
      await next.quiet();
      await store.settled();
    }
    expect(next.transport.calls.bootstrap).toBe(1);
    await store.connect();
    await next.quiet();
    await store.settled();
    expect(new Set(view.values.filter((v) => v !== "pending"))).toEqual(new Set([10]));
    view.stop();
    next.close();
    close();
  });

  test("a where() collection is a page of its slice: loadMore() grows it, and the slice is never downloaded", async () => {
    const { srv, transport, store, quiet, held, close } = setup();
    await store.connect();
    const col = store.where(Issue, "teamId", "eng", { pageSize: 6, orderBy: "prio" });
    const seen = watch(() => `${col.items.map((i) => i.id).join(",")}|${col.count}|${col.hasMore}`);
    await quiet();
    const all = serverEng(srv, 100).map((x) => x.split(":")[0]!);
    expect(all.length).toBe(20);
    expect(seen.values.at(-1)).toBe(`${all.slice(0, 6).join(",")}|20|true`);
    expect(held("eng").length).toBe(6 + SPARE);
    // The next page: the rows shown stay while it loads (no pending, no shorter list).
    const from = seen.values.length;
    await col.loadMore();
    await quiet();
    expect(seen.values.slice(from)).toEqual([`${all.slice(0, 12).join(",")}|20|true`]);
    expect(held("eng").length).toBe(12 + SPARE);
    // Another client adds a row after the loaded ones: the count follows, the rows do not.
    srv.commit([put(rid("zzz"), "eng", 9)]);
    await quiet();
    expect(seen.values.at(-1)).toBe(`${all.slice(0, 12).join(",")}|21|true`);
    // This tab adds one that sorts first: it shows at once (the server has not processed it).
    void store.create(Issue, { teamId: "eng", prio: -1, title: "mine" }, { id: rid("mine"), syncGroups: ["g:1"] }).save();
    await quiet();
    expect(seen.values.at(-1)).toBe(`${rid("mine")},${all.slice(0, 11).join(",")}|22|true`);
    srv.process();
    await quiet();
    // To the end: no more rows, and what was asked for is all the server ever sent.
    await col.loadMore(100);
    await quiet();
    expect(seen.values.at(-1)).toBe(`${rid("mine")},${all.join(",")}${"," + rid("zzz")}|22|false`);
    expect(transport.calls.partial).toBe(0);
    seen.stop();
    close();
  }, 60_000);

  test("a complete distinct page does not make its underlying slice local", async () => {
    const { host, store, quiet, held, close } = setup(9);
    await store.connect();
    const grouped = store.query(Issue).where("teamId", "eng").distinctBy("teamId");
    expect(() => grouped.filter(() => true)).toThrow("distinctBy");
    expect(() => store.query(Issue).filter(() => true).distinctBy("teamId")).toThrow("distinctBy");
    const view = watch(() => grouped.page({ suspend: true }).items.length);
    await quiet();
    expect(view.values.at(-1)).toBe(1);
    expect(held("eng")).toHaveLength(1);
    expect(host.host.sync.slices()).toEqual([]);
    expect(await store.where(Issue, "teamId", "eng").load()).toHaveLength(6);
    view.stop();
    close();
  });

  test("a collection whose first page is the whole slice makes the slice local: its queries are the engine's", async () => {
    const { transport, host, store, quiet, held, close } = setup();
    await store.connect();
    const col = store.where(Issue, "teamId", "des");
    await col.load();
    await quiet();
    expect(col.length).toBe(10);
    expect(col.count).toBe(10);
    expect(col.hasMore).toBe(false);
    expect(held("des").length).toBe(10);
    expect(transport.calls.partial).toBe(0);
    expect(host.host.sync.slices().map((s) => s.keyValue)).toEqual(["des"]);
    const asked = transport.calls.query;
    const view = watch(() => store.query(Issue).where("teamId", "des").orderBy("prio", "desc").limit(3).page({ suspend: true }).items.length);
    await quiet();
    expect(view.values.at(-1)).toBe(3);
    expect(transport.calls.query).toBe(asked);
    view.stop();
    close();
  }, 60_000);

  test("a tab's cache entries going away leave the rows in the replica: the next visit shows at once", async () => {
    const { transport, store, quiet, held, close } = setup();
    await store.connect();
    const first = watch(engView(store));
    await quiet();
    const answered = shown(first).at(-1)!;
    first.stop();
    // Retention ran out (or memory pressure): every unwatched entry of the tab goes.
    const cache = (store as unknown as { _cache: { entries(): unknown[]; drop(e: unknown): void } })._cache;
    for (const e of cache.entries().reverse()) {
      cache.drop(e);
      await quiet();
    }
    expect(cache.entries()).toHaveLength(0);
    expect(held("eng").length).toBe(10 + SPARE);
    // Held back, the server has no say in the first value the returning view shows.
    transport.holdQueries = true;
    const again = watch(engView(store));
    await quiet();
    expect(shown(again)).toEqual([answered]);
    transport.releaseQueries();
    await quiet();
    expect(shown(again).at(-1)).toEqual(answered);
    expect(transport.calls.partial).toBe(0);
    again.stop();
    close();
  }, 60_000);

  test("an aggregate is the server's", async () => {
    const { srv, store, quiet, close } = setup();
    await store.connect();
    const view = watch(() =>
      JSON.stringify(
        store
          .query(Issue)
          .where("teamId", "eng")
          .aggregate({ groups: [{ name: "p", field: "prio", form: "value" }], measures: [{ name: "n", kind: "countAll" }], orderBy: [{ field: "p" }] } as never, { suspend: true })
          .groups.map((g) => [g.columns.p, g.columns.n]),
      ),
    );
    await quiet();
    const eng = srv.rowIds("Issue").filter((id) => srv.field("Issue", id, "teamId") === "eng");
    expect(view.values.at(-1)).toBe(JSON.stringify([0, 1, 2, 3].map((p) => [p, eng.filter((id) => srv.field("Issue", id, "prio") === p).length])));
    view.stop();
    close();
  }, 60_000);
});
