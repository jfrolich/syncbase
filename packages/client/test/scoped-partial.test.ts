import { expect, test } from "bun:test";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { Model, SyncedStore, buildSchemaDescriptor, createInProcessHost, field, model, type RustWasmModule } from "../src/index.ts";
import { rid } from "./rid.ts";
import { ScriptedServer, memoryOpfs } from "./scripted-server.ts";

@model({ name: "Channel" })
class Channel extends Model {
  @field() accessor title = "";
}
@model({ name: "Post", scope: { kind: "channel", parent: "Channel", foreignKey: "channelId", load: "partial" } })
class Post extends Model {
  @field({ indexed: true }) accessor channelId = "";
  @field() accessor text = "";
  @field({ type: "number", indexed: true }) accessor at = 0;
}
@model({ name: "Topic", scope: { kind: "channel", parent: "Channel", foreignKey: "channelId" } })
class Topic extends Model {
  @field({ indexed: true }) accessor channelId = "";
  @field() accessor text = "";
}
const models = [Channel, Post, Topic];
const schema = buildSchemaDescriptor(models);
const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
const key = "channel:a";
const put = (n: number) => ({ op: { op: "put" as const, model: "Post", id: rid(`p${n}`), fields: { channelId: "a", text: `t${n}`, at: n }, syncGroups: [] } });

async function setup(root = memoryOpfs(), scope?: ScriptedServer) {
  const workspace = new ScriptedServer(wasm, schema);
  workspace.dataId = "workspace";
  workspace.commit([{ op: { op: "put", model: "Channel", id: "a", fields: { title: "a" }, syncGroups: [] } }]);
  if (!scope) {
    scope = new ScriptedServer(wasm, schema);
    scope.dataId = "scope";
    scope.commit([{ op: { op: "put", model: "Topic", id: rid("topic"), fields: { channelId: "a", text: "whole" }, syncGroups: [] } }]);
    for (let n = 0; n < 40; n++) scope.commit([put(n)]);
  }
  const server = scope;
  const socket = server.transport();
  const asked: unknown[] = [];
  const whole = { boots: 0 };
  // As the worker: with `partial`, without the rows of `Post`.
  socket.fetchBootstrap = (async (groups: string[], _version?: number, _signal?: AbortSignal, partial?: boolean) => {
    whole.boots++;
    asked.push(partial);
    return { rows: server.rows(groups).filter((r) => !partial || r.key.model !== "Post"), headSeq: server.seq };
  }) as typeof socket.fetchBootstrap;
  const host = createInProcessHost({ schema, wasm, transport: workspace.transport(), dbName: "parts", scopeDetachMs: 0, retryBaseDelayMs: 1,
    createScopeTransport: () => socket, opfsOptions: { getOpfsRoot: async () => root, idleFlushMs: 0 } });
  const store = new SyncedStore({ userId: "u", models, host: { connect: host.connect, dbName: "parts", upstream: true }, syncGroups: ["g"] });
  const settle = async () => { await host.settled(); await store.settled(); };
  const until = async (what: string, done: () => boolean) => {
    for (let i = 0; i < 200; i++) {
      await settle();
      if (done()) return;
      await Bun.sleep(5);
    }
    throw new Error(`timed out: ${what}`);
  };
  return { workspace, scope: server, socket, asked, whole, host, store, settle, until };
}
const newest = (store: SyncedStore, limit: number) => store.query(Post).where("channelId", "a").orderBy("at", "desc").limit(limit).withTotal();
const texts = (from: number, count: number) => Array.from({ length: count }, (_, i) => `t${from - i}`);
/** The page a view shows, kept subscribed. */
function watch(store: SyncedStore, limit: number) {
  const entry = newest(store, limit)._liveEntry();
  const release = store.cache.hold(entry);
  return { read: () => newest(store, limit).page({ suspend: false }), release };
}

test("a scope opens without the rows of a model that loads in parts, and pages of it come from the server", async () => {
  const { store, socket, asked, host, until } = await setup();
  await store.connect();
  const detach = store.attachScope(key);
  await until("live", () => store.scopeStatus(key).state === "live");
  expect(asked).toEqual([true]);
  const topics = () => store.query(Topic).all({ suspend: false }).map((t) => t.text);
  await until("the other model", () => topics().length === 1);
  expect(topics()).toEqual(["whole"]);
  const page = watch(store, 10);
  await until("the newest page", () => page.read().items.length === 10);
  expect(page.read().items.map((p) => p.text)).toEqual(texts(39, 10));
  expect(page.read()).toMatchObject({ total: 40, hasNext: true });
  const larger = watch(store, 25);
  await until("a larger page", () => larger.read().items.length === 25);
  expect(larger.read().items.map((p) => p.text)).toEqual(texts(39, 25));
  expect(socket.calls.query).toBeGreaterThan(0);
  page.release();
  larger.release();
  detach();
  host.host.dispose();
});

test("changes of every row arrive: of one that was not loaded it shows only once it is", async () => {
  const { store, scope, host, until } = await setup();
  await store.connect();
  store.attachScope(key);
  const page = watch(store, 5);
  await until("the page", () => page.read().items.length === 5);
  scope.commit([put(40)]);
  scope.commit([{ op: { op: "patch", model: "Post", id: rid("p2"), fields: { text: "changed" } } }]);
  scope.commit([{ op: { op: "delete", model: "Post", id: rid("p39") } }]);
  await until("the changes", () => page.read().items[0]?.text === "t40" && page.read().total === 40);
  expect(page.read().items.map((p) => p.text)).toEqual(["t40", ...texts(38, 4)]);
  const all = watch(store, 100);
  await until("all rows", () => all.read().items.length === 40);
  expect(all.read().items.at(-3)!.text).toBe("changed");
  host.host.dispose();
});

test("a new snapshot takes the loaded rows out, and the page that shows is asked for again", async () => {
  const { store, scope, socket, whole, host, until } = await setup();
  await store.connect();
  store.attachScope(key);
  const page = watch(store, 5);
  await until("the page", () => page.read().items.length === 5);
  socket.drop();
  // While away the log was trimmed, and a loaded row went.
  scope.commit([{ op: { op: "delete", model: "Post", id: rid("p38") } }]);
  scope.commit([put(41)]);
  scope.trimmedBelow = scope.seq;
  await until("the scope again", () => whole.boots === 2 && store.scopeStatus(key).state === "live");
  await until("the page of now", () => page.read().items[0]?.text === "t41");
  expect(page.read().items.map((p) => p.text)).toEqual(["t41", "t39", ...texts(37, 3)]);
  host.host.dispose();
});

test("no row stays when the scope is gone, also not a change of one that was never loaded", async () => {
  const { store, workspace, scope, host, until } = await setup();
  await store.connect();
  store.attachScope(key);
  const page = watch(store, 5);
  await until("the page", () => page.read().items.length === 5);
  scope.commit([{ op: { op: "patch", model: "Post", id: rid("p1"), fields: { text: "secret" } } }]);
  await until("applied", () => host.host.opfsHost!.scopeSeqs[key] === scope.seq);
  workspace.commit([{ op: { op: "delete", model: "Channel", id: "a" } }]);
  await until("revoked", () => store.scopeStatus(key).state === "revoked");
  await until("empty", () => page.read().items.length === 0);
  expect(host.host.opfsHost!.engine!.getRawConfirmed?.("Post", rid("p1")) ?? null).toBeNull();
  expect(host.host.opfsHost!.engine!.getRawConfirmed?.("Post", rid("p39")) ?? null).toBeNull();
  host.host.dispose();
});

test("a loaded page is there offline, and a collection of the scope is paged too", async () => {
  const root = memoryOpfs();
  const first = await setup(root);
  await first.store.connect();
  const col = first.store.where(Post, "channelId", "a");
  await col.load();
  expect(col.items.length).toBe(40);
  first.store.attachScope(key);
  const shown = watch(first.store, 5);
  await first.until("the page", () => shown.read().items.length === 5);
  await first.settle();
  await first.host.host.withEngine((h) => h.flushL0(), { stepped: true });
  first.host.host.dispose();
  const next = await setup(root, first.scope);
  const page = watch(next.store, 5);
  await next.until("the saved rows", () => page.read().items.length === 5);
  expect(page.read().items.map((p) => p.text)).toEqual(texts(39, 5));
  expect(page.read().total).toBe(40);
  expect(next.whole.boots).toBe(0);
  next.host.host.dispose();
});

/** Small and repeatable (mulberry32). */
function random(seed: number) {
  return (n: number) => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) % n;
  };
}

test.each([1, 2, 3, 4, 5, 6, 7, 8])("pages end as the server has them, whatever happens while they load (seed %i)", async (seed) => {
  const pick = random(seed);
  const { store, scope, socket, host, until, settle } = await setup();
  await store.connect();
  store.attachScope(key);
  let made = 40;
  const limits = [5], pages = [watch(store, 5)];
  for (let step = 0; step < 60; step++) {
    const id = rid(`p${pick(made)}`);
    const live = store.scopeStatus(key).state === "live";
    switch (pick(9)) {
      case 0: case 1: scope.commit([put(made++)]); break;
      case 2: scope.commit([{ op: { op: "patch", model: "Post", id, fields: { text: `s${step}` } } }]); break;
      case 3: scope.commit([{ op: { op: "patch", model: "Post", id, fields: { at: pick(200) } } }]); break;
      case 4: scope.commit([{ op: { op: "delete", model: "Post", id } }]); break;
      case 5: limits.push(1 + pick(60)); pages.push(watch(store, limits.at(-1)!)); break;
      case 6: if (live) await store.create(Post, { channelId: "a", text: `mine ${step}`, at: 100 + step }, { id: rid(`m${seed}.${step}`) }).save(); break;
      case 7: if (live && pick(3) === 0) { if (pick(2)) scope.trimmedBelow = scope.seq; socket.drop(); } break;
      case 8: await Bun.sleep(pick(3)); break;
    }
    if (pick(4) === 0) scope.process();
    if (pick(3) === 0) await settle();
  }
  const expected = () => scope.rows(["g"]).filter((r) => r.key.model === "Post")
    .map((r) => ({ id: r.key.id, text: r.row.fields.text!.value, at: Number(r.row.fields.at!.value) }))
    .sort((a, b) => b.at - a.at || (a.id < b.id ? -1 : 1));
  const seen = (limit: number) => newest(store, limit).page({ suspend: false });
  const same = (limit: number) => {
    const want = expected(), page = seen(limit);
    return page.total === want.length && JSON.stringify(page.items.map((p) => [p.at, p.text]).sort()) === JSON.stringify(want.slice(0, limit).map((p) => [p.at, p.text]).sort());
  };
  // At a tie on its last row a page may show either.
  const sorted = (limit: number) => JSON.stringify(seen(limit).items.map((p) => p.at)) === JSON.stringify(expected().slice(0, limit).map((p) => p.at)) && seen(limit).total === expected().length;
  const all = watch(store, 500);
  await until("all rows", () => { scope.process(); return store.pendingCount === 0 && same(500) && limits.every(sorted); });
  for (const p of [all, ...pages]) p.release();
  host.host.dispose();
}, 20_000);
