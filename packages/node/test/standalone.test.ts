import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  Model,
  type RustWasmModule,
  SyncbaseFiles,
  SyncedStore,
  WebSocketSyncTransport,
  buildSchemaDescriptor,
  createInProcessHost,
  field,
  model,
} from "@syncbase/client";
import { transportStore } from "../../client/test/transport-store.ts";
import { MemoryObjectStore, createJwtAuthenticator, createSyncbaseWorker, signSyncbaseToken } from "@syncbase/runtime";
import { FileSystemObjectStore, S3ObjectStore, createStandaloneSyncbaseServer } from "../src/index.ts";
import { startMockS3 } from "./mock-s3.ts";
import { startCluster, until } from "./cluster-suite.ts";
import { rid } from "../../client/test/rid.ts";
import { acl, scoped } from "../../runtime/test/scope-helpers.ts";
import { entry } from "../../runtime/test/phase3-helpers.ts";

@model({ name: "Memo", loadStrategy: "instant" })
class Memo extends Model {
  @field() accessor text = "";
}

/** The token `alice:<ms>` is Alice's until then. */
const byToken = (req: Request) => {
  const token = new URL(req.url).searchParams.get("token") ?? req.headers.get("authorization")?.slice("Bearer ".length);
  const [userId, until] = token?.split(":") ?? [];
  return userId && Number(until) > Date.now() ? { workspaceId: "org", userId, syncGroups: ["g"], expiresAt: Number(until) } : null;
};

describe("@syncbase/node standalone self-hosted server", () => {
  test.each(["standalone", "cluster worker"])("%s narrows every read and live delivery to requested memberships", async route => {
    const authenticate = () => ({ workspaceId: "org", userId: "user", syncGroups: ["A", "B"] });
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-groups-"));
    const server = route === "standalone"
      ? await createStandaloneSyncbaseServer({ workspaceId: "org", models: [Memo], dataDir: dir, port: 0, authenticate })
      : await startCluster("follower", { authenticate });
    const baseUrl = "url" in server ? server.url : server.replicas[0]!.url;
    const client = new WebSocketSyncTransport({ baseUrl, autoReconnect: false });
    const write = async (prefix: string) => {
      const mutations = ["B", "A"].map((group, i) => ({ localSeq: i + 1, clientEventId: prefix + group,
        op: { op: "put", model: "Memo", id: rid(prefix + group), fields: { text: group }, syncGroups: [group] } }));
      const response = await fetch(`${baseUrl}/sync/mutate`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ mutations }) });
      expect(await response.json()).toMatchObject({ rejected: [] });
    };
    try {
      await write("seed");
      const syncGroups = ["A"];
      await expect(client.fetchBootstrap([""])).rejects.toThrow("non-empty");
      expect((await fetch(`${baseUrl}/sync/bootstrap?syncGroups=A,`)).status).toBe(400);
      const malformed = await fetch(`${baseUrl}/sync/mutate`, { method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ mutations: [{ localSeq: 3, clientEventId: "invalid", op: {
          op: "put", model: "Memo", id: rid("hidden"), fields: { text: "private" }, syncGroups: [""] } }] }) });
      expect(await malformed.json()).toMatchObject({ rejected: [{ reason: "invalid sync groups" }] });
      const ambiguous = ["A,B"];
      await expect(client.fetchBootstrap(ambiguous)).rejects.toThrow("commas");
      await expect(client.fetchDelta(0, ambiguous)).rejects.toThrow("commas");
      await expect(client.connect({ clientId: "bad", userId: "user", syncGroups: ambiguous, subscriptions: [], lastSeq: 0 })).rejects.toThrow("commas");
      const invalid = { model: "Memo", indexName: "id", keyValue: rid("seedB"), syncGroups: ambiguous };
      await expect(client.fetchPartialBatch([invalid, invalid])).rejects.toThrow("commas");
      const bad = await fetch(`${baseUrl}/sync/partial-batch`, { method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ requests: [invalid] }) });
      expect(bad.status).toBe(400);
      const boot = await client.fetchBootstrap(syncGroups);
      expect(boot.rows.map(r => r.key.id)).toEqual([rid("seedA")]);
      // Of the groups asked for, every answer names those the user has.
      const asked = ["A", "C"], slice = { model: "Memo", indexName: "id", keyValue: rid("seedA"), syncGroups: asked };
      const count = { model: "Memo", aggregate: { groups: [], measures: [{ name: "n", kind: "countAll" as const }] } };
      const json = new WebSocketSyncTransport({ baseUrl, autoReconnect: false, binary: false });
      for (const t of [client, json]) {
        const answers = [await t.fetchBootstrap(asked), await t.fetchDelta(0, asked), await t.fetchPartial(slice), ...await t.fetchPartialBatch([slice, slice]),
          await t.remoteQuery({ model: "Memo" }, 1, { syncGroups: asked }), await t.remoteAggregate(count, 1, { syncGroups: asked })];
        expect(answers.map(a => a.syncGroups)).toEqual(answers.map(() => ["A"]));
      }
      expect((await client.fetchBootstrap([])).rows).toBeEmpty();
      expect((await client.fetchDelta(0, syncGroups)).events.map(e => e.op.id)).toEqual([rid("seedA")]);
      const request = { model: "Memo", indexName: "id", keyValue: rid("seedB"), syncGroups };
      expect((await client.fetchPartial(request)).rows).toBeEmpty();
      const batch = await client.fetchPartialBatch([request, { ...request, keyValue: rid("seedA") }, { ...request, syncGroups: ["B"] }]);
      expect(batch.map(page => page.rows.map(r => r.key.id))).toEqual([[], [rid("seedA")], [rid("seedB")]]);
      const seen: string[] = [];
      client.onServerBatch(b => seen.push(...b.events.map(e => e.op.id)));
      let given: string[] | undefined;
      await client.connect({ clientId: "reader", userId: "user", syncGroups: ["A", "C"], subscriptions: [], lastSeq: boot.headSeq,
        repair: async (groups) => { given = groups; } });
      expect(given).toEqual(["A"]);
      await write("new");
      await until(() => seen.includes(rid("newA")), "visible write", 1000);
      expect(seen).toEqual([rid("newA")]);
    } finally {
      client.disconnect();
      await server.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("serves JWT-authenticated SBW1 WebSocket + disk SQLite/R2 sync across two clients", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-node-test-"));
    const secret = "node-adapter-test-secret";
    const auth = createJwtAuthenticator<Record<string, never>>({ getSecret: () => secret });

    const srv = await createStandaloneSyncbaseServer({
      workspaceId: "selfhosted-ws",
      models: [Memo],
      dataDir: tmpDir,
      port: 0,
      authenticate: (req) => auth(req, {}),
    });

    try {
      const tokenA = await signSyncbaseToken(
        { sub: "alice", workspaceId: "selfhosted-ws", syncGroups: ["team:all"] },
        secret,
      );
      const tokenB = await signSyncbaseToken(
        { sub: "bob", workspaceId: "selfhosted-ws", syncGroups: ["team:all"] },
        secret,
      );

      // Unauthenticated request rejected with 401
      const unauth = await fetch(`${srv.url}/sync/bootstrap`);
      expect(unauth.status).toBe(401);

      const storeA = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: srv.url, token: tokenA, userId: "alice" }),
        userId: "alice",
        syncGroups: ["team:all"],
      });
      const storeB = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: srv.url, token: tokenB, userId: "bob" }),
        userId: "bob",
        syncGroups: ["team:all"],
      });

      await storeA.connect();
      await storeB.connect();

      const memo = storeA.create(Memo, { text: "Self-hosted works!" }, { id: rid("m1"), syncGroups: ["team:all"] });
      await memo.save();

      // Wait briefly for SBW1 WS fanout to reach Bob
      for (let i = 0; i < 40 && !storeB.get(Memo, rid("m1")); i++) {
        await Bun.sleep(25);
      }
      expect(storeB.get(Memo, rid("m1"))?.text).toBe("Self-hosted works!");

      storeA.dispose();
      storeB.dispose();
    } finally {
      srv.close();
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  test("syncGroupTemplates keep a row from users outside its group", async () => {
    @model({ name: "TeamNote", syncGroupTemplates: ["team:{teamId}"] })
    class TeamNote extends Model {
      @field() accessor teamId = "";
    }
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-templates-"));
    const srv = await createStandaloneSyncbaseServer({
      workspaceId: "org", models: [TeamNote], dataDir: dir, port: 0,
      authenticate: (req) => {
        const team = req.headers.get("x-user") ?? new URL(req.url).searchParams.get("user")!;
        return { workspaceId: "org", userId: team, syncGroups: [`team:${team}`] };
      },
    });
    const store = transportStore({
      models: [TeamNote], transport: new WebSocketSyncTransport({ baseUrl: srv.url, userId: "eng" }), userId: "eng", syncGroups: ["team:eng"],
    });
    const ids = async (team: string) => (await new WebSocketSyncTransport({ baseUrl: srv.url, userId: team }).fetchBootstrap([`team:${team}`])).rows.map((r) => r.key.id);
    try {
      await store.connect();
      await store.create(TeamNote, { teamId: "eng" }, { id: rid("note") }).save();
      await until(() => store.pendingCount === 0, "commit", 1000);
      expect(await ids("eng")).toEqual([rid("note")]);
      expect(await ids("sales")).toEqual([]);
    } finally {
      store.dispose();
      srv.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test.concurrent("a connection ends with its token, and a client with a token function goes on with a new one", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-expiry-"));
    const srv = await createStandaloneSyncbaseServer({ workspaceId: "org", models: [Memo], dataDir: dir, port: 0, authenticate: byToken });
    const soon = Date.now() + 300, later = soon + 3_600_000;
    let asked = 0;
    const store = transportStore({
      models: [Memo], userId: "alice", syncGroups: ["g"],
      transport: new WebSocketSyncTransport({
        baseUrl: srv.url, reconnectBaseDelayMs: 5,
        token: async () => `alice:${++asked === 1 ? soon : later}`,
      }),
    });
    const raw = new WebSocket(`${srv.url.replace("http", "ws")}/sync/ws?clientId=raw&token=bob:${soon}`);
    const closed = new Promise<number>((resolve) => { raw.onclose = (ev) => resolve(ev.code); });
    const heard: string[] = [];
    raw.onmessage = (ev) => heard.push(String(ev.data));
    try {
      await new Promise((resolve) => { raw.onopen = resolve; });
      raw.send(JSON.stringify({ type: "hello", syncGroups: ["g"], subscriptions: [], lastSeq: 0 }));
      await store.connect();
      await until(() => heard.length > 0, "hello", 500);
      expect(asked).toBe(1);
      await until(() => Date.now() >= soon, "expiry", 1500);

      const put = (id: string) => ({ op: "put", model: "Memo", id: rid(id), fields: { text: "x" }, syncGroups: ["g"] });
      heard.length = 0;
      raw.send(JSON.stringify({ type: "mutate", mutations: [{ localSeq: 1, clientEventId: "late", op: put("late") }] }));
      expect(await closed).toBe(4401);

      await store.create(Memo, { text: "kept" }, { id: rid("kept"), syncGroups: ["g"] }).save();
      await until(() => store.pendingCount === 0, "commit after renewal", 2000);
      expect(asked).toBe(2);
      const rows = (await new WebSocketSyncTransport({ baseUrl: srv.url, token: `carol:${later}` }).fetchBootstrap(["g"])).rows;
      expect(rows.map((r) => r.key.id)).toEqual([rid("kept")]);
      expect(heard).toEqual([]);
    } finally {
      raw.close();
      store.dispose();
      srv.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test.concurrent("tabs that share a host renew its token, also after the tab that opened the connection closed", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-tabs-"));
    const srv = await createStandaloneSyncbaseServer({ workspaceId: "org", models: [Memo], dataDir: dir, port: 0, authenticate: byToken });
    const soon = Date.now() + 300;
    const shared = createInProcessHost({ models: [Memo], wasm: await loadSyncbaseWasm() as unknown as RustWasmModule, opfsOptions: { getOpfsRoot: async () => null } });
    const asked: string[] = [];
    const tab = (name: string, until: number) => new SyncedStore({
      models: [Memo], userId: "alice", syncGroups: ["g"],
      host: { connect: shared.connect, dbName: shared.dbName, upstream: true, transport: { baseUrl: srv.url, token: async () => {
        asked.push(name);
        return `alice:${until}`;
      } } },
    });
    const first = tab("first", soon), second = tab("second", soon + 3_600_000);
    try {
      await first.connect();
      await second.connect();
      expect(asked).toEqual(["first"]);
      first.dispose();
      await until(() => Date.now() >= soon, "expiry", 1500);
      await second.create(Memo, { text: "x" }, { id: rid("tab"), syncGroups: ["g"] }).save();
      await until(() => second.pendingCount === 0, "commit after renewal", 3000);
      expect(asked).toEqual(["first", "second"]);
    } finally {
      second.dispose();
      shared.host.dispose();
      srv.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("after a clear, only the user who connected since gives a token", async () => {
    const secret = "s";
    const auth = createJwtAuthenticator<undefined>({ getSecret: () => secret });
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-users-"));
    const seen = new Set<string | undefined>();
    const srv = await createStandaloneSyncbaseServer({ workspaceId: "org", models: [Memo], dataDir: dir, port: 0, authenticate: async (req) => {
      const user = await auth(req, undefined);
      seen.add(user?.userId);
      return user;
    } });
    const shared = createInProcessHost({ models: [Memo], wasm: await loadSyncbaseWasm() as unknown as RustWasmModule, opfsOptions: { getOpfsRoot: async () => null } });
    const tab = (userId: string) => new SyncedStore({ userId, models: [Memo], syncGroups: "all",
      host: { connect: shared.connect, dbName: shared.dbName, upstream: true, transport: { baseUrl: srv.url, token: () =>
        signSyncbaseToken({ sub: userId, workspaceId: "org", syncGroups: [userId], exp: Math.floor(Date.now() / 1000) + 3600 }, secret) } } });
    const first = tab("alice"), second = tab("alice"), next = tab("bob");
    try {
      await first.connect();
      await second.connect();
      await second.clearPersistence();
      // Alice's session goes on in the first tab, which would answer first.
      seen.clear();
      await next.connect();
      expect([...seen]).toEqual(["bob"]);
    } finally {
      next.dispose();
      first.dispose();
      second.dispose();
      shared.host.dispose();
      srv.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("the next user of a browser gets nothing of the last one, whose unsent edits go out as nobody else", async () => {
    const auth = createJwtAuthenticator<undefined>({ getSecret: () => "s" });
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-next-user-"));
    const srv = await createStandaloneSyncbaseServer({ workspaceId: "org", models: [Memo], dataDir: dir, port: 0, authenticate: (req) => auth(req, undefined) });
    const shared = createInProcessHost({ models: [Memo], wasm: await loadSyncbaseWasm() as unknown as RustWasmModule, opfsOptions: { getOpfsRoot: async () => null } });
    const tab = (userId: string) => new SyncedStore({ userId, models: [Memo], syncGroups: "all",
      host: { connect: shared.connect, dbName: shared.dbName, upstream: true, transport: { baseUrl: srv.url, token: () =>
        signSyncbaseToken({ sub: userId, workspaceId: "org", syncGroups: [userId, "team"] }, "s") } } });
    const shown = (s: SyncedStore) => s.query(Memo).all().map((m) => m.text).sort().join();
    const alice = tab("alice"), idle = tab("alice"), bob = tab("bob");
    const write = (s: SyncedStore, text: string, group: string) => s.create(Memo, { text }, { id: rid(text), syncGroups: [group] }).save().then(() => "saved", String);
    try {
      await alice.connect();
      for (const s of [alice, idle]) await s.preload(s.query(Memo));
      for (const group of ["alice", "team"]) await write(alice, `alice's in ${group}`, group);
      await until(() => alice.pendingCount === 0 && shown(idle) === "alice's in alice,alice's in team", "the commits", 1000);
      // While she is online, and with an unsent edit of hers, both in a group he has too.
      await expect(bob.connect()).rejects.toThrow("clearPersistence()");
      alice.disconnect();
      expect(await write(alice, "unsent", "team")).toBe("saved");
      await expect(bob.connect()).rejects.toThrow("clearPersistence()");
      expect(await write(bob, "too early", "team")).toContain("clearPersistence()");

      await bob.clearPersistence();
      await bob.connect();
      await bob.preload(bob.query(Memo));
      expect(await write(idle, "late", "team")).toContain("clearPersistence()");
      await write(bob, "bob's in team", "team");
      await until(() => bob.pendingCount === 0, "bob's commit", 1000);
      await shared.settled();
      expect([bob, alice, idle].map(shown)).toEqual(["alice's in team,bob's in team", "", ""]);
    } finally {
      for (const s of [alice, idle, bob]) s.dispose();
      shared.host.dispose();
      srv.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test.each(["standalone", "cluster", "worker"])("%s refuses a token for another user than the request names", async (route) => {
    const zoe = "zoë 1%", dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-named-"));
    // An app's own `authenticate`, which looks at the token alone.
    const authenticate = (req: Request) => req.headers.get("authorization") === "Bearer t" || req.url.includes("token=t")
      ? { workspaceId: "org", userId: zoe, syncGroups: ["g"] } : null;
    const worker = createSyncbaseWorker<unknown>({ schema: buildSchemaDescriptor([Memo]), authenticate: async (req) => authenticate(req), getR2: () => { throw new Error("accepted"); },
      getSequencer: () => { throw new Error("accepted"); }, upgradeToFanout: async () => new Response("accepted") });
    const server = route === "standalone" ? await createStandaloneSyncbaseServer({ workspaceId: "org", models: [Memo], dataDir: dir, port: 0, authenticate })
      : route === "cluster" ? await startCluster("follower", { authenticate }) : null;
    const url = !server ? "http://worker" : "url" in server ? server.url : server.replicas[0]!.url;
    const status = async (query: string, user?: string) => {
      const request = new Request(`${url}/sync/bootstrap${query}`, { headers: { authorization: "Bearer t", ...(user !== undefined && { "x-user": user }) } });
      return server ? (await fetch(request)).status : worker.fetch(request, {}).then((r) => r.status, () => 200);
    };
    try {
      const name = encodeURIComponent(zoe);
      for (const [query, user] of [["", undefined], ["", name], [`?user=${name}`, undefined], [`?user=${name}`, "other"]] as const) expect([query, user, await status(query, user)]).not.toContain(401);
      for (const [query, user] of [["", "other"], ["", ""], ["", "%"], ["?user=other", undefined], ["?user=", undefined], ["?user=other", name]] as const) expect([query, user, await status(query, user)]).toContain(401);
      if (!server) return;
      const as = (userId: string) => new WebSocketSyncTransport({ baseUrl: url, token: "t", userId, autoReconnect: false });
      const connect = (t: WebSocketSyncTransport) => t.connect({ clientId: "c", userId: t.userId!, syncGroups: ["g"], subscriptions: [], lastSeq: 0 });
      await expect(connect(as("other"))).rejects.toThrow();
      const own = as(zoe);
      expect((await own.fetchBootstrap(["g"])).rows).toEqual([]);
      await connect(own);
      await own.disconnect();
    } finally {
      if (server) await server.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("a user whose connections the server ended gets the rows back if it still accepts them", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-ended-"));
    let accepts = true, connects = 0;
    const srv = await createStandaloneSyncbaseServer({ workspaceId: "org", models: [Memo], dataDir: dir, port: 0,
      authenticate: () => { connects++; return accepts ? { workspaceId: "org", userId: "alice", syncGroups: ["a", "b"] } : null; } });
    const wasm = await loadSyncbaseWasm() as unknown as RustWasmModule;
    const hosts = [0, 1].map(() => createInProcessHost({ models: [Memo], wasm, retryBaseDelayMs: 5, opfsOptions: { getOpfsRoot: async () => null } }));
    const tab = (host: number, syncGroups: string[] | "all") => new SyncedStore({ models: [Memo], userId: "alice", syncGroups,
      host: { connect: hosts[host]!.connect, dbName: hosts[host]!.dbName, upstream: true, transport: { baseUrl: srv.url } } });
    const stores = [tab(0, ["a"]), tab(0, ["b"]), tab(1, "all")];
    const shown = (texts: string) => () => stores.every((s) => s.query(Memo).all().map((m) => m.text).sort().join() === texts);
    try {
      for (const store of stores) {
        void store.preload(store.query(Memo)).catch(() => {});
        await store.connect();
      }
      for (const [text, syncGroups] of [["a", ["a"]], ["b", ["b"]], ["public", []]] as const) await stores[2]!.create(Memo, { text }, { id: rid(text), syncGroups: [...syncGroups] }).save();
      await until(shown("a,b,public"), "the rows", 1000);
      expect(srv.fanout.disconnectUser("alice")).toBe(2);
      await until(shown("public"), "the rows of its groups leave", 1000);
      await until(shown("a,b,public"), "they come back", 1000);
      await until(() => stores.every((s) => s.connectionState === "connected"), "both connections", 1000);
      await stores[2]!.create(Memo, { text: "c" }, { id: rid("c"), syncGroups: ["a"] }).save();
      await until(shown("a,b,c,public"), "a later write", 1000);

      accepts = false;
      expect(srv.fanout.disconnectUser("alice")).toBe(2);
      await until(shown("public"), "the rows of its groups leave", 1000);
      const before = connects;
      await until(() => connects > before + 2, "refused connections", 2000);
      expect(shown("public")()).toBe(true);
    } finally {
      for (const store of stores) store.dispose();
      for (const { host } of hosts) host.dispose();
      srv.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test.each([["with an empty workspace", 0], ["and is where the client was", 5], ["and is ahead of the client", 7]])("a client follows a server that started over %s", async (_, events) => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-reset-"));
    const open = (port = 0) => createStandaloneSyncbaseServer({ workspaceId: "org", models: [Memo], dataDir: dir, port,
      authenticate: (req) => ({ workspaceId: "org", userId: new URL(req.url).searchParams.get("user") ?? req.headers.get("x-user")!, syncGroups: ["g"] }) });
    let srv = await open();
    const { port, url } = srv;
    const store = (userId: string) => transportStore({ models: [Memo], userId, syncGroups: ["g"],
      transport: new WebSocketSyncTransport({ baseUrl: url, userId, reconnectBaseDelayMs: 5 }) });
    const ann = store("ann"), bob = store("bob");
    const texts = () => ann.query(Memo).all().map((m) => m.text);
    try {
      await ann.connect();
      for (let i = 0; i < 5; i++) await ann.create(Memo, { text: `old ${i}` }, { id: rid(`old${i}`), syncGroups: ["g"] }).save();
      await until(() => ann.pendingCount === 0, "commits", 1000);
      expect(texts()).toHaveLength(5);
      srv.close();
      rmSync(dir, { recursive: true, force: true });
      // Elsewhere, so that ann only meets it with these events in.
      srv = await open();
      const seeder = transportStore({ models: [Memo], userId: "eve", syncGroups: ["g"], transport: new WebSocketSyncTransport({ baseUrl: srv.url, userId: "eve" }) });
      await seeder.connect();
      const want = Array.from({ length: events }, (_, i) => `new ${i}`);
      for (const text of want) await seeder.create(Memo, { text }, { id: rid(text), syncGroups: ["g"] }).save();
      await until(() => seeder.pendingCount === 0, "the new events", 1000);
      seeder.dispose();
      srv.close();
      srv = await open(port);
      await until(() => texts().sort().join() === want.join(), "the new workspace", 2000);
      await bob.connect();
      await bob.create(Memo, { text: "newest" }, { id: rid("newest"), syncGroups: ["g"] }).save();
      await until(() => texts().sort().join() === [...want, "newest"].join(), "its next write", 1000);
    } finally {
      ann.dispose();
      bob.dispose();
      srv.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("a browser on another origin may send every header the client sends", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-node-test-"));
    const secret = "node-adapter-test-secret";
    const auth = createJwtAuthenticator<Record<string, never>>({ getSecret: () => secret });
    const srv = await createStandaloneSyncbaseServer({
      workspaceId: "selfhosted-ws",
      models: [Memo],
      dataDir: tmpDir,
      port: 0,
      authenticate: (req) => auth(req, {}),
    });
    const realFetch = globalThis.fetch;
    try {
      const token = await signSyncbaseToken({ sub: "alice", workspaceId: "selfhosted-ws", syncGroups: ["team:all"] }, secret);
      // What the client really sends on a first load.
      const sent = new Set<string>();
      globalThis.fetch = ((input: Parameters<typeof fetch>[0], init?: RequestInit) => {
        for (const name of new Headers(init?.headers).keys()) sent.add(name);
        return realFetch(input, init);
      }) as typeof fetch;
      await new WebSocketSyncTransport({ baseUrl: srv.url, token, userId: "alice" }).fetchBootstrap(["team:all"]);
      globalThis.fetch = realFetch;
      expect(sent.has("authorization")).toBe(true);

      // The browser asks first; a header missing from the answer blocks the request.
      const preflight = await fetch(`${srv.url}/sync/bootstrap`, {
        method: "OPTIONS",
        headers: { origin: "http://localhost:5173", "access-control-request-method": "GET", "access-control-request-headers": [...sent].join(", ") },
      });
      const allowed = new Set((preflight.headers.get("access-control-allow-headers") ?? "").split(",").map((h) => h.trim().toLowerCase()));
      expect(preflight.headers.get("access-control-allow-origin")).toBe("*");
      expect([...sent].filter((h) => !allowed.has(h))).toEqual([]);
    } finally {
      globalThis.fetch = realFetch;
      srv.close();
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

test("autoCompaction indexes a workspace and its scopes again after a change to the models, before anything is written", async () => {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "sb-reindex-")), objectStore = new MemoryObjectStore();
  const open = async (indexed: boolean) => {
    const issue = scoped.models.Issue!, models = { ...scoped.models, Issue: { ...issue, fields: issue.fields.map(f => f.name === "title" ? { ...f, indexed } : f) } };
    return createStandaloneSyncbaseServer({ workspaceId: "org", schema: { models }, dataDir, objectStore, port: 0, autoCompaction: true,
      authenticate: () => ({ workspaceId: "org", userId: "alice", syncGroups: acl.syncGroups }), authorizeScope: () => ({ allowed: true, acl }) });
  };
  let server = await open(false);
  try {
    const scope = server.getScope("session:eng", acl);
    await scope.commitBatch(entry("one", [{ op: "put", model: "Issue", id: rid("a"), fields: { teamId: "eng", title: "kept" }, syncGroups: [] }]));
    await scope.sequencer.flushL0ToR2();
    server.close();
    server = await open(true);
    const ask = () => fetch(`${server.url}/sync/scopes/session%3Aeng/query`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ model: "Issue" }) });
    await until(async () => (await ask()).ok, "the index");
    expect((await (await ask()).json() as { hits: { id: string }[] }).hits.map(h => h.id)).toEqual([rid("a")]);
  } finally { server.close(); rmSync(dataDir, { recursive: true, force: true }); }
});

for (const where of ["disk", "S3"] as const) {
  test(`a file streams to ${where} and back, and one that stops halfway leaves nothing`, async () => {
    const dataDir = mkdtempSync(path.join(os.tmpdir(), "sb-files-")), s3 = startMockS3("b");
    const store = where === "disk" ? new FileSystemObjectStore(dataDir) : new S3ObjectStore({ endpoint: `http://127.0.0.1:${s3.server.port}`, bucket: "b", accessKeyId: "a", secretAccessKey: "s" });
    const srv = await createStandaloneSyncbaseServer({ workspaceId: "org", models: [Memo], dataDir, objectStore: store, port: 0, maxFileBytes: 200 * 1024 * 1024, authenticate: () => ({ workspaceId: "org", userId: "alice", syncGroups: [] }) });
    const kept = async () => (await store.list({ prefix: "" })).objects.filter((o) => o.key.includes("/files/")).map((o) => o.size);
    try {
      const files = new SyncbaseFiles({ baseUrl: srv.url }), bytes = new Uint8Array(3 * 1024 * 1024 + 1).map((_, i) => i * 31 + (i >> 16));
      const { id, size } = await files.upload(bytes);
      expect(size).toBe(bytes.length);
      expect(Bun.hash(await (await files.download(id)).arrayBuffer())).toBe(Bun.hash(bytes));
      // Bun's own limit is 128 MB.
      if (where === "disk") expect((await files.upload(new Uint8Array(130 * 1024 * 1024))).size).toBe(130 * 1024 * 1024);
      // Larger than one request: in parts, which nobody reaches by themselves any more.
      const large = new Uint8Array(40 * 1024 * 1024 + 7).map((_, i) => i * 31 + (i >> 16)), sent: string[] = [], real = globalThis.fetch;
      globalThis.fetch = (async (input: string, init?: RequestInit) => {
        const res = await real(input, init);
        if (init?.method === "POST") sent.push((await res.clone().json() as { id: string }).id);
        return res;
      }) as typeof fetch;
      let whole;
      try { whole = await files.upload(new Blob([large]).stream(), { size: large.length, name: "large" }); } finally { globalThis.fetch = real; }
      expect([sent.length, whole.size, whole.name]).toEqual([4, large.length, "large"]);
      expect(Bun.hash(await (await files.download(whole.id)).arrayBuffer())).toBe(Bun.hash(large));
      // The parts are of 16 MiB, and this range has the end of one, all of the next and the start of the last.
      const from = 16 * 1024 * 1024 - 5, to = 32 * 1024 * 1024 + 5;
      const some = await fetch(`${srv.url}/sync/files/${whole.id}`, { headers: { range: `bytes=${from}-${to}` } });
      expect([some.status, some.headers.get("content-range")]).toEqual([206, `bytes ${from}-${to}/${large.length}`]);
      expect(Bun.hash(await some.arrayBuffer())).toBe(Bun.hash(large.slice(from, to + 1)));
      expect(await (await fetch(`${srv.url}/sync/files/${id}`, { headers: { range: "bytes=-4" } })).bytes()).toEqual(bytes.slice(-4));
      await expect(files.download(sent[0]!)).rejects.toMatchObject({ status: 404 });
      expect((await fetch(`${srv.url}/sync/files?part=${whole.id}`, { method: "POST" })).status).toBe(404);
      const others = await kept();
      await expect(files.upload(new Blob([large]).stream(), { size: large.length + 1 })).rejects.toThrow("fewer");
      expect(await kept()).toEqual(others);
      await files.delete(whole.id);
      expect((await kept()).length).toBe(others.length - 4);
      const before = await kept(), half = await Bun.connect({ hostname: "127.0.0.1", port: srv.port!, socket: { data() {} } });
      half.write(`POST /sync/files HTTP/1.1\r\nHost: x\r\nContent-Length: 100000\r\n\r\n${"x".repeat(50_000)}`);
      await Bun.sleep(200);
      half.terminate();
      await Bun.sleep(500);
      expect(await kept()).toEqual(before);
      // Without its size: from the client, and in one request.
      const client = (body: ReadableStream<Uint8Array>) => files.upload(body);
      const plain = async (body: ReadableStream<Uint8Array>) => (await fetch(`${srv.url}/sync/files`, { method: "POST", body })).json() as Promise<{ id: string; size: number }>;
      // Exactly one piece, and one byte more: the client cuts at 16 MiB and the server at 8.
      for (const [send, length] of [[client, 16 * 1024 * 1024], [client, 16 * 1024 * 1024 + 1], [plain, 0], [plain, 8 * 1024 * 1024], [plain, 8 * 1024 * 1024 + 1]] as const) {
        const file = await send(new Blob([large.slice(0, length)]).stream());
        expect(file.size).toBe(length);
        expect(Bun.hash(await (await files.download(file.id)).arrayBuffer())).toBe(Bun.hash(large.slice(0, length)));
        await files.delete(file.id);
      }
      expect(await kept()).toEqual(before);
      const cut = await Bun.connect({ hostname: "127.0.0.1", port: srv.port!, socket: { data() {} } });
      cut.write("POST /sync/files HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n");
      await Bun.sleep(100);
      cut.terminate();
      await Bun.sleep(200);
      expect(await kept()).toEqual(before);
    } finally { srv.close(); s3.server.stop(true); rmSync(dataDir, { recursive: true, force: true }); }
  });
}
