import { test, expect } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { WebSocketSyncTransport } from "@syncbase/client";
import { scopeStoragePrefix, scopeTombstoneKey } from "@syncbase/runtime";
import { scoped, docs, targets } from "../../runtime/test/scope-helpers.ts";
import { createStandaloneSyncbaseServer } from "../src/index.ts";
import { GROUPS, startCluster, until } from "./cluster-suite.ts";

test("standalone scope outbox and search tail survive reopening the SQLite databases", async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "syncbase-scopes-"));
  const acl = { aclSeq: 1, syncGroups: GROUPS };
  const open = () => createStandaloneSyncbaseServer({ workspaceId: "org", dataDir, schema: scoped,
    authenticate: () => ({ workspaceId: "org", userId: "u", syncGroups: GROUPS }),
    authorizeScope: () => ({ allowed: true, acl }), projectionTargets: targets,
    resolveQueryOnlyPartitions: () => ["_search"],
    searchProjection: {
      projector: ({ rows }) => ({ upserts: rows.map(({ key }) => ({ model: "Doc", id: key.id, fields: { teamId: "eng", title: key.id } })), deletes: [] }),
      sink: { emit: event => server.ingestSearchProjection("_search", [event]) },
    },
  });
  let server: Awaited<ReturnType<typeof createStandaloneSyncbaseServer>> = await open();
  try {
    const headers = { "content-type": "application/json" };
    const op = { op: "put", model: "Issue", id: "m", fields: { teamId: "eng" }, syncGroups: [] };
    const response = await fetch(`${server.url}/sync/scopes/session%3Aeng/mutate`, { method: "POST", headers,
      body: JSON.stringify({ mutations: [{ op, localSeq: 1, clientEventId: "new" }] }) });
    expect(await response.json()).toMatchObject({ headSeq: 1 });
    server.close();
    server = await open();
    await server.scopeRoom("session:eng", acl).flushSearchProjection();
    server.close();
    server = await open();
    const search = await fetch(`${server.url}/sync/query`, { method: "POST", headers, body: JSON.stringify({ model: "Doc" }) });
    expect(await search.json()).toMatchObject({ hits: [{ id: "m" }] });
  } finally {
    server.close();
    rmSync(dataDir, { recursive: true, force: true });
  }
});

test("scope lease, remote relays, cold snapshots and takeover use the scope prefix", async () => {
  const acl = { aclSeq: 1, syncGroups: GROUPS };
  const c = await startCluster("follower", { schema: scoped, authorizeScope: () => ({ allowed: true, acl }),
    streamCoalescing: { fields: ["Issue.title"], flushIntervalMs: 10000 }, projectionTargets: targets,
    resolveQueryOnlyPartitions: () => ["_search"] });
  const key = "session:eng", prefix = scopeStoragePrefix("org", key), path = "/sync/scopes/session%3Aeng";
  const [a, b] = c.replicas;
  const sockets = [a!, b!].map(r => new WebSocketSyncTransport({ baseUrl: r.url, syncPathPrefix: path, token: "org|probe", autoReconnect: false }));
  try {
    expect((await c.get(a!, "org", `${path}/bootstrap`)).status).toBe(200);
    expect(await c.store.get(`${prefix}/own.json`)).toBeNull();
    await Promise.all(sockets.map((ws, i) => ws.connect({ clientId: `c${i}`, userId: "probe", syncGroups: GROUPS, lastSeq: 0, subscriptions: [] })));
    expect(await c.store.get(`${prefix}/own.json`)).toBeTruthy();
    const owner = c.replicas.find(r => r.scopeRoom("org", key))!;
    const observer = b === owner ? 1 : 0;
    const writer = sockets[1 - observer]!;
    const tokens: string[] = [], seqs: number[] = [];
    sockets[observer]!.onStreamRelay(f => tokens.push(f.value));
    sockets[observer]!.onServerBatch(batch => seqs.push(...batch.events.map(e => e.seq)));
    const row = { model: "Issue", id: "m" };
    await writer.sendMutations([{ localSeq: 1, clientEventId: "a", op: { ...row, op: "put", syncGroups: GROUPS, fields: { teamId: "eng", title: "first" } } }]);
    await until(() => seqs.includes(1), "initial remote put", 1500);
    await writer.sendMutations([{ localSeq: 2, clientEventId: "b", op: { ...row, op: "patch", fields: { title: "token" } } }]);
    await until(() => tokens.includes("token"), "remote relay", 1500);
    await writer.sendMutations([{ localSeq: 3, clientEventId: "c", op: { ...row, op: "patch", fields: { title: "token 2" } } }]);
    await writer.sendMutations([{ localSeq: 4, clientEventId: "d", op: { ...row, op: "patch", fields: { votes: 1 } } }]);
    await until(() => seqs.includes(4), "remote barrier before the stream timer", 1500);
    expect(tokens).toEqual(["token", "token 2"]);
    expect((await owner.scopeRoom("org", key)!.readScopeDelta(1)).events).toMatchObject([
      { seq: 2, fieldStreamFence: { title: { state: "open" } } }, { seq: 3, coalescedClientEventIds: ["b", "c"] }, { seq: 4, op: { fields: { votes: 1 } } },
    ]);
    await writer.sendMutations([{ localSeq: 5, clientEventId: "e", op: { ...row, op: "patch", fields: { title: "last token" } } }]);
    await until(() => tokens.includes("last token"), "last preview", 1500);
    writer.disconnect();
    await until(() => seqs.includes(6), "disconnect flush", 1500);
    await owner.updateScopeAcl("org", key, { ...acl, aclSeq: 2 });
    expect(await c.store.get(`${prefix}/scope-meta.json`)).toBeTruthy();
    await c.crash(owner);
    const next = c.live()[0]!;
    expect((await next.updateScopeAcl("org", key, acl))?.aclSeq).toBe(2);
    expect(await (await c.get(next, "org", `${path}/bootstrap`)).text()).toContain("last token");
    const upsert = docs(1, 2);
    await next.ingestSearchProjection("org", "_search", [{ ...upsert, scopeSyncGroups: GROUPS }]);
    const search = await fetch(`${c.live()[1]!.url}/sync/query`, {
      method: "POST", headers: { authorization: "Bearer org|probe", "content-type": "application/json" },
      body: JSON.stringify({ model: "Doc", distinctBy: "teamId", includeTotal: true }),
    });
    expect(await search.json()).toMatchObject({ total: 1, hits: [{ id: "eng-0" }], headSeq: 2, partitionSeqs: { _search: 2 } });
    await next.deleteScope("org", key, 0);
    expect(await c.store.get(scopeTombstoneKey("org", key))).toBeTruthy();
    expect((await c.get(next, "org", `${path}/bootstrap`)).status).toBe(410);
  } finally {
    for (const ws of sockets) ws.disconnect();
    await c.close();
  }
});

test("failed projection cannot hide acknowledged WAL; GC resumes terminal delivery after owner loss", async () => {
  const acl = { aclSeq: 1, syncGroups: GROUPS };
  const key = "session:eng", prefix = scopeStoragePrefix("org", key), path = "/sync/scopes/session%3Aeng";
  const delivered: string[] = [];
  let down = true;
  const c = await startCluster("epoch", { schema: scoped, authorizeScope: () => ({ allowed: true, acl }),
    searchProjection: { projector: () => ({ upserts: [], deletes: [] }), sink: { async emit(event) {
      if (down) throw new Error("queue down");
      delivered.push(event.kind);
    } } },
  });
  try {
    const first = c.live()[0]!;
    const op = { op: "put", model: "Issue", id: "m", fields: { teamId: "eng" }, syncGroups: GROUPS };
    const write = await fetch(`${first.url}${path}/mutate`, { method: "POST",
      headers: { authorization: "Bearer org|probe", "content-type": "application/json" },
      body: JSON.stringify({ mutations: [{ op, localSeq: 1, clientEventId: "seed" }] }) });
    expect(await write.json()).toMatchObject({ headSeq: 1 });
    const owner = c.live().find(r => r.scopeRoom("org", key))!;
    await owner.evictIdle({ idleMs: 0 });
    const other = c.live().find(r => r !== owner)!;
    expect(await (await c.get(other, "org", `${path}/bootstrap`)).json()).toMatchObject({ headSeq: 1, rows: [{ key: { id: "m" } }] });
    const active = c.live().find(r => r.scopeRoom("org", key))!;
    await expect(active.deleteScope("org", key, 0)).rejects.toThrow("queue down");
    await c.crash(active);
    down = false;
    const next = c.live()[0]!;
    await next.runGc({ dryRun: true });
    expect(delivered).toBeEmpty();
    expect((await next.runGc()).errors).toBeEmpty();
    expect(delivered).toEqual(["scopeDelete"]);
    expect(await c.keys(`${prefix}/`)).toBeEmpty();
    expect(await next.deleteScope("org", key)).toEqual({ finalSeq: 1 });
    expect(await c.keys(`${prefix}/`)).toBeEmpty();
  } finally { await c.close(); }
});
