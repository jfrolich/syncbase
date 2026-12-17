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
    const observer = a === owner ? 1 : 0;
    const writer = sockets[1 - observer]!;
    const tokens: string[] = [], seqs: number[] = [];
    sockets[observer]!.onStreamRelay(f => tokens.push(f.fields.title!));
    sockets[observer]!.onServerBatch(batch => seqs.push(...batch.events.map(e => e.seq)));
    const row = { model: "Issue", id: "m" };
    await writer.sendMutations([{ localSeq: 1, clientEventId: "a", op: { ...row, op: "put", syncGroups: GROUPS, fields: { teamId: "eng", title: "first" } } }]);
    await until(() => seqs.includes(1), "initial remote put", 1500);
    await writer.sendMutations([{ localSeq: 2, clientEventId: "b", op: { ...row, op: "patch", fields: { title: "token" } } }]);
    await until(() => tokens.includes("token"), "remote relay", 1500);
    writer.disconnect();
    await until(() => seqs.includes(2), "disconnect flush", 1500);
    await owner.updateScopeAcl("org", key, { ...acl, aclSeq: 2 });
    expect(await c.store.get(`${prefix}/scope-meta.json`)).toBeTruthy();
    await c.crash(owner);
    const next = c.live()[0]!;
    expect((await next.updateScopeAcl("org", key, acl))?.aclSeq).toBe(2);
    expect(await (await c.get(next, "org", `${path}/bootstrap`)).text()).toContain("token");
    const upsert = docs(1, 2);
    await next.ingestSearchProjection("org", "_search", [{ ...upsert, scopeSyncGroups: GROUPS }]);
    const search = await fetch(`${c.live()[1]!.url}/sync/query`, {
      method: "POST", headers: { authorization: "Bearer org|probe", "content-type": "application/json" },
      body: JSON.stringify({ model: "Doc", distinctBy: "teamId", includeTotal: true }),
    });
    expect(await search.json()).toMatchObject({ total: 1, hits: [{ id: "eng-0" }] });
    await next.deleteScope("org", key, 0);
    expect(await c.store.get(scopeTombstoneKey("org", key))).toBeTruthy();
    expect((await c.get(next, "org", `${path}/bootstrap`)).status).toBe(410);
  } finally {
    for (const ws of sockets) ws.disconnect();
    await c.close();
  }
});
