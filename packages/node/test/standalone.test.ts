import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  Model,
  WebSocketSyncTransport,
  field,
  model,
} from "@syncbase/client";
import { transportStore } from "../../client/test/transport-store.ts";
import { createJwtAuthenticator, signSyncbaseToken } from "@syncbase/runtime";
import { createStandaloneSyncbaseServer } from "../src/index.ts";
import { startCluster, until } from "./cluster-suite.ts";
import { rid } from "../../client/test/rid.ts";

@model({ name: "Memo", loadStrategy: "instant" })
class Memo extends Model {
  @field() accessor text = "";
}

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
      // Of the groups asked for, the server names those the user has.
      expect((await client.fetchBootstrap(["A", "C"])).syncGroups).toEqual(["A"]);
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
        repair: async (_target, _signal, groups) => { given = groups; } });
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
