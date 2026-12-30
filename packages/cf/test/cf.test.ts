import { describe, expect, setSystemTime, test } from "bun:test";
import { Database } from "bun:sqlite";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type SchemaDescriptor,
  defineCommand,
  subscriptionHash,
} from "@syncbase/client";
import {
  type DurableObjectStateLike,
  EdgeSegmentReader,
  type HibernatableWebSocket,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  type CloudflareBindings,
  createCloudflareSyncbase,
  createSyncbaseWorker,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

/** Real SQLite adapter using `bun:sqlite` matching Cloudflare DO `ctx.storage.sql`. */
function createBunSqliteStorage(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    transactionSync: fn => db.transaction(fn).immediate(),
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      const isSelect = /^\s*SELECT/i.test(query);
      if (isSelect) {
        const rows = stmt.all(...(bindings as any[])) as T[];
        return { toArray: () => rows };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
  };
}

class MockHibernatableSocket implements HibernatableWebSocket {
  attachment: unknown = null;
  sent: string[] = [];
  closed = false;

  send(message: string | ArrayBuffer): void {
    this.sent.push(typeof message === "string" ? message : new TextDecoder().decode(message));
  }
  close(): void {
    this.closed = true;
  }
  serializeAttachment(attachment: unknown): void {
    this.attachment = JSON.parse(JSON.stringify(attachment));
  }
  deserializeAttachment(): unknown {
    return this.attachment;
  }
}

const schema: SchemaDescriptor = {
  models: {
    Todo: {
      name: "Todo",
      loadStrategy: "partial",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        { name: "votes", fieldType: "number", indexed: false, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

const incrementVotes = defineCommand<{ delta: number }>({
  name: "incrementVotes",
  model: "Todo",
  apply: ({ model, id, current, payload }) => {
    const prev =
      current?.fields.votes?.kind === "scalar" ? Number(current.fields.votes.value ?? 0) : 0;
    return [{ op: "patch", model, id, fields: { votes: prev + payload.delta } }];
  },
});

describe("@syncbase/cf (DO Sequencer + R2 segments + Compactor + Fan-out DO)", () => {
  test("the app factory routes a retry through fan-out after the sequencer wakes", async () => {
    const host = createCloudflareSyncbase({ schema, serverCommands: [{ name: "claim", model: "Todo",
      execute: ({ model, id, userId }) => ({ mutations: [{ op: "put", model, id, fields: { title: userId }, syncGroups: [] }] }) }] },
    { DurableObject: class {}, wasm: await loadSyncbaseWasm(),
      authenticate: async () => ({ workspaceId: "w", userId: "alice", syncGroups: [] }) });
    expect(Object.keys(host).sort()).toEqual(["FanoutDO", "ScopeDO", "SequencerDO", "fetch", "revokeAccess", "scheduled"]);
    function state() {
      const sql = createBunSqliteStorage();
      return { id: { name: "w" }, storage: { sql, transactionSync: sql.transactionSync! }, waitUntil() {} };
    }
    const ctx = state();
    const env: CloudflareBindings = { SYNCBASE_R2: new MemoryR2Bucket(),
      SEQUENCER: { getByName: () => owner }, FANOUT: { getByName: () => fanout } };
    let owner = new host.SequencerDO(ctx, env);
    const fanout = new host.FanoutDO(state(), env);
    const op = { op: "command", name: "claim", model: "Todo", id: rid("t"), payload: {} };
    const submit = async () => (await host.fetch(new Request("https://example.org/sync/mutate", { method: "POST",
      body: JSON.stringify({ mutations: [{ op, localSeq: 1, clientEventId: "x" }] }) }), env)).json();
    expect(await submit()).toMatchObject({ ackedClientEventIds: ["x"], events: [], headSeq: 0 });
    owner = new host.SequencerDO({ ...ctx, id: {} }, env);
    expect(await submit()).toMatchObject({ ackedClientEventIds: ["x"], events: [], headSeq: 0 });
    expect(await owner.getHeadSeq!([])).toMatchObject({ headSeq: 1 });
  });

  test("a request whose object restarts gets a 503 to send again, unless the object is overloaded", async () => {
    const host = createCloudflareSyncbase({ schema }, { DurableObject: class {}, wasm: await loadSyncbaseWasm(), authenticate: async () => ({ workspaceId: "w", userId: "alice", syncGroups: [] }) });
    const ask = (reason: object) => host.fetch(
      new Request("https://example.org/sync/delta?sinceSeq=0"),
      { SYNCBASE_R2: new MemoryR2Bucket(), SEQUENCER: { getByName: () => { throw Object.assign(new Error("reset"), reason); } }, FANOUT: {} } as unknown as CloudflareBindings);
    const res = await ask({ retryable: true });
    expect([res.status, res.headers.get("retry-after")]).toEqual([503, "1"]);
    // One with too much to do gets no more.
    await expect(ask({ retryable: true, overloaded: true })).rejects.toThrow("reset");
    await expect(ask({})).rejects.toThrow("reset");
  });

  test("revokeAccess ends a user's connections to the workspace and its scopes, or takes groups from them", async () => {
    const host = createCloudflareSyncbase({ schema }, { DurableObject: class {}, wasm: await loadSyncbaseWasm(), authenticate: async () => null });
    const scope = { revoked: [] as unknown[], revokeUser: async (...args: unknown[]) => { scope.revoked.push(args); } };
    const sockets: MockHibernatableSocket[] = [];
    const sql = createBunSqliteStorage();
    const env = { SEQUENCER: {}, FANOUT: { getByName: () => fanout }, SCOPE: { getByName: (name: string) => { scope.revoked.push(name); return scope; } } } as unknown as CloudflareBindings;
    const fanout = new host.FanoutDO({ id: { name: "w" }, storage: { sql, transactionSync: sql.transactionSync! }, waitUntil() {}, getWebSockets: () => sockets.filter((s) => !s.closed) }, env);
    const open = (userId: string) => {
      const ws = new MockHibernatableSocket();
      ws.serializeAttachment({ clientId: userId, userId, syncGroups: ["team:a", "team:b"], subscriptions: [] });
      sockets.push(ws);
      return ws;
    };
    const alice = open("alice"), bob = open("bob");
    await fanout.noteScope("alice", "session:1");
    await fanout.noteScope("alice", "session:old", Date.now() - 1);
    await fanout.noteScope("bob", "session:2");
    await host.revokeAccess(env, { workspaceId: "w", userId: "alice", syncGroups: ["team:a"] });
    expect(alice.closed).toBe(false);
    expect(alice.attachment).toMatchObject({ syncGroups: ["team:b"] });
    expect(scope.revoked).toEqual([JSON.stringify(["w", "session:1"]), ["alice", ["team:a"]]]);
    scope.revoked = [];
    await host.revokeAccess(env, { workspaceId: "w", userId: "alice" });
    expect([alice.closed, bob.closed]).toEqual([true, false]);
    expect(JSON.parse(alice.sent.at(-1)!)).toEqual({ type: "revoke", removedGroups: "all" });
    expect(scope.revoked).toEqual([JSON.stringify(["w", "session:1"]), ["alice", undefined]]);
  });

  function fileWorker(r2: MemoryR2Bucket, maxFileBytes?: number, secret?: string) {
    return createSyncbaseWorker({
      schema,
      maxFileBytes,
      getFileSigningSecret: secret ? () => secret : undefined,
      authenticate: async (req) => req.headers.has("authorization")
        ? { workspaceId: "ws", userId: "alice", syncGroups: ["team:a"] } : null,
      getR2: () => r2,
      getSequencer: () => { throw new Error("File requests must not wake the sequencer"); },
      upgradeToFanout: async () => new Response("ws"),
    });
  }

  test("file uploads require authentication, an explicit limit and authorized groups before writing R2", async () => {
    const r2 = new MemoryR2Bucket();
    const url = "https://sync.example/sync/files";
    const headers = { authorization: "Bearer alice" };
    const enabled = fileWorker(r2, 3);
    const preflight = await enabled.fetch(new Request(url, { method: "OPTIONS" }), {});
    expect(preflight.headers.get("access-control-allow-methods")).toContain("DELETE");
    expect((await enabled.fetch(new Request(url, { method: "POST" }), {})).status).toBe(401);
    const post = (query: string, body: string) => new Request(url + query, { method: "POST", headers: { ...headers, "content-length": String(body.length) }, body });
    expect((await fileWorker(r2).fetch(post("", "ok"), {})).status).toBe(404);
    expect((await enabled.fetch(post("?name=..%2Fmanifest.json", "ok"), {})).status).toBe(400);
    expect((await enabled.fetch(post("?syncGroup=team:a&syncGroup=team:b", "ok"), {})).status).toBe(403);
    expect((await enabled.fetch(post("", "abcd"), {})).status).toBe(413);
    // One that does not say its length is refused once it is too long.
    const stream = (body: string) => new Request(url, { method: "POST", headers, body: new Blob([body]).stream() });
    expect((await enabled.fetch(stream("abcd"), {})).status).toBe(413);
    expect(r2.keys()).toEqual([]);
    expect(await (await enabled.fetch(stream("ab"), {})).json()).toMatchObject({ size: 2 });
    expect((await enabled.fetch(post("", "abc"), {})).status).toBe(201);

    // A metadata write can land and then time out. Only the first upload should remain.
    const original = r2.keys();
    const put = r2.put.bind(r2);
    r2.put = async (key, value, opts) => {
      const saved = await put(key, value, opts);
      if (key.endsWith(".json")) throw new Error("timeout");
      return saved;
    };
    expect((await enabled.fetch(post("", "xyz"), {})).status).toBe(502);
    expect(r2.keys()).toEqual(original);
  });

  test("a download can ask for a range, also of a file in parts", async () => {
    const worker = fileWorker(new MemoryR2Bucket(), 100, "file-test"), url = "https://sync.example/sync/files", headers = { authorization: "Bearer alice" };
    const post = async (query: string, body: string) => (await (await worker.fetch(new Request(url + query, { method: "POST", headers: { ...headers, "content-length": String(body.length) }, body }), {})).json() as { id: string }).id;
    const whole = await post("", "0123456789"), joined = await post(`?part=${await post("", "012")}&part=${await post("", "3")}&part=${await post("", "456789")}`, "");
    const { link } = await (await worker.fetch(new Request(`${url}/${joined}/sign`, { method: "POST", headers }), {})).json() as { link: string };
    for (const [at, id] of [[`/${whole}`, whole], [`/${joined}`, joined], [`/${joined}?link=${link}`, joined]] as const) {
      const get = async (range: Record<string, string>) => {
        const res = await worker.fetch(new Request(url + at, { headers: at.includes("link") ? range : { ...headers, ...range } }), {});
        return [res.status, res.headers.get("content-range"), res.status === 416 ? "" : await res.text(), res.status === 416 ? "" : res.headers.get("content-length")];
      };
      const all = [200, null, "0123456789", "10"];
      for (const [range, ...expected] of [
        ["bytes=0-1", 206, "bytes 0-1/10", "01", "2"], ["bytes=2-4", 206, "bytes 2-4/10", "234", "3"], ["bytes=3-3", 206, "bytes 3-3/10", "3", "1"],
        ["bytes=4-", 206, "bytes 4-9/10", "456789", "6"], ["bytes=8-99", 206, "bytes 8-9/10", "89", "2"], ["bytes=-7", 206, "bytes 3-9/10", "3456789", "7"],
        ["bytes=-99", 206, "bytes 0-9/10", "0123456789", "10"], ["bytes=9-", 206, "bytes 9-9/10", "9", "1"],
        ["bytes=10-", 416, "bytes */10", "", ""], ["bytes=-0", 416, "bytes */10", "", ""],
        // What a server may ignore.
        ["bytes=5-2", ...all], ["bytes=0-1,4-5", ...all], ["bytes=-", ...all], ["lines=0-1", ...all],
      ] as const) expect([range, ...await get({ range })]).toEqual([range, ...expected]);
      expect((await get({ range: "bytes=0-1", "if-range": `"${id}"` }))[0]).toBe(206);
      expect(await get({ range: "bytes=0-1", "if-range": '"another"' })).toEqual([...all]);
    }
  });

  test("signed downloads are limited to one file and expire at the requested time", async () => {
    const r2 = new MemoryR2Bucket();
    const worker = fileWorker(r2, 100, "file-test");
    const url = "https://sync.example/sync/files";
    const post = (path: string, body?: string) => worker.fetch(new Request(url + path, {
      method: "POST", headers: { authorization: "Bearer alice", "content-type": "text/html", "content-length": String(body?.length ?? 0) }, body,
    }), {});
    const { id } = await (await post("", "<b>hello</b>")).json() as { id: string };
    const { id: other } = await (await post("", "other")).json() as { id: string };
    const sign = new Request(`${url}/${id}/sign`, { method: "POST", headers: { authorization: "Bearer alice" } });
    expect((await fileWorker(r2, 100).fetch(sign, {})).status).toBe(404);
    const now = Date.now();
    try {
      setSystemTime(now);
      const { link } = await (await post(`/${id}/sign?expiresInSeconds=2`)).json() as { link: string };
      const get = (file: string, token: string) => worker.fetch(new Request(`${url}/${file}?link=${token}`), {});
      expect((await get(other, link)).status).toBe(403);
      expect((await get(id, link.replace(/\../, (s) => s === ".a" ? ".b" : ".a"))).status).toBe(403);
      setSystemTime(now + 1999);
      const download = await get(id, link);
      expect(download.headers.get("content-disposition")).toStartWith("attachment;");
      expect(await download.text()).toBe("<b>hello</b>");
      setSystemTime(now + 2000);
      expect((await get(id, link)).status).toBe(403);
    } finally {
      setSystemTime();
    }
  });

  test("Sequencer flushes L0 to R2, trims DO SQLite WAL, compacts out-of-band, and serves Edge bootstrap/partial from R2", async () => {
    const sql = createBunSqliteStorage();
    const r2 = new MemoryR2Bucket();

    const seq = new WorkspaceSequencer({
      workspaceId: "ws-1",
      schema,
      sql,
      r2,
      commands: [incrementVotes],
      flushThresholdEvents: 2,
    });

    // Commit 2 mutations -> triggers automatic L0 flush to R2 and WAL trim!
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng", "team:design"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "e1",
          op: {
            op: "put",
            model: "Todo",
            id: rid("t1"),
            fields: { title: "Ship R2 segments", teamId: "eng", votes: 1 },
            syncGroups: ["team:eng"],
          },
        },
        {
          localSeq: 2,
          clientEventId: "e2",
          op: {
            op: "put",
            model: "Todo",
            id: rid("t2"),
            fields: { title: "Design icons", teamId: "design", votes: 0 },
            syncGroups: ["team:design"],
          },
        },
      ],
    });

    expect(seq.manifest.segments.length).toBe(1);
    expect(seq.walSize).toBe(0);
    expect(r2.keys()).toContain("workspaces/ws-1/manifest.json");

    // Commit 2 more mutations (including semantic command!) -> second L0 segment in R2.
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 3,
          clientEventId: "e3",
          op: { op: "command", name: "incrementVotes", model: "Todo", id: rid("t1"), payload: { delta: 4 } },
        },
        {
          localSeq: 4,
          clientEventId: "e4",
          op: { op: "patch", model: "Todo", id: rid("t1"), fields: { title: "Ship R2 v2" } },
        },
      ],
    });
    expect(seq.manifest.segments.length).toBe(2);

    // Out-of-band Compactor merges 2 L0 segments into 1 L1 segment and swaps manifest atomically.
    const compacted = await compactWorkspaceR2({
      workspaceId: "ws-1",
      schema,
      r2,
      sequencer: seq,
    });
    expect(compacted?.level).toBe(1);
    expect(seq.manifest.segments.length).toBe(1);

    // Stateless Edge Worker serves bootstrap & partial reads strictly from R2 (filtered by sync groups).
    const reader = new EdgeSegmentReader(r2);
    const engBoot = await reader.readBootstrap("ws-1", ["team:eng"]);
    expect(engBoot.rows.length).toBe(1);
    expect(engBoot.rows[0]!.key.id).toBe(rid("t1"));
    expect(engBoot.rows[0]!.row.fields.title).toEqual({
      seq: 4,
      kind: "scalar",
      value: "Ship R2 v2",
    });
    expect(engBoot.rows[0]!.row.fields.votes).toEqual({
      seq: 3,
      kind: "scalar",
      value: 5,
    });

    // Edge worker HTTP routing test.
    const worker = createSyncbaseWorker({
      schema,
      authenticate: async () => ({
        workspaceId: "ws-1",
        userId: "bob",
        syncGroups: ["team:design"],
      }),
      getR2: () => r2,
      getSequencer: () => seq,
      upgradeToFanout: async () => new Response("ws ok"),
    });
    const res = await worker.fetch(
      new Request("https://sync.example/sync/partial?model=Todo&index=teamId&value=design"),
      {},
    );
    expect(res.status).toBe(200);
    const body = (await res.json()) as { rows: Array<{ key: { id: string } }> };
    expect(body.rows.map((r) => r.key.id)).toEqual([rid("t2")]);

    // Verify binary SBW1 content negotiation on the same Edge Worker endpoint
    const { SYNCBASE_BINARY_MIME, decodeWire } = await import("@syncbase/client");
    const binRes = await worker.fetch(
      new Request("https://sync.example/sync/partial?model=Todo&index=teamId&value=design", {
        headers: { accept: SYNCBASE_BINARY_MIME },
      }),
      {},
    );
    expect(binRes.status).toBe(200);
    expect(binRes.headers.get("content-type")).toBe(SYNCBASE_BINARY_MIME);
    const binBody = decodeWire<{ rows: Array<{ key: { id: string } }> }>(
      new Uint8Array(await binRes.arrayBuffer()),
    );
    expect(binBody.rows.map((r) => r.key.id)).toEqual([rid("t2")]);
  });

  test("Fan-out DO says who an awareness frame is from and reports closed connections", async () => {
    const fanout = new WorkspaceFanout(
      { storage: { sql: createBunSqliteStorage() } },
      { commitBatch: async () => ({ events: [], rejected: [], headSeq: 0 }) },
    );
    const accept = (clientId: string, userId: string, syncGroups: string[]) => {
      const ws = new MockHibernatableSocket();
      fanout.acceptClient(ws, { clientId, userId, syncGroups, subscriptions: [] });
      return ws;
    };
    const frames = (ws: MockHibernatableSocket) =>
      ws.sent.map((raw) => JSON.parse(raw)).filter((m) => m.type === "awareness").map((m) => m.frame);
    const wsAlice = accept("conn-alice", "alice", ["team:eng"]);
    const wsBob = accept("conn-bob", "bob", ["team:eng"]);
    const wsCarol = accept("conn-carol", "carol", ["team:design"]);

    // Alice's browser has two tabs on one connection; one of them claims to be Bob.
    await fanout.onWebSocketMessage(
      wsAlice,
      JSON.stringify({
        type: "awareness",
        frame: { channel: "doc:1", clientId: "tab-1", userId: "bob", connectionId: "conn-bob", payload: [1], timestampMs: 1 },
      }),
    );
    expect(frames(wsBob)).toEqual([
      { channel: "doc:1", clientId: "tab-1", userId: "alice", connectionId: "conn-alice", payload: [1], timestampMs: 1 },
    ]);

    // A query is relayed like a state; a client's own "gone" is not.
    await fanout.onWebSocketMessage(
      wsAlice,
      JSON.stringify({ type: "awareness", frame: { kind: "query", channel: "doc:1", clientId: "tab-2", userId: "alice", payload: [], timestampMs: 2 } }),
    );
    await fanout.onWebSocketMessage(
      wsAlice,
      JSON.stringify({ type: "awareness", frame: { kind: "gone", channel: "", clientId: "", userId: "bob", connectionId: "conn-bob", payload: [], timestampMs: 3 } }),
    );
    expect(frames(wsBob).map((f) => f.kind ?? "state")).toEqual(["state", "query"]);
    expect(frames(wsAlice)).toEqual([]);

    // A client that reconnected before its old socket closed is not reported gone.
    const wsAliceAgain = accept("conn-alice", "alice", ["team:eng"]);
    fanout.onWebSocketClose(wsAlice);
    expect(frames(wsBob).length).toBe(2);

    fanout.onWebSocketClose(wsAliceAgain);
    expect(frames(wsBob).at(-1)).toMatchObject({ kind: "gone", userId: "alice", connectionId: "conn-alice" });
    // Only sockets that could have seen the client hear that it left.
    expect(frames(wsCarol)).toEqual([]);
  });

  test("Fan-out DO filters by sync group + subscription hash, relays awareness, and adaptively batches writes", async () => {
    const r2 = new MemoryR2Bucket();
    const doState: DurableObjectStateLike = { storage: { sql: createBunSqliteStorage() } };

    // Add a small simulated Sequencer RTT so concurrent messages coalesce into 1 batched RPC!
    let fanout!: WorkspaceFanout;
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-2",
      schema,
      r2,
      beforeWrite: async ({ op }) => {
        if (op.op === "put" && op.fields.title === "BAD") {
          return { ok: false, reason: "rejected by hook" };
        }
        return { ok: true };
      },
      fanoutTargets: [
        {
          broadcastDelta: (batch) => fanout.broadcastDelta(batch),
        },
      ],
    });

    const delayedSequencer = {
      commitBatch: seq.commitBatch.bind(seq),
      async commitMultiUserBatch(entries: Parameters<WorkspaceSequencer["commitMultiUserBatch"]>[0]) {
        await Promise.resolve();
        return seq.commitMultiUserBatch(entries);
      },
    };
    fanout = new WorkspaceFanout(doState, delayedSequencer);

    const engSub = subscriptionHash("Todo", "teamId", "eng");
    const wsAlice = new MockHibernatableSocket();
    const wsBob = new MockHibernatableSocket();
    const wsDesign = new MockHibernatableSocket();

    fanout.acceptClient(wsAlice, {
      clientId: "c-alice",
      userId: "alice",
      syncGroups: ["team:eng"],
      subscriptions: [engSub],
    });
    fanout.acceptClient(wsBob, {
      clientId: "c-bob",
      userId: "bob",
      syncGroups: ["team:eng"],
      subscriptions: [engSub],
    });
    fanout.acceptClient(wsDesign, {
      clientId: "c-design",
      userId: "carol",
      syncGroups: ["team:design"],
      subscriptions: [],
    });

    // Fire 4 concurrent write messages from Alice while the first RPC is in flight.
    // Message 1 flushes immediately (0ms delay); messages 2, 3, 4 coalesce into ONE batched RPC!
    const p1 = fanout.onWebSocketMessage(
      wsAlice,
      JSON.stringify({
        type: "mutate",
        mutations: [
          {
            localSeq: 1,
            clientEventId: "m1",
            op: { op: "put", model: "Todo", id: rid("t1"), fields: { title: "One", teamId: "eng" }, syncGroups: ["team:eng"] },
          },
        ],
      }),
    );
    const p2 = fanout.onWebSocketMessage(
      wsAlice,
      JSON.stringify({
        type: "mutate",
        mutations: [
          {
            localSeq: 2,
            clientEventId: "m2",
            op: { op: "put", model: "Todo", id: rid("t2"), fields: { title: "Two", teamId: "eng" }, syncGroups: ["team:eng"] },
          },
        ],
      }),
    );
    const p3 = fanout.onWebSocketMessage(
      wsAlice,
      JSON.stringify({
        type: "mutate",
        mutations: [
          {
            localSeq: 3,
            clientEventId: "m3-bad",
            op: { op: "put", model: "Todo", id: rid("t3"), fields: { title: "BAD", teamId: "eng" }, syncGroups: ["team:eng"] },
          },
        ],
      }),
    );
    const p4 = fanout.onWebSocketMessage(
      wsAlice,
      JSON.stringify({
        type: "mutate",
        mutations: [
          {
            localSeq: 4,
            clientEventId: "m4",
            op: { op: "put", model: "Todo", id: rid("t4"), fields: { title: "Four", teamId: "eng" }, syncGroups: ["team:eng"] },
          },
        ],
      }),
    );
    await Promise.all([p1, p2, p3, p4]);

    // 4 write messages coalesced into only 2 Sequencer RPCs (first immediate + 3 coalesced)!
    expect(fanout.sequencerRpcCount).toBe(2);

    // Bob (team:eng) received t1, t2, t4; Carol (team:design) received NOTHING!
    const bobIds = wsBob.sent
      .map((s) => JSON.parse(s))
      .flatMap((m) => m.batch.events.map((e: any) => e.op.id));
    expect(bobIds).toEqual([rid("t1"), rid("t2"), rid("t4")]);
    expect(wsDesign.sent.length).toBe(0);

    // Alice received the targeted rejection for m3-bad while m2 & m4 still succeeded!
    const aliceRejections = wsAlice.sent
      .map((s) => JSON.parse(s))
      .flatMap((m) => m.batch.rejected ?? []);
    expect(aliceRejections).toEqual([{ clientEventId: "m3-bad", reason: "rejected by hook" }]);

    // Ephemeral awareness relays from Alice -> Bob (same sync group), never Carol, never hits Sequencer!
    const rpcsBefore = fanout.sequencerRpcCount;
    await fanout.onWebSocketMessage(
      wsAlice,
      JSON.stringify({
        type: "awareness",
        frame: { channel: "doc:t1", clientId: "c-alice", userId: "alice", payload: [1, 2], timestampMs: 1 },
      }),
    );
    expect(fanout.sequencerRpcCount).toBe(rpcsBefore);
    expect(wsBob.sent.some((s) => JSON.parse(s).type === "awareness")).toBe(true);
    expect(wsDesign.sent.length).toBe(0);
  });
});
