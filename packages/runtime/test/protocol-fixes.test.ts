import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type CommittedEvent,
  type RustWasmModule,
  createInProcessHost,
  type RowKey,
  type SchemaDescriptor,
  type ServerBatch,
  type SyncTransport,
  SyncedStore,
  defineCommand,
  field,
  model,
  Model,
} from "@syncbase/client";
import {
  type DurableObjectStateLike,
  EdgeSegmentReader,
  type HibernatableWebSocket,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceFanout,
  RustEngine,
  WorkspaceSequencer,
  compactWorkspaceR2,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

function bunSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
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
    transactionSync<T>(fn: () => T): T {
      db.exec("BEGIN");
      try {
        const res = fn();
        db.exec("COMMIT");
        return res;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    },
  };
}

const schema: SchemaDescriptor = {
  models: {
    Issue: {
      name: "Issue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "votes", fieldType: "number", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

function makeMockSocket() {
  const sent: any[] = [];
  let att: unknown = null;
  const ws: HibernatableWebSocket = {
    send: (msg) => {
      sent.push(typeof msg === "string" ? JSON.parse(msg) : msg);
    },
    close: () => {},
    serializeAttachment: (a) => {
      att = JSON.parse(JSON.stringify(a));
    },
    deserializeAttachment: () => att,
  };
  return { ws, sent };
}

/** A committed put of a new row, as the sequencer hands it to the fan-out. */
const putEvent = (seq: number, id: string, syncGroups: string[], hashes: number[]): CommittedEvent => ({
  seq,
  clientEventId: null,
  op: { op: "put", model: "Issue", id, fields: {}, syncGroups },
  routes: [{ model: "Issue", id, before: null, after: { groups: syncGroups, hashes } }],
});

describe("Protocol & storage bug-fix regressions (Bugs 1, 5, 6, 7, A, B)", () => {
  test("hello samples the owner after installing subscriptions, without rewinding a concurrent broadcast", async () => {
    const head = Promise.withResolvers<{ headSeq: number }>();
    const fanout = new WorkspaceFanout({}, {
      getHeadSeq: async () => head.promise,
      commitBatch: async () => { throw new Error("unexpected write"); },
    });
    const { sent, ws } = makeMockSocket();
    fanout.acceptClient(ws, { clientId: "c", userId: "u", syncGroups: [], subscriptions: [] });
    const handshake = fanout.onWebSocketMessage(ws, JSON.stringify({ type: "hello", lastSeq: 2, subscriptions: [3] }));
    const push = (seq: number) => fanout.broadcastDelta({ headSeq: seq, rejected: [], events: [putEvent(seq, "i", [], [3])] });
    await push(5);
    head.resolve({ headSeq: 4 });
    await handshake;
    await push(6);
    expect(sent.map(m => m.type)).toEqual(["delta", "hello_ack", "delta"]);
    expect(sent[0].batch.prevSeq).toBe(4);
    expect(sent[1].headSeq).toBe(4);
    expect(sent[2].batch.prevSeq).toBe(5);
  });

  test("a revoke invalidates the vector sampled by an outstanding hello", async () => {
    const head = Promise.withResolvers<{ headSeq: number }>();
    const fanout = new WorkspaceFanout({}, {
      getHeadSeq: async () => head.promise,
      commitBatch: async () => { throw new Error("unexpected write"); },
    });
    const { sent, ws } = makeMockSocket();
    let closed: number | undefined;
    ws.close = code => { closed = code; };
    fanout.acceptClient(ws, { clientId: "c", userId: "u", syncGroups: ["a", "b"], subscriptions: [] });
    const hello = fanout.onWebSocketMessage(ws, JSON.stringify({ type: "hello" }));
    await fanout.revokeSyncGroups("u", ["b"]);
    head.resolve({ headSeq: 4 });
    await hello;
    expect(sent.map(m => m.type)).toEqual(["revoke"]);
    expect(closed).toBe(1012);
  });

  test("cold direct fanout signals a missed first event even on a filtered push", async () => {
    for (const visible of [true, false]) {
      const fanout = new WorkspaceFanout({}, { getHeadSeq: async () => ({ headSeq: 0 }),
        commitBatch: async () => { throw new Error("unexpected"); } }, { hotTailMaxEvents: visible ? 100 : 0 });
      const { sent, ws } = makeMockSocket();
      fanout.acceptClient(ws, { clientId: "c", userId: "u", syncGroups: [], subscriptions: [] });
      await fanout.onWebSocketMessage(ws, JSON.stringify({ type: "hello", lastSeq: 0, subscriptions: [3] }));
      await fanout.broadcastDelta({ headSeq: 2, rejected: [], events: [putEvent(2, "i", [], [visible ? 3 : 4])] });
      expect(sent[1].batch.prevSeq).toBe(1);
      expect(sent[1].batch.events).toHaveLength(visible ? 1 : 0);
      await fanout.broadcastDelta({ headSeq: 2, partitionId: "B", partitionSeqs: { B: 2 }, rejected: [],
        events: [putEvent(2, "b", [], [4])],
      });
      expect(sent[2].batch).toMatchObject({ prevPartitionSeqs: { B: 1 }, events: [] });
    }
  });

  test("a failed fanout RPC rejects its caller and pumps the next queued submission", async () => {
    const first = Promise.withResolvers<ServerBatch>();
    let calls = 0;
    const fanout = new WorkspaceFanout({}, { commitBatch: async () => ++calls === 1 ? first.promise :
      { headSeq: 0, rejected: [], events: [], ackedClientEventIds: ["b"] } });
    const submit = (clientEventId: string) => fanout.submitMutations({ userId: "u", syncGroups: [],
      mutations: [{ localSeq: 1, clientEventId, op: { op: "patch", model: "Issue", id: "i", fields: {} } }] });
    const a = submit("a"), b = submit("b");
    first.reject(new Error("offline"));
    await expect(a).rejects.toThrow("offline");
    expect((await b).ackedClientEventIds).toEqual(["b"]);
  });

  test.each(["socket message", "submitMutations"])("after a failed write no later write of its connection commits (%s)", async (via) => {
    const first = Promise.withResolvers<ServerBatch>();
    const committed: string[] = [];
    let calls = 0;
    const fanout = new WorkspaceFanout({}, { commitMultiUserBatch: async (entries) => {
      if (++calls === 1) return first.promise;
      committed.push(...entries.flatMap((e) => e.mutations.map((m) => m.clientEventId)));
      return { headSeq: 0, rejected: [], events: [], requestResults: [] };
    }, commitBatch: async () => { throw new Error("unexpected"); } });
    const connect = () => {
      const { ws } = makeMockSocket();
      let closed: number | undefined;
      ws.close = (code) => { closed ??= code; };
      fanout.acceptClient(ws, { clientId: "c", userId: "u", syncGroups: [], subscriptions: [] });
      const write = (clientEventId: string) => {
        const mutations = [{ localSeq: 1, clientEventId, op: { op: "patch" as const, model: "Issue", id: "i", fields: {} } }];
        if (via === "socket message") return void fanout.onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations }));
        fanout.submitMutations({ userId: "u", syncGroups: [], mutations }, ws).catch(() => {});
      };
      return { write, closed: () => closed };
    };
    const old = connect(), other = connect();
    old.write("1");
    old.write("2");
    other.write("other");
    first.reject(new Error("offline"));
    await Bun.sleep(1);
    old.write("3");
    await Bun.sleep(1);
    expect(old.closed()).toBe(1012);
    // Its client connects again and sends what was not confirmed, in its order.
    const again = connect();
    for (const id of ["1", "2", "3"]) again.write(id);
    await Bun.sleep(1);
    expect(committed).toEqual(["other", "1", "2", "3"]);
    expect(other.closed()).toBeUndefined();
  });

  test("a filtered shard push still signals a missed prefix with the mirror disabled", async () => {
    const fanout = new WorkspaceFanout({}, {
      commitBatch: async () => { throw new Error("unexpected write"); },
    }, { hotTailMaxEvents: 0 });
    const { sent, ws } = makeMockSocket();
    fanout.acceptClient(ws, { clientId: "c", userId: "u", syncGroups: ["team:a"], subscriptions: [] });
    await fanout.broadcastDelta({ headSeq: 3, prevSeq: 2, rejected: [], events: [putEvent(3, "i", ["team:b"], [])] });
    expect(sent).toEqual([{ type: "delta", batch: { prevSeq: 2, headSeq: 3, events: [], rejected: [] } }]);
  });

  test("an unreachable owner closes hello with 1012 instead of acknowledging zero", async () => {
    const fanout = new WorkspaceFanout({}, {
      getHeadSeq: async () => { throw new Error("owner unavailable"); },
      commitBatch: async () => { throw new Error("unexpected write"); },
    });
    const { sent, ws } = makeMockSocket();
    let closed: number | undefined;
    ws.close = code => { closed = code; };
    fanout.acceptClient(ws, { clientId: "c", userId: "u", syncGroups: [], subscriptions: [] });
    await fanout.onWebSocketMessage(ws, JSON.stringify({ type: "hello", lastSeq: 3 }));
    expect(sent).toBeEmpty();
    expect(closed).toBe(1012);
  });

  test("New Bug A + Bug 1 (1A): tombstones flush to R2, Patch does not resurrect, Put resurrects cleanly", async () => {
    const sql = bunSqlite();
    const r2 = new MemoryR2Bucket();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-tomb",
      schema,
      sql,
      r2,
      flushThresholdEvents: 100,
    });
    await seq.ensureInitialized();
    expect(seq.engineBackend).toBe("wasm");

    // 1. Put i1 and flush L0 #1
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "c-1",
          op: {
            op: "put",
            model: "Issue",
            id: rid("i1"),
            fields: { title: "Initial", votes: 1, teamId: "eng" },
            syncGroups: ["team:eng"],
          },
        },
      ],
    });
    await seq.flushL0ToR2();

    // 2. Delete i1, then Patch i1 (must be rejected under 1A & NOT resurrect), then flush L0 #2 (tombstone MUST flush!)
    const delPatchRes = await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        { localSeq: 2, clientEventId: "c-2", op: { op: "delete", model: "Issue", id: rid("i1") } },
        {
          localSeq: 3,
          clientEventId: "c-3",
          op: { op: "patch", model: "Issue", id: rid("i1"), fields: { title: "Late patch" } },
        },
      ],
    });
    expect(delPatchRes.events).toHaveLength(1);
    expect(delPatchRes.rejected.map((r) => r.clientEventId)).toEqual(["c-3"]);
    await seq.flushL0ToR2();

    // Restart Sequencer from SQLite + R2: deleted row must NOT resurrect!
    const restarted = new WorkspaceSequencer({
      workspaceId: "ws-tomb",
      schema,
      sql,
      r2,
      flushThresholdEvents: 100,
    });
    await restarted.ensureInitialized();
    expect(await restarted.getAuthoritativeRow("Issue", rid("i1"))).toBeNull();

    // EdgeSegmentReader must NOT return the deleted+patched row
    const edge = new EdgeSegmentReader(r2);
    const bootDeleted = await edge.readBootstrap("ws-tomb", ["team:eng"]);
    expect(bootDeleted.rows).toHaveLength(0);

    // 3. Put i1 again -> MUST resurrect and survive compaction + EdgeSegmentReader!
    await restarted.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 4,
          clientEventId: "c-4",
          op: {
            op: "put",
            model: "Issue",
            id: rid("i1"),
            fields: { title: "Revived", votes: 2, teamId: "eng" },
            syncGroups: ["team:eng"],
          },
        },
      ],
    });
    await restarted.flushL0ToR2();

    await compactWorkspaceR2({
      workspaceId: "ws-tomb",
      schema,
      r2,
      sequencer: restarted,
      tombstoneWatermark: 10, // higher than old deletedAt=2!
    });

    const bootRevived = await edge.readBootstrap("ws-tomb", ["team:eng"]);
    expect(bootRevived.rows).toHaveLength(1);
    expect(bootRevived.rows[0]!.row.fields.title).toEqual({
      seq: 3,
      kind: "scalar",
      value: "Revived",
    });
  });

  test("Bug 5: Sequencer expands Command ops into deterministic primitives before persisting/broadcasting", async () => {
    const upvote = defineCommand<{ by: number }>({
      name: "upvote",
      model: "Issue",
      apply: ({ id, current, payload }) => {
        const prev =
          current?.fields.votes?.kind === "scalar" && typeof current.fields.votes.value === "number"
            ? current.fields.votes.value
            : 0;
        return [
          {
            op: "patch",
            model: "Issue",
            id,
            fields: { votes: prev + payload.by },
          },
        ];
      },
    });

    const sql = bunSqlite();
    const r2 = new MemoryR2Bucket();
    const broadcastEvents: ServerBatch[] = [];
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-cmd",
      schema,
      sql,
      r2,
      commands: [upvote],
      fanoutTargets: [
        {
          async broadcastDelta(batch) {
            broadcastEvents.push(batch);
          },
        },
      ],
    });

    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "e-1",
          op: {
            op: "put",
            model: "Issue",
            id: rid("i1"),
            fields: { title: "Cmd test", votes: 10, teamId: "eng" },
            syncGroups: ["team:eng"],
          },
        },
        {
          localSeq: 2,
          clientEventId: "e-2",
          op: {
            op: "command",
            name: "upvote",
            model: "Issue",
            id: rid("i1"),
            payload: { by: 5 },
          },
        },
      ],
    });

    expect(broadcastEvents).toHaveLength(1);
    const cmdEv = broadcastEvents[0]!.events[1]!;
    // Must be expanded to a primitive patch, NOT op: "command"!
    expect(cmdEv.op.op).toBe("patch");
    expect(cmdEv.syncGroups).toEqual(["team:eng"]);

    // A client with NO command handler registered can still apply the broadcast batch!
    const dumbClient = new RustEngine((await loadSyncbaseWasm()) as unknown as RustWasmModule, schema);
    await dumbClient.applyServerBatch(broadcastEvents[0]!);
    expect(dumbClient.get("Issue", rid("i1"))?.fields.votes).toEqual({
      seq: 2,
      kind: "scalar",
      value: 15,
    });
  });

  test("a socket that is closing does not stop a broadcast reaching the others", async () => {
    const doState: DurableObjectStateLike = { storage: { sql: bunSqlite() } };
    let fanout!: WorkspaceFanout;
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-closing",
      schema,
      sql: bunSqlite(),
      r2: new MemoryR2Bucket(),
      fanoutTargets: [{ broadcastDelta: (b) => fanout.broadcastDelta(b) }],
    });
    fanout = new WorkspaceFanout(doState, seq);
    const closing = makeMockSocket();
    closing.ws.send = () => {
      throw new TypeError("Can't call WebSocket send() after close().");
    };
    const open = makeMockSocket();
    for (const [clientId, sock] of [["c-closing", closing], ["c-open", open]] as const) {
      fanout.acceptClient(sock.ws, { clientId, userId: "alice", syncGroups: ["team:eng"], subscriptions: [] });
    }
    const batch = await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "closing-1",
          op: { op: "put", model: "Issue", id: rid("i1"), fields: { title: "Heard", votes: 0, teamId: "eng" }, syncGroups: ["team:eng"] },
        },
      ],
    });
    expect(batch.events).toHaveLength(1);
    expect(open.sent.filter((m) => m.type === "delta" && m.batch.events.length === 1)).toHaveLength(1);
  });

  test("Bug 7 + New Bug B: rejects unauthorized target syncGroups, prevents omitted-syncGroups leak, and evicts on row move", async () => {
    const r2 = new MemoryR2Bucket();
    const doState: DurableObjectStateLike = { storage: { sql: bunSqlite() } };
    let fanout!: WorkspaceFanout;

    const seq = new WorkspaceSequencer({
      workspaceId: "ws-auth",
      schema,
      sql: bunSqlite(),
      r2,
      fanoutTargets: [
        {
          broadcastDelta: (b) => fanout.broadcastDelta(b),
        },
      ],
    });
    fanout = new WorkspaceFanout(doState, seq);

    const engSock = makeMockSocket();
    const secretSock = makeMockSocket();
    fanout.acceptClient(engSock.ws, {
      clientId: "c-eng",
      userId: "alice",
      syncGroups: ["team:eng"],
      subscriptions: [],
    });
    fanout.acceptClient(secretSock.ws, {
      clientId: "c-sec",
      userId: "eve",
      syncGroups: ["team:secret"],
      subscriptions: [],
    });

    // 1. Bug 7: Alice (only in team:eng) tries to create a row in team:secret -> REJECTED!
    const badCreate = await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "bad-1",
          op: {
            op: "put",
            model: "Issue",
            id: rid("s1"),
            fields: { title: "Injected", votes: 0, teamId: "secret" },
            syncGroups: ["team:secret"],
          },
        },
      ],
    });
    expect(badCreate.events).toHaveLength(0);
    expect(badCreate.rejected).toHaveLength(1);
    expect(badCreate.rejected[0]!.reason).toContain("forbidden");

    // 2. New Bug B: Eve creates a row in team:secret, then patches it WITHOUT specifying syncGroups.
    //    Alice (team:eng) MUST NOT receive the Patch!
    await seq.commitBatch({
      userId: "eve",
      syncGroups: ["team:secret"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "sec-1",
          op: {
            op: "put",
            model: "Issue",
            id: rid("s1"),
            fields: { title: "Top Secret", votes: 0, teamId: "secret" },
            syncGroups: ["team:secret"],
          },
        },
        {
          localSeq: 2,
          clientEventId: "sec-2",
          op: { op: "patch", model: "Issue", id: rid("s1"), fields: { title: "Still Secret" } },
        },
      ],
    });
    expect(engSock.sent).toHaveLength(0);
    expect(secretSock.sent).toHaveLength(1);
    expect(secretSock.sent[0].batch.events).toHaveLength(2);
    // Also verify readDelta does NOT leak the Patch without syncGroups!
    const aliceDelta = await seq.readDelta(0, ["team:eng"]);
    expect(aliceDelta.events).toHaveLength(0);

    // 3. Bug 7b: Admin creates a shared row in [team:eng, team:secret], then moves it to [team:secret] only.
    //    Alice (team:eng) MUST receive an eviction in the delta for that row!
    await seq.commitBatch({
      userId: "admin",
      syncGroups: ["team:eng", "team:secret"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "sh-1",
          op: {
            op: "put",
            model: "Issue",
            id: rid("shared-1"),
            fields: { title: "Shared", votes: 0, teamId: "eng" },
            syncGroups: ["team:eng", "team:secret"],
          },
        },
      ],
    });
    expect(engSock.sent).toHaveLength(1);
    expect(engSock.sent[0].type).toBe("delta");

    await seq.commitBatch({
      userId: "admin",
      syncGroups: ["team:eng", "team:secret"],
      mutations: [
        {
          localSeq: 2,
          clientEventId: "sh-2",
          op: {
            op: "patch",
            model: "Issue",
            id: rid("shared-1"),
            fields: { title: "Now Secret Only" },
            syncGroups: ["team:secret"],
          },
        },
      ],
    });
    expect(engSock.sent.some(m => m.type === "evict")).toBe(false);
    expect(engSock.sent.at(-1)?.batch.evictedKeys).toEqual([{ model: "Issue", id: rid("shared-1"), seq: 4 }]);
  });

  test("Bug 6: Fan-out prevSeq detects dropped frames without false positives on filtered events", async () => {
    @model({ name: "Issue", loadStrategy: "instant" })
    class IssueModel extends Model {
      @field() accessor title = "";
      @field({ indexed: true }) accessor teamId = "";
    }

    const r2 = new MemoryR2Bucket();
    const doState: DurableObjectStateLike = { storage: { sql: bunSqlite() } };
    let fanout!: WorkspaceFanout;
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-gap",
      schema,
      sql: bunSqlite(),
      r2,
      fanoutTargets: [
        { broadcastDelta: (b) => fanout.broadcastDelta(b) },
      ],
    });
    fanout = new WorkspaceFanout(doState, seq);

    const sock = makeMockSocket();
    fanout.acceptClient(sock.ws, {
      clientId: "c1",
      userId: "alice",
      syncGroups: ["team:eng"],
      subscriptions: [],
    });

    // Commit seq 1 (eng), seq 2 (other team -> filtered), seq 3 (eng), seq 4 (eng)
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        { localSeq: 1, clientEventId: "g1", op: { op: "put", model: "Issue", id: rid("i1"), fields: { title: "One", teamId: "eng" }, syncGroups: ["team:eng"] } },
      ],
    });
    await seq.commitBatch({
      userId: "bob",
      syncGroups: ["team:other"],
      mutations: [
        { localSeq: 1, clientEventId: "g2", op: { op: "put", model: "Issue", id: rid("o1"), fields: { title: "Other", teamId: "other" }, syncGroups: ["team:other"] } },
      ],
    });
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        { localSeq: 2, clientEventId: "g3", op: { op: "put", model: "Issue", id: rid("i3"), fields: { title: "Three", teamId: "eng" }, syncGroups: ["team:eng"] } },
      ],
    });
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        { localSeq: 3, clientEventId: "g4", op: { op: "put", model: "Issue", id: rid("i4"), fields: { title: "Four", teamId: "eng" }, syncGroups: ["team:eng"] } },
      ],
    });

    // Socket received 3 delta frames: seq 1 (prevSeq=0), seq 3 (prevSeq=1), seq 4 (prevSeq=3)
    expect(sock.sent).toHaveLength(3);
    expect(sock.sent[0].batch.prevSeq).toBe(0);
    expect(sock.sent[1].batch.prevSeq).toBe(1); // seq 2 was filtered, NOT a gap!
    expect(sock.sent[2].batch.prevSeq).toBe(3);

    // Wire a SyncedStore with a mock transport tracking fetchDelta calls.
    let fetchDeltaCalls = 0;
    const batchListeners = new Set<(b: ServerBatch) => void>();
    const transport: SyncTransport = {
      connect: async ({ repair, syncGroups }) => repair?.(syncGroups as string[], { headSeq: 0 }),
      disconnect: () => {},
      sendMutations: async () => {},
      updateSubscriptions: async () => {},
      fetchBootstrap: async () => ({ rows: [], headSeq: 0 }),
      fetchPartial: async () => ({ rows: [], firstSeq: 0 }),
      fetchDelta: async (lastSeq, groups, options) => {
        fetchDeltaCalls++;
        // A filtered page may cover only the missing other team's event.
        if (lastSeq === 1) return { events: [], rejected: [], headSeq: 2, hasMore: true };
        return seq.readDelta(lastSeq, groups as string[], options);
      },
      sendAwareness: () => {},
      onServerBatch: (l) => {
        batchListeners.add(l);
        return () => batchListeners.delete(l);
      },
      onAwareness: () => () => {},
    };

    // A host-backed store (RFC 0004 Phase 2b): the host's sync loop gets the frames.
    const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
    const host = createInProcessHost({ models: [IssueModel], wasm, transport, opfsOptions: { getOpfsRoot: async () => null } });
    const store = new SyncedStore({
      userId: "u", models: [IssueModel],
      host,
      syncGroups: ["team:eng"],
    });
    await store.connect();
    const deliver = async (b: ServerBatch) => {
      for (const l of batchListeners) l(b);
      await host.settled();
      await store.settled();
    };
    const title = async (id: string) => (await store.load(IssueModel, id))?.title;
    const sync = () => host.host.sync.status(host.host.opfsHost);

    // Deliver frame 0 (seq 1, prevSeq=0) -> no gap!
    await deliver(sock.sent[0].batch);
    expect(fetchDeltaCalls).toBe(0);
    expect(sync().headSeq).toBe(1);

    // DROP frame 1 (seq 3, prevSeq=1) and deliver frame 2 (seq 4, prevSeq=3) directly!
    // The host MUST detect prevSeq(3) > headSeq(1), fetchDelta(1), recover i3 AND apply i4!
    await deliver(sock.sent[2].batch);
    expect(fetchDeltaCalls).toBe(2);
    expect(sync().headSeq).toBe(4);
    expect(store.headSeq).toBe(4);
    expect(await title(rid("i1"))).toBe("One");
    expect(await title(rid("i3"))).toBe("Three");
    expect(await title(rid("i4"))).toBe("Four");
    expect(await store.load(IssueModel, rid("o1"))).toBeUndefined();
    store.dispose();
    host.host.dispose();
  });
});
