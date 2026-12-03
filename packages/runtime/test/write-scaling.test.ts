import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  type CrdtFieldController,
  type CrdtRelayFrame,
  MemoryLocalEngine,
  Model,
  type PartitionCursorMap,
  type ServerBatch,
  SimpleTextCrdtCodec,
  type SimpleTextDoc,
  type SyncTransport,
  SyncedStore,
  WasmLocalEngine,
  buildSchemaDescriptor,
  crdtField,
  field,
  model,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { hostStore, memoryOpfs } from "./host-helpers.ts";
import {
  type CommitBatchEntry,
  DocumentCrdtRoom,
  type DurableObjectStateLike,
  type HibernatableWebSocket,
  MemoryR2Bucket,
  PartitionedEdgeSegmentReader,
  PartitionedWorkspaceSequencer,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  createSyncbaseWorker,
  hashPartitionResolver,
  modelPartitionResolver,
  syncGroupPartitionResolver,
} from "../src/index.ts";

@model({ name: "Issue", loadStrategy: "instant" })
class Issue extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
  @crdtField(SimpleTextCrdtCodec) accessor body!: CrdtFieldController<SimpleTextDoc>;
}

@model({ name: "AuditLog", loadStrategy: "instant" })
class AuditLog extends Model {
  @field() accessor message = "";
}

const schema = buildSchemaDescriptor([Issue, AuditLog]);

function createInstrumentedBunSqlite() {
  const db = new Database(":memory:");
  let execCount = 0;
  let txCount = 0;
  let maxBindings = 0;

  const sql: SqlStorageLike = {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      execCount++;
      if (bindings.length > maxBindings) maxBindings = bindings.length;
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      txCount++;
      return db.transaction(fn)();
    },
  };

  return {
    sql,
    stats: () => ({ execCount, txCount, maxBindings }),
    resetStats: () => {
      execCount = 0;
      txCount = 0;
      maxBindings = 0;
    },
  };
}

class MockSocket implements HibernatableWebSocket {
  attachment: unknown = null;
  sent: Array<string | Uint8Array> = [];
  closed = false;

  send(message: string | ArrayBuffer | Uint8Array): void {
    if (typeof message === "string") {
      this.sent.push(message);
    } else if (message instanceof Uint8Array) {
      this.sent.push(new Uint8Array(message));
    } else {
      this.sent.push(new Uint8Array(message.slice(0)));
    }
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
  parsedMessages(): any[] {
    return this.sent.map((m) => (typeof m === "string" ? JSON.parse(m) : m));
  }
}

describe("Write throughput scaling (#1 single-sequencer batching/offload, #2 CRDT coalescing, #3 partitioned sequencers)", () => {
  test("#1a: Fan-out coalesces concurrent writes across multiple users & HTTP into ONE commitMultiUserBatch RPC", async () => {
    const r2 = new MemoryR2Bucket();
    const doState: DurableObjectStateLike = {
      storage: { sql: createInstrumentedBunSqlite().sql },
    };

    let fanout!: WorkspaceFanout;
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-multi",
      schema,
      r2,
      beforeWrite: ({ userId }) => {
        if (userId === "carol") return { ok: false, reason: "carol is read-only" };
        return { ok: true };
      },
      fanoutTargets: [
        { broadcastDelta: (b, h) => fanout.broadcastDelta(b, h) },
      ],
    });

    const batchSizes: number[] = [];
    const delayedSequencer = {
      commitBatch: (p: CommitBatchEntry) => seq.commitBatch(p),
      async commitMultiUserBatch(entries: CommitBatchEntry[]) {
        batchSizes.push(entries.reduce((acc, e) => acc + e.mutations.length, 0));
        await new Promise((r) => setTimeout(r, 15));
        return seq.commitMultiUserBatch(entries);
      },
    };

    fanout = new WorkspaceFanout(doState, delayedSequencer, { schema });

    const wsAlice = new MockSocket();
    const wsBob = new MockSocket();
    const wsCarol = new MockSocket();
    const wsDave = new MockSocket();

    for (const [ws, user] of [
      [wsAlice, "alice"],
      [wsBob, "bob"],
      [wsCarol, "carol"],
      [wsDave, "dave"],
    ] as const) {
      fanout.acceptClient(ws, {
        clientId: `c-${user}`,
        userId: user,
        syncGroups: ["team:eng"],
        subscriptions: [],
      });
    }

    // Alice kicks off RPC #1 immediately (0 ms delay); Bob, Carol, Dave (WS) + Eve (HTTP)
    // all arrive while RPC #1 is in flight and coalesce into ONE single multi-user RPC #2!
    const pAlice = fanout.onWebSocketMessage(
      wsAlice,
      JSON.stringify({
        type: "mutate",
        mutations: [
          {
            localSeq: 1,
            clientEventId: "e-alice",
            op: { op: "put", model: "Issue", id: "i1", fields: { title: "Alice", teamId: "eng" }, syncGroups: ["team:eng"] },
          },
        ],
      }),
    );
    const pBob = fanout.onWebSocketMessage(
      wsBob,
      JSON.stringify({
        type: "mutate",
        mutations: [
          {
            localSeq: 1,
            clientEventId: "e-bob",
            op: { op: "put", model: "Issue", id: "i2", fields: { title: "Bob", teamId: "eng" }, syncGroups: ["team:eng"] },
          },
        ],
      }),
    );
    const pCarol = fanout.onWebSocketMessage(
      wsCarol,
      JSON.stringify({
        type: "mutate",
        mutations: [
          {
            localSeq: 1,
            clientEventId: "e-carol",
            op: { op: "put", model: "Issue", id: "i3", fields: { title: "Carol", teamId: "eng" }, syncGroups: ["team:eng"] },
          },
        ],
      }),
    );
    const pDave = fanout.onWebSocketMessage(
      wsDave,
      JSON.stringify({
        type: "mutate",
        mutations: [
          {
            localSeq: 1,
            clientEventId: "e-dave",
            op: { op: "put", model: "Issue", id: "i4", fields: { title: "Dave", teamId: "eng" }, syncGroups: ["team:eng"] },
          },
        ],
      }),
    );
    const pEveHttp = fanout.submitMutations({
      userId: "eve",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "e-eve",
          op: { op: "put", model: "Issue", id: "i5", fields: { title: "Eve HTTP", teamId: "eng" }, syncGroups: ["team:eng"] },
        },
      ],
    });

    const [, , , , eveRes] = await Promise.all([pAlice, pBob, pCarol, pDave, pEveHttp]);

    // 5 concurrent users collapsed into just 2 Sequencer RPCs (1 immediate + 4 coalesced into 1)!
    expect(fanout.sequencerRpcCount).toBe(2);
    expect(batchSizes).toEqual([1, 4]);
    expect(fanout.coalescedMutationCount).toBe(5);

    // Carol got her targeted rejection without failing Bob, Dave, or Eve.
    const carolRejects = wsCarol
      .parsedMessages()
      .flatMap((m) => m.batch?.rejected ?? []);
    expect(carolRejects).toEqual([{ clientEventId: "e-carol", reason: "carol is read-only" }]);

    // Eve's HTTP promise received only Eve's committed event.
    expect(eveRes.events.map((e) => e.clientEventId)).toEqual(["e-eve"]);
    expect(eveRes.rejected).toEqual([]);
    expect(seq.manifest.headSeq).toBe(4);
  });

  test("#1b: Sequencer batches SQLite WAL + dedup + manifest into one transaction under the 100-param DO limit", async () => {
    const db = createInstrumentedBunSqlite();
    const r2 = new MemoryR2Bucket();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-sql",
      schema,
      sql: db.sql,
      r2,
      flushThresholdEvents: 500,
    });
    await seq.ensureInitialized();
    db.resetStats();

    // Commit 90 mutations across 3 users in a single multi-user batch.
    const entries: CommitBatchEntry[] = ["u1", "u2", "u3"].map((userId) => ({
      userId,
      syncGroups: ["team:eng"],
      mutations: Array.from({ length: 30 }, (_, i) => ({
        localSeq: i + 1,
        clientEventId: `${userId}-${i}`,
        op: {
          op: "put" as const,
          model: "Issue",
          id: `${userId}-${i}`,
          fields: { title: `Task ${userId}-${i}`, teamId: "eng" },
          syncGroups: ["team:eng"],
        },
      })),
    }));

    const res = await seq.commitMultiUserBatch(entries);
    expect(res.events.length).toBe(90);

    const st = db.stats();
    // 1 single transactionSync; 3 WAL chunks (33+33+24) + 2 dedup chunks (50+40) + 1 manifest = 6 SQL execs!
    expect(st.txCount).toBe(1);
    expect(st.execCount).toBe(6);
    expect(st.maxBindings).toBeLessThanOrEqual(100);

    // Cold-restart a fresh Sequencer against the same SQLite DB: all 90 rows & dedup restore cleanly.
    const restarted = new WorkspaceSequencer({
      workspaceId: "ws-sql",
      schema,
      sql: db.sql,
      r2,
      flushThresholdEvents: 500,
    });
    await restarted.ensureInitialized();
    expect(restarted.manifest.headSeq).toBe(90);
    expect(restarted.walSize).toBe(90);
    // Retrying an already-committed event is deduplicated cleanly.
    const retry = await restarted.commitBatch({
      userId: "u1",
      syncGroups: ["team:eng"],
      mutations: [entries[0]!.mutations[0]!],
    });
    expect(retry.events.length).toBe(0);
  });

  test("#1c: Double-buffered background R2 L0 flush & background fanout never block or lose concurrent commits", async () => {
    const innerR2 = new MemoryR2Bucket();
    let releaseR2Put!: () => void;
    let putStarted!: () => void;
    const putStartedPromise = new Promise<void>((r) => {
      putStarted = r;
    });
    let r2PutCalls = 0;

    const slowR2 = {
      get: innerR2.get.bind(innerR2),
      delete: innerR2.delete.bind(innerR2),
      async put(key: string, value: ArrayBuffer | ArrayBufferView | string) {
        if (key.endsWith(".sbseg") && r2PutCalls === 0) {
          r2PutCalls++;
          putStarted();
          await new Promise<void>((r) => {
            releaseR2Put = r;
          });
        }
        await innerR2.put(key, value);
      },
    };

    const deliveredOrder: number[] = [];
    const slowFanout = {
      async broadcastDelta(batch: { events: Array<{ seq: number }> }) {
        await new Promise((r) => setTimeout(r, 15));
        for (const ev of batch.events) deliveredOrder.push(ev.seq);
      },
    };

    const waitUntilTasks: Promise<unknown>[] = [];
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-bg",
      schema,
      r2: slowR2,
      flushThresholdEvents: 2,
      flushMode: "background",
      fanoutMode: "background",
      fanoutTargets: [slowFanout],
      waitUntil: (p) => waitUntilTasks.push(p),
    });

    // Batch 1 triggers background L0 flush & background fanout and returns immediately without waiting on R2!
    const t0 = Date.now();
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        { localSeq: 1, clientEventId: "b1", op: { op: "put", model: "Issue", id: "i1", fields: { title: "One", teamId: "eng" }, syncGroups: ["team:eng"] } },
        { localSeq: 2, clientEventId: "b2", op: { op: "put", model: "Issue", id: "i2", fields: { title: "Two", teamId: "eng" }, syncGroups: ["team:eng"] } },
      ],
    });
    expect(Date.now() - t0).toBeLessThan(100);
    await putStartedPromise;

    // Commit Batch 2 WHILE Batch 1's R2 segment upload is still in flight!
    await seq.commitBatch({
      userId: "bob",
      syncGroups: ["team:eng"],
      mutations: [
        { localSeq: 1, clientEventId: "b3", op: { op: "put", model: "Issue", id: "i3", fields: { title: "Three", teamId: "eng" }, syncGroups: ["team:eng"] } },
      ],
    });

    // Now let the first R2 put complete.
    releaseR2Put();
    await seq.waitForBackgroundWork();

    // Segment 1 flushed seq 1..2; seq 3 MUST STILL BE IN HOT WAL (never wiped by concurrent flush)!
    expect(seq.manifest.segments.length).toBe(1);
    expect(seq.manifest.flushedSeq).toBe(2);
    expect(seq.walSize).toBe(1);
    const tail = await seq.readDelta(2, ["team:eng"]);
    expect(tail.events.map((e) => e.op.id)).toEqual(["i3"]);

    // Subsequent flush captures i3 cleanly (plus its `__sb_dedup` row).
    const seg2 = await seq.flushL0ToR2();
    expect(seg2?.rowCount).toBe(2);
    expect(seq.manifest.flushedSeq).toBe(3);

    // Background fanout preserved exact commit order [1, 2, 3].
    expect(deliveredOrder).toEqual([1, 2, 3]);
    expect(waitUntilTasks.length).toBeGreaterThan(0);

    // Alarm flush mode: schedules DO alarm once and flushes in onAlarm().
    const alarms: number[] = [];
    const alarmSeq = new WorkspaceSequencer({
      workspaceId: "ws-alarm",
      schema,
      r2: new MemoryR2Bucket(),
      flushThresholdEvents: 1,
      flushMode: "alarm",
      scheduleAlarm: (ts) => {
        alarms.push(ts);
      },
    });
    await alarmSeq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        { localSeq: 1, clientEventId: "a1", op: { op: "put", model: "Issue", id: "i1", fields: { title: "Alarm", teamId: "eng" }, syncGroups: ["team:eng"] } },
      ],
    });
    expect(alarms.length).toBe(1);
    expect(alarmSeq.manifest.segments.length).toBe(0);
    await alarmSeq.onAlarm();
    expect(alarmSeq.manifest.segments.length).toBe(1);
  });

  test("#1d: Edge Worker offloads /sync/delta & hot reads to Fan-out mirror and routes /sync/mutate through batcher", async () => {
    const r2 = new MemoryR2Bucket();
    let fanout!: WorkspaceFanout;
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-offload",
      schema,
      r2,
      flushThresholdEvents: 100,
      fanoutTargets: [{ broadcastDelta: (b, h) => fanout.broadcastDelta(b, h) }],
    });
    fanout = new WorkspaceFanout(
      { storage: { sql: createInstrumentedBunSqlite().sql } },
      seq,
      { schema, hotTailMaxEvents: 5 },
    );

    let seqReadDeltaCalls = 0;
    let seqReadHotRowsCalls = 0;
    let seqDirectCommitCalls = 0;

    const spySeq = {
      commitBatch: (p: CommitBatchEntry) => {
        seqDirectCommitCalls++;
        return seq.commitBatch(p);
      },
      commitMultiUserBatch: (e: CommitBatchEntry[]) => seq.commitMultiUserBatch(e),
      readDelta: (afterSeq: number, groups: string[], opts?: { limit?: number }) => {
        seqReadDeltaCalls++;
        return seq.readDelta(afterSeq, groups, opts);
      },
      readHotRows: (groups: string[], model?: string) => {
        seqReadHotRowsCalls++;
        return seq.readHotRows(groups, model);
      },
      readTail: (model: string) => seq.readTail(model),
    };

    const worker = createSyncbaseWorker({
      schema,
      authenticate: async () => ({
        workspaceId: "ws-offload",
        userId: "alice",
        syncGroups: ["team:eng"],
      }),
      getR2: () => r2,
      getSequencer: () => spySeq,
      getFanout: () => fanout,
      upgradeToFanout: async () => new Response("ws"),
    });

    // POST /sync/mutate routes through Fan-out batcher (never direct seq.commitBatch).
    const mutRes = await worker.fetch(
      new Request("https://sync.example/sync/mutate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          mutations: [
            { localSeq: 1, clientEventId: "h1", op: { op: "put", model: "Issue", id: "i1", fields: { title: "Hot 1", teamId: "eng" }, syncGroups: ["team:eng"] } },
            { localSeq: 2, clientEventId: "h2", op: { op: "put", model: "Issue", id: "i2", fields: { title: "Hot 2", teamId: "eng" }, syncGroups: ["team:eng"] } },
          ],
        }),
      }),
      {},
    );
    expect(mutRes.status).toBe(200);
    expect(seqDirectCommitCalls).toBe(0);
    expect(fanout.sequencerRpcCount).toBe(1);

    // GET /sync/delta served straight from Fan-out hot-tail mirror (0 Sequencer reads!).
    const deltaRes = await worker.fetch(
      new Request("https://sync.example/sync/delta?lastSeq=1"),
      {},
    );
    const deltaBody = (await deltaRes.json()) as { events: Array<{ op: { id: string } }> };
    expect(deltaBody.events.map((e) => e.op.id)).toEqual(["i2"]);
    expect(seqReadDeltaCalls).toBe(0);

    // GET /sync/bootstrap & /sync/partial served using Fan-out warm hot-row mirror (0 Sequencer reads!).
    const bootRes = await worker.fetch(new Request("https://sync.example/sync/bootstrap"), {});
    const bootBody = (await bootRes.json()) as { rows: Array<{ key: { id: string } }> };
    expect(bootBody.rows.map((r) => r.key.id).sort()).toEqual(["i1", "i2"]);
    expect(seqReadHotRowsCalls).toBe(0);
  });

  test("#2: Pre-Sequencer CRDT coalescing relays immediately to peers, collapses 20 keystrokes into 1 Sequencer RPC, and confirms all IDs in TS & Rust WASM", async () => {
    const r2 = new MemoryR2Bucket();
    const doState: DurableObjectStateLike = {
      storage: { sql: createInstrumentedBunSqlite().sql },
    };

    let fanout!: WorkspaceFanout;
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-crdt",
      schema,
      r2,
      crdtCompactors: {
        "Issue.body": (updates) => SimpleTextCrdtCodec.mergeUpdates(updates),
      },
      fanoutTargets: [{ broadcastDelta: (b, h) => fanout.broadcastDelta(b, h) }],
    });

    fanout = new WorkspaceFanout(doState, seq, {
      crdtCoalescing: {
        compactors: { "Issue.body": (updates) => SimpleTextCrdtCodec.mergeUpdates(updates) },
        flushIntervalMs: 5_000, // manual flush in test for determinism
        maxBufferedUpdates: 50,
        relayPeersImmediately: true,
      },
    });

    const wsAlice = new MockSocket();
    const wsBob = new MockSocket();
    fanout.acceptClient(wsAlice, { clientId: "c-alice", userId: "alice", syncGroups: ["team:eng"], subscriptions: [] });
    fanout.acceptClient(wsBob, { clientId: "c-bob", userId: "bob", syncGroups: ["team:eng"], subscriptions: [] });

    // Local engines (both TS MemoryLocalEngine and real Rust WasmLocalEngine!) queue Alice's pending ops.
    const wasm = await loadSyncbaseWasm();
    const memEngine = new MemoryLocalEngine(schema);
    const wasmEngine = new WasmLocalEngine(wasm, schema);

    const aliceDoc = SimpleTextCrdtCodec.createDoc();
    const bobDoc = SimpleTextCrdtCodec.createDoc();

    // Alice types 10 chars, Bob types 10 chars -> 20 raw CRDT updates!
    for (let i = 0; i < 10; i++) {
      const uA = aliceDoc.append("alice", `a${i}`);
      const idA = `alice-k-${i}`;
      const opA = { op: "crdtUpdate" as const, model: "Issue", id: "doc-1", field: "body", update: uA, syncGroups: ["team:eng"] };
      await memEngine.applyLocal(idA, opA);
      await wasmEngine.applyLocal(idA, opA);
      await fanout.onWebSocketMessage(
        wsAlice,
        JSON.stringify({
          type: "mutate",
          mutations: [{ localSeq: i + 1, clientEventId: idA, op: { ...opA, update: Array.from(uA) } }],
        }),
      );

      const uB = bobDoc.append("bob", `b${i}`);
      const idB = `bob-k-${i}`;
      await fanout.onWebSocketMessage(
        wsBob,
        JSON.stringify({
          type: "mutate",
          mutations: [
            {
              localSeq: i + 1,
              clientEventId: idB,
              op: { op: "crdtUpdate", model: "Issue", id: "doc-1", field: "body", update: Array.from(uB), syncGroups: ["team:eng"] },
            },
          ],
        }),
      );
    }

    // Before flush: 0 Sequencer RPCs fired, yet Bob already received all 10 live crdtRelay frames from Alice!
    expect(fanout.sequencerRpcCount).toBe(0);
    const bobRelays = wsBob.parsedMessages().filter((m) => m.type === "crdtRelay");
    expect(bobRelays.length).toBe(10);

    // Flush CRDT buffer -> all 20 keystrokes collapse into ONE Sequencer RPC and ONE committed event!
    await fanout.flushCrdtBuffers();
    expect(fanout.sequencerRpcCount).toBe(1);
    expect(fanout.crdtStats?.rawUpdatesReceived).toBe(20);
    expect(fanout.crdtStats?.mergedUpdatesEmitted).toBe(1);
    expect(seq.manifest.headSeq).toBe(1);

    // Apply the single authoritative delta to BOTH TS MemoryLocalEngine and Rust WasmLocalEngine:
    // all 10 of Alice's pending mutations confirm and clear cleanly!
    const deltaMsg = wsAlice.parsedMessages().find((m) => m.type === "delta");
    expect(deltaMsg).toBeDefined();
    const serverBatch = {
      ...deltaMsg.batch,
      events: deltaMsg.batch.events.map((e: any) => ({
        ...e,
        op: { ...e.op, update: new Uint8Array(e.op.update) },
      })),
    };
    expect(serverBatch.events[0].coalescedClientEventIds.length).toBe(20);

    await memEngine.applyServerBatch(serverBatch);
    await wasmEngine.applyServerBatch(serverBatch);
    expect(memEngine.pendingMutations().length).toBe(0);
    expect(wasmEngine.pendingMutations().length).toBe(0);

    // Reconstruct CRDT text from confirmed engine state: contains all 20 edits from Alice & Bob!
    const verifyDocText = (row: ReturnType<typeof memEngine.get>) => {
      const entry = row?.fields.body;
      expect(entry?.kind).toBe("crdt");
      const d = SimpleTextCrdtCodec.createDoc();
      if (entry?.kind === "crdt") {
        if (entry.value.checkpoint.length > 0) SimpleTextCrdtCodec.applyUpdate(d, entry.value.checkpoint);
        for (const u of entry.value.updates) SimpleTextCrdtCodec.applyUpdate(d, u.bytes);
      }
      return d.toString();
    };
    const memText = verifyDocText(memEngine.get("Issue", "doc-1"));
    const wasmText = verifyDocText(wasmEngine.get("Issue", "doc-1"));
    expect(memText).toBe(wasmText);
    for (let i = 0; i < 10; i++) {
      expect(memText).toContain(`a${i}`);
      expect(memText).toContain(`b${i}`);
    }

    fanout.dispose();

    // Standalone per-document DO (`DocumentCrdtRoom`) auto-flushes when last peer disconnects.
    const roomSeq = new WorkspaceSequencer({ workspaceId: "ws-room", schema, r2: new MemoryR2Bucket() });
    const room = new DocumentCrdtRoom(
      "ws-room:Issue:doc-99",
      { storage: { sql: createInstrumentedBunSqlite().sql } },
      roomSeq,
      { compactors: { "*": (u) => SimpleTextCrdtCodec.mergeUpdates(u) }, flushIntervalMs: 5_000 },
    );
    const s1 = new MockSocket();
    const s2 = new MockSocket();
    room.acceptClient(s1, { clientId: "c1", userId: "alice", syncGroups: ["team:eng"] });
    room.acceptClient(s2, { clientId: "c2", userId: "bob", syncGroups: ["team:eng"] });
    const rd = SimpleTextCrdtCodec.createDoc();
    for (let i = 0; i < 5; i++) {
      const u = rd.append("alice", `r${i}`);
      await room.onWebSocketMessage(
        s1,
        JSON.stringify({
          type: "mutate",
          mutations: [{ localSeq: i + 1, clientEventId: `rm-${i}`, op: { op: "crdtUpdate", model: "Issue", id: "doc-99", field: "body", update: Array.from(u), syncGroups: ["team:eng"] } }],
        }),
      );
    }
    expect(s2.parsedMessages().filter((m) => m.type === "crdtRelay").length).toBe(5);
    expect(room.sequencerRpcCount).toBe(0);
    await room.onWebSocketClose(s1);
    expect(room.sequencerRpcCount).toBe(0);
    await room.onWebSocketClose(s2); // last client leaves -> auto-flushes!
    expect(room.sequencerRpcCount).toBe(1);
    expect(roomSeq.manifest.headSeq).toBe(1);
    room.dispose();
  });

  test("#3: Partitioned workspace sequencers scale horizontally with per-partition seqs, vector-clock catchup, R2 reads, Rust WASM dedup, and partition migration", async () => {
    const r2 = new MemoryR2Bucket();
    const partitions = new Map<string, WorkspaceSequencer>();

    const resolver = syncGroupPartitionResolver({
      modelOverrides: { AuditLog: "stream:audit" },
    });

    const sharded = new PartitionedWorkspaceSequencer({
      workspaceId: "ws-sharded",
      resolver,
      getPartition: (pid) => {
        let s = partitions.get(pid);
        if (!s) {
          s = new WorkspaceSequencer({
            workspaceId: "ws-sharded",
            partitionId: pid,
            schema,
            r2,
            flushThresholdEvents: 100,
          });
          partitions.set(pid, s);
        }
        return s;
      },
    });

    // One multi-user batch touching 3 independent partitions in parallel!
    const doc = SimpleTextCrdtCodec.createDoc();
    const u1 = doc.append("alice", "Spec v1");
    const batch = await sharded.commitMultiUserBatch([
      {
        userId: "alice",
        syncGroups: ["team:eng", "team:design"],
        mutations: [
          { localSeq: 1, clientEventId: "p-1", op: { op: "put", model: "Issue", id: "eng-1", fields: { title: "Eng task", teamId: "eng" }, syncGroups: ["team:eng"] } },
          { localSeq: 2, clientEventId: "p-2", op: { op: "crdtUpdate", model: "Issue", id: "eng-1", field: "body", update: u1, syncGroups: ["team:eng"] } },
          { localSeq: 3, clientEventId: "p-3", op: { op: "put", model: "AuditLog", id: "log-1", fields: { message: "created eng-1" }, syncGroups: ["team:eng"] } },
        ],
      },
      {
        userId: "bob",
        syncGroups: ["team:design"],
        mutations: [
          { localSeq: 1, clientEventId: "p-4", op: { op: "put", model: "Issue", id: "des-1", fields: { title: "Design task", teamId: "design" }, syncGroups: ["team:design"] } },
        ],
      },
    ]);

    // All 3 partitions committed independently with independent seq counters!
    expect(batch.partitionSeqs).toEqual({
      "team:eng": 2,
      "team:design": 1,
      "stream:audit": 1,
    });
    expect(partitions.get("team:eng")!.manifest.headSeq).toBe(2);
    expect(partitions.get("team:design")!.manifest.headSeq).toBe(1);
    expect(partitions.get("stream:audit")!.manifest.headSeq).toBe(1);

    // BOTH TS MemoryLocalEngine and Rust WasmLocalEngine handle overlapping seq=1 across partitions without collision!
    const wasm = await loadSyncbaseWasm();
    const mem = new MemoryLocalEngine(schema);
    const wasmEng = new WasmLocalEngine(wasm, schema);
    await mem.applyServerBatch(batch);
    await wasmEng.applyServerBatch(batch);

    expect(mem.get("Issue", "eng-1")?.fields.title).toMatchObject({ value: "Eng task" });
    expect(mem.get("Issue", "des-1")?.fields.title).toMatchObject({ value: "Design task" });
    expect(mem.get("AuditLog", "log-1")?.fields.message).toMatchObject({ value: "created eng-1" });
    expect(mem.partitionSeqs()).toEqual({ "team:eng": 2, "team:design": 1, "stream:audit": 1 });

    expect(wasmEng.get("Issue", "eng-1")?.fields.title).toMatchObject({ value: "Eng task" });
    expect(wasmEng.get("Issue", "des-1")?.fields.title).toMatchObject({ value: "Design task" });
    expect(wasmEng.get("AuditLog", "log-1")?.fields.message).toMatchObject({ value: "created eng-1" });
    expect(wasmEng.partitionSeqs()).toEqual({ "team:eng": 2, "team:design": 1, "stream:audit": 1 });

    // Flush all partitions to isolated R2 prefixes and read back via PartitionedEdgeSegmentReader + Worker!
    await sharded.flushAllL0ToR2();
    expect(r2.keys()).toContain("workspaces/ws-sharded/partitions/team%3Aeng/manifest.json");
    expect(r2.keys()).toContain("workspaces/ws-sharded/partitions/team%3Adesign/manifest.json");

    const partReader = new PartitionedEdgeSegmentReader(r2);
    const boot = await partReader.readBootstrap(
      "ws-sharded",
      resolver.partitionsForUser(["team:eng", "team:design"]),
      ["team:eng", "team:design"],
    );
    expect(boot.rows.map((r) => r.key.id).sort()).toEqual(["des-1", "eng-1", "log-1"]);
    expect(boot.partitionSeqs).toEqual({
      "team:eng": 2,
      "team:design": 1,
      "stream:audit": 1,
    });

    // Edge Worker with `resolvePartitions` serves partitioned bootstrap & vector-clock delta catchup!
    const worker = createSyncbaseWorker({
      schema,
      authenticate: async () => ({
        workspaceId: "ws-sharded",
        userId: "alice",
        syncGroups: ["team:eng", "team:design"],
      }),
      getR2: () => r2,
      getSequencer: () => sharded,
      resolvePartitions: (auth) => resolver.partitionsForUser(auth.syncGroups),
      upgradeToFanout: async () => new Response("ws"),
    });

    // Commit one new write on team:design only; vector-clock delta returns ONLY the new event!
    await sharded.commitBatch({
      userId: "alice",
      syncGroups: ["team:design"],
      mutations: [
        { localSeq: 5, clientEventId: "p-5", op: { op: "put", model: "Issue", id: "des-2", fields: { title: "Icons", teamId: "design" }, syncGroups: ["team:design"] } },
      ],
    });
    const qs = encodeURIComponent(JSON.stringify({ "team:eng": 2, "team:design": 1, "stream:audit": 1 }));
    const deltaRes = await worker.fetch(
      new Request(`https://sync.example/sync/delta?lastSeq=2&partitionSeqs=${qs}`),
      {},
    );
    const deltaBody = (await deltaRes.json()) as {
      events: Array<{ op: { id: string }; partitionId: string }>;
      partitionSeqs: Record<string, number>;
    };
    expect(deltaBody.events.map((e) => `${e.partitionId}:${e.op.id}`)).toEqual(["team:design:des-2"]);
    expect(deltaBody.partitionSeqs).toEqual({ "team:eng": 2, "team:design": 2, "stream:audit": 1 });

    // 2-step partition migration: move eng-1 (scalar + CRDT body) from team:eng -> team:design!
    const moved = await sharded.moveRowPartition({
      userId: "alice",
      syncGroups: ["team:eng", "team:design"],
      model: "Issue",
      id: "eng-1",
      fromPartition: "team:eng",
      toPartition: "team:design",
      newSyncGroups: ["team:design"],
    });
    expect(moved.putBatch.events.length).toBe(2); // put scalar + crdtUpdate
    expect(moved.deleteBatch.events.length).toBe(1);
    expect((await partitions.get("team:eng")!.getAuthoritativeRow("Issue", "eng-1"))?.deletedAt).not.toBeNull();
    const migrated = await partitions.get("team:design")!.getAuthoritativeRow("Issue", "eng-1");
    expect(migrated?.fields.title).toMatchObject({ value: "Eng task" });
    expect(migrated?.fields.body?.kind).toBe("crdt");

    // Verify hashPartitionResolver & modelPartitionResolver helper strategies.
    const hashRes = hashPartitionResolver(4);
    expect(hashRes.partitionsForUser([])).toEqual(["p-0", "p-1", "p-2", "p-3"]);
    expect(hashRes.resolveOp({ op: "delete", model: "Issue", id: "abc" }, [])).toMatch(/^p-[0-3]$/);

    const modelRes = modelPartitionResolver({ AuditLog: "logs" }, "core");
    expect(modelRes.resolveOp({ op: "delete", model: "AuditLog", id: "1" }, [])).toBe("logs");
    expect(modelRes.resolveOp({ op: "delete", model: "Issue", id: "1" }, [])).toBe("core");
  });

  test("#2 + #3 client integration: SyncedStore applies live crdtRelay frames and persists/resumes partitionSeqs vector clocks", async () => {
    // Host-backed stores (RFC 0004 Phase 2b): the host keeps the partition cursors with its replica.
    const opfs = memoryOpfs();
    let emitCrdtRelay!: (frame: CrdtRelayFrame) => void;
    let emitBatch!: (batch: ServerBatch) => void;
    const seenDeltaPartitionSeqs: Array<PartitionCursorMap | undefined> = [];

    const makeTransport = (): SyncTransport => ({
      async connect() {},
      disconnect() {},
      async sendMutations() {},
      async updateSubscriptions() {},
      async fetchBootstrap() {
        return {
          headSeq: 2,
          partitionSeqs: { "team:eng": 2, "team:design": 1 },
          rows: [
            {
              key: { model: "Issue", id: "doc-live" },
              row: {
                fields: {
                  title: { seq: 1, kind: "scalar", value: "Live Doc" },
                  teamId: { seq: 1, kind: "scalar", value: "eng" },
                },
                deletedAt: null,
                syncGroups: ["team:eng"],
                updatedSeq: 1,
              },
            },
          ],
        };
      },
      async fetchPartial() {
        return { rows: [], firstSeq: 2 };
      },
      async fetchDelta(_lastSeq, _groups, opts) {
        seenDeltaPartitionSeqs.push(opts?.partitionSeqs);
        return {
          events: [
            {
              seq: 2,
              partitionId: "team:design",
              clientEventId: null,
              op: {
                op: "put",
                model: "Issue",
                id: "des-after-reload",
                fields: { title: "After reload", teamId: "design" },
                syncGroups: ["team:design"],
              },
            },
          ],
          rejected: [],
          headSeq: 2,
          partitionSeqs: { "team:eng": 2, "team:design": 2 },
        };
      },
      sendAwareness() {},
      onServerBatch(l) {
        emitBatch = l;
        return () => {};
      },
      onAwareness() {
        return () => {};
      },
      onCrdtRelay(l) {
        emitCrdtRelay = l;
        return () => {};
      },
    });

    const tab1 = hostStore({
      models: [Issue, AuditLog],
      transport: makeTransport(),
      opfs,
      clientId: "client-1",
      userId: "alice",
      syncGroups: ["team:eng", "team:design"],
    });
    const store1 = tab1.store;
    await store1.connect();
    await tab1.settled();
    expect(store1.partitionSeqs).toEqual({ "team:eng": 2, "team:design": 1 });

    // Read the CRDT field controller, then inject an ephemeral peer crdtRelay frame -> updates live doc immediately!
    const issue = (await store1.load(Issue, "doc-live"))!;
    expect(issue.body.doc.toString()).toBe("");
    const peerDoc = SimpleTextCrdtCodec.createDoc();
    const peerDelta = peerDoc.append("bob", "Hello live!");
    emitCrdtRelay({
      model: "Issue",
      id: "doc-live",
      field: "body",
      update: peerDelta,
      clientId: "client-2",
      userId: "bob",
      timestampMs: Date.now(),
    });
    await tab1.settled();
    expect(issue.body.doc.toString()).toBe("Hello live!");

    // Server batch from team:eng advances only team:eng cursor.
    emitBatch({
      events: [
        {
          seq: 3,
          partitionId: "team:eng",
          clientEventId: null,
          op: { op: "patch", model: "Issue", id: "doc-live", fields: { title: "Live Doc v2" } },
        },
      ],
      rejected: [],
      headSeq: 3,
      partitionSeqs: { "team:eng": 3 },
    });
    await tab1.settled();
    expect(store1.partitionSeqs).toEqual({ "team:eng": 3, "team:design": 1 });

    // The host saves its replica; a new host on it resumes via vector-clock fetchDelta!
    await tab1.flush();
    tab1.dispose();

    const tab2 = hostStore({
      models: [Issue, AuditLog],
      transport: makeTransport(),
      opfs,
      clientId: "client-1",
      userId: "alice",
      syncGroups: ["team:eng", "team:design"],
    });
    const store2 = tab2.store;
    await store2.connect();
    await tab2.settled();
    expect(seenDeltaPartitionSeqs[0]).toEqual({ "team:eng": 3, "team:design": 1 });
    expect(store2.partitionSeqs).toEqual({ "team:eng": 3, "team:design": 2 });
    expect((await store2.load(Issue, "des-after-reload"))?.title).toBe("After reload");
    tab2.dispose();
  });

  test("POST /sync/partial-batch serves multiple partial slices in one request with hot-row dedup and sync-group enforcement", async () => {
    const r2 = new MemoryR2Bucket();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-batch",
      schema,
      r2,
      flushThresholdEvents: 100,
    });
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng", "team:design"],
      mutations: [
        { localSeq: 1, clientEventId: "p1", op: { op: "put", model: "Issue", id: "i1", fields: { title: "Eng 1", teamId: "eng" }, syncGroups: ["team:eng"] } },
        { localSeq: 2, clientEventId: "p2", op: { op: "put", model: "Issue", id: "i2", fields: { title: "Design 1", teamId: "design" }, syncGroups: ["team:design"] } },
        { localSeq: 3, clientEventId: "p3", op: { op: "put", model: "Issue", id: "i3", fields: { title: "Secret", teamId: "secret" }, syncGroups: ["team:secret"] } },
      ],
    });

    let hotReadCalls = 0;
    const worker = createSyncbaseWorker<{ R2: MemoryR2Bucket }>({
      schema,
      getR2: (env) => env.R2,
      authenticate: async () => ({
        userId: "alice",
        workspaceId: "ws-batch",
        syncGroups: ["team:eng", "team:design"],
      }),
      getSequencer: () => ({
        readHotRows: (groups, model) => seq.readHotRows(groups, model),
        readTail: (model) => {
          hotReadCalls++;
          return seq.readTail(model);
        },
        readDelta: (afterSeq, groups, opts) => seq.readDelta(afterSeq, groups, opts),
        commitBatch: (req) => seq.commitBatch(req),
        getManifest: () => seq.manifest,
        triggerCompaction: async () => ({ manifest: seq.manifest }),
      }),
      upgradeToFanout: async () => new Response("ws"),
    });

    const res = await worker.fetch(
      new Request("https://sync.example/sync/partial-batch", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          requests: [
            { model: "Issue", indexName: "teamId", keyValue: "eng" },
            { model: "Issue", indexName: "teamId", keyValue: "design" },
            { model: "Issue", indexName: "teamId", keyValue: "secret" },
          ],
        }),
      }),
      { R2: r2 },
    );

    expect(res.status).toBe(200);
    const body = (await res.json()) as {
      results: Array<{ rows: Array<{ key: { id: string } }> }>;
    };
    expect(body.results.length).toBe(3);
    expect(body.results[0]!.rows.map((r) => r.key.id)).toEqual(["i1"]);
    expect(body.results[1]!.rows.map((r) => r.key.id)).toEqual(["i2"]);
    // Unauthorized sync group returns empty rows!
    expect(body.results[2]!.rows).toEqual([]);
    // The tail of "Issue" was fetched ONCE across all 3 requests!
    expect(hotReadCalls).toBe(1);
  });
});
