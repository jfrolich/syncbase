import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  type CommittedEvent,
  type SchemaDescriptor,
  toMigrationRegistry,
} from "@syncbase/client";
import {
  type CommitBatchEntry,
  type CommitPipelineContext,
  DoSqliteWalStore,
  InProcessFanoutBus,
  LocalOwnerCoordinator,
  type NodeLeaseRecord,
  RustEngine,
  loadDefaultWasmModule,
  OutputGate,
  OutputGateBrokenError,
  type OwnershipRecord,
  type SqlStorageLike,
  type WalBatch,
  type WalBundle,
  type WorkspaceWalFrame,
  nodeBundleKeyPrefix,
  nodeLeaseKey,
  ownershipKey,
  planCommit,
  walBundleKey,
  workspaceStoragePrefix,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

function bunSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    transactionSync: fn => db.transaction(fn).immediate(),
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        const rows = stmt.all(...(bindings as any[])) as T[];
        return { toArray: () => rows };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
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
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

function deferred<T = void>() {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

const tick = () => new Promise<void>((r) => setTimeout(r, 0));

describe("OutputGate", () => {
  test("releases outputs in gate order, each only once its batch and all earlier ones are durable", async () => {
    const gate = new OutputGate();
    const d1 = deferred();
    const d2 = deferred();
    const d3 = deferred();
    const released: number[] = [];
    const durable: number[] = [];
    const r1 = gate.gate(d1.promise, () => released.push(1), () => durable.push(1));
    const r2 = gate.gate(d2.promise, () => released.push(2), () => durable.push(2));
    const r3 = gate.gate(d3.promise, () => released.push(3), () => durable.push(3));
    expect(gate.pending).toBe(3);

    // Pipelined uploads finish out of order: 3, then 2. Nothing may be acknowledged yet.
    d3.resolve();
    d2.resolve();
    await tick();
    expect(released).toEqual([]);

    d1.resolve();
    await Promise.all([r1, r2, r3]);
    expect(released).toEqual([1, 2, 3]);
    expect(durable).toEqual([1, 2, 3]);
    expect(gate.pending).toBe(0);
    await gate.idle();
  });

  test("a failed durability rejects that output and every later one, and releases neither", async () => {
    const gate = new OutputGate();
    const d1 = deferred();
    const d2 = deferred();
    const d3 = deferred();
    const released: number[] = [];
    const r1 = gate.gate(d1.promise, () => released.push(1));
    const r2 = gate.gate(d2.promise, () => released.push(2));
    const r3 = gate.gate(d3.promise, () => released.push(3));
    const outcomes = Promise.allSettled([r1, r2, r3]);

    d1.resolve();
    d3.resolve(); // batch 3 landed, but 2 is fenced: 3 must never be acknowledged
    d2.reject(new Error("fenced"));
    const [o1, o2, o3] = await outcomes;
    expect(o1.status).toBe("fulfilled");
    expect(o2).toMatchObject({ status: "rejected", reason: { message: "fenced" } });
    expect(o3.status).toBe("rejected");
    expect((o3 as PromiseRejectedResult).reason).toBeInstanceOf(OutputGateBrokenError);
    expect(released).toEqual([1]);
    expect(gate.broken).toBe(true);

    // The gate stays broken: the owner has to step down.
    await expect(gate.gate(Promise.resolve(), () => released.push(4))).rejects.toBeInstanceOf(OutputGateBrokenError);
    expect(released).toEqual([1]);
  });

  test("speculative relay releases at once, in order, and reports durability later", async () => {
    const gate = new OutputGate({ speculativeRelay: true });
    const d1 = deferred();
    const d2 = deferred();
    const released: number[] = [];
    const durableSeq: number[] = [];
    await Promise.all([
      gate.gate(d1.promise, () => released.push(1), () => durableSeq.push(1)),
      gate.gate(d2.promise, () => released.push(2), () => durableSeq.push(2)),
    ]);
    expect(released).toEqual([1, 2]);
    expect(durableSeq).toEqual([]);
    d2.resolve();
    await tick();
    expect(durableSeq).toEqual([]); // 2 is not durable before 1
    d1.resolve();
    await gate.idle();
    expect(durableSeq).toEqual([1, 2]);
  });

  test("a slow release holds back the next output", async () => {
    const gate = new OutputGate();
    const slow = deferred();
    const order: string[] = [];
    const r1 = gate.gate(Promise.resolve(), async () => {
      order.push("1:start");
      await slow.promise;
      order.push("1:end");
      return "a";
    });
    const r2 = gate.gate(Promise.resolve(), () => {
      order.push("2");
      return "b";
    });
    await tick();
    expect(order).toEqual(["1:start"]);
    slow.resolve();
    expect(await r1).toBe("a");
    expect(await r2).toBe("b");
    expect(order).toEqual(["1:start", "1:end", "2"]);
  });
});

describe("DoSqliteWalStore", () => {
  const ev = (seq: number, extra: Partial<CommittedEvent> = {}): CommittedEvent => ({
    seq,
    clientEventId: `c-${seq}`,
    op: { op: "patch", model: "Issue", id: rid(`i${seq}`), fields: { title: `t${seq}` } },
    ...extra,
  });
  const batch = (batchNum: number, events: CommittedEvent[]): WalBatch => ({
    batchId: `b-${batchNum}`,
    epoch: 0,
    batchNum,
    firstSeq: events[0]!.seq,
    lastSeq: events.at(-1)!.seq,
    events,
  });

  test("append, recover, readFrom and trim through the WalStore contract", async () => {
    const sql = bunSqlite();
    const wal = new DoSqliteWalStore(sql, { partitionId: "p1" });
    expect(await wal.recover(0, 0, 0)).toEqual([]);

    const crdt = ev(3, {
      op: { op: "crdtUpdate", model: "Issue", id: rid("i3"), field: "notes", update: new Uint8Array([1, 2, 255]) },
      syncGroups: ["team:a"],
      routes: [{ model: "Issue", id: rid("i3"), before: { groups: ["team:b"], hashes: [11] }, after: { groups: ["team:a"], hashes: [22] } }],
    });
    // More rows than one multi-row INSERT may bind (33 WAL rows, 50 dedup rows).
    const many = Array.from({ length: 120 }, (_, i) => ev(4 + i, { coalescedClientEventIds: [`c-${4 + i}`, `co-${4 + i}`] }));
    const restricted = ev(2, { syncGroups: ["team:a"], routes: [{ model: "Issue", id: rid("i2"), before: { groups: [], hashes: [] }, after: { groups: ["team:a"], hashes: [] } }] });
    expect(await wal.append(0, 1, batch(1, [ev(1), restricted, crdt]))).toBe("ok");
    expect(await wal.append(0, 2, batch(2, many))).toBe("ok");

    const recovered = await wal.recover(0, 0, 0);
    expect(recovered).toHaveLength(1);
    expect(recovered[0]!.firstSeq).toBe(1);
    expect(recovered[0]!.lastSeq).toBe(123);
    expect(recovered[0]!.events).toHaveLength(123);
    // Binary payloads, sync groups and the partition survive the round trip.
    expect(recovered[0]!.events[1]).toEqual({ ...restricted, partitionId: "p1" });
    expect(recovered[0]!.events[2]).toEqual({ ...crdt, partitionId: "p1" });
    expect(wal.readDedup()).toHaveLength(3 + 240);
    expect(wal.readDedup().find((d) => d.clientEventId === "co-50")?.seq).toBe(50);

    // Only what the manifest does not cover yet.
    expect((await wal.recover(0, 0, 100))[0]!.firstSeq).toBe(101);
    expect((await wal.readFrom(120))[0]!.events.map((e) => e.seq)).toEqual([121, 122, 123]);

    await wal.trim(100);
    expect(wal.readEvents().map((e) => e.seq)).toEqual(Array.from({ length: 23 }, (_, i) => 101 + i));
    // Plain trim keeps dedup rows; consolidation with __sb_dedup rows drops them too.
    expect(wal.readDedup()).toHaveLength(243);
    wal.deleteUpTo(123, { trimDedup: true });
    expect(wal.readEvents()).toEqual([]);
    expect(wal.readDedup()).toEqual([]);
    expect(await wal.recover(0, 0, 123)).toEqual([]);
  });
});

describe("planCommit over a plain CommitView (no sequencer, no storage)", () => {
  test("commits, rejects and acknowledges against any view that applies events", async () => {
    const engine = new RustEngine(await loadDefaultWasmModule(), schema);
    let headSeq = 0;
    const dedup = new Set<string>();
    const log: CommittedEvent[] = [];
    const ctx: CommitPipelineContext = {
      workspaceId: "ws",
      schema,
      schemaVersion: 1,
      minClientSchemaVersion: 1,
      migrations: toMigrationRegistry(),
      commands: new Map(),
      maxMutationBytes: 1024,
      maxMutationsPerBatch: 10,
      rateLimitPerSec: 0,
      consumeRateToken: () => true,
      view: {
        headSeq: () => headSeq,
        getRow: (model, id) => engine.get(model, id),
        getRawRow: (model, id) => engine.getRawConfirmed(model, id),
        hasClientEventIds: (ids) => ids.every((id) => dedup.has(id)),
        applyEvent: async (e) => {
          await engine.applyServerBatch({ events: [e], rejected: [], headSeq: e.seq });
        },
        recordCommitted: (e, ids) => {
          headSeq = e.seq;
          log.push(e);
          for (const id of ids) dedup.add(id);
        },
      },
    };

    const entry: CommitBatchEntry = {
      userId: "ann",
      syncGroups: ["team:a"],
      mutations: [
        { localSeq: 1, clientEventId: "c1", op: { op: "put" as const, model: "Issue", id: rid("i1"), fields: { title: "one", teamId: "a" }, syncGroups: ["team:a"] } },
        { localSeq: 2, clientEventId: "c2", op: { op: "put" as const, model: "Issue", id: rid("i2"), fields: { title: "nope", teamId: "b" }, syncGroups: ["team:b"] } },
        { localSeq: 3, clientEventId: "c3", op: { op: "patch" as const, model: "Issue", id: rid("i1"), fields: { teamId: "c" }, syncGroups: ["team:a", "team:c"] } },
      ],
    };
    const plan = await planCommit(ctx, [entry]);
    expect(plan.events.map((e) => [e.seq, e.clientEventId])).toEqual([[1, "c1"]]);
    expect(plan.rejected.map((r) => r.clientEventId)).toEqual(["c2", "c3"]);
    expect(plan.events[0]!.syncGroups).toEqual(["team:a"]);
    // The model's hash, the row id's, and the indexed teamId's.
    expect(plan.events[0]!.routes![0]!.after.hashes).toHaveLength(3);
    expect(log).toEqual(plan.events);

    // A user in both groups moves the row: its event carries both groups for fan-out.
    const move = await planCommit(ctx, [
      {
        userId: "root",
        syncGroups: ["team:a", "team:c"],
        mutations: [{ localSeq: 1, clientEventId: "c4", op: { op: "patch", model: "Issue", id: rid("i1"), fields: { teamId: "c" }, syncGroups: ["team:c"] } }],
      },
    ]);
    expect(move.events[0]!.routes).toMatchObject([
      { model: "Issue", id: rid("i1"), before: { groups: ["team:a"] }, after: { groups: ["team:c"] } },
    ]);

    // A retry is acknowledged and changes nothing.
    const retry = await planCommit(ctx, [{ ...entry, mutations: [entry.mutations[0]!] }]);
    expect(retry.events).toEqual([]);
    expect(retry.ackedClientEventIds).toEqual(["c1"]);
    expect(headSeq).toBe(2);
  });

  test("applies runs of single-row ops on distinct rows together, and plans what one at a time plans", async () => {
    const wasm = await loadDefaultWasmModule();
    const run = async (batched: boolean) => {
      const engine = new RustEngine(wasm, schema);
      let headSeq = 0;
      const dedup = new Set<string>();
      const applied: number[][] = [];
      const ctx: CommitPipelineContext = {
        workspaceId: "ws",
        schema,
        schemaVersion: 1,
        minClientSchemaVersion: 1,
        migrations: toMigrationRegistry(),
        commands: new Map(),
        maxMutationBytes: 1024,
        maxMutationsPerBatch: 20,
        rateLimitPerSec: 0,
        consumeRateToken: () => true,
        view: {
          headSeq: () => headSeq,
          getRow: (model, id) => engine.get(model, id),
          getRawRow: (model, id) => engine.getRawConfirmed(model, id),
          hasClientEventIds: (ids) => ids.every((id) => dedup.has(id)),
          applyEvent: async (e) => {
            applied.push([e.seq]);
            await engine.applyServerBatch({ events: [e], rejected: [], headSeq: e.seq });
          },
          ...(batched
            ? {
                applyEvents: async (events: CommittedEvent[]) => {
                  applied.push(events.map((e) => e.seq));
                  await engine.applyServerBatch({ events, rejected: [], headSeq: events[events.length - 1]!.seq });
                },
              }
            : {}),
          recordCommitted: (e, ids) => {
            headSeq = e.seq;
            for (const id of ids) dedup.add(id);
          },
        },
      };
      const put = (cid: string, id: string, teamId: string, groups = [`team:${teamId}`]) => ({
        localSeq: 0,
        clientEventId: cid,
        op: { op: "put" as const, model: "Issue", id, fields: { title: cid, teamId }, syncGroups: groups },
      });
      const plans = [
        await planCommit(ctx, [
          {
            userId: "ann",
            syncGroups: ["team:a", "team:b"],
            mutations: [
              put("p1", rid("i1"), "a"),
              put("p2", rid("i2"), "a"),
              put("p3", rid("i3"), "b"),
              // The same row again: what is planned is applied first, and this reads it.
              { localSeq: 0, clientEventId: "p4", op: { op: "patch", model: "Issue", id: rid("i1"), fields: { teamId: "b" }, syncGroups: ["team:b"] } },
              put("p5", rid("i4"), "c"), // rejected: not the user's group
              put("p4", rid("i5"), "a"), // a retry of an id planned in this batch: acknowledged
              { localSeq: 0, clientEventId: "p6", op: { op: "delete", model: "Issue", id: rid("i2") } },
              put("p7", rid("i6"), "b"),
            ],
          },
          { userId: "bob", syncGroups: ["team:b"], mutations: [{ localSeq: 0, clientEventId: "p8", op: { op: "patch", model: "Issue", id: rid("i3"), fields: { title: "bob" } } }] },
        ]),
        // The last run of a plan is applied before it returns: a patch of the row it deleted is rejected.
        await planCommit(ctx, [
          {
            userId: "ann",
            syncGroups: ["team:a", "team:b"],
            mutations: [
              { localSeq: 0, clientEventId: "q1", op: { op: "patch", model: "Issue", id: rid("i2"), fields: { title: "ghost" } } },
              put("q2", rid("i7"), "a"),
            ],
          },
        ]),
      ];
      const rows = [rid("i1"), rid("i2"), rid("i3"), rid("i5"), rid("i6"), rid("i7")].map((id) => engine.getRawConfirmed("Issue", id));
      return { plans, rows, applied, headSeq };
    };
    const one = await run(false);
    const many = await run(true);
    expect(many.plans).toEqual(one.plans);
    expect(many.rows).toEqual(one.rows);
    expect(many.headSeq).toBe(one.headSeq);
    expect(one.plans[0]!.events.map((e) => e.clientEventId)).toEqual(["p1", "p2", "p3", "p4", "p6", "p7", "p8"]);
    expect(one.plans[0]!.rejected.map((r) => r.clientEventId)).toEqual(["p5"]);
    expect(one.plans[0]!.ackedClientEventIds).toEqual(["p4"]);
    expect(one.plans[1]!.rejected.map((r) => r.clientEventId)).toEqual(["q1"]);
    expect(one.applied.every((seqs) => seqs.length === 1)).toBe(true);
    // i1 again applies p1..p3 first, the retry of p4 applies p4, and the plan's end the rest.
    expect(many.applied).toEqual([[1, 2, 3], [4], [5, 6, 7], [8]]);
  });
});

describe("ownership records, bundles and the fan-out bus", () => {
  test("key layout matches RFC 0002 section 4", () => {
    const lease: NodeLeaseRecord = { nodeId: "node-a", ownerUrl: "http://10.0.0.1:8787", expiresAt: 1 };
    const own: OwnershipRecord = { nodeId: lease.nodeId, ownerUrl: lease.ownerUrl, epoch: 7 };
    expect(nodeLeaseKey(lease.nodeId)).toBe("nodes/node-a.json");
    expect(ownershipKey(workspaceStoragePrefix("ws1"))).toBe("workspaces/ws1/own.json");
    expect(own.epoch).toBe(7);

    const prefix = nodeBundleKeyPrefix("node-a");
    expect(prefix).toBe("nodes/node-a/bundles/");
    // Zero-padded, so a listing returns bundles in upload order.
    expect([12, 3, 100].map((n) => walBundleKey(prefix, n)).sort()).toEqual([
      "nodes/node-a/bundles/0000000003.sbwal",
      "nodes/node-a/bundles/0000000012.sbwal",
      "nodes/node-a/bundles/0000000100.sbwal",
    ]);
    expect(walBundleKey("nodes/n/bundles", 1)).toBe("nodes/n/bundles/0000000001.sbwal");

    const frame: WorkspaceWalFrame = {
      workspaceKey: workspaceStoragePrefix("ws1"),
      batch: { batchId: "b", epoch: 7, batchNum: 1, firstSeq: 1, lastSeq: 1, events: [] },
    };
    const bundle: WalBundle = { nodeId: "node-a", bundleSeq: 1, frames: [frame] };
    expect(bundle.frames[0]!.workspaceKey).toBe("workspaces/ws1");
  });

  test("LocalOwnerCoordinator always owns; InProcessFanoutBus delivers per workspace until unsubscribed", async () => {
    const owner = new LocalOwnerCoordinator(3);
    expect(await owner.resolve()).toEqual({ local: true, epoch: 3 });

    const bus = new InProcessFanoutBus();
    const got: string[] = [];
    const off = bus.subscribe("ws1", (m) => void got.push(`a:${m.batch.batchId}`));
    bus.subscribe("ws2", (m) => void got.push(`b:${m.batch.batchId}`));
    const b = (batchId: string): WalBatch => ({ batchId, epoch: 0, batchNum: 1, firstSeq: 1, lastSeq: 1, events: [] });
    await bus.publish({ workspaceKey: "ws1", batch: b("x") });
    await bus.publish({ workspaceKey: "ws2", batch: b("y") });
    off();
    await bus.publish({ workspaceKey: "ws1", batch: b("z") });
    expect(got).toEqual(["a:x", "b:y"]);
  });
});
