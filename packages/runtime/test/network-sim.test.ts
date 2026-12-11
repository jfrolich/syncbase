import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  type PendingMutation,
  PnCounterCrdtCodec,
  PnCounterDoc,
  type SchemaDescriptor,
  type ServerBatch,
  Model,
  crdtField,
  field,
  isRowDeleted,
  model,
} from "@syncbase/client";
import { emittingTransport, hostStore } from "./host-helpers.ts";
import {
  MemoryR2Bucket,
  PartitionedEdgeSegmentReader,
  PartitionedWorkspaceSequencer,
  type SqlStorageLike,
  WorkspaceSequencer,
  syncGroupPartitionResolver,
} from "../src/index.ts";

function createSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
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

@model({ name: "SimIssue", loadStrategy: "instant" })
class SimIssue extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
  @field() accessor votes = 0;
  @crdtField(PnCounterCrdtCodec) accessor counter!: PnCounterDoc;
}

const simSchema: SchemaDescriptor = {
  models: {
    SimIssue: {
      name: "SimIssue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        { name: "votes", fieldType: "number", indexed: false, lazy: false },
        { name: "counter", fieldType: "crdt", indexed: false, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

describe("Partitioned sequencer cross-shard moves", () => {
  test("partitioned-sequencer busy-shard -> quiet-shard move preserves live row under any delivery order & R2 bootstrap", async () => {
    const r2 = new MemoryR2Bucket();
    const partMap = new Map<string, WorkspaceSequencer>();
    const sharded = new PartitionedWorkspaceSequencer({
      workspaceId: "ws-move-lamport",
      resolver: syncGroupPartitionResolver(),
      getPartition: (pid) => {
        let p = partMap.get(pid);
        if (!p) {
          p = new WorkspaceSequencer({
            workspaceId: "ws-move-lamport",
            partitionId: pid,
            schema: simSchema,
            sql: createSqlite(),
            r2,
            flushThresholdEvents: 100,
          });
          partMap.set(pid, p);
        }
        return p;
      },
    });

    // Make team:eng busy (headSeq = 20) while team:design is empty (headSeq = 0)
    const busyMuts: PendingMutation[] = [];
    for (let i = 1; i <= 20; i++) {
      busyMuts.push({
        localSeq: i,
        clientEventId: `busy-${i}`,
        op: {
          op: "put",
          model: "SimIssue",
          id: i === 20 ? "moved-1" : `other-${i}`,
          fields: { title: `t${i}`, teamId: "eng", votes: i },
          syncGroups: ["team:eng"],
        },
      });
    }
    await sharded.commitBatch({
      userId: "bob",
      syncGroups: ["team:eng", "team:design"],
      mutations: busyMuts,
    });

    // Move moved-1 from busy team:eng (headSeq=20) to quiet team:design (headSeq=0)
    const moveRes = await sharded.moveRowPartition({
      userId: "bob",
      syncGroups: ["team:eng", "team:design"],
      model: "SimIssue",
      id: "moved-1",
      fromPartition: "team:eng",
      toPartition: "team:design",
      newSyncGroups: ["team:design"],
    });

    // Destination Put seq MUST be strictly greater than source Delete seq!
    const destSeq = moveRes.partitionSeqs["team:design"]!;
    const srcSeq = moveRes.partitionSeqs["team:eng"]!;
    expect(destSeq).toBeGreaterThan(srcSeq);

    // Host-backed stores (RFC 0004 Phase 2b): the host maps partition seqs onto its one cursor in
    // arrival order, so the row's field seqs are the host's, not the destination's.
    const moveClient = async (first: ServerBatch, second: ServerBatch) => {
      const up = emittingTransport();
      const c = hostStore({ models: [SimIssue], transport: up.transport, syncGroups: ["team:eng", "team:design"] });
      await c.store.connect();
      up.emit(first);
      up.emit(second);
      await c.settled();
      const row = c.confirmed("SimIssue", "moved-1");
      c.dispose();
      return row;
    };

    // Client receiving src tombstone BEFORE dst put converges to live row
    const r1 = await moveClient(moveRes.deleteBatch, moveRes.putBatch);
    expect(r1 && !isRowDeleted(r1)).toBe(true);
    expect(r1?.fields.title).toMatchObject({ kind: "scalar", value: "t20" });
    expect(r1?.syncGroups).toEqual(["team:design"]);

    // Client receiving dst put BEFORE src tombstone ALSO converges to live row
    const r2c = await moveClient(moveRes.putBatch, moveRes.deleteBatch);
    expect(r2c && !isRowDeleted(r2c)).toBe(true);
    expect(r2c?.fields.title).toMatchObject({ kind: "scalar", value: "t20" });

    // Flushing both shards to R2 and reading via PartitionedEdgeSegmentReader ALSO keeps moved-1 live!
    await sharded.flushAllL0ToR2();
    const edge = new PartitionedEdgeSegmentReader(r2);
    const boot = await edge.readBootstrap(
      "ws-move-lamport",
      ["team:eng", "team:design"],
      ["team:eng", "team:design"],
    );
    const moved = boot.rows.find((r) => r.key.id === "moved-1");
    expect(moved).toBeDefined();
    expect(moved!.row.syncGroups).toEqual(["team:design"]);
  });
});
