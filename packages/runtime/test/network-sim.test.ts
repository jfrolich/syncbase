import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import type { PendingMutation, SchemaDescriptor } from "@syncbase/client";
import {
  MemoryR2Bucket,
  PartitionedEdgeSegmentReader,
  PartitionedWorkspaceSequencer,
  type SqlStorageLike,
  WorkspaceSequencer,
  syncGroupPartitionResolver,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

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

describe("Partitioned sequencer immutable partition keys", () => {
  test("a busy shard keeps its row and the quiet shard has no artificial gap", async () => {
    const r2 = new MemoryR2Bucket();
    const partMap = new Map<string, WorkspaceSequencer>();
    const sharded = new PartitionedWorkspaceSequencer({
      workspaceId: "ws-immutable",
      resolver: syncGroupPartitionResolver(),
      getPartition: (pid) => {
        let p = partMap.get(pid);
        if (!p) {
          p = new WorkspaceSequencer({
            workspaceId: "ws-immutable",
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
          partition: "team:eng",
          model: "SimIssue",
          id: i === 20 ? rid("moved-1") : rid(`other-${i}`),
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

    await sharded.flushAllL0ToR2();
    const conflict = await sharded.commitBatch({ userId: "bob", syncGroups: ["team:eng", "team:design"],
      mutations: (["patch", "put"] as const).map((op, i) => ({ localSeq: i + 1, clientEventId: op,
        op: { op, partition: "team:eng", model: "SimIssue", id: rid("moved-1"), fields: { title: "foreign" }, syncGroups: ["team:design"] } })) });
    expect(conflict.events).toEqual([]);
    expect(conflict.rejected.map(r => r.reason)).toEqual(["immutable_partition_key", "immutable_partition_key"]);
    expect(await sharded.getHeadSeq(["team:eng", "team:design"])).toMatchObject({ partitionSeqs: { "team:eng": 20, "team:design": 0 } });
    const edge = new PartitionedEdgeSegmentReader(r2);
    const boot = await edge.readBootstrap(
      "ws-immutable",
      ["team:eng", "team:design"],
      ["team:eng", "team:design"],
    );
    const moved = boot.rows.find((r) => r.key.id === rid("moved-1"));
    expect(moved).toBeDefined();
    expect(moved!.row.syncGroups).toEqual(["team:eng"]);
  });
});
