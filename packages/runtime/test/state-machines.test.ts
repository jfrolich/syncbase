import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { Model, type ServerBatch, buildSchemaDescriptor, field, model } from "@syncbase/client";
import {
  type CommitBatchEntry,
  type DurableObjectStateLike,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

@model({ name: "Issue", loadStrategy: "instant" })
class Issue extends Model {
  @field() accessor title = "";
}

const schema = buildSchemaDescriptor([Issue]);

function sqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        const rows = stmt.all(...(bindings as any[])) as T[];
        return { toArray: () => rows };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
}

function put(id: string, i = 0) {
  return {
    localSeq: i + 1,
    clientEventId: `${id}-${i}`,
    op: { op: "put" as const, model: "Issue", id, fields: { title: id }, syncGroups: [] },
  };
}

function entry(userId: string, mutations: CommitBatchEntry["mutations"]): CommitBatchEntry {
  return { userId, syncGroups: [], mutations };
}

describe("WorkspaceSequencer state machines", () => {
  test("concurrent callers wait for the whole restore, not just its first step", async () => {
    const sql = sqlite();
    const r2 = new MemoryR2Bucket();
    const first = new WorkspaceSequencer({ workspaceId: "ws", schema, sql, r2, flushThresholdEvents: 1000 });
    await first.commitBatch(entry("u", [put(rid("a"))]));
    await first.flushL0ToR2();
    // Touch the flushed row in the WAL so cold restore range-reads its segment.
    await first.commitBatch(
      entry("u", [
        {
          localSeq: 2,
          clientEventId: "a-patch",
          op: { op: "patch", model: "Issue", id: rid("a"), fields: { title: "a2" } },
        },
      ]),
    );

    let releaseGet!: () => void;
    const gate = new Promise<void>((r) => (releaseGet = r));
    const slowR2 = {
      put: r2.put.bind(r2),
      delete: r2.delete.bind(r2),
      async get(key: string, options?: Parameters<typeof r2.get>[1]) {
        await gate;
        return r2.get(key, options);
      },
    };
    const restarted = new WorkspaceSequencer({ workspaceId: "ws", schema, sql, r2: slowR2 as never });
    const a = restarted.ensureInitialized();
    let secondDone = false;
    const b = restarted.ensureInitialized().then(() => (secondDone = true));
    await new Promise((r) => setTimeout(r, 5));
    // Restore is blocked on the R2 segment read: nobody may proceed yet.
    expect(secondDone).toBe(false);
    releaseGet();
    await Promise.all([a, b]);
    expect(restarted.walSize).toBe(1);
    expect(restarted.manifest.headSeq).toBe(2);
  });

  test("a failed alarm schedule does not block later alarms", async () => {
    const alarms: number[] = [];
    let failNext = true;
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-alarm",
      schema,
      r2: new MemoryR2Bucket(),
      flushThresholdEvents: 1,
      flushMode: "alarm",
      scheduleAlarm: async (ts) => {
        if (failNext) {
          failNext = false;
          throw new Error("storage unavailable");
        }
        alarms.push(ts);
      },
    });
    await expect(seq.commitBatch(entry("u", [put(rid("a"))]))).rejects.toThrow("storage unavailable");
    await seq.commitBatch(entry("u", [put(rid("b"))]));
    expect(alarms).toHaveLength(1);
    await seq.onAlarm();
    expect(seq.manifest.segments).toHaveLength(1);
  });
});

describe("WorkspaceFanout write pump", () => {
  function setup(options: { adaptiveLingerMs: number; maxBatchMutations: number }) {
    const batches: number[] = [];
    let release!: () => void;
    let firstRpc = true;
    const sequencer = {
      commitBatch: async (_e: CommitBatchEntry): Promise<ServerBatch> => ({ events: [], rejected: [], headSeq: 0 }),
      async commitMultiUserBatch(entries: CommitBatchEntry[]): Promise<ServerBatch> {
        const muts = entries.flatMap((e) => e.mutations);
        batches.push(muts.length);
        if (firstRpc) {
          firstRpc = false;
          await new Promise<void>((r) => (release = r));
        }
        return {
          events: muts.map((m, i) => ({ seq: i + 1, clientEventId: m.clientEventId, op: m.op })),
          rejected: [],
          headSeq: muts.length,
        };
      },
    };
    const ctx: DurableObjectStateLike = { storage: { sql: sqlite() } };
    const fanout = new WorkspaceFanout(ctx, sequencer, options);
    return { fanout, batches, release: () => release() };
  }

  test("a full queue ends the adaptive linger early", async () => {
    const { fanout, batches, release } = setup({ adaptiveLingerMs: 60_000, maxBatchMutations: 2 });
    const first = fanout.submitMutations(entry("u1", [put(rid("a"))]));
    await new Promise((r) => setTimeout(r, 1));
    // Arrives during RPC #1, so the pump lingers before RPC #2 ...
    const second = fanout.submitMutations(entry("u2", [put(rid("b"))]));
    release();
    await first;
    await new Promise((r) => setTimeout(r, 1));
    // ... and a second write fills the batch, so it must not wait out the minute.
    const third = fanout.submitMutations(entry("u3", [put("c")]));
    await Promise.all([second, third]);
    expect(batches).toEqual([1, 2]);
    fanout.dispose();
  });

  test("dispose() during a linger still commits the queued writes", async () => {
    const { fanout, batches, release } = setup({ adaptiveLingerMs: 60_000, maxBatchMutations: 100 });
    const first = fanout.submitMutations(entry("u1", [put(rid("a"))]));
    await new Promise((r) => setTimeout(r, 1));
    const second = fanout.submitMutations(entry("u2", [put(rid("b"))]));
    release();
    await first;
    await new Promise((r) => setTimeout(r, 1));
    fanout.dispose();
    await second;
    expect(batches).toEqual([1, 1]);
  });
});
