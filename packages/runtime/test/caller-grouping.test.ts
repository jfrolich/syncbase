/**
 * Keys that group work by caller or slice: a sync group, a key value or a user id may hold any
 * character, so joining them with a separator mixed up different callers.
 */
import { expect, test } from "bun:test";
import {
  type CommitBatchEntry,
  DocumentCrdtCoalescer,
  type DurableObjectStateLike,
  PartitionedWorkspaceSequencer,
  WorkspaceFanout,
} from "../src/index.ts";

const entry = (id: string, syncGroups: string[]): CommitBatchEntry => ({
  userId: "u",
  syncGroups,
  mutations: [{ localSeq: 1, clientEventId: id, op: { op: "patch", model: "Issue", id, fields: {} } }],
});
const seenBy = () => {
  const seen: Array<[string, string[]]> = [];
  const record = (entries: CommitBatchEntry[]) => {
    for (const e of entries) for (const m of e.mutations) seen.push([m.clientEventId, e.syncGroups]);
    return { events: [], rejected: [], headSeq: 0 };
  };
  return { seen, record };
};

test("a partitioned commit keeps the writes of a caller in group 'a,b' apart from one in 'a' and 'b'", async () => {
  const { seen, record } = seenBy();
  const seq = new PartitionedWorkspaceSequencer({
    workspaceId: "ws",
    resolver: { resolveOp: () => "p" } as never,
    getPartition: () => ({ commitBatch: async (e: CommitBatchEntry) => record([e]), commitMultiUserBatch: async (e: CommitBatchEntry[]) => record(e) }) as never,
  });
  await seq.commitMultiUserBatch([entry("1", ["a", "b"]), entry("2", ["a,b"])]);
  expect(seen).toEqual([["1", ["a", "b"]], ["2", ["a,b"]]]);
});

test("the fan-out keeps their writes apart too", async () => {
  const { seen, record } = seenBy();
  const state = { storage: {} } as DurableObjectStateLike;
  const slow = async (e: CommitBatchEntry[]) => {
    await new Promise((r) => setTimeout(r, 5));
    return record(e);
  };
  const fanout = new WorkspaceFanout(state, { commitBatch: (e) => slow([e]), commitMultiUserBatch: slow });
  // The first write is in flight while the other two queue up.
  await Promise.all([entry("0", ["z"]), entry("1", ["a", "b"]), entry("2", ["a,b"])].map((e) => fanout.submitMutations(e)));
  expect(seen).toEqual([["0", ["z"]], ["1", ["a", "b"]], ["2", ["a,b"]]]);
});

test("the CRDT coalescer does not merge updates whose groups differ", async () => {
  const flushed: string[][] = [];
  const c = new DocumentCrdtCoalescer({ compactors: { "*": (u) => u[0]! } }, (commit) => void flushed.push((commit.mutation.op as { syncGroups: string[] }).syncGroups));
  for (const syncGroups of [["a", "b"], ["a,b"]]) {
    c.enqueue({
      userId: "u",
      syncGroups,
      mutation: { localSeq: 1, clientEventId: syncGroups.join(), op: { op: "crdtUpdate", model: "Issue", id: "1", field: "body", update: new Uint8Array([1]), syncGroups } },
    });
  }
  await c.flushAll();
  expect(flushed).toEqual([["a", "b"], ["a,b"]]);
});
