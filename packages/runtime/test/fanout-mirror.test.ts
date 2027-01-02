/** What the Fan-out keeps and shares: the hot-row mirror, live frames and the answers to a group commit. */
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { decodeWire, type CommittedEvent, type MutationOp, type SchemaDescriptor, type ServerBatch } from "@syncbase/client";
import { createWasmSegmentCodec, EdgeSegmentReader, loadDefaultWasmModule, MemoryR2Bucket, WorkspaceFanout, WorkspaceSequencer, type CommitBatchEntry, type HibernatableWebSocket, type SocketAttachment } from "../src/index.ts";
import { SeqRanges } from "../src/rust-engine.ts";
import { rid } from "../../client/test/rid.ts";

const schema: SchemaDescriptor = { models: { Issue: { name: "Issue", loadStrategy: "instant", indexes: [], allowedSyncGroupPrefixes: [], fields: [
  { name: "title", fieldType: "string", indexed: false, lazy: false }, { name: "votes", fieldType: "number", indexed: false, lazy: false }] } } };

function sequencer(r2 = new MemoryR2Bucket()) {
  const db = new Database(":memory:");
  return new WorkspaceSequencer({ workspaceId: "ws", schema, r2, flushThresholdEvents: 1e9, sql: {
    transactionSync: fn => db.transaction(fn)(),
    exec: (q, ...b) => {
      const rows = /^\s*SELECT/i.test(q) ? db.query(q).all(...b as never[]) : (db.query(q).run(...b as never[]), []);
      return { toArray: () => rows as never[] };
    } } });
}
const entry = (op: MutationOp): CommitBatchEntry => ({ userId: "u", syncGroups: ["a", "b"],
  mutations: [{ localSeq: 1, clientEventId: crypto.randomUUID(), op }] });
const put = (id: string, group: string): MutationOp => ({ op: "put", model: "Issue", id: rid(id), fields: { title: id, votes: 0 }, syncGroups: [group] });
const vote = (id: string, votes: number): MutationOp => ({ op: "patch", model: "Issue", id: rid(id), fields: { votes } });

class Socket implements HibernatableWebSocket {
  sent: Array<string | ArrayBuffer | Uint8Array> = [];
  private att: unknown = null;
  send(m: string | ArrayBuffer | Uint8Array) { this.sent.push(m); }
  close() {}
  serializeAttachment(a: unknown) { this.att = structuredClone(a); }
  deserializeAttachment() { return structuredClone(this.att); }
  batches(): ServerBatch[] {
    return this.sent.map(m => (typeof m === "string" ? JSON.parse(m) : decodeWire<{ batch: ServerBatch }>(m as Uint8Array)).batch);
  }
}
const join = (fanout: WorkspaceFanout, att: Partial<SocketAttachment>) => {
  const ws = new Socket();
  fanout.acceptClient(ws, { clientId: crypto.randomUUID(), userId: "u", syncGroups: [], subscriptions: [], binary: true, ...att });
  return ws;
};
const noWrites = { commitBatch: async (): Promise<ServerBatch> => { throw new Error("unexpected write"); } };
const event = (seq: number, group: string, hashes: number[] = []): CommittedEvent => ({ seq, clientEventId: `e${seq}`, syncGroups: [group], op: put(`r${seq}`, group),
  routes: [{ model: "Issue", id: rid(`r${seq}`), before: null, after: { groups: [group], hashes } }] });
const group = (events: CommittedEvent[]): ServerBatch => ({ events, rejected: [], headSeq: events.at(-1)!.seq });

test("a Fan-out that starts late mirrors whole rows, follows the stream and starts again after a gap", async () => {
  const seq = sequencer();
  let snapshots = 0;
  const fanout = new WorkspaceFanout({}, { ...noWrites, readHotSnapshot: () => { snapshots++; return seq.readHotSnapshot(); } }, { schema, hotTailMaxEvents: 5 });
  const commit = async (op: MutationOp, push = true) => {
    const batch = await seq.commitBatch(entry(op));
    expect(batch.rejected).toEqual([]);
    if (push) await fanout.broadcastDelta(batch);
  };
  const same = async () => {
    const { warm, rows } = await fanout.readHotRows(["a"]);
    const byId = (list: typeof rows) => [...list].sort((x, y) => x.key.id < y.key.id ? -1 : 1);
    expect(warm).toBeTrue();
    expect(byId(rows)).toEqual(byId(seq.readHotRows(["a"])));
  };
  await commit(put("x", "a"), false);
  await commit(put("hidden", "b"), false);
  // The first event it hears is a patch of a row it never saw.
  await commit(vote("x", 1));
  expect(snapshots).toBe(0);
  await same();
  await commit(vote("x", 2));
  await commit({ op: "delete", model: "Issue", id: rid("x") });
  await same();
  expect(snapshots).toBe(1);
  // Commits that land while the snapshot is read are in it once.
  await commit(put("lost", "a"), false);
  await commit(put("y", "a"));
  const reading = same();
  await reading;
  expect(snapshots).toBe(2);
  for (let i = 1; i <= 6; i++) await commit(vote("y", i));
  await same();
  expect(snapshots).toBe(3);
  // One whose sequencer cannot be read leaves the question to the reader.
  const broken = new WorkspaceFanout({}, { ...noWrites, readHotSnapshot: async () => { throw new Error("away"); } }, { schema });
  expect(await broken.readHotRows(["a"])).toEqual({ warm: false, rows: [] });
});

test("an edit of a flushed row that the mirror never had is whole for its group and hidden from others", async () => {
  const r2 = new MemoryR2Bucket();
  const seq = sequencer(r2);
  const fanout = new WorkspaceFanout({}, { ...noWrites, readHotSnapshot: () => seq.readHotSnapshot() }, { schema });
  await seq.commitBatch(entry(put("x", "a")));
  await seq.flushL0ToR2();
  expect(await fanout.readHotRows(["a"])).toEqual({ warm: true, rows: [] });
  await fanout.broadcastDelta(await seq.commitBatch(entry(vote("x", 7))));
  const reader = new EdgeSegmentReader(r2, createWasmSegmentCodec(await loadDefaultWasmModule()));
  const boot = async (group: string) => (await reader.readBootstrap("ws", [group], (await fanout.readHotRows([group])).rows)).rows;
  expect(await boot("a")).toMatchObject([{ row: { syncGroups: ["a"], fields: { title: { value: "x" }, votes: { value: 7 } } } }]);
  expect(await boot("b")).toEqual([]);
  expect((await fanout.readHotRows(["b"])).rows).toMatchObject([{ row: { fields: {} } }]);
});

test("events that arrive while the mirror is filled are neither lost nor taken twice", async () => {
  const seq = sequencer();
  const gate = Promise.withResolvers<void>();
  const fanout = new WorkspaceFanout({}, { ...noWrites, readHotSnapshot: async () => { const held = await seq.readHotSnapshot(); await gate.promise; return held; } }, { schema });
  const commit = async (op: MutationOp) => fanout.broadcastDelta(await seq.commitBatch(entry(op)));
  await commit(put("x", "a"));
  const reads = Promise.all([fanout.readHotRows(["a"]), fanout.readHotRows(["a"])]);
  await Bun.sleep(1);
  await commit(vote("x", 7));
  gate.resolve();
  for (const { warm, rows } of await reads) expect([warm, rows[0]?.row.fields]).toMatchObject([true, { title: { value: "x" }, votes: { value: 7 } }]);
});

test("sockets share a frame only when they see the same rows from the same cursor", async () => {
  const fanout = new WorkspaceFanout({}, noWrites);
  const both = { lastSentSeq: 0 };
  const a1 = join(fanout, { ...both, syncGroups: ["a", "user:1"] });
  const a2 = join(fanout, { ...both, syncGroups: ["user:2", "a"] });
  const b = join(fanout, { ...both, syncGroups: ["b"] });
  const slice = join(fanout, { ...both, syncGroups: ["a"], subscriptions: [2, 9] });
  const all = join(fanout, { ...both, allSyncGroups: true });
  const none = join(fanout, { ...both, syncGroups: ["c"] });
  const json = join(fanout, { ...both, syncGroups: ["a"], binary: false });
  const ahead = join(fanout, { lastSentSeq: 3, syncGroups: ["a"] });
  await fanout.broadcastDelta({ ...group([event(1, "a", [1]), event(2, "b", [2]), event(3, "a", [2])]), headSeq: 3 });
  const seqs = (ws: Socket) => ws.batches().flatMap(batch => batch.events.map(ev => ev.seq));
  expect([a1, a2, b, slice, all, none, json].map(seqs)).toEqual([[1, 3], [1, 3], [2], [3], [1, 2, 3], [], [1, 3]]);
  expect(a1.sent[0]).toBe(a2.sent[0]!);
  expect(ahead.batches()[0]!.prevSeq).toBe(3);
  expect(a1.batches()[0]!.prevSeq).toBe(0);
});

test("a large commit group goes out in frames of 500 events that follow each other", async () => {
  const fanout = new WorkspaceFanout({}, noWrites);
  const ws = join(fanout, { syncGroups: ["a"] });
  await fanout.broadcastDelta(group(Array.from({ length: 1001 }, (_, i) => event(i + 1, "a"))));
  expect(ws.batches().map(b => [b.events.length, b.prevSeq, b.headSeq])).toEqual([[500, 0, 500], [500, 500, 1000], [1, 1000, 1001]]);

  const parts = join(fanout, { syncGroups: ["a"] });
  const events = Array.from({ length: 501 }, (_, i) => ({ ...event(i + 1, "a"), partitionId: "p" }));
  await fanout.broadcastDelta({ ...group(events), partitionId: "p", partitionSeqs: { p: 501 } });
  expect(parts.batches().map(b => [b.events.length, b.prevPartitionSeqs, b.partitionSeqs])).toEqual([[500, { p: 0 }, { p: 500 }], [1, { p: 500 }, { p: 501 }]]);
});

test("each request of a group commit hears of its own events, in commit order", async () => {
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  let calls = 0;
  const fanout = new WorkspaceFanout({}, { ...noWrites, commitMultiUserBatch: async (entries) => {
    if (!calls++) { await gate; return { events: [], rejected: [], headSeq: 0, requestResults: [] } as ServerBatch; }
    // Both partitions count from 1, and the second request's events are spread over them.
    const events = [["p", 1], ["q", 1], ["q", 2], ["p", 2]].map(([partitionId, seq]) => ({ ...event(seq as number, "a"), partitionId: partitionId as string, clientEventId: `${partitionId}${seq}` }));
    return { events, rejected: [], headSeq: 2, requestResults: [
      { requestId: entries[0]!.requestId!, partitionId: "p", seqs: [1], rejected: [], ackedClientEventIds: [] },
      { requestId: entries[1]!.requestId!, partitionId: "p", seqs: [2], rejected: [], ackedClientEventIds: [] },
      { requestId: entries[1]!.requestId!, partitionId: "q", seqs: [1, 2], rejected: [{ clientEventId: "no", reason: "refused" }], ackedClientEventIds: [] },
    ] } as ServerBatch;
  } });
  const submit = (...ids: string[]) => fanout.submitMutations({ userId: "u", syncGroups: ["a"],
    mutations: ids.map((clientEventId, localSeq) => ({ localSeq, clientEventId, op: vote("x", 1) })) });
  const first = submit("held");
  const rest = Promise.all([submit("p1"), submit("q1", "q2", "p2", "no")]);
  release();
  await first;
  const [one, two] = await rest;
  expect(one.events.map(ev => ev.clientEventId)).toEqual(["p1"]);
  expect([two.events.map(ev => ev.clientEventId), two.rejected]).toEqual([["q1", "q2", "p2"], [{ clientEventId: "no", reason: "refused" }]]);
});

test("sequence ranges hold what a set does", () => {
  const ranges = new SeqRanges();
  const set = new Set<number>();
  let x = 7;
  for (let i = 0; i < 400; i++) {
    x = (x * 1103515245 + 12345) % 2147483648;
    const seq = x % 200;
    ranges.add(seq);
    set.add(seq);
    for (let s = -1; s <= 200; s++) if (ranges.has(s) !== set.has(s)) throw new Error(`${s} after ${i} additions`);
  }
  for (let s = 0; s < 200; s++) ranges.add(s);
  expect(ranges.size).toBe(1);
});
