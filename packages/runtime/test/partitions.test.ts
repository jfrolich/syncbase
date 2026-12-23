/** A split workspace end to end: a store on its host, the partition router and its sequencers. */
import { expect, spyOn, test } from "bun:test";
import {
  Model,
  type MutationOp,
  type PartitionResolver,
  type PendingMutation,
  type StoreReject,
  SyncedStore,
  buildSchemaDescriptor,
  createInProcessHost,
  decodeWire,
  defineCommand,
  encodeWire,
  field,
  model,
  opToRustJson,
  subscriptionHash,
} from "@syncbase/client";
import { MemoryObjectStore, PartitionedEdgeSegmentReader, PartitionedWorkspaceSequencer, WorkspaceSequencer, objectStoreAsR2Bucket, syncGroupPartitionResolver } from "../src/index.ts";
import { emittingTransport, hostWasm, memoryOpfs } from "./host-helpers.ts";
import { at, bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";

@model({ name: "Task", loadStrategy: "instant" })
class Task extends Model {
  @field() accessor title = "";
  @field() accessor teamId = "";
  @field({ type: "number" }) accessor votes = 0;
}

@model({ name: "Card", loadStrategy: "partial" })
class Card extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor list = "";
}

const schema = buildSchemaDescriptor([Task, Card]);
const groups = ["team:a", "team:b"];
const vote = defineCommand<number>({
  name: "vote", model: "Task",
  apply: ({ id, current, payload }) => [{ op: "patch", model: "Task", id, fields: { votes: Number(current?.fields.votes?.value ?? 0) + payload } }],
});
/** A custom rule on a field, which has no answer for a row without one. */
const byTeam: PartitionResolver = {
  resolveOp(op) {
    if (op.op === "put" && op.fields.teamId) return `team:${String(op.fields.teamId)}`;
    throw new Error("no team");
  },
  partitionsForUser: g => [...g],
};
const task = (id: string, team: string, title: string): MutationOp =>
  ({ op: "put", model: "Task", id, fields: { title, teamId: team, votes: 0 }, syncGroups: [`team:${team}`] });
const patch = (id: string, fields: Record<string, string | number>): MutationOp => ({ op: "patch", model: "Task", id, fields });

async function workspace(resolver: PartitionResolver) {
  const objectStore = new MemoryObjectStore();
  const parts = new Map(groups.map(partitionId => [partitionId, new WorkspaceSequencer({ workspaceId: "ws", partitionId, schema,
    sql: bunSqlite(), objectStore, commands: [vote], flushThresholdEvents: 1_000_000 })]));
  await Promise.all([...parts.values()].map(p => p.ensureInitialized()));
  const server = new PartitionedWorkspaceSequencer({ workspaceId: "ws", resolver, getPartition: pid => parts.get(pid)! });
  const reader = new PartitionedEdgeSegmentReader(objectStoreAsR2Bucket(objectStore));
  const received: PendingMutation[] = [];
  const { transport, emit } = emittingTransport();
  let online = true;
  Object.assign(transport, { repairsOnConnect: true });
  transport.connect = async params => {
    await params.repair!(await server.getHeadSeq(groups));
    await params.drained!();
  };
  transport.fetchBootstrap = async allowed => {
    const boot = await reader.readBootstrap("ws", groups, allowed, await server.readHotRows(allowed));
    return { ...boot, rows: boot.rows.filter(r => r.key.model === "Task") };
  };
  transport.fetchPartial = req => reader.readPartial({ ...req, workspaceId: "ws", partitionIds: groups, schema, tail: (m, pids) => server.readTail(m, pids) });
  transport.fetchDelta = (after, allowed, opts) => server.readDelta(after, allowed, opts);
  transport.sendMutations = async mutations => {
    if (!online) return false;
    received.push(...mutations);
    emit(await server.commitBatch({ userId: "u", syncGroups: groups, mutations }));
  };
  const opfs = memoryOpfs();
  const open = (partitions: PartitionResolver | null = resolver) => {
    const rejects: StoreReject[] = [];
    const host = createInProcessHost({ models: [Task, Card], wasm: hostWasm, transport, commands: [vote], dbName: "split",
      ...(partitions && { partitions }), opfsOptions: { getOpfsRoot: async () => opfs, idleFlushMs: 0 } });
    const store = new SyncedStore({ models: [Task, Card], host, syncGroups: groups, onReject: r => void rejects.push(r) });
    return { store, host: host.host, rejects,
      async settled() { await host.settled(); await store.settled(); await host.settled(); },
      close() { store.dispose(); host.host.dispose(); } };
  };
  return { server, emit, open,
    partial: async (keyValue: string) => (await transport.fetchPartial({ model: "Card", indexName: "list", keyValue, syncGroups: groups })).rows,
    received, opfs, setOnline: (v: boolean) => { online = v; },
    /** Another client's write. */
    async write(partition: string | null, ...ops: MutationOp[]) {
      const batch = await server.commitBatch(entry(uniqueTag("other"), partition ? ops.map(op => at(partition, op)) : ops, groups));
      expect(batch.rejected).toEqual([]);
      emit(batch);
    },
    async stored(partition: string, id: string) {
      const row = await parts.get(partition)!.getAuthoritativeRow("Task", id);
      return row && Object.fromEntries(Object.entries(row.fields).map(([k, f]) => [k, f.value]));
    } };
}

test.each([["sync group", syncGroupPartitionResolver()], ["custom rule", byTeam]] as const)(
  "the host names the partition of every write (%s)", async (_name, resolver) => {
    const ws = await workspace(resolver);
    await ws.write("team:b", task("held", "b", "held"));
    const c = ws.open();
    await c.store.connect();
    const fresh = c.store.create(Task, { title: "new", teamId: "a" }, { id: "fresh", syncGroups: ["team:a"] });
    await fresh.save();
    fresh.title = "newer";
    await fresh.save();
    const held = await c.store.load(Task, "held");
    held!.title = "edited";
    await held!.save();
    await c.store.runCommand(vote, held!, 2);
    await c.store.runCommand(vote, "held", 3);
    await c.settled();
    expect(ws.received.map(m => [m.op.id, m.op.partition])).toEqual([["fresh", "team:a"], ["fresh", "team:a"],
      ["held", "team:b"], ["held", "team:b"], ["held", "team:b"]]);
    expect(await ws.stored("team:a", "fresh")).toMatchObject({ title: "newer" });
    expect(await ws.stored("team:b", "held")).toEqual({ title: "edited", teamId: "b", votes: 5 });

    // An ID alone: the host does not hold the row, so the app says where it is.
    await ws.server.commitBatch(entry(uniqueTag("unseen"), [at("team:b", task("far", "b", "far"))], groups));
    await expect(c.store.runCommand(vote, "far", 1)).rejects.toThrow("partition_required: a write to 'Task' must name its partition: no row 'far' is loaded");
    await c.store.runCommand(vote, "far", 1, { partition: "team:b" });
    // A new row that fits no partition, and an edit that would move one.
    if (resolver === byTeam) await expect(c.store.create(Task, { title: "x" }, { syncGroups: ["team:a"] }).save()).rejects.toThrow("partition_required");
    fresh.teamId = "b";
    fresh.syncGroups = ["team:b"];
    await fresh.save().catch(() => {});
    await held!.delete();
    await c.settled();
    expect(await ws.stored("team:b", "far")).toMatchObject({ votes: 1 });
    expect(c.rejects.at(-1)).toMatchObject({ error: "immutable_partition_key", op: { id: "fresh" } });
    expect(c.store.get(Task, "fresh")?.teamId).toBe("a");
    expect(c.store.get(Task, "held")).toBeUndefined();
    expect(c.store.pendingCount).toBe(0);
    expect(c.store.hostSyncStatus?.idClashes).toBeUndefined();
    c.close();
  });

test.each([["in the snapshot", true], ["live, a first", false], ["live, b first", null]] as const)(
  "an ID two partitions use stops nothing and is reported (%s)", async (_name, snapshot) => {
    const warn = spyOn(console, "warn").mockImplementation(() => {});
    try {
      const ws = await workspace(syncGroupPartitionResolver());
      // `b`'s clock is far ahead of `a`'s.
      await ws.write("team:b", ...Array.from({ length: 5 }, (_, i) => task(`b${i}`, "b", "b")));
      const c = ws.open();
      if (!snapshot) await c.store.connect();
      const clash = [["team:a", task("x", "a", "from a")], ["team:b", task("x", "b", "from b")]] as const;
      for (const [pid, op] of snapshot === null ? [...clash].reverse() : clash) {
        await ws.write(pid, op, task(`beside-${pid}`, pid.slice(5), "beside"));
      }
      if (snapshot) await c.store.connect();
      await c.store.preload(c.store.query(Task));
      await c.settled();
      const shown = () => {
        const x = c.store.get(Task, "x");
        return x && [x.title, x.teamId, x.votes];
      };
      expect(shown()).toEqual(["from a", "a", 0]);
      expect(c.store.hostSyncStatus?.idClashes).toHaveLength(1);
      for (const pid of groups) expect(c.store.get(Task, `beside-${pid}`)?.title).toBe("beside");

      // The hidden row's edits do not reach the shown one, and the rest of their batch applies.
      await ws.write("team:b", patch("x", { votes: 9 }), task("after", "b", "after"));
      await c.settled();
      expect(shown()).toEqual(["from a", "a", 0]);
      expect(c.store.get(Task, "after")?.title).toBe("after");
      // An edit goes to the partition of the row on screen.
      const x = c.store.get(Task, "x")!;
      x.title = "mine";
      await x.save();
      await c.settled();
      expect(shown()).toEqual(["mine", "a", 0]);
      expect(await ws.stored("team:a", "x")).toEqual({ title: "mine", teamId: "a", votes: 0 });
      expect(await ws.stored("team:b", "x")).toEqual({ title: "from b", teamId: "b", votes: 9 });
      expect(c.store.hostSyncStatus).toMatchObject({ error: null,
        idClashes: [{ key: { model: "Task", id: "x" }, shown: "team:a", hidden: "team:b" }] });
      expect(warn.mock.calls.map(String)).toEqual(["syncbase: Task 'x' exists in partitions 'team:a' and 'team:b': showing the one in 'team:a'"]);
      expect(c.store.partitionSeqs).toEqual((await ws.server.getHeadSeq(groups)).partitionSeqs);
      c.close();
    } finally {
      warn.mockRestore();
    }
  });

test("an edit goes to the row on screen, not the one the host has just switched to", async () => {
  const ws = await workspace(syncGroupPartitionResolver());
  await ws.write("team:b", task("x", "b", "from b"));
  const c = ws.open();
  await c.store.connect();
  const x = (await c.store.load(Task, "x"))!;
  // Applied to the engine, and not yet sent to the tab.
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  const { op } = (await ws.server.commitBatch(entry(uniqueTag("clash"), [at("team:a", task("x", "a", "from a"))], groups))).events[0]!;
  await c.host.opfsHost!.applyServerBatch(JSON.stringify({ events: [{ seq: 1, clientEventId: null, partitionId: "team:a", op: opToRustJson(op) }], rejected: [], headSeq: 1, sourceFiltered: true }));
  warn.mockRestore();
  expect(x.title).toBe("from b");
  x.title = "mine";
  await x.save();
  await c.settled();
  expect(ws.received.map(m => m.op.partition)).toEqual(["team:b"]);
  expect(await ws.stored("team:b", "x")).toMatchObject({ title: "mine" });
  expect(await ws.stored("team:a", "x")).toMatchObject({ title: "from a" });
  expect(c.store.get(Task, "x")?.title).toBe("from a");
  c.close();
});

test("a row that takes the place of another partition's shows all of its fields", async () => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  try {
    const card = (team: string, more: object = {}): MutationOp =>
      ({ op: "put", model: "Card", id: "x", fields: { title: `from ${team}`, list: "doing" }, syncGroups: [`team:${team}`], ...more });
    const remove: MutationOp = { op: "delete", model: "Card", id: "x" };
    const rename = card("b", { fields: { title: "back" } });
    // The shown row is deleted or leaves the slice earlier, or is deleted in the page that brings the put.
    // One that only left the slice still hides the other, as in a query on the server.
    const cases: Array<[string, Array<[string | null, ...MutationOp[]]>, string[][]?]> = [
      ["deleted", [["team:a", remove], ["team:b", rename]]],
      ["left", [["team:a", { op: "patch", model: "Card", id: "x", fields: { list: "done" } }], ["team:b", rename]], []],
      ["same page", [[null, at("team:a", remove), at("team:b", rename)]]],
    ];
    for (const [name, writes, shown = [["back", "doing"]]] of cases) {
      const ws = await workspace(syncGroupPartitionResolver());
      await ws.write("team:b", card("b"));
      const c = ws.open();
      await c.store.connect();
      const doing = c.store.where(Card, "list", "doing");
      await c.host.sync.loadPartial("tab", [{ model: "Card", indexName: "list", keyValue: "doing" }]);
      await doing.load();
      await ws.write("team:a", card("a"));
      await c.settled();
      expect(doing.items.map(r => r.title), name).toEqual(["from a"]);
      for (const [pid, ...ops] of writes) {
        await ws.server.commitBatch(entry(uniqueTag("other"), pid ? ops.map(op => at(pid, op)) : ops, groups));
        // As the fan-out sends it: a row that leaves the slice is an eviction.
        ws.emit(await ws.server.readDelta(0, groups, { partitionSeqs: c.store.partitionSeqs, subscriptions: [subscriptionHash("Card", "list", "doing")] }));
        await c.settled();
      }
      expect(doing.items.map(r => [r.title, r.list]), name).toEqual(shown);
      expect((await ws.partial("doing")).map(r => r.key.id), name).toEqual(shown.map(() => "x"));
      expect(c.store.partitionSeqs, name).toEqual((await ws.server.getHeadSeq(groups)).partitionSeqs);
      expect(c.store.hostSyncStatus?.error, name).toBeNull();
      c.close();
    }
  } finally {
    warn.mockRestore();
  }
});

test("an edit moves a row with a clashing ID into a loaded list", async () => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  try {
    const card = (id: string, team: string, list: string): MutationOp =>
      ({ op: "put", model: "Card", id, fields: { title: team, list }, syncGroups: [`team:${team}`] });
    const move = (id: string, list: string): MutationOp => ({ op: "patch", model: "Card", id, fields: { list } });
    // The edited row is hidden (`x` in b), shown (`x` in a), or both are edited in one page.
    for (const edited of [["team:b"], ["team:a"], ["team:a", "team:b"], ["team:b", "team:a"]]) {
      const ws = await workspace(syncGroupPartitionResolver());
      await ws.write("team:b", ...Array.from({ length: 5 }, (_, i) => card(`b${i}`, "b", "later")), card("x", "b", "later"));
      await ws.write("team:a", card("x", "a", "later"));
      const c = ws.open();
      await c.store.connect();
      const doing = c.store.where(Card, "list", "doing");
      await doing.load();
      await ws.write(null, ...edited.map(pid => at(pid, move("x", "doing"))), at(edited[0]!, card("beside", edited[0]!.slice(5), "doing")));
      await c.settled();
      const context = edited.join();
      expect(doing.items.map(r => [r.id, r.title]).sort(), context)
        .toEqual([["beside", edited[0]!.slice(5)], ...edited.includes("team:a") ? [["x", "a"]] : []]);
      expect(c.store.partitionSeqs, context).toEqual((await ws.server.getHeadSeq(groups)).partitionSeqs);
      expect(c.store.hostSyncStatus?.error, context).toBeNull();
      c.close();
    }
  } finally {
    warn.mockRestore();
  }
});

test("writes saved before partitions were named get one on upgrade, or are reported", async () => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  try {
    const ws = await workspace(byTeam);
    await ws.write("team:b", task("held", "b", "held"));
    const before = ws.open();
    await before.store.connect();
    await before.settled();
    await before.host.opfsHost!.flushL0();
    ws.setOnline(false);
    const held = await before.store.load(Task, "held");
    held!.title = "offline";
    await held!.save();
    await before.store.create(Task, { title: "made offline", teamId: "a" }, { id: "made", syncGroups: ["team:a"] }).save();
    await before.store.runCommand(vote, "far", 1, { partition: "team:b" });
    await before.settled();
    before.close();
    const file = [...ws.opfs.files.keys()].find(k => k.endsWith("pending.sbw1"))!;
    const saved = decodeWire<PendingMutation[]>(ws.opfs.files.get(file)!);
    expect(saved.map(m => m.op.partition)).toEqual(["team:b", "team:a", "team:b"]);
    const unnamed = saved.map(({ op: { partition: _, ...op }, ...m }) => ({ ...m, op }));
    const dropped = [{ op: { op: "command", id: "far" }, error: expect.stringContaining("partition_required") }];

    // The writes that stay are saved with the partition they got, and so is their backup.
    ws.opfs.files.set(file, encodeWire(unnamed));
    ws.opfs.files.set(`${file}.bak`, encodeWire(unnamed));
    const offline = ws.open();
    await offline.store.connect();
    expect(offline.store.hostSyncStatus?.droppedWrites).toMatchObject(dropped);
    for (const name of [file, `${file}.bak`]) {
      expect(decodeWire<PendingMutation[]>(ws.opfs.files.get(name)!).map(m => [m.op.id, m.op.partition])).toEqual([["held", "team:b"], ["made", "team:a"]]);
    }
    await offline.settled();
    offline.close();
    ws.setOnline(true);
    const after = ws.open();
    await after.store.connect();
    await after.settled();
    expect(await ws.stored("team:b", "held")).toMatchObject({ title: "offline" });
    expect(await ws.stored("team:a", "made")).toMatchObject({ title: "made offline" });
    expect(after.store.pendingCount).toBe(0);
    after.close();

    // The only saved write is dropped: once reported, it stays gone, also when a later session has its row.
    ws.opfs.files.set(file, encodeWire(unnamed.slice(2)));
    const first = ws.open();
    await first.store.connect();
    expect(first.store.hostSyncStatus?.droppedWrites).toMatchObject(dropped);
    await ws.write("team:b", task("far", "b", "far"));
    await first.settled();
    await first.host.opfsHost!.flushL0();
    first.close();
    const second = ws.open();
    await second.store.connect();
    await second.settled();
    expect((await second.store.load(Task, "far"))?.votes).toBe(0);
    expect(second.store.hostSyncStatus?.droppedWrites).toBeUndefined();
    second.close();

    // A client that names none (an older build) gets the reason for each write.
    const old = ws.open(null);
    await old.store.connect();
    const x = await old.store.load(Task, "held");
    x!.title = "no";
    await x!.save().catch(() => {});
    await old.settled();
    expect(old.rejects).toMatchObject([{ error: "partition_required: a write to 'Task' must name its partition" }]);
    expect(old.store.get(Task, "held")?.title).toBe("offline");
    old.close();
  } finally {
    warn.mockRestore();
  }
});
