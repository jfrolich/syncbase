/** A split workspace end to end: a store on its host, the partition router and its sequencers. */
import { expect, spyOn, test } from "bun:test";
import {
  Model,
  type MutationOp,
  type PartitionResolver,
  type PendingMutation,
  type StoreReject,
  type SyncbaseHostOptions,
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
import { rid } from "../../client/test/rid.ts";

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
  transport.connect = async params => {
    await params.repair!(params.syncGroups as string[], await server.getHeadSeq(groups));
    await params.drained!();
  };
  transport.fetchBootstrap = async allowed => {
    const boot = await reader.readBootstrap("ws", groups, allowed as string[], await server.readHotRows(allowed as string[]));
    return { ...boot, dataIds: (await server.getHeadSeq(groups)).dataIds, rows: boot.rows.filter(r => r.key.model === "Task") };
  };
  transport.fetchPartial = req => reader.readPartial({ ...req, syncGroups: req.syncGroups as string[], workspaceId: "ws", partitionIds: groups, schema, tail: (m, pids) => server.readTail(m, pids) });
  transport.fetchDelta = (after, allowed, opts) => server.readDelta(after, allowed as string[], opts);
  transport.sendMutations = async mutations => {
    if (!online) return false;
    received.push(...mutations);
    emit(await server.commitBatch({ userId: "u", syncGroups: groups, mutations }));
  };
  const opfs = memoryOpfs();
  const open = (commands = [vote], opts: Partial<SyncbaseHostOptions> = {}) => {
    const rejects: StoreReject[] = [];
    const host = createInProcessHost({ models: [Task, Card], wasm: hostWasm, transport, commands, dbName: "split",
      partitions: resolver, ...opts, opfsOptions: { getOpfsRoot: async () => opfs, idleFlushMs: 0 } });
    const store = new SyncedStore({ userId: "u", models: [Task, Card], host, syncGroups: groups, onReject: r => void rejects.push(r),
      ...(opts.schemaVersion && { schemaVersion: opts.schemaVersion }) });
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
    await ws.write("team:b", task(rid("held"), "b", "held"));
    const c = ws.open();
    await c.store.connect();
    const fresh = c.store.create(Task, { title: "new", teamId: "a" }, { id: rid("fresh"), syncGroups: ["team:a"] });
    await fresh.save();
    fresh.title = "newer";
    await fresh.save();
    const held = await c.store.load(Task, rid("held"));
    held!.title = "edited";
    await held!.save();
    await c.store.runCommand(vote, held!, 2);
    await c.store.runCommand(vote, rid("held"), 3);
    await c.settled();
    expect(ws.received.map(m => [m.op.id, m.op.partition])).toEqual([[rid("fresh"), "team:a"], [rid("fresh"), "team:a"],
      [rid("held"), "team:b"], [rid("held"), "team:b"], [rid("held"), "team:b"]]);
    expect(await ws.stored("team:a", rid("fresh"))).toMatchObject({ title: "newer" });
    expect(await ws.stored("team:b", rid("held"))).toEqual({ title: "edited", teamId: "b", votes: 5 });

    // An ID alone: the host does not hold the row, so the app says where it is.
    await ws.server.commitBatch(entry(uniqueTag("unseen"), [at("team:b", task(rid("far"), "b", "far"))], groups));
    await expect(c.store.runCommand(vote, rid("far"), 1)).rejects.toThrow(`partition_required: a write to 'Task' must name its partition: no row '${rid("far")}' is loaded`);
    await c.store.runCommand(vote, rid("far"), 1, { partition: "team:b" });
    // A new row that fits no partition, and an edit that would move one.
    if (resolver === byTeam) await expect(c.store.create(Task, { title: "x" }, { syncGroups: ["team:a"] }).save()).rejects.toThrow("partition_required");
    fresh.teamId = "b";
    fresh.syncGroups = ["team:b"];
    await fresh.save().catch(() => {});
    await held!.delete();
    await c.settled();
    expect(await ws.stored("team:b", rid("far"))).toMatchObject({ votes: 1 });
    expect(c.rejects.at(-1)).toMatchObject({ error: "immutable_partition_key", op: { id: rid("fresh") } });
    expect(c.store.get(Task, rid("fresh"))?.teamId).toBe("a");
    expect(c.store.get(Task, rid("held"))).toBeUndefined();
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
      await ws.write("team:b", ...Array.from({ length: 5 }, (_, i) => task(rid(`b${i}`), "b", "b")));
      const c = ws.open();
      if (!snapshot) await c.store.connect();
      const clash = [["team:a", task(rid("x"), "a", "from a")], ["team:b", task(rid("x"), "b", "from b")]] as const;
      for (const [pid, op] of snapshot === null ? [...clash].reverse() : clash) {
        await ws.write(pid, op, task(rid(`beside-${pid}`), pid.slice(5), "beside"));
      }
      if (snapshot) await c.store.connect();
      await c.store.preload(c.store.query(Task));
      await c.settled();
      const shown = () => {
        const x = c.store.get(Task, rid("x"));
        return x && [x.title, x.teamId, x.votes];
      };
      expect(shown()).toEqual(["from a", "a", 0]);
      expect(c.store.hostSyncStatus?.idClashes).toHaveLength(1);
      for (const pid of groups) expect(c.store.get(Task, rid(`beside-${pid}`))?.title).toBe("beside");

      // The hidden row's edits do not reach the shown one, and the rest of their batch applies.
      await ws.write("team:b", patch(rid("x"), { votes: 9 }), task(rid("after"), "b", "after"));
      await c.settled();
      expect(shown()).toEqual(["from a", "a", 0]);
      expect(c.store.get(Task, rid("after"))?.title).toBe("after");
      // An edit goes to the partition of the row on screen.
      const x = c.store.get(Task, rid("x"))!;
      x.title = "mine";
      await x.save();
      await c.settled();
      expect(shown()).toEqual(["mine", "a", 0]);
      expect(await ws.stored("team:a", rid("x"))).toEqual({ title: "mine", teamId: "a", votes: 0 });
      expect(await ws.stored("team:b", rid("x"))).toEqual({ title: "from b", teamId: "b", votes: 9 });
      expect(c.store.hostSyncStatus).toMatchObject({ error: null,
        idClashes: [{ key: { model: "Task", id: rid("x") }, shown: "team:a", hidden: "team:b" }] });
      expect(warn.mock.calls.map(String)).toEqual([`syncbase: Task '${rid("x")}' exists in partitions 'team:a' and 'team:b': showing the one in 'team:a'`]);
      expect(c.store.partitionSeqs).toEqual((await ws.server.getHeadSeq(groups)).partitionSeqs);
      c.close();
    } finally {
      warn.mockRestore();
    }
  });

test("an edit goes to the row on screen, not the one the host has just switched to", async () => {
  const ws = await workspace(syncGroupPartitionResolver());
  await ws.write("team:b", task(rid("x"), "b", "from b"));
  const c = ws.open();
  await c.store.connect();
  const x = (await c.store.load(Task, rid("x")))!;
  // Applied to the engine, and not yet sent to the tab.
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  const { op } = (await ws.server.commitBatch(entry(uniqueTag("clash"), [at("team:a", task(rid("x"), "a", "from a"))], groups))).events[0]!;
  await c.host.opfsHost!.applyServerBatch(JSON.stringify({ events: [{ seq: 1, clientEventId: null, partitionId: "team:a", op: opToRustJson(op) }], rejected: [], headSeq: 1, sourceFiltered: true }));
  warn.mockRestore();
  expect(x.title).toBe("from b");
  x.title = "mine";
  await x.save();
  await c.settled();
  expect(ws.received.map(m => m.op.partition)).toEqual(["team:b"]);
  expect(await ws.stored("team:b", rid("x"))).toMatchObject({ title: "mine" });
  expect(await ws.stored("team:a", rid("x"))).toMatchObject({ title: "from a" });
  expect(c.store.get(Task, rid("x"))?.title).toBe("from a");
  c.close();
});

test("a row that takes the place of another partition's shows all of its fields", async () => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  try {
    const card = (team: string, more: object = {}): MutationOp =>
      ({ op: "put", model: "Card", id: rid("x"), fields: { title: `from ${team}`, list: "doing" }, syncGroups: [`team:${team}`], ...more });
    const remove: MutationOp = { op: "delete", model: "Card", id: rid("x") };
    const rename = card("b", { fields: { title: "back" } });
    // The shown row is deleted or leaves the slice earlier, or is deleted in the page that brings the put.
    // One that only left the slice still hides the other, as in a query on the server.
    const cases: Array<[string, Array<[string | null, ...MutationOp[]]>, string[][]?]> = [
      ["deleted", [["team:a", remove], ["team:b", rename]]],
      ["left", [["team:a", { op: "patch", model: "Card", id: rid("x"), fields: { list: "done" } }], ["team:b", rename]], []],
      ["same page", [[null, at("team:a", remove), at("team:b", rename)]]],
    ];
    for (const [name, writes, shown = [["back", "doing"]]] of cases) {
      const ws = await workspace(syncGroupPartitionResolver());
      await ws.write("team:b", card("b"));
      const c = ws.open();
      await c.store.connect();
      const doing = c.store.where(Card, "list", "doing");
      await c.host.sync.loadPartial([{ model: "Card", indexName: "list", keyValue: "doing" }]);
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
      expect((await ws.partial("doing")).map(r => r.key.id), name).toEqual(shown.map(() => rid("x")));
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
      await ws.write("team:b", ...Array.from({ length: 5 }, (_, i) => card(rid(`b${i}`), "b", "later")), card(rid("x"), "b", "later"));
      await ws.write("team:a", card(rid("x"), "a", "later"));
      const c = ws.open();
      await c.store.connect();
      const doing = c.store.where(Card, "list", "doing");
      await doing.load();
      await ws.write(null, ...edited.map(pid => at(pid, move(rid("x"), "doing"))), at(edited[0]!, card(rid("beside"), edited[0]!.slice(5), "doing")));
      await c.settled();
      const context = edited.join();
      expect(doing.items.map(r => [r.id, r.title]).sort(), context)
        .toEqual([[rid("beside"), edited[0]!.slice(5)], ...edited.includes("team:a") ? [[rid("x"), "a"]] : []]);
      expect(c.store.partitionSeqs, context).toEqual((await ws.server.getHeadSeq(groups)).partitionSeqs);
      expect(c.store.hostSyncStatus?.error, context).toBeNull();
      c.close();
    }
  } finally {
    warn.mockRestore();
  }
});

test("saved writes keep their partition, and one the host refuses is reported once and never sent", async () => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  try {
    const ws = await workspace(byTeam);
    await ws.write("team:b", task(rid("held"), "b", "held"));
    const before = ws.open();
    await before.store.connect();
    await before.settled();
    await before.host.opfsHost!.flushL0();
    ws.setOnline(false);
    const held = await before.store.load(Task, rid("held"));
    held!.title = "offline";
    await held!.save();
    await before.store.runCommand(vote, rid("far"), 1, { partition: "team:b" });
    await before.settled();
    before.close();
    const file = [...ws.opfs.files.keys()].find(k => k.endsWith("pending.sbw1"))!;
    const saved = () => [file, `${file}.bak`].map(name => decodeWire<{ writes: PendingMutation[] }>(ws.opfs.files.get(name)!).writes.map(m => [m.op.id, m.op.partition]));
    expect(saved()[0]).toEqual([[rid("held"), "team:b"], [rid("far"), "team:b"]]);

    // A build without the command cannot run it again.
    const without = ws.open([]);
    await without.store.connect();
    expect(without.store.hostSyncStatus?.droppedWrites).toMatchObject([{ op: { op: "command", id: rid("far") }, error: expect.stringContaining("vote") }]);
    expect(saved()).toEqual([[[rid("held"), "team:b"]], [[rid("held"), "team:b"]]]);
    await without.settled();
    without.close();

    // Once reported it stays gone, also when a later build has the command and its row.
    await ws.write("team:b", task(rid("far"), "b", "far"));
    ws.setOnline(true);
    const after = ws.open();
    await after.store.connect();
    await after.settled();
    expect(await ws.stored("team:b", rid("held"))).toMatchObject({ title: "offline" });
    expect(await ws.stored("team:b", rid("far"))).toMatchObject({ votes: 0 });
    expect(after.store.hostSyncStatus?.droppedWrites).toBeUndefined();
    expect(after.store.pendingCount).toBe(0);
    after.close();

    // A host that was not given `partitions` gets the reason for each write.
    const unset = ws.open([vote], { partitions: undefined });
    await unset.store.connect();
    const x = await unset.store.load(Task, rid("held"));
    x!.title = "no";
    await x!.save().catch(() => {});
    await unset.settled();
    expect(unset.rejects).toMatchObject([{ error: "partition_required: a write to 'Task' must name its partition" }]);
    expect(unset.store.get(Task, rid("held"))?.title).toBe("offline");
    unset.close();
  } finally {
    warn.mockRestore();
  }
});

test("an app's schema migration leaves rows in their partition", async () => {
  const ws = await workspace(byTeam);
  await ws.write("team:b", task(rid("held"), "b", "held"));
  const before = ws.open();
  await before.store.connect();
  await before.settled();
  await before.host.opfsHost!.flushL0();
  before.close();
  const after = ws.open([vote], { schemaVersion: 2, migrations: [{ fromVersion: 1, toVersion: 2,
    up: row => ({ ...row, partition: undefined }) }] });
  await after.store.connect();
  const held = await after.store.load(Task, rid("held"));
  held!.title = "edited";
  await held!.save();
  await after.settled();
  expect(await ws.stored("team:b", rid("held"))).toMatchObject({ title: "edited" });
  after.close();
});
