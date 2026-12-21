import { expect, test } from "bun:test";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { subscriptionHash, type MutationOp, type ServerBatch } from "@syncbase/client";
import {
  EdgeSegmentReader, FollowerWalStore, InMemoryFollowerTransport, MemoryObjectStore, NodeWalBundler,
  PartitionedWorkspaceSequencer, syncGroupPartitionResolver,
  ObjectEpochWalStore, RustEngine, WorkspaceFanout, WorkspaceSequencer, createWasmSegmentCodec, defineServerCommand,
  type HibernatableWebSocket, type WalBatchV4, type WalStore,
} from "../src/index.ts";
import { bunSqlite, entry, put, patch, schema } from "./phase3-helpers.ts";
import { deferred, PausableStore } from "./wal-test-helpers.ts";

const wasm = await loadSyncbaseWasm();
const workspaceId = "ws";
const prefix = "workspaces/ws";
const command = (payload: unknown): MutationOp => ({ op: "command", name: "add", model: "Issue", id: "a", payload });
const add = defineServerCommand<number>({ name: "add", model: "Issue", execute(ctx) {
  if (ctx.payload < 0) ctx.reject("negative");
  return { mutations: [patch(ctx.id, { votes: Number(ctx.current?.fields.votes?.value ?? 0) + ctx.payload })] };
} });

test("a cold read sees earlier staged writes, but readers and an alarm cannot see the staged prefix", async () => {
  const sql = bunSqlite();
  const store = new MemoryObjectStore();
  const segmentCodec = createWasmSegmentCodec(wasm);
  const base = { workspaceId, schema, sql, segmentCodec };
  const first = new WorkspaceSequencer({ ...base, objectStore: store });
  await first.commitBatch(entry("seed", [put("cold", { votes: 5 }, ["team:b"])]));
  await first.flushL0ToR2();
  const started = deferred(), resume = deferred();
  const slow = new PausableStore(store);
  const read = slow.get.bind(slow);
  slow.get = async (key, opts) => {
    if (key.endsWith(".sbseg")) { started.resolve(); await resume.promise; }
    return read(key, opts);
  };
  const copy = defineServerCommand({ name: "copy", model: "Issue", async execute(ctx) {
    const cold = await ctx.getRow("Issue", "cold");
    const earlier = await ctx.getRow("Issue", "a");
    return { mutations: [patch(ctx.id, { votes: Number(cold?.fields.votes?.value) + Number(earlier?.fields.votes?.value) })] };
  } });
  const seq = new WorkspaceSequencer({ ...base, objectStore: slow, serverCommands: [add, copy] });
  const pending = seq.commitMultiUserBatch([entry("one", [command(3)]),
    { ...entry("two", [command(-8)]), userId: "bob" },
    entry("three", [{ op: "command", model: "Issue", id: "b", name: "copy", payload: null }], ["team:a"])]);
  await started.promise;
  let flushed = false;
  const alarm = seq.onAlarm().then(() => { flushed = true; });
  expect(await seq.getHeadSeq()).toEqual({ headSeq: 1 });
  expect((await seq.readDelta(1, undefined)).events).toEqual([]);
  expect(seq.readHotRows(undefined)).toEqual([]);
  const result = await new EdgeSegmentReader(store, segmentCodec).readDeclarativeQuery({ workspaceId, schema,
    spec: { model: "Issue" }, syncGroups: ["team:b"], tail: m => seq.readTail(m) });
  expect(result.hits.map(h => h.id)).toEqual(["cold"]);
  expect(flushed).toBe(false);
  resume.resolve();
  const batch = await pending;
  expect(batch.rejected).toEqual([{ clientEventId: "two-0", reason: "negative" }]);
  expect(batch.events.map(e => e.seq)).toEqual([2, 3]);
  expect(batch.events[1]!.op).toMatchObject({ fields: { votes: 8 } });
  await alarm;
  expect(seq.manifest.flushedSeq).toBe(3);
  expect(sql.count("sb_receipts")).toBe(3);
});

test("caller-qualified receipts settle invisible commands, rejections and duplicate zero-event retries", async () => {
  const start = deferred(), release = deferred();
  const redirect = defineServerCommand({ name: "add", model: "Issue", execute(ctx) {
    if (ctx.userId === "bob") ctx.reject("no");
    return { mutations: [put("b", { teamId: "b" }, ["team:b"])] };
  } });
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    serverCommands: [redirect], fanoutTargets: [{ broadcastDelta: async (...args) => fanout.broadcastDelta(...args) }] });
  const fanout: WorkspaceFanout = new WorkspaceFanout({}, { commitBatch: e => seq.commitBatch(e),
    async commitMultiUserBatch(entries) {
      if (entries[0]?.userId === "block") { start.resolve(); await release.promise; }
      return seq.commitMultiUserBatch(entries);
    } });
  const sent: ServerBatch[] = [];
  let attachment: unknown;
  const ws: HibernatableWebSocket = { send(msg) { sent.push(JSON.parse(String(msg)).batch); }, close() {},
    serializeAttachment(value) { attachment = value; }, deserializeAttachment: () => attachment };
  fanout.acceptClient(ws, { userId: "alice", clientId: "tab", syncGroups: ["team:a", "team:b"],
    subscriptions: [subscriptionHash("Issue", "teamId", "a")] });
  const blocker = fanout.submitMutations({ ...entry("x", [patch("z", {})]), userId: "block" });
  await start.promise;
  const request = entry("same", [command({ x: 1, y: 2 })]);
  const wsWrite = fanout.onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations: request.mutations }));
  const other = fanout.submitMutations({ ...request, userId: "bob" });
  release.resolve();
  await Promise.all([blocker, wsWrite]);
  expect((await other).rejected).toEqual([{ clientEventId: "same-0", reason: "no" }]);
  expect(sent).toContainEqual({ events: [], rejected: [], ackedClientEventIds: ["same-0"], headSeq: 0 });
  expect(sent.flatMap(b => b.rejected)).toEqual([]);
  expect(sent.flatMap(b => b.events)).toEqual([]);
  expect(fanout.sequencerRpcCount).toBe(2);
  expect(await fanout.submitMutations(entry("same", [command({ y: 2, x: 1 })]))).toMatchObject({ headSeq: 0, ackedClientEventIds: ["same-0"] });
  expect((await fanout.submitMutations(entry("same", [command({ y: 3 })]))).rejected[0]?.reason).toBe("receipt_conflict");
  expect(seq.commitPosition).toBe(2);
  expect(seq.durableSeq).toBe(2);
});

test("trusted writes and projections respect router ownership before staging outbox jobs", async () => {
  const resolver = syncGroupPartitionResolver();
  const objectStore = new MemoryObjectStore();
  const sql = bunSqlite();
  const foreign = put("x", { title: "foreign" }, ["team:b"]);
  const project = defineServerCommand({ name: "project", model: "Issue", execute: () => ({
    mutations: [foreign], outbox: [{ id: "mail", topic: "mail", payload: {} }],
  }) });
  const options = { workspaceId, wasm, schema, objectStore, resolvePartition: resolver.resolveOp };
  const a = new WorkspaceSequencer({ ...options, partitionId: "team:a", sql: bunSqlite() });
  const b = new WorkspaceSequencer({ ...options, partitionId: "team:b", sql, serverCommands: [project] });
  const router = new PartitionedWorkspaceSequencer({ workspaceId, resolver, getPartition: pid => pid === "team:a" ? a : b });
  expect((await router.commitBatch(entry("seed", [put("x", {}, ["team:a"])]))).events).toHaveLength(1);
  expect((await b.commitTrusted(entry("direct", [foreign]))).rejected[0]?.reason).toBe("immutable_partition_key");
  const result = await b.commitProjection("room", { name: "project", id: "x", payload: {}, idempotencyKey: "project" });
  expect(result.rejected[0]?.reason).toBe("immutable_partition_key");
  expect(sql.count("sb_outbox")).toBe(0);
  expect(b.durableSeq).toBe(0);
});

test("trusted entry points bypass client policy, never partition, tombstone or primitive checks", async () => {
  const internal = defineServerCommand<string>({ name: "add", model: "Issue", internalOnly: true,
    execute: ctx => ({ mutations: [ctx.payload === "nested" ? command(1) : patch(ctx.payload, { votes: 7 })] }) });
  const options = { workspaceId, wasm, schema, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    serverCommands: [internal], partitionId: "local", resolvePartition: (op: MutationOp) => op.id === "remote" ? "other" : "local" };
  expect(() => new WorkspaceSequencer({ ...options, speculativeRelay: true })).toThrow("speculativeRelay");
  const seq = new WorkspaceSequencer({ ...options, policies: { Issue: { serverOnlyFields: ["votes"],
    beforeWrite: ({ op }) => op.op === "patch" ? { ok: true, op: patch(op.id, { votes: 99 }) } : { ok: true } } } });
  const request = entry("same", [command("a")]);
  expect((await seq.commitBatch({ ...request, trusted: true } as typeof request)).rejected[0]?.reason).toContain("internalOnly");
  expect((await seq.commitBatch(entry("client", [patch("a", { title: "x" })]))).rejected[0]?.reason).toContain("server-only field");
  expect((await seq.commitTrusted(request)).events).toHaveLength(1);
  expect((await seq.commitTrusted(entry("move", [command("remote")]))).rejected[0]?.reason).toContain("cross-partition");
  expect((await seq.commitTrusted(entry("nested", [command("nested")]))).rejected[0]?.reason).toContain("primitive");
  await seq.commitBatch(entry("del", [{ op: "delete", model: "Issue", id: "a" }]));
  expect((await seq.commitTrusted(entry("gone", [command("a")]))).rejected[0]?.reason).toContain("deleted");
  expect(seq.durableSeq).toBe(2);
});

test("a receipt committed during snapshot upload stays dirty and never enters the domain bus", async () => {
  const store = new PausableStore(new MemoryObjectStore());
  const started = deferred(), resume = deferred();
  const putObject = store.put.bind(store);
  store.put = async (key, body, opts) => {
    if (key.includes("/txstate/")) { started.resolve(); await resume.promise; }
    return putObject(key, body, opts);
  };
  const published: unknown[] = [];
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, serverCommands: [add], ownerEpoch: 1,
    objectStore: store, walStore: new ObjectEpochWalStore(store, prefix),
    fanoutBus: { async publish(m) { published.push(m.batch); }, subscribe: () => () => {} } });
  await seq.commitBatch(entry("first", [command(2)]));
  const flush = seq.flushL0ToR2();
  await started.promise;
  await seq.commitBatch(entry("second", [command(-1)]));
  resume.resolve();
  await flush;
  expect(seq.manifestV2!.flushedCommitPosition).toBe(1);
  await seq.flushL0ToR2();
  expect(seq.manifestV2).toMatchObject({ flushedCommitPosition: 2, flushedSeq: 1 });
  expect(published).toHaveLength(1);
  expect(published[0]).not.toHaveProperty("receipts");
  expect(published[0]).not.toHaveProperty("commitPosition");
});

function external(mode: string, store: MemoryObjectStore): WalStore {
  if (mode === "epoch") return new ObjectEpochWalStore(store, prefix);
  const bundler = new NodeWalBundler({ store, nodeId: "owner", flushIntervalMs: null });
  return new FollowerWalStore({ store, workspaceKey: prefix, bundler, transport: new InMemoryFollowerTransport(), followerUrls: [] });
}

for (const mode of ["epoch", "follower"]) {
  test(`${mode}: upgrade consolidates the entire v3 tail before accepting v4 commands`, async () => {
    const objectStore = new MemoryObjectStore();
    const options = { workspaceId, schema, wasm, objectStore };
    const legacy = new WorkspaceSequencer({ ...options, ownerEpoch: 1, walStore: external(mode, objectStore) });
    await legacy.commitBatch(entry("old", [patch("a", { votes: 1 }), patch("b", { votes: 2 })]));
    const upgraded = new WorkspaceSequencer({ ...options, ownerEpoch: 2, walStore: external(mode, objectStore), serverCommands: [add] });
    const result = await upgraded.commitBatch(entry("new", [command(3)]));
    expect(upgraded.manifestV2).toMatchObject({ formatVersion: 4, flushedCommitPosition: 2, flushedSeq: 2 });
    expect(result.events[0]).toMatchObject({ seq: 3, op: { fields: { votes: 4 } } });
    expect(upgraded.commitPosition).toBe(3);
  });

  test(`${mode}: a failed publication stops reads; takeover recovers both clocks, trims, and keeps private-only receipts`, async () => {
    const objectStore = new MemoryObjectStore();
    const owner = (ownerEpoch: number, engine?: RustEngine) => new WorkspaceSequencer({ workspaceId, schema, wasm, engine,
      ownerEpoch, walStore: external(mode, objectStore), objectStore, serverCommands: [add] });
    const engine = new RustEngine(wasm, schema);
    const first = owner(1, engine);
    const request = entry("same", [command(2)]);
    engine.applyCommitted = () => { throw new Error("adoption failed"); };
    await expect(first.commitBatch(request)).rejects.toThrow("adoption failed");
    expect(first.walBroken).toBe(true);
    await expect(first.getHeadSeq()).rejects.toThrow();
    expect(() => first.readHotRows(undefined)).toThrow();
    const second = owner(2);
    expect(await second.commitBatch(request)).toMatchObject({ headSeq: 1, events: [], ackedClientEventIds: ["same-0"] });
    const snapshot = second.manifestV2!.txStateSnapshotKey!;
    expect(snapshot).toStartWith(`${prefix}/txstate/2/1/`);
    const reject = entry("no", [command(-1)]);
    expect((await second.commitBatch(reject)).rejected[0]?.reason).toBe("negative");
    const third = owner(3);
    await third.ensureInitialized();
    expect(third.manifestV2).toMatchObject({ formatVersion: 4, epoch: 3, flushedSeq: 1, flushedCommitPosition: 2 });
    expect(third.manifestV2!.txStateSnapshotKey).not.toBe(snapshot);
    expect((await third.commitBatch(reject)).rejected[0]?.reason).toBe("negative");
    expect(third.commitPosition).toBe(2);
    expect((await third.commitBatch(entry("next", [command(1)]))).events[0]?.seq).toBe(2);
    await third.flushL0ToR2();
    const restarted = owner(3);
    expect((await restarted.commitBatch(request)).events).toEqual([]);
    expect(restarted.commitPosition).toBe(3);
    expect((await restarted.commitBatch(entry("final", [command(1)]))).headSeq).toBe(3);
  });

  test(`${mode}: refuse gaps and divergent transactions even without domain events`, async () => {
    for (const position of [1, 3]) {
      const store = new MemoryObjectStore();
      const wal = external(mode, store);
      const batch: WalBatchV4 = { formatVersion: 4, epoch: 1, batchId: "one", batchNum: 1, firstSeq: 0, lastSeq: 0,
        events: [], commitPosition: 1, outboxOps: [{ prune: "expired", receiptKeys: [] }] };
      await wal.append(1, 1, batch);
      await wal.append(1, 2, { ...batch, batchId: "two", commitPosition: position });
      await expect(external(mode, store).recover(2, 1, 0, 0)).rejects.toThrow(position === 1 ? "conflicting" : "gap");
    }
  });
}
