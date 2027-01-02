import { expect, setSystemTime, test } from "bun:test";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { PnCounterCrdtCodec, defineCommand, subscriptionHash, type MutationOp, type RowState, type ServerBatch } from "@syncbase/client";
import {
  EdgeSegmentReader, FollowerWalStore, InMemoryFollowerTransport, MemoryObjectStore, MemoryR2Bucket, NodeWalBundler,
  PartitionedWorkspaceSequencer, syncGroupPartitionResolver,
  ObjectEpochWalStore, RustEngine, WorkspaceFanout, WorkspaceSequencer, createSyncbaseWorker, createWasmSegmentCodec, defineServerCommand,
  type HibernatableWebSocket, type WalBatchV4, type WalStore,
} from "../src/index.ts";
import { at, bunSqlite, entry, put, patch, schema } from "./phase3-helpers.ts";
import { deferred, PausableStore } from "./wal-test-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const wasm = await loadSyncbaseWasm();
const workspaceId = "ws";
const prefix = "workspaces/ws";
const command = (payload: unknown): MutationOp => ({ op: "command", name: "add", model: "Issue", id: rid("a"), payload });
const add = defineServerCommand<number>({ name: "add", model: "Issue", execute(ctx) {
  if (ctx.payload < 0) ctx.reject("negative");
  return { mutations: [patch(ctx.id, { votes: Number(ctx.current?.fields.votes?.value ?? 0) + ctx.payload })] };
} });
/** Commits a receipt and a far-off job, and no domain event. */
const later = defineServerCommand({ name: "later", model: "Issue",
  execute: ({ id }) => ({ mutations: [], outbox: [{ id, topic: "later", payload: null, deliverAt: Date.now() + 1e9 }] }) });
const quiet = (id: string) => entry(id, [{ op: "command", name: "later", model: "Issue", id: rid(id), payload: null }]);

test("a cold read sees earlier staged writes, but readers and a flush cannot see the staged prefix", async () => {
  const sql = bunSqlite();
  const store = new MemoryObjectStore();
  const segmentCodec = createWasmSegmentCodec(wasm);
  const base = { workspaceId, schema, sql, segmentCodec };
  const first = new WorkspaceSequencer({ ...base, objectStore: store });
  await first.commitBatch(entry("seed", [put(rid("cold"), { votes: 5 }, ["team:b"])]));
  await first.flushL0ToR2();
  const started = deferred(), resume = deferred();
  const slow = new PausableStore(store);
  const read = slow.get.bind(slow);
  slow.get = async (key, opts) => {
    if (key.endsWith(".sbseg")) { started.resolve(); await resume.promise; }
    return read(key, opts);
  };
  const copy = defineServerCommand({ name: "copy", model: "Issue", async execute(ctx) {
    const cold = await ctx.getRow("Issue", rid("cold"));
    const earlier = await ctx.getRow("Issue", rid("a"));
    return { mutations: [patch(ctx.id, { votes: Number(cold?.fields.votes?.value) + Number(earlier?.fields.votes?.value) })] };
  } });
  const seq = new WorkspaceSequencer({ ...base, objectStore: slow, serverCommands: [add, copy] });
  const pending = seq.commitMultiUserBatch([entry("one", [command(3)]),
    { ...entry("two", [command(-8)]), userId: "bob" },
    entry("three", [{ op: "command", model: "Issue", id: rid("b"), name: "copy", payload: null }], ["team:a"])]);
  await started.promise;
  let flushed = false;
  const flush = seq.flushL0ToR2().then(() => { flushed = true; });
  expect(await seq.getHeadSeq()).toMatchObject({ headSeq: 1 });
  expect((await seq.readDelta(1, undefined)).events).toEqual([]);
  expect(seq.readHotRows(undefined)).toEqual([]);
  const result = await new EdgeSegmentReader(store, segmentCodec).readDeclarativeQuery({ workspaceId, schema,
    spec: { model: "Issue" }, syncGroups: ["team:b"], tail: m => seq.readTail(m) });
  expect(result.hits.map(h => h.id)).toEqual([rid("cold")]);
  expect(flushed).toBe(false);
  resume.resolve();
  const batch = await pending;
  expect(batch.rejected).toEqual([{ clientEventId: "two-0", reason: "negative" }]);
  expect(batch.events.map(e => e.seq)).toEqual([2, 3]);
  expect(batch.events[1]!.op).toMatchObject({ fields: { votes: 8 } });
  await flush;
  expect(seq.manifest.flushedSeq).toBe(3);
  expect(sql.count("sb_receipts")).toBe(2);
});

test("caller-qualified receipts settle invisible commands, rejections and duplicate zero-event retries", async () => {
  const start = deferred(), release = deferred();
  const redirect = defineServerCommand({ name: "add", model: "Issue", execute(ctx) {
    if (ctx.userId === "bob") ctx.reject("no");
    return { mutations: [put(rid("b"), { teamId: "b" }, ["team:b"])] };
  } });
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    serverCommands: [redirect], fanoutTargets: [{ broadcastDelta: async (batch) => fanout.broadcastDelta(batch) }] });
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
  const blocker = fanout.submitMutations({ ...entry("x", [patch(rid("z"), {})]), userId: "block" });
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

test("a caller gets only the acknowledgement of a command that wrote rows it may not see", async () => {
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    serverCommands: [defineServerCommand({ name: "add", model: "Issue", execute: () => [put(rid("b"), { title: "secret" }, ["team:b"])] })] });
  const worker = createSyncbaseWorker({ schema, authenticate: async () => ({ workspaceId, userId: "alice", syncGroups: ["team:a"] }),
    getR2: () => new MemoryR2Bucket(), getSequencer: () => seq, upgradeToFanout: async () => new Response("ws") });
  const post = async (id: string, op: MutationOp) => (await worker.fetch(new Request("https://sync.example/sync/mutate", { method: "POST",
    body: JSON.stringify({ mutations: entry(id, [op]).mutations }) }), {})).json();
  expect(await post("http", command(1))).toEqual({ events: [], rejected: [], ackedClientEventIds: ["http-0"], headSeq: 0 });
  // Also when another write had the command's ID before.
  await post("used", put(rid("mine"), { title: "x" }, ["team:a"]));
  expect(JSON.stringify(await post("used", command(1)))).not.toContain("secret");
});

test("a retry whose payload an app upgrade rewrote is acknowledged; within one version it conflicts", async () => {
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(), serverCommands: [add],
    schemaVersion: 2, minClientSchemaVersion: 1, migrations: [{ fromVersion: 1, toVersion: 2 }] });
  const from = (clientSchemaVersion: number, payload: number) => seq.commitBatch({ ...entry("same", [command(payload)]), clientSchemaVersion });
  expect((await from(1, 1)).events).toHaveLength(1);
  expect(await from(2, 2)).toMatchObject({ events: [], rejected: [], ackedClientEventIds: ["same-0"] });
  expect((await from(1, 2)).rejected[0]?.reason).toBe("receipt_conflict");
});

test("trusted writes and projections respect router ownership before staging outbox jobs", async () => {
  const resolver = syncGroupPartitionResolver();
  const objectStore = new MemoryObjectStore();
  const sql = bunSqlite();
  const foreign = put(rid("x"), { title: "foreign" }, ["team:a"]);
  const project = defineServerCommand({ name: "project", model: "Issue", execute: () => ({
    mutations: [foreign], outbox: [{ id: "mail", topic: "mail", payload: {} }],
  }) });
  const options = { workspaceId, wasm, schema, objectStore, partitions: resolver };
  const a = new WorkspaceSequencer({ ...options, partitionId: "team:a", sql: bunSqlite() });
  const b = new WorkspaceSequencer({ ...options, partitionId: "team:b", sql, serverCommands: [project] });
  const router = new PartitionedWorkspaceSequencer({ workspaceId, resolver, getPartition: pid => pid === "team:a" ? a : b });
  expect((await router.commitBatch(entry("seed", [at("team:a", put(rid("x"), {}, ["team:a"]))]))).events).toHaveLength(1);
  expect((await b.commitTrusted(entry("direct", [foreign]))).rejected[0]?.reason).toContain("belongs in 'team:a', not 'team:b'");
  const result = await b.commitProjection("scope", { name: "project", id: rid("x"), payload: {}, idempotencyKey: "project" });
  expect(result.rejected[0]?.reason).toContain("belongs in 'team:a', not 'team:b'");
  expect(sql.count("sb_outbox")).toBe(0);
  expect(b.durableSeq).toBe(0);
});

test("trusted entry points bypass client policy, never partition, tombstone or primitive checks", async () => {
  const internal = defineServerCommand<string>({ name: "add", model: "Issue", internalOnly: true,
    execute: ctx => ({ mutations: [ctx.payload === "nested" ? command(1) : patch(ctx.payload, { votes: 7 })] }) });
  const options = { workspaceId, wasm, schema, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    serverCommands: [internal], partitionId: "local", 
    partitions: { fixedByKey: true, resolveOp: (op: MutationOp) => op.id === rid("remote") ? "other" : "local", partitionsForUser: () => ["local", "other"] } };
  expect(() => new WorkspaceSequencer({ ...options, speculativeRelay: true })).toThrow("speculativeRelay");
  const seq = new WorkspaceSequencer({ ...options, policies: { Issue: { serverOnlyFields: ["votes"],
    beforeWrite: ({ op }) => op.op === "patch" ? { ok: true, op: patch(op.id, { votes: 99 }) } : { ok: true } } } });
  const request = entry("same", [command(rid("a"))]);
  expect((await seq.commitBatch({ ...request, trusted: true } as typeof request)).rejected[0]?.reason).toContain("internalOnly");
  expect((await seq.commitBatch(entry("client", [patch(rid("a"), { title: "x" })]))).rejected[0]?.reason).toContain("server-only field");
  expect((await seq.commitTrusted(request)).events).toHaveLength(1);
  expect((await seq.commitTrusted(entry("move", [command(rid("remote"))]))).rejected[0]?.reason).toContain("cross-partition");
  expect((await seq.commitTrusted(entry("nested", [command("nested")]))).rejected[0]?.reason).toContain("primitive");
  await seq.commitBatch(entry("del", [{ op: "delete", model: "Issue", id: rid("a") }]));
  expect((await seq.commitTrusted(entry("gone", [command(rid("a"))]))).rejected[0]?.reason).toContain("deleted");
  expect(seq.durableSeq).toBe(2);
});

test("beforeWrite cannot assign a group the caller lacks; a server command can", async () => {
  const groups = ["team:a", "team:audit"];
  const audit = defineServerCommand({ name: "audit", model: "Issue", execute: ({ id }) => [put(id, {}, groups)] });
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(), serverCommands: [audit],
    beforeWrite: ({ op }) => op.op === "put" ? { ok: true, op: { ...op, syncGroups: groups } } : { ok: true } });
  expect((await seq.commitBatch(entry("hook", [put(rid("a"), {}, ["team:a"])], ["team:a"]))).rejected[0]?.reason).toContain("cannot assign sync group 'team:audit'");
  expect((await seq.commitBatch(entry("cmd", [{ op: "command", name: "audit", model: "Issue", id: rid("a"), payload: null }], ["team:a"]))).events[0]?.syncGroups).toEqual(groups);
});

test("checks see the groups of a batch on the rows the engine gives them to", async () => {
  const seen: unknown[] = [];
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    beforeWrite: ({ op }) => { seen.push([op.op, op.id, op.syncGroups]); return { ok: true }; } });
  const [a, b, c] = [rid("a"), rid("b"), rid("c")];
  const both = ["team:a", "team:b"];
  const batch = (id: string, ops: MutationOp[], syncGroups: string[]): MutationOp => ({ op: "batch", model: "Issue", id, ops, syncGroups });
  const written = async (op: MutationOp) => {
    seen.length = 0;
    const { rejected, events } = await seq.commitBatch(entry(crypto.randomUUID(), [op], both));
    expect(rejected).toEqual([]);
    const rows = await Promise.all([a, b, c].map(id => seq.getAuthoritativeRow("Issue", id)));
    return { seen: [...seen], groups: rows.map(row => row?.syncGroups), event: events[0]!.syncGroups };
  };
  // Its own row: the last write of it, whatever groups the others name. The other row keeps none.
  expect(await written(batch(a, [put(a, {}, ["team:b"]), put(b, {}, []), patch(a, { title: "x" })], ["team:a"]))).toEqual({
    seen: [["put", a, ["team:b"]], ["put", b, []], ["patch", a, ["team:a"]]], groups: [["team:a"], [], undefined], event: ["team:a"] });
  // Its own row is not written: every row it gives no groups.
  expect((await written(batch(a, [patch(b, {}), put(c, {}, ["team:b"])], ["team:a"]))).groups).toEqual([["team:a"], ["team:a"], ["team:b"]]);
  // Empty groups make a row public, also with a put, which keeps a row's groups on its own: not for a client to do.
  const publish = batch(b, [put(b, { title: "y" }, [])], []);
  expect((await seq.commitBatch(entry("publish", [publish], both))).rejected[0]?.reason).toContain("cannot clear the sync groups");
  expect((await seq.commitTrusted(entry("trusted", [publish]))).rejected).toEqual([]);
  expect((await seq.getAuthoritativeRow("Issue", b))?.syncGroups).toEqual([]);
  expect((await seq.commitBatch(entry("lacks", [batch(b, [patch(b, {})], ["team:b"])], ["team:a"]))).rejected[0]?.reason).toContain("cannot assign sync group 'team:b'");
  expect((await seq.commitBatch(entry("prefix", [batch(b, [patch(b, {})], ["other"])], ["other"]))).rejected[0]?.reason).toBe("forbidden: invalid group prefix");
});

test("a CRDT write never replaces a plain field, whoever produced it", async () => {
  const bytes = PnCounterCrdtCodec.createDoc().increment("alice", 4);
  const write = (field: string): MutationOp => ({ op: "crdtUpdate", model: "Issue", id: rid("a"), field, update: bytes });
  const checkpoint: MutationOp = { op: "crdtCheckpoint", model: "Issue", id: rid("a"), field: "teamId", checkpoint: bytes, coveredSeq: 0 };
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    commands: [defineCommand({ name: "shared", model: "Issue", apply: () => [write("teamId")] })],
    serverCommands: [defineServerCommand({ name: "server", model: "Issue", execute: () => [patch(rid("a"), { title: "x" }), write("teamId")] })],
    beforeWrite: ({ op }) => ({ ok: true, op: op.op === "crdtUpdate" && op.field === "counter" ? { ...op, field: "votes" } : op }) });
  await seq.commitBatch(entry("create", [put(rid("a"), { teamId: "a", votes: 1 }, ["team:a"])]));
  const run = (name: string): MutationOp => ({ op: "command", name, model: "Issue", id: rid("a"), payload: null });
  const ops: MutationOp[] = [write("teamId"), checkpoint, write("unknown"), { op: "batch", model: "Issue", id: rid("a"), ops: [patch(rid("a"), { title: "x" }), checkpoint] },
    run("shared"), run("server"), write("counter")];
  const { events, rejected } = await seq.commitBatch(entry("crdt", ops));
  expect(events).toEqual([]);
  expect(rejected.map(r => r.reason)).toEqual(["teamId", "teamId", "unknown", "teamId", "teamId", "teamId", "votes"]
    .map(f => `invalid CRDT field: 'Issue.${f}' is not one`));
  expect((await seq.commitTrusted(entry("trusted", [write("teamId"), write("counter")]))).rejected).toHaveLength(1);
  const fields = (await seq.getAuthoritativeRow("Issue", rid("a")))!.fields;
  expect([fields.teamId, fields.votes, fields.counter]).toMatchObject([{ value: "a" }, { value: 1 }, { kind: "crdt" }]);
});

test("a plain write never replaces a CRDT document, whoever produced it", async () => {
  const erase = (fields = { counter: "erased" }): MutationOp => patch(rid("a"), fields);
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    commands: [defineCommand({ name: "shared", model: "Issue", apply: () => [erase()] })],
    serverCommands: [defineServerCommand({ name: "server", model: "Issue", execute: () => [patch(rid("a"), { title: "x" }), erase()] })],
    beforeWrite: ({ op }) => ({ ok: true, op: op.op === "patch" && op.fields.title === "hook" ? erase() : op }) });
  await seq.commitBatch(entry("create", [put(rid("a"), { title: "x" }, ["team:a"]),
    { op: "crdtUpdate", model: "Issue", id: rid("a"), field: "counter", update: PnCounterCrdtCodec.createDoc().increment("alice", 4) }]));
  const document = (await seq.getAuthoritativeRow("Issue", rid("a")))!.fields.counter;
  const run = (name: string): MutationOp => ({ op: "command", name, model: "Issue", id: rid("a"), payload: null });
  const ops: MutationOp[] = [erase(), { op: "patch", model: "Issue", id: rid("a"), fields: { counter: null } }, put(rid("a"), { counter: "erased" }, ["team:a"]),
    put(rid("new"), { counter: "erased" }, ["team:a"]), { op: "batch", model: "Issue", id: rid("a"), ops: [patch(rid("a"), { title: "x" }), erase()] },
    run("shared"), run("server"), patch(rid("a"), { title: "hook" })];
  const { events, rejected } = await seq.commitBatch(entry("plain", ops));
  expect(events).toEqual([]);
  expect(rejected.map(r => r.reason)).toEqual(ops.map(() => "invalid write: 'Issue.counter' is a CRDT field, which takes only CRDT updates"));
  expect((await seq.commitTrusted(entry("trusted", [erase(), put(rid("a"), { title: "kept" }, ["team:a"])]))).rejected).toHaveLength(1);
  expect((await seq.getAuthoritativeRow("Issue", rid("a")))!.fields).toMatchObject({ title: { value: "kept" }, counter: document });
});

test("a row ID that is not a lowercase UUID is refused, whoever produced the write", async () => {
  const id = "0190A5B2-0000-7000-8000-000000000000";
  const writes: MutationOp[] = [put(id, { title: "x" }, ["team:a"]), patch(id, { title: "x" }), { op: "delete", model: "Issue", id },
    { op: "crdtUpdate", model: "Issue", id, field: "counter", update: PnCounterCrdtCodec.createDoc().increment("alice", 4) },
    { op: "batch", model: "Issue", id: rid("a"), ops: [patch(rid("a"), { title: "x" }), put(id, {}, ["team:a"])] }];
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
    commands: [defineCommand({ name: "shared", model: "Issue", apply: () => [put(id, {}, ["team:a"])] })],
    serverCommands: [defineServerCommand({ name: "server", model: "Issue", execute: () => [patch(rid("a"), { title: "x" }), put(id, {}, ["team:a"])] })] });
  await seq.commitBatch(entry("create", [put(rid("a"), { title: "kept" }, ["team:a"])]));
  const run = (name: string, id = rid("a")): MutationOp => ({ op: "command", name, model: "Issue", id, payload: null });
  const ops = [...writes, run("shared"), run("server"), run("shared", id), run("server", id)];
  const reason = `invalid row ID '${id}': it must be a UUID, lowercase and with dashes`;
  for (const batch of [await seq.commitBatch(entry("client", ops)), await seq.commitTrusted(entry("trusted", ops))]) {
    expect(batch.events).toEqual([]);
    expect(batch.rejected.map(r => r.reason)).toEqual(ops.map(() => reason));
  }
  for (const other of ["", "t1", "0190a5b2000070008000000000000000", "{0190a5b2-0000-7000-8000-000000000000}", "0190a5b2-0000-7000-8000-000000000000\n"]) {
    expect((await seq.commitBatch(entry("other", [put(other, {}, ["team:a"])]))).rejected[0]?.reason).toContain("must be a UUID");
  }
  expect(seq.durableSeq).toBe(1);
  expect((await seq.commitBatch(entry("v7", [put(id.toLowerCase(), {}, ["team:a"])]))).events).toHaveLength(1);
});

test("an older client's edit of a renamed CRDT field is checked after the migration", async () => {
  const update = PnCounterCrdtCodec.createDoc().increment("alice", 4);
  const write = (field: string): MutationOp => ({ op: "crdtUpdate", model: "Issue", id: rid("a"), field, update });
  for (const migration of [
    { fromVersion: 1, toVersion: 2, steps: [{ kind: "renameField" as const, model: "Issue", from: "tally", to: "counter" }] },
    { fromVersion: 1, toVersion: 2, up: (row: RowState) => row, upOp: (op: MutationOp) => op.op === "crdtUpdate" && op.field === "tally" ? { ...op, field: "counter" } : op },
  ]) {
    const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql: bunSqlite(), objectStore: new MemoryObjectStore(),
      schemaVersion: 2, minClientSchemaVersion: 1, migrations: [migration] });
    await seq.commitBatch(entry("create", [put(rid("a"), { title: "x" }, ["team:a"])]));
    const old = await seq.commitBatch({ ...entry("old", [write("tally"), write("votes")]), clientSchemaVersion: 1 });
    expect(old.events.map(e => e.op)).toEqual([write("counter")]);
    expect(old.rejected.map(r => r.reason)).toEqual(["invalid CRDT field: 'Issue.votes' is not one"]);
    expect((await seq.commitBatch(entry("new", [write("tally")]))).rejected).toHaveLength(1);
  }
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
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, serverCommands: [add, later], ownerEpoch: 1,
    objectStore: store, walStore: new ObjectEpochWalStore(store, prefix),
    fanoutBus: { async publish(m) { published.push(m.batch); }, subscribe: () => () => {} } });
  await seq.commitBatch(entry("first", [command(2)]));
  const flush = seq.flushL0ToR2();
  await started.promise;
  await seq.commitBatch(quiet("second"));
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

test("a rejection leaves no receipt, so the same request succeeds once its cause is gone", async () => {
  const sql = bunSqlite();
  const project = defineServerCommand({ name: "project", model: "Issue", execute: ({ id }) => ({ mutations: [patch(id, { votes: 1 })] }) });
  const seq = new WorkspaceSequencer({ workspaceId, schema, wasm, sql, objectStore: new MemoryObjectStore(), rateLimitPerSec: 2,
    serverCommands: [add, project] });
  await seq.commitBatch(entry("put", [put(rid("a"), { votes: 0 }, ["team:a"]), put(rid("gone"), {}, ["team:a"])]));
  const limited = entry("limited", [command(5)]);
  expect((await seq.commitBatch(limited)).rejected[0]?.reason).toBe("rate limit exceeded");
  const summary = { name: "project", id: rid("gone"), payload: {}, idempotencyKey: "k" };
  await seq.commitTrusted({ ...entry("del", [{ op: "delete", model: "Issue", id: rid("gone") }]), userId: "bob" });
  expect((await seq.commitProjection("scope", summary)).rejected[0]?.reason).toContain("deleted");
  expect(sql.count("sb_receipts")).toBe(0);
  await seq.commitTrusted({ ...entry("back", [put(rid("gone"), {}, ["team:a"])]), userId: "bob" });
  expect((await seq.commitProjection("scope", summary)).events).toHaveLength(1);
  try {
    setSystemTime(new Date(Date.now() + 5000));
    expect((await seq.commitBatch(limited)).events[0]?.op).toMatchObject({ fields: { votes: 5 } });
  } finally { setSystemTime(); }
  expect((await seq.commitBatch(limited))).toMatchObject({ events: [], ackedClientEventIds: ["limited-0"] });
});

const inc = defineCommand<number>({ name: "add", model: "Issue", apply: ({ id, current, payload }) =>
  [patch(id, { votes: Number(current?.fields.votes?.value ?? 0) + payload })] });

test("SQLite: a command from before receipts is acknowledged; a later plain write's ID proves nothing", async () => {
  const sql = bunSqlite();
  const options = { workspaceId, schema, wasm, sql, objectStore: new MemoryObjectStore(), commands: [inc] };
  const legacy = new WorkspaceSequencer(options);
  await legacy.commitBatch(entry("cold", [command(1)]));
  await legacy.flushL0ToR2();
  await legacy.commitBatch(entry("hot", [command(1)]));
  const seq = new WorkspaceSequencer({ ...options, durableReceipts: true });
  for (const tag of ["cold", "hot"]) {
    expect(await seq.commitBatch(entry(tag, [command(1)]))).toMatchObject({ events: [], ackedClientEventIds: [`${tag}-0`] });
  }
  await seq.commitBatch(entry("plain", [patch(rid("b"), { votes: 1 })]));
  expect((await seq.commitBatch({ ...entry("plain", [command(1)]), userId: "bob" })).events[0]?.op).toMatchObject({ fields: { votes: 3 } });
  // Receipts stay on once a source has them, or a deploy without the option would run its commands again.
  const without = new WorkspaceSequencer(options);
  expect((await without.commitBatch({ ...entry("plain", [command(1)]), userId: "bob" })).events).toEqual([]);
});

test("SQLite prunes the oldest receipts by count and age, and a pruned command runs again", async () => {
  const sql = bunSqlite();
  const open = () => new WorkspaceSequencer({ workspaceId, schema, wasm, sql, objectStore: new MemoryObjectStore(), serverCommands: [add],
    maxRetainedReceipts: 2, receiptRetentionMs: 60_000 });
  let seq = open();
  for (const tag of ["1", "2", "3"]) await seq.commitBatch(entry(tag, [command(1)]));
  expect(sql.count("sb_receipts")).toBe(2);
  seq = open();
  expect((await seq.commitBatch(entry("2", [command(1)]))).events).toEqual([]);
  expect((await seq.commitBatch(entry("1", [command(1)]))).events[0]?.op).toMatchObject({ fields: { votes: 4 } });
  try {
    setSystemTime(new Date(Date.now() + 61_000));
    await seq.commitBatch(entry("4", [command(1)]));
  } finally { setSystemTime(); }
  expect(sql.count("sb_receipts")).toBe(1);
});

for (const mode of ["epoch", "follower"]) {
  test(`${mode}: receipts are pruned through the WAL and the next snapshot`, async () => {
    const objectStore = new MemoryObjectStore();
    const owner = (ownerEpoch: number) => new WorkspaceSequencer({ workspaceId, schema, wasm, ownerEpoch, objectStore,
      walStore: external(mode, objectStore), serverCommands: [add], maxRetainedReceipts: 1 });
    const first = owner(1);
    await first.commitBatch(entry("1", [command(1)]));
    await first.flushL0ToR2();
    await first.commitBatch(entry("2", [command(1)]));
    // The takeover replays the prune over a snapshot that still holds the first receipt.
    const second = owner(2);
    await second.ensureInitialized();
    const snapshot = JSON.parse(await (await objectStore.get(second.manifestV2!.txStateSnapshotKey!) as { text(): Promise<string> }).text());
    expect(snapshot.receipts.map((r: { key: string }) => r.key)).toEqual([expect.stringContaining('"2-0"')]);
    expect((await second.commitBatch(entry("2", [command(1)]))).events).toEqual([]);
    expect((await second.commitBatch(entry("1", [command(1)]))).events).toHaveLength(1);
  });

  test(`${mode}: upgrade consolidates the entire v3 tail before accepting v4 commands`, async () => {
    const objectStore = new MemoryObjectStore();
    const options = { workspaceId, schema, wasm, objectStore };
    const legacy = new WorkspaceSequencer({ ...options, ownerEpoch: 1, walStore: external(mode, objectStore), commands: [inc] });
    await legacy.commitBatch(entry("old", [command(1), patch(rid("b"), { votes: 2 })]));
    const upgraded = new WorkspaceSequencer({ ...options, ownerEpoch: 2, walStore: external(mode, objectStore), serverCommands: [add] });
    expect(await upgraded.commitBatch(entry("old", [command(1)]))).toMatchObject({ events: [], ackedClientEventIds: ["old-0"] });
    const result = await upgraded.commitBatch(entry("new", [command(3)]));
    expect(upgraded.manifestV2).toMatchObject({ formatVersion: 4, flushedCommitPosition: 2, flushedSeq: 2 });
    expect(result.events[0]).toMatchObject({ seq: 3, op: { fields: { votes: 4 } } });
    expect(upgraded.commitPosition).toBe(3);
    const next = new WorkspaceSequencer({ ...options, ownerEpoch: 3, walStore: external(mode, objectStore), serverCommands: [add] });
    expect((await next.commitBatch(entry("old", [command(1)]))).events).toEqual([]);
  });

  test(`${mode}: a failed publication stops reads; takeover recovers both clocks, trims, and keeps private-only receipts`, async () => {
    const objectStore = new MemoryObjectStore();
    const owner = (ownerEpoch: number, engine?: RustEngine) => new WorkspaceSequencer({ workspaceId, schema, wasm, engine,
      ownerEpoch, walStore: external(mode, objectStore), objectStore, serverCommands: [add, later] });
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
    expect((await second.commitBatch(quiet("job"))).ackedClientEventIds).toEqual(["job-0"]);
    const third = owner(3);
    await third.ensureInitialized();
    expect(third.manifestV2).toMatchObject({ formatVersion: 4, epoch: 3, flushedSeq: 1, flushedCommitPosition: 2 });
    expect(third.manifestV2!.txStateSnapshotKey).not.toBe(snapshot);
    expect((await third.commitBatch(quiet("job"))).ackedClientEventIds).toEqual(["job-0"]);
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
