import { expect, setSystemTime, test } from "bun:test";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { defineServerCommand, encodeWalBatch, FollowerWalStore, InMemoryFollowerTransport, LeaseLostError,
  MemoryObjectStore, NodeWalBundler, ObjectEpochWalStore, WorkspaceSequencer, type OutboxContext,
  type OutboxEmit, type OutboxHandler, type OutboxOptions } from "../src/index.ts";
import { bunSqlite, entry, patch, schema } from "./phase3-helpers.ts";
import { deferred, PausableStore } from "./wal-test-helpers.ts";

const wasm = await loadSyncbaseWasm();
const base = { workspaceId: "ws", schema, wasm, outboxHost: { changed() {} }, serverCommands: [
  defineServerCommand<{ emits: OutboxEmit[]; write?: boolean; abortLanes?: string[] }>({ name: "send", model: "Issue",
    execute: ({ payload }) => ({ mutations: payload.write ? [patch("i", { votes: 7 })] : [], outbox: payload.emits, abortLanes: payload.abortLanes }) }),
  defineServerCommand({ name: "noop", model: "Issue", internalOnly: true, execute: () => [] }),
] };
const emit = (id: string, extra?: Partial<OutboxEmit>): OutboxEmit => ({ id, topic: "mail", payload: { b: 2, a: 1 }, ...extra });
const send = (tag: string, emits: OutboxEmit[], write = false, abortLanes?: string[]) => entry(tag, [
  { op: "command", name: "send", model: "Issue", id: "i", payload: { emits, write, abortLanes } },
]);
const admin = (principal: unknown) => principal === "admin";
const list = async (s: WorkspaceSequencer) => (await s.outboxRunner.listOutbox({}, "admin")).jobs;
function local(handlers: OutboxHandler[], options: Partial<OutboxOptions> = {}, sql = bunSqlite()) {
  return new WorkspaceSequencer({ ...base, sql, objectStore: new MemoryObjectStore(), outbox: { handlers, authorizeAdmin: admin, ...options } });
}
function hold(extra: Partial<OutboxHandler> = {}) {
  const contexts: OutboxContext[] = [];
  const handler: OutboxHandler = { topic: "mail", async run(_, ctx) { contexts.push(ctx); await new Promise(() => {}); }, ...extra };
  return { contexts, handler };
}

test("emit-only commands acknowledge with no cursor, and conflicts and byte limits roll back the whole expansion", async () => {
  const sql = bunSqlite();
  const seq = local([], { maxOutboxPayloadBytes: 20, maxOutboxSnapshotBytes: 650 }, sql);
  expect(await seq.commitBatch(send("a", [emit("1")]))).toMatchObject({ events: [], headSeq: 0, ackedClientEventIds: ["a-0"] });
  expect(seq.commitPosition).toBe(1);
  expect(sql.count("sb_receipts")).toBe(1);
  expect(sql.count("sb_outbox")).toBe(1);
  const retry = await seq.commitBatch(send("b", [emit("1", { payload: { a: 1, b: 2 }, deliverAt: 5 })]));
  expect(retry.rejected).toBeEmpty();
  for (const [error, jobs] of [
    ["outbox_id_conflict", [emit("2"), emit("1", { version: 2 })]],
    ["outbox_payload_too_large", [emit("3", { payload: "🦆".repeat(5) })]],
    ["outbox_snapshot_too_large", [emit("4")]],
  ] as const) expect((await seq.commitBatch(send(error, [...jobs], true))).rejected[0]?.reason).toBe(error);
  expect(seq.durableSeq).toBe(0);
  expect(await list(seq)).toMatchObject([{ id: "1", missingHandler: true }]);
  await seq.outboxRunner.wake();
  expect(seq.outboxRunner.nextWakeAt()!).toBeGreaterThan(Date.now() + 299000);
  const { contexts, handler } = hold();
  const upgraded = local([handler], {}, sql);
  await upgraded.ensureInitialized();
  await upgraded.outboxRunner.wake();
  await contexts[0]!.commitAndAck({ command: { name: "noop", id: "i", payload: {} } });
  expect((await list(upgraded))[0]?.status).toBe("done");
  expect(upgraded.durableSeq).toBe(0);
});

test("lowering the cap still drains a legacy job without reusing its lease ordinal", async () => {
  const sql = bunSqlite();
  await local([], {}, sql).commitBatch(send("start", [emit("1", { payload: {} })]));
  sql.exec("UPDATE sb_outbox SET json=json_set(json_remove(json,'$.leaseEpoch'),'$.attempts',7)");
  expect(sql.exec<{ bytes: number }>("SELECT length(CAST(json AS BLOB)) + 2 AS bytes FROM sb_outbox").toArray()[0]!.bytes).toBe(371);
  const { handler, contexts } = hold();
  const reopened = local([handler], { maxOutboxSnapshotBytes: 440 }, sql);
  await reopened.ensureInitialized();
  expect((await reopened.commitBatch(send("more", [emit("2")]))).rejected[0]?.reason).toBe("outbox_snapshot_too_large");
  await reopened.outboxRunner.wake();
  await contexts[0]!.ack();
  expect(await list(reopened)).toMatchObject([{ id: "1", status: "done", leaseEpoch: 8, attempts: 0 }]);
  expect(reopened.outboxRunner.nextWakeAt()).toBeUndefined();
});

test("failed claim backs off instead of immediately waking on the same pending job", async () => {
  const sql = bunSqlite();
  await local([], {}, sql).commitBatch(send("start", [emit("1")]));
  let calls = 0;
  const seq = new WorkspaceSequencer({ ...base, sql, objectStore: new MemoryObjectStore(), outbox: { handlers: [hold().handler] },
    outboxHost: { changed() {}, async admit() { calls++; throw Error("unavailable"); } } });
  await seq.ensureInitialized();
  const now = Date.now();
  await expect(seq.outboxRunner.wake()).rejects.toThrow("unavailable");
  expect(seq.outboxRunner.nextWakeAt()!).toBeGreaterThanOrEqual(now + 1000);
  await seq.outboxRunner.wake();
  expect(calls).toBe(1);
});

test("claim and dead-letter diagnostics stay inside the serialized snapshot cap", async () => {
  const sql = bunSqlite();
  const { handler, contexts } = hold();
  // This job reserves 502 bytes including the maximum-width lease epoch.
  const tooSmall = local([], { maxOutboxSnapshotBytes: 501 });
  expect((await tooSmall.commitBatch(send("start", [emit("1")]))).rejected[0]?.reason).toBe("outbox_snapshot_too_large");
  const seq = local([handler], { maxOutboxSnapshotBytes: 502 }, sql);
  const size = () => sql.exec<{ bytes: number }>("SELECT length(CAST(json AS BLOB)) + 2 AS bytes FROM sb_outbox").toArray()[0]!.bytes;
  expect((await seq.commitBatch(send("start", [emit("1")]))).rejected).toBeEmpty();
  await seq.outboxRunner.wake();
  expect(size()).toBeLessThanOrEqual(502);
  await contexts[0]!.deadLetter('"\n🦆'.repeat(200));
  expect((await list(seq))[0]).toMatchObject({ status: "dead", attempts: 0, leaseEpoch: 1 });
  expect(size()).toBeLessThanOrEqual(502);
});

test("lost terminal response replays before lease checks; trimming removes exactly that job's receipts", async () => {
  const sql = bunSqlite();
  const { contexts, handler } = hold();
  const seq = local([handler], { maxRetainedDoneIds: 1 }, sql);
  await seq.commitBatch(send("start", [emit("1"), emit("2")]));
  await seq.outboxRunner.wake();
  const first = contexts[0]!;
  const write = { mutations: [patch("a", { votes: 5 })] };
  await first.commit({ ...write, operationId: "intermediate" });
  expect((await first.commitAndAck(write)).headSeq).toBe(2);
  await seq.commitBatch(entry("b", [patch("b", { votes: 1 })]));
  try {
    setSystemTime(new Date(Date.now() + 120000));
    expect((await first.commitAndAck(write)).headSeq).toBe(2);
    await expect(first.commitAndAck({})).rejects.toThrow("receipt_conflict");
    await expect(first.commit({ operationId: "other", ...write })).rejects.toBeInstanceOf(LeaseLostError);
  } finally { setSystemTime(); }
  expect((await contexts[1]!.query({ model: "Issue" })).hits.length).toBe(2);
  await contexts[1]!.commitAndAck({});
  expect(sql.count("sb_receipts")).toBe(2);
  expect((await list(seq)).map(j => j.id)).toEqual(["2"]);
  await expect(first.commitAndAck(write)).rejects.toBeInstanceOf(LeaseLostError);
  expect(seq.durableSeq).toBe(3);
});

test("a lease expiring during preparation fences the entire terminal transaction, including its receipt", async () => {
  const { contexts, handler } = hold();
  const started = deferred(), resume = deferred();
  const sql = bunSqlite();
  const seq = new WorkspaceSequencer({ ...base, sql, objectStore: new MemoryObjectStore(),
    outbox: { handlers: [handler], authorizeAdmin: admin }, serverCommands: [...base.serverCommands,
      defineServerCommand({ name: "finish", model: "Issue", internalOnly: true, async execute() {
        started.resolve(); await resume.promise;
        return { mutations: [patch("i", { votes: 9 })], outbox: [emit("next")] };
      } })] });
  await seq.commitBatch(send("a", [emit("first")]));
  await seq.outboxRunner.wake();
  const write = { command: { name: "finish", id: "i", payload: {} } };
  const result = contexts[0]!.commitAndAck(write);
  await started.promise;
  try {
    setSystemTime(new Date(Date.now() + 120000));
    resume.resolve();
    await expect(result).rejects.toBeInstanceOf(LeaseLostError);
    expect(seq.commitPosition).toBe(2);
    expect(seq.durableSeq).toBe(0);
    expect(sql.count("sb_receipts")).toBe(1);
    expect(await list(seq)).toMatchObject([{ id: "first", status: "running" }]);
    await seq.outboxRunner.wake();
    await contexts[1]!.commitAndAck(write);
    expect(seq.durableSeq).toBe(1);
    expect(await list(seq)).toMatchObject([{ id: "first", status: "done" }, { id: "next", status: "pending" }]);
  } finally { setSystemTime(); }
});

test("earliest-due lanes yield to ready work; only the preexisting attempt sees abort", async () => {
  const reports: unknown[] = [], order: string[] = [];
  const finished = deferred();
  const { contexts, handler } = hold();
  const seq = local([{ ...handler, async run(job, ctx) {
    order.push(job.id);
    if (job.id === "new") {
      expect(ctx.signal.aborted).toBe(false);
      await ctx.commitAndAck({});
      await ctx.nack();
      return { kind: "dead", error: "too late" };
    }
    return handler.run(job, ctx);
  } }], { onReport: err => { if (reports.push(err) === 2) finished.resolve(); } });
  const lane = { lane: "thread", deliverAt: 1 };
  await seq.commitBatch(send("start", [emit("missing", { ...lane, topic: "later" }), emit("z", lane), emit("a", lane)]));
  await seq.outboxRunner.wake();
  expect(order).toEqual(["z"]);
  await seq.commitBatch(send("replace", [emit("new", lane)], false, ["thread"]));
  expect(contexts[0]!.signal.aborted).toBe(true);
  await contexts[0]!.nack({ deliverAt: Date.now() + 60000, countAttempt: false, error: "☁".repeat(1024) });
  await seq.outboxRunner.wake();
  await contexts[1]!.ack();
  await seq.outboxRunner.wake();
  await finished.promise;
  const jobs = await list(seq);
  expect(order).toEqual(["z", "a", "new"]);
  expect(jobs.find(j => j.id === "new")?.status).toBe("done");
  expect(jobs.find(j => j.id === "z")).toMatchObject({ attempts: 0, leaseEpoch: 1, lastError: "☁".repeat(682) });
  expect(reports.map(String)).toEqual(["Error: outbox_already_settled", "Error: outbox_already_settled"]);
});

test("rate limit deferrals advance the lease without spending the failure budget", async () => {
  const { handler, contexts } = hold({ maxAttempts: 2 });
  const seq = local([handler]);
  await seq.commitBatch(send("start", [emit("1")]));
  expect(await list(seq)).toMatchObject([{ leaseEpoch: 0, attempts: 0 }]);
  for (let i = 0; i < 2; i++) {
    await seq.outboxRunner.wake();
    await contexts[i]!.nack({ deliverAt: 0, countAttempt: false });
  }
  await seq.outboxRunner.wake();
  await contexts[2]!.nack();
  const pending = (await list(seq))[0]!;
  expect(pending).toMatchObject({ status: "pending", leaseEpoch: 3, attempts: 1 });
  expect(pending.deliverAt - pending.updatedAt).toBe(1000);
  try {
    setSystemTime(new Date(pending.deliverAt));
    await seq.outboxRunner.wake();
    await contexts[3]!.nack();
  } finally { setSystemTime(); }
  expect(await list(seq)).toMatchObject([{ status: "dead", leaseEpoch: 4, attempts: 2 }]);
});

test("drain hands running jobs back even when the claim it waits for fails", async () => {
  const sql = bunSqlite(), { handler, contexts } = hold();
  let outage = false;
  const seq = new WorkspaceSequencer({ ...base, sql, objectStore: new MemoryObjectStore(), outbox: { handlers: [handler] },
    outboxHost: { changed() {}, async admit(run) { if (outage) { outage = false; throw new Error("outage"); } return run(); } } });
  await seq.commitBatch(send("start", [emit("1")]));
  await seq.outboxRunner.wake();
  await seq.commitBatch(send("more", [emit("2")]));
  outage = true;
  const claim = seq.outboxRunner.wake().catch(String);
  await seq.outboxRunner.drain();
  expect(await claim).toContain("outage");
  expect(contexts[0]!.signal.aborted).toBe(true);
  expect(sql.exec<{ status: string }>("SELECT json_extract(json,'$.status') AS status FROM sb_outbox").toArray().map(j => j.status)).toEqual(["pending", "pending"]);
});

for (const reason of ["expiry", "drain", "error"]) test(`unsafe ${reason} can only reconcile, even under a safe deployment`, async () => {
  const sql = bunSqlite();
  const { handler } = hold({ replay: "unsafe" });
  const seq = local([reason === "error" ? { ...handler, async run() { throw new Error("lost response"); } } : handler], {}, sql);
  await seq.commitBatch(send("start", [emit("1")]));
  await seq.outboxRunner.wake();
  if (reason === "drain") await seq.outboxRunner.drain();
  if (reason === "expiry") sql.exec("UPDATE sb_outbox SET json=json_set(json,'$.leaseExpiresAt',0)");
  if (reason === "error") expect((await list(seq))[0]).toMatchObject({ interrupted: true, status: "pending" });
  seq.outboxRunner.stop();
  let runs = 0;
  const recovery = hold();
  const next = local([{ topic: "mail", replay: "safe", maxAttempts: 2, async run() { runs++; }, onInterrupted: recovery.handler.run }], {}, sql);
  await next.ensureInitialized();
  await next.outboxRunner.wake();
  expect(runs).toBe(0);
  expect((await list(next))[0]).toMatchObject({ replay: "unsafe", status: "running", leaseEpoch: 2, attempts: 0, restarts: reason === "expiry" ? 1 : 0 });
  await recovery.contexts[0]!.nack();
  const pending = (await list(next))[0]!;
  expect(pending).toMatchObject({ status: "pending", leaseEpoch: 2, attempts: 1 });
  try {
    setSystemTime(new Date(pending.deliverAt));
    await next.outboxRunner.wake();
    await recovery.contexts[1]!.ack();
  } finally { setSystemTime(); }
  next.outboxRunner.stop();
  expect(runs).toBe(0);
  const reopened = local([], {}, sql);
  await reopened.ensureInitialized();
  expect(await list(reopened)).toMatchObject([{ status: "done", leaseEpoch: 3, attempts: 1 }]);
});

test("unsettled, ambiguous and permanent failures; authorized dead letter replay and purge retain IDs", async () => {
  const seq = local([{ topic: "mail", replay: "unsafe", classifyError: () => "ambiguous", async run() { throw Error("lost"); } },
    { topic: "bad", classifyError: () => "permanent", async run() { throw Error("bad payload"); } },
    { topic: "void", async run() {} }]);
  const start = [emit("a"), emit("b", { topic: "bad" }), emit("c", { topic: "void" })];
  await seq.commitBatch(send("start", start));
  const runner = seq.outboxRunner;
  await runner.wake();
  await runner.wake();
  await expect(runner.listOutbox()).rejects.toThrow("forbidden");
  expect(await list(seq)).toMatchObject([{ status: "dead", lastError: "interrupted_unhandled" },
    { status: "dead", lastError: "bad payload" }, { status: "pending", lastError: "outbox_unsettled" }]);
  await runner.replayDeadLetter("a", { mode: "reconcile" }, "admin");
  expect((await list(seq))[0]).toMatchObject({ status: "pending", interrupted: true, leaseEpoch: 2, attempts: 0 });
  const id = await runner.replayDeadLetter("b", { mode: "fresh" }, "admin");
  expect((await list(seq)).find(j => j.id === id)).toMatchObject({ leaseEpoch: 0, attempts: 0, restarts: 0 });
  await runner.wake();
  await runner.purgeDeadLetter("a", "admin");
  await seq.commitBatch(send("again", [emit("a")]));
  expect((await list(seq)).find(j => j.id === "a")).toMatchObject({ status: "done", payload: null });
});

for (const mode of ["epoch", "follower"]) test(`${mode}: each private transition survives takeover at an independent WAL cut`, async () => {
  const store = new MemoryObjectStore(), prefix = "workspaces/ws";
  const { contexts, handler } = hold({ restartLimit: 10 });
  const published: unknown[] = [];
  let epoch = 0;
  const open = async () => {
    const walStore = mode === "epoch" ? new ObjectEpochWalStore(store, prefix) : new FollowerWalStore({ store, workspaceKey: prefix,
      bundler: new NodeWalBundler({ store, nodeId: "owner", flushIntervalMs: null }), transport: new InMemoryFollowerTransport(), followerUrls: [] });
    const seq = new WorkspaceSequencer({ ...base, ownerEpoch: ++epoch, objectStore: store, walStore,
      fanoutBus: { async publish(m) { published.push(m.batch); }, subscribe: () => () => {} }, outbox: { handlers: [handler], authorizeAdmin: admin } });
    await seq.ensureInitialized();
    return seq;
  };
  const now = Date.now();
  try {
    let seq = await open();
    await seq.commitBatch(send("a", [emit("1")]));
    for (const [index, step] of ["claim", "heartbeat", "nack", "commit", "ack"].entries()) {
      await seq.outboxRunner.wake();
      const ctx = contexts.at(-1)!;
      const pos = seq.commitPosition;
      if (step === "heartbeat") await ctx.heartbeat();
      if (step === "nack") await ctx.nack({ deliverAt: 0 });
      if (step === "commit") await ctx.commit({ operationId: "write", mutations: [patch("a", { votes: 8 })] });
      if (step === "ack") await ctx.ack();
      const cut = pos + Number(step !== "claim");
      expect(seq.commitPosition).toBe(cut);
      seq.outboxRunner.stop();
      seq = await open();
      expect(seq.manifestV2).toMatchObject({ flushedCommitPosition: cut, flushedSeq: ["commit", "ack"].includes(step) ? 1 : 0 });
      expect((await list(seq))[0]).toMatchObject({ leaseEpoch: index + 1, attempts: index < 2 ? 0 : 1,
        status: step === "nack" ? "pending" : step === "ack" ? "done" : "running" });
      setSystemTime(new Date(now + epoch * 120000));
    }
    expect(published).toHaveLength(1);
    expect(published[0]).not.toHaveProperty("outboxOps");
  } finally { setSystemTime(); }
});

for (const mode of ["epoch", "follower"]) test(`${mode}: takeover reloads a private cut flushed and trimmed after reading the root`, async () => {
  const store = new MemoryObjectStore(), prefix = "workspaces/ws";
  const owner = (ownerEpoch: number, beforeRecover?: () => Promise<unknown>) => {
    const walStore = mode === "epoch" ? new ObjectEpochWalStore(store, prefix) : new FollowerWalStore({ store, workspaceKey: prefix,
      bundler: new NodeWalBundler({ store, nodeId: "owner", flushIntervalMs: null }), transport: new InMemoryFollowerTransport(), followerUrls: [] });
    const recover = walStore.recover.bind(walStore);
    walStore.recover = async (epoch, manifestEpoch, seq, cut) => {
      if (beforeRecover && cut === 0) await beforeRecover();
      return recover(epoch, manifestEpoch, seq, cut);
    };
    return new WorkspaceSequencer({ ...base, ownerEpoch, objectStore: store, walStore, outbox: { handlers: [], authorizeAdmin: admin } });
  };
  const first = owner(1);
  await first.commitBatch(send("first", [emit("1")]));
  const next = owner(2, () => first.flushL0ToR2());
  await next.ensureInitialized();
  expect(first.manifestV2?.flushedCommitPosition).toBe(1);
  expect(next.commitPosition).toBe(1);
  expect((await list(next)).map(j => j.id)).toEqual(["1"]);
  await next.commitBatch(send("second", [emit("2")]));
  expect(next.commitPosition).toBe(2);
  await next.flushL0ToR2();
  expect((await list(owner(3))).map(j => j.id).sort()).toEqual(["1", "2"]);
});

test("an interrupted private snapshot and a displaced upload never cover a newer heartbeat", async () => {
  const store = new PausableStore(new MemoryObjectStore());
  const { contexts, handler } = hold();
  const owner = (ownerEpoch: number) => new WorkspaceSequencer({ ...base, ownerEpoch, objectStore: store,
    walStore: new ObjectEpochWalStore(store, "workspaces/ws"), outbox: { handlers: [handler], authorizeAdmin: admin } });
  const seq = owner(1);
  await seq.commitBatch(send("start", [emit("a")]));
  await seq.outboxRunner.wake();
  const put = store.put.bind(store);
  let started = deferred(), resume = deferred();
  store.put = async (key, body, opts) => {
    if (key.includes("/txstate/1/")) throw Error("interrupted upload");
    return put(key, body, opts);
  };
  await expect(seq.flushL0ToR2()).rejects.toThrow("interrupted upload");
  expect(seq.manifestV2?.flushedCommitPosition).toBe(0);
  expect(seq.hasDirtyOrFlushingRows()).toBe(true);
  store.put = async (key, body, opts) => {
    if (key.includes("/txstate/1/")) { started.resolve(); await resume.promise; }
    return put(key, body, opts);
  };
  const flush = seq.flushL0ToR2();
  await started.promise;
  await contexts[0]!.heartbeat();
  resume.resolve();
  await flush;
  expect(seq.hasDirtyOrFlushingRows()).toBe(true);
  started = deferred(); resume = deferred();
  const old = seq.flushL0ToR2();
  await started.promise;
  await contexts[0]!.ack();
  const replacement = owner(2);
  await replacement.ensureInitialized();
  resume.resolve();
  await expect(old).rejects.toThrow();
  expect((await list(owner(3)))[0]?.status).toBe("done");
});

// Frozen read gates from the v3 host (b4b6df3). A new writer must never satisfy either legacy gate.
test("v3 manifest reader rejects the new owner's published root", async () => {
  const store = new MemoryObjectStore();
  const seq = new WorkspaceSequencer({ ...base, ownerEpoch: 1, objectStore: store, walStore: new ObjectEpochWalStore(store, "workspaces/ws") });
  await seq.commitBatch(send("a", [emit("1")]));
  await seq.flushL0ToR2();
  const root = await store.get("workspaces/ws/manifest.json");
  expect(JSON.parse(await root!.text()).formatVersion).toBe(4);
});
test("v3 WAL reader rejects a v4 private envelope before interpreting its empty event list", () => {
  const bytes = encodeWalBatch({ epoch: 1, batchId: "b", batchNum: 1, formatVersion: 4, commitPosition: 1, firstSeq: 0, lastSeq: 0, events: [] });
  const parsed = JSON.parse(new TextDecoder().decode(bytes));
  expect(parsed.v === 1 && !!parsed.batch).toBe(false);
});
