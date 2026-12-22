import { expect, setSystemTime, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { defineServerCommand, MemoryObjectStore, WorkspaceSequencer, ObjectEpochWalStore, type OutboxContext } from "@syncbase/runtime";
import { acl, scoped } from "../../runtime/test/scope-helpers.ts";
import { entry, failAdoption, put, schema } from "../../runtime/test/phase3-helpers.ts";
import { deferred, PausableStore } from "../../runtime/test/wal-test-helpers.ts";
import { createStandaloneSyncbaseServer } from "../src/index.ts";
import { WorkMarker } from "../src/work-marker.ts";
import { startCluster, until } from "./cluster-suite.ts";

const serverCommands = [defineServerCommand<number>({ name: "start", model: "Issue", execute: ({ id, payload }) => ({
  mutations: [], outbox: [{ id, topic: "job", payload: {}, deliverAt: payload }],
}) })];
const start = (id: string, payload: number) => entry(id, [{ op: "command", name: "start", model: "Issue", id, payload }]);
const tomorrow = Date.now() + 86400000;

test("a paused flush cannot roll back the SQLite head after failed adoption", async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "sb-adoption-"));
  const done = deferred(), uploading = deferred(), release = deferred();
  const objectStore = new MemoryObjectStore();
  const open = () => createStandaloneSyncbaseServer({ workspaceId: "org", schema, dataDir, objectStore, authenticate: () => null,
    serverCommands: [{ name: "start", model: "Issue", execute: () => ({ mutations: [put("a", { title: "saved" }, [])],
      outbox: [{ id: "job", topic: "job", payload: {} }] }) }],
    outbox: { handlers: [{ topic: "job", async run(_, ctx) { await ctx.ack(); done.resolve(); } }] } });
  let server = await open();
  try {
    const owner = server.sequencer;
    await owner.commitBatch(entry("one", [put("seed", { title: "one" }, [])]));
    const upload = objectStore.put.bind(objectStore);
    objectStore.put = async (...args) => {
      uploading.resolve();
      await release.promise;
      return upload(...args);
    };
    const flushing = owner.flushL0ToR2().catch(error => error as Error);
    await uploading.promise;
    const failure = failAdoption(() => owner.commitBatch(start("a", 0))).catch(error => error as Error);
    await until(() => owner.walBroken, "failed adoption");
    release.resolve();
    expect(await flushing).toBeInstanceOf(Error);
    expect(await failure).toMatchObject({ message: expect.stringContaining("adoption failed") });
    await done.promise;
    expect(server.sequencer).not.toBe(owner);
    expect(server.sequencer.durableSeq).toBe(2);
    expect((await server.sequencer.readDelta(1, [])).events.map(e => e.seq)).toEqual([2]);
    expect((await server.sequencer.commitBatch(entry("three", [put("b", {}, [])]))).headSeq).toBe(3);
    server.close();
    // Simulate a stale manifest left by an earlier release.
    const db = new Database(join(dataDir, "sequencer.sqlite"));
    try { db.run("UPDATE sb_manifest SET json = json_set(json, '$.headSeq', 1)"); } finally { db.close(); }
    server = await open();
    expect(server.sequencer.durableSeq).toBe(3);
    expect((await server.sequencer.commitBatch(entry("four", [put("c", {}, [])]))).headSeq).toBe(4);
  } finally { release.resolve(); server.close(); rmSync(dataDir, { recursive: true, force: true }); }
});

for (const outbox of ["empty", "absent"]) test(`standalone resumes a pending scope sweep when the outbox is ${outbox}`, async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "sb-sweep-"));
  const objectStore = new MemoryObjectStore();
  const open = () => createStandaloneSyncbaseServer({ workspaceId: "org", schema: scoped, dataDir, objectStore, authenticate: () => null });
  let server = await open();
  try {
    const room = server.scopeRoom("session:eng", acl);
    await room.commitBatch(entry("a", [put("a", { teamId: "eng" }, [])]));
    const segment = await room.flushL0ToR2();
    const key = (await objectStore.list({ prefix: "" })).objects.find(o => o.key.includes(segment!.id))!.key;
    // Keep the sweep pending through shutdown, then reopen past its deadline.
    setSystemTime(new Date(Date.now() - 60_000));
    try {
      await room.destroyScope(30_000);
      await room.finishDeletion();
      server.close();
    } finally { setSystemTime(); }
    if (outbox === "absent") {
      const hash = new Bun.CryptoHasher("sha256").update("scope:session:eng").digest("hex");
      const db = new Database(join(dataDir, `${hash}.sqlite`));
      try { db.run("DROP TABLE sb_outbox"); } finally { db.close(); }
    }
    expect(await objectStore.get(key)).not.toBeNull();
    server = await open();
    await until(async () => !await objectStore.get(key), "startup sweep");
  } finally { server.close(); rmSync(dataDir, { recursive: true, force: true }); }
});

test("standalone boots a hashed room and schedules its still-live lease without a client", async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "sb-standalone-"));
  const running = deferred(), recovered = deferred<string>();
  let leaseEnds = 0;
  const open = () => createStandaloneSyncbaseServer({ workspaceId: "org", dataDir, port: 0, schema: scoped, serverCommands,
    authenticate: () => null, outbox: { handlers: [{ topic: "job", leaseMs: 80, async run(job, ctx) {
      if (!job.restarts) { leaseEnds = job.leaseExpiresAt; running.resolve(); await new Promise(() => {}); }
      await ctx.ack();
      recovered.resolve(ctx.scopeKey!);
    } }] } });
  let server = await open();
  try {
    await server.scopeRoom("session:one:two", acl).commitBatch(start("start", 0));
    await running.promise;
    server.close();
    server = await open();
    expect(Date.now()).toBeLessThan(leaseEnds);
    expect(await recovered.promise).toBe("session:one:two");
    expect(Date.now()).toBeGreaterThanOrEqual(leaseEnds);
  } finally { server.close(); rmSync(dataDir, { recursive: true, force: true }); }
});

const prefix = "workspaces/org", key = `_sb_work/${prefix}`;
for (const failure of ["before marker", "after marker", "after WAL"]) test(`admission interruption ${failure} never strands an earlier wake`, async () => {
  const memory = new MemoryObjectStore();
  const store = new PausableStore(memory);
  const marker = new WorkMarker(store, prefix, { workspaceId: "org", epoch: 1 }, () => {});
  const open = (epoch: number) => new WorkspaceSequencer({ workspaceId: "org", schema, objectStore: store, serverCommands,
    ownerEpoch: epoch, walStore: new ObjectEpochWalStore(store, prefix), outbox: { handlers: [], authorizeAdmin: () => true },
    outboxHost: { changed() {}, admit: marker.admit, beforeAppend: marker.beforeAppend } });
  const seq = open(1);
  await seq.ensureInitialized();
  await marker.open(seq);
  await seq.commitBatch(start("later", tomorrow));
  const read = async () => JSON.parse(await (await memory.get(key))!.text());
  expect((await read()).nextWakeAt).toBe(tomorrow);
  const put = store.put.bind(store);
  store.put = async (path, data, opts) => {
    if (path === key && failure === "before marker") throw Error("crash");
    const result = await put(path, data, opts);
    if (path === key && failure === "after marker") throw Error("crash");
    if (path.includes("/wal/") && failure === "after WAL") throw Error("crash");
    return result;
  };
  await expect(seq.commitBatch(start("now", 0))).rejects.toThrow();
  if (failure === "after WAL") await expect(marker.refresh()).rejects.toThrow();
  marker.stop();
  store.put = put;
  const jobs = (await open(2).outboxRunner.listOutbox()).jobs;
  expect(jobs.map(j => j.id)).toEqual(failure === "after WAL" ? ["later", "now"] : ["later"]);
  expect((await read()).nextWakeAt).toBe(failure === "before marker" ? tomorrow : 0);
});

test("a marker outage after a durable commit neither fails the commit nor hides its work", async () => {
  const store = new PausableStore(new MemoryObjectStore());
  const marker = new WorkMarker(store, prefix, { workspaceId: "org", epoch: 1 }, () => {});
  const seq = new WorkspaceSequencer({ workspaceId: "org", schema, objectStore: store, serverCommands,
    ownerEpoch: 1, walStore: new ObjectEpochWalStore(store, prefix), outbox: { handlers: [{ topic: "job", async run() { return { kind: "ack" }; } }] },
    outboxHost: { manualStart: true, changed() {}, admit: marker.admit, beforeAppend: marker.beforeAppend } });
  await seq.ensureInitialized();
  await marker.open(seq);
  await seq.commitBatch(start("later", tomorrow));
  await seq.commitBatch(start("now", 0));
  const put = store.put.bind(store);
  store.put = async (path, ...rest) => { if (path === key) throw Error("outage"); return put(path, ...rest); };
  await seq.outboxRunner.wake();
  await until(() => !seq.outboxRunner.hasActiveOrDueWork(), "the ack");
  const read = async () => {
    const obj = await store.get(key);
    return obj && obj !== "not-modified" && JSON.parse(await obj.text()).nextWakeAt;
  };
  expect(await read()).toBeLessThan(Date.now() + 60_001);
  store.put = put;
  await marker.refresh();
  expect(await read()).toBe(tomorrow);
});

test("standalone drain settles every room, and one unreadable scope database cannot stop startup", async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "sb-corrupt-")), reports: unknown[] = [];
  const running = deferred(), scope = (key: string) => join(dataDir, `${new Bun.CryptoHasher("sha256").update(`scope:${key}`).digest("hex")}.sqlite`);
  let recovered = 0;
  const open = () => createStandaloneSyncbaseServer({ workspaceId: "org", dataDir, port: 0, schema: scoped, serverCommands, authenticate: () => null,
    outbox: { onReport: err => reports.push(err), handlers: [{ topic: "job", async run() {
      if (!recovered++) { running.resolve(); await new Promise(() => {}); }
      return { kind: "ack" };
    } }] } });
  let server = await open();
  try {
    await server.scopeRoom("session:good", acl).commitBatch(start("start", 0));
    await running.promise;
    server.sequencer.outboxRunner.drain = async () => { throw new Error("disk full"); };
    await expect(server.drain()).rejects.toThrow("disk full");
    server.close();
    writeFileSync(scope("session:bad"), "not a database");
    server = await open();
    await until(() => recovered === 2, "the healthy scope's job");
    expect(reports.map(String)).toEqual([expect.stringContaining("could not resume scope database")]);
  } finally { server.close(); rmSync(dataDir, { recursive: true, force: true }); }
});

test("idle refresh cannot overtake admission, conditional GC and a displaced owner cannot erase new work", async () => {
  const store = new MemoryObjectStore();
  let lost = false;
  const marker = new WorkMarker(store, prefix, { workspaceId: "org", epoch: 1 }, () => { lost = true; });
  const seq = new WorkspaceSequencer({ workspaceId: "org", schema, objectStore: store });
  await marker.open(seq);
  await marker.beforeAppend(tomorrow);
  await marker.admit(async () => {
    await marker.beforeAppend(1);
    await marker.refresh();
    expect(JSON.parse(await (await store.get(key))!.text()).nextWakeAt).toBe(1);
  });
  const idle = (await store.get(key))!;
  expect(JSON.parse(await idle.text()).idle).toBe(true);
  const replacement = new WorkMarker(store, prefix, { workspaceId: "org", epoch: 2 }, () => {});
  await replacement.open(seq);
  await replacement.beforeAppend(10);
  expect(await store.deleteIfMatch(key, idle.etag)).toBe(false);
  await expect(marker.beforeAppend(0)).rejects.toThrow();
  expect(lost).toBe(true);
  expect(JSON.parse(await (await store.get(key))!.text())).toMatchObject({ epoch: 2, nextWakeAt: 10 });
});

test("cluster recovers due work past a bad marker and spares a running handler on idle eviction", async () => {
  const running = deferred<OutboxContext>(), errors: unknown[] = [];
  const cluster = await startCluster("follower", { schema: scoped, serverCommands, autoCompaction: false,
    outbox: { handlers: [{ topic: "job", async run(_, ctx) { running.resolve(ctx); await new Promise(() => {}); } }], onReport: e => errors.push(e) } });
  try {
    const scopeKey = "session:eng";
    const first = cluster.replicas[0]!;
    await first.updateScopeAcl("org", scopeKey, acl);
    const owner = cluster.replicas.find(r => r.scopeRoom("org", scopeKey))!;
    const room = owner.scopeRoom("org", scopeKey)!;
    await room.commitBatch(start("later", tomorrow));
    expect(await owner.evictIdle({ idleMs: 0 })).toContain("org");
    await first.updateScopeAcl("org", scopeKey, acl);
    const active = cluster.replicas.find(r => r.scopeRoom("org", scopeKey))!;
    await active.scopeRoom("org", scopeKey)!.commitBatch(start("now", 0));
    const ctx = await running.promise;
    expect(await active.evictIdle({ idleMs: 0 })).toBeEmpty();
    await cluster.store.put("_sb_work/!bad", "{");
    await cluster.gracefulStop(active);
    const next = cluster.live()[0]!;
    await next.reconcileWork();
    expect(errors.length).toBeGreaterThan(0);
    expect(next.scopeRoom("org", scopeKey)).toBeDefined();
    expect(ctx.signal.aborted).toBe(true);
  } finally { await cluster.close(); }
});
