import { expect, test } from "bun:test";
import { PnCounterCrdtCodec } from "@syncbase/client";
import { MemoryObjectStore, ScopedSyncRoom, createSyncbaseWorker, deleteScope, objectStoreAsR2Bucket, scopeStoragePrefix, scopeTombstoneKey, workspaceStoragePrefix } from "../src/index.ts";
import { bunSqlite, del, entry, patch, put } from "./phase3-helpers.ts";
import { acl, common, source } from "./scope-helpers.ts";
import { streamChange, type StreamMutation } from "../src/commit-pipeline.ts";

const id = "01H00000000000000000000000";
const create = put(id, { teamId: "eng", title: "initial" }, ["team:forged"]);
const setup = () => {
  const objectStore = new MemoryObjectStore();
  const room = new ScopedSyncRoom({ ...common, acl, objectStore, scopeKey: source.scopeKey, sql: bunSqlite(),
    streamCoalescing: { fields: ["Issue.title"], flushIntervalMs: 10000 } });
  return { room, objectStore };
};

test("scope ACL replaces historical groups on writes and reads, limited deltas cover only returned events", async () => {
  const { room } = setup();
  const first = await room.commitBatch(entry("p", [create]));
  expect(first.events[0]?.op.syncGroups).toEqual(acl.syncGroups);
  await room.updateScopeAcl({ aclSeq: 2, syncGroups: ["team:b"] });
  expect((await room.commitBatch(entry("denied", [del(id)], ["team:a"]))).rejected).toHaveLength(1);
  const [second, third] = await Promise.all([room.commitBatch(entry("update", [patch(id, { title: "new" })], ["team:b"])),
    room.commitBatch(entry("delete", [del(id)], ["team:b"]))]);
  expect([second.headSeq, third.headSeq]).toEqual([2, 3]);
  const page = await room.readScopeDelta(0, { limit: 1 });
  expect(page).toMatchObject({ hasMore: true, headSeq: 1 });
  expect(page.events[0]?.op.syncGroups).toEqual(["team:b"]);
  expect((await room.readScopeDelta(1)).events.map(e => e.op.syncGroups)).toEqual([["team:b"], ["team:b"]]);
  await room.updateScopeAcl({ aclSeq: 3, syncGroups: [] });
  expect((await room.commitBatch(entry("deny-all", [create]))).rejected).toHaveLength(1);
  room.dispose();
});

test("ACL stamping covers CRDT writes and each primitive of an atomic batch", async () => {
  const { room } = setup();
  const counter = PnCounterCrdtCodec.createDoc();
  const batch = await room.commitBatch(entry("batch", [create, {
    op: "batch", model: "Issue", id, ops: [patch(id, { title: "changed" }, ["forged"]), {
      op: "crdtUpdate", model: "Issue", field: "votes", id, update: counter.increment("alice", 4), syncGroups: ["forged"],
    }],
  }]));
  expect(batch.rejected).toBeEmpty();
  const op = batch.events[1]!.op;
  expect(op.op === "batch" && op.ops.map(o => o.syncGroups)).toEqual([acl.syncGroups, acl.syncGroups]);
  const invalid = await room.commitBatch(entry("mixed", [{ op: "batch", model: "Issue", id,
    ops: [del(id), patch(id, { teamId: "other" })] }]));
  expect(invalid.rejected[0]?.reason).toContain("immutable");
  expect(await room.sequencer.getAuthoritativeRow("Issue", id)).toBeTruthy();
  room.dispose();
});

test("cold scope snapshots, partial and query bypass the owner; external tombstone survives prefix sweep", async () => {
  const { room, objectStore } = setup();
  const other = `${workspaceStoragePrefix("org", "session:eng")}/untouched`;
  await objectStore.put(other, "ok");
  await room.commitBatch(entry("a", [create]));
  await room.flushL0ToR2();
  const worker = createSyncbaseWorker({ ...common, authenticate: async () => ({ workspaceId: "org", userId: "a", syncGroups: acl.syncGroups }),
    authorizeScope: () => ({ allowed: true, cold: true, acl }), getR2: () => objectStoreAsR2Bucket(objectStore), getObjectStore: () => objectStore,
    getScopeRoom: () => { throw new Error("woke room"); }, getSequencer: () => { throw new Error("woke workspace"); },
    upgradeToFanout: async () => new Response() });
  const read = (path: string) => worker.fetch(new Request(`https://app/sync/scopes/session%3Aeng/${path}`, path === "query" ? {
    method: "POST", body: JSON.stringify({ model: "Issue" }), headers: { "content-type": "application/json" } } : {}), undefined);
  for (const path of ["bootstrap", "partial?model=Issue&index=teamId&value=eng", "query"]) {
    const response = await read(path);
    expect(await response.text()).toContain(id);
  }
  const events: string[] = [];
  await deleteScope({ ...source, objectStore, room, gracePeriodMs: 0, searchSink: { emit: async ev => { events.push(ev.kind); } } });
  expect(events).toEqual(["scopeDelete"]);
  expect((await read("bootstrap")).status).toBe(410);
  expect(await objectStore.get(scopeTombstoneKey("org", source.scopeKey))).toBeTruthy();
  expect((await objectStore.list({ prefix: `${scopeStoragePrefix("org", source.scopeKey)}/` })).objects).toBeEmpty();
  expect(await objectStore.get(other)).toBeTruthy();
  await expect(room.commitBatch(entry("late", [create]))).rejects.toThrow("scope_deleted");
});

test("deletion fences a flush paused before manifest publication", async () => {
  const { room, objectStore } = setup();
  await room.commitBatch(entry("seed", [create]));
  const put = objectStore.put.bind(objectStore);
  const started = Promise.withResolvers<void>();
  const resume = Promise.withResolvers<void>();
  objectStore.put = async (key, body, opts) => {
    if (key.startsWith(scopeStoragePrefix("org", source.scopeKey))) {
      started.resolve();
      await resume.promise;
    }
    return put(key, body, opts);
  };
  const flush = room.flushL0ToR2();
  await started.promise;
  const removal = room.destroyScope(0);
  for (let i = 0; i < 20 && !await room.isDeleted(); i++) await Promise.resolve();
  expect(await room.isDeleted()).toBeTrue();
  resume.resolve();
  await expect(flush).rejects.toThrow("scope_deleted");
  expect((await removal).finalSeq).toBe(1);
  await room.finishDeletion();
  expect((await objectStore.list({ prefix: scopeStoragePrefix("org", source.scopeKey) })).objects).toBeEmpty();
});

test("read-only rejections carry no cursor, and ACL changes close denied sockets", async () => {
  const { room } = setup();
  await room.commitBatch(entry("seed", [create]));
  let att: unknown, code: number | undefined;
  const messages: string[] = [];
  const ws = { send: (msg: unknown) => { messages.push(String(msg)); }, close(n?: number) { code = n; },
    serializeAttachment(a: unknown) { att = a; }, deserializeAttachment: () => att };
  await room.acceptClient(ws, { clientId: "reader", readOnly: true, userId: "u", syncGroups: acl.syncGroups, subscriptions: [] });
  await room.onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations: entry("attempt", [del(id)]).mutations }));
  const reply = JSON.parse(messages.at(-1)!).batch;
  expect(reply.headSeq).toBe(0);
  expect(reply.partitionSeqs).toBeUndefined();
  expect(reply.rejected).toHaveLength(1);
  await room.updateScopeAcl({ aclSeq: 2, syncGroups: [] });
  expect(code).toBe(4403);
  expect(JSON.parse(messages.at(-1)!).type).toBe("scope_revoked");
  room.dispose();
});

test("switching writers on one field closes each burst in admission order", async () => {
  const { room } = setup();
  await room.commitBatch(entry("start", [create]));
  const results = await Promise.all(["A1", "B1", "A2"].map(title => room.submitMutations({
    ...entry(title, [patch(id, { title })]), userId: title[0]!,
  })).concat(room.submitMutations(entry("end", [patch(id, { votes: 1 })]))));
  expect(results.slice(0, 3).map(r => r.events[0]?.fieldStreamFence?.title?.streamId)).toEqual([2, 4, 6]);
  expect(await room.sequencer.getAuthoritativeRow("Issue", id)).toMatchObject({ fields: { title: { value: "A2" } },
    fieldStreamFence: { title: { streamId: 6, state: "closed" } } });
  room.dispose();
});

test("a superseded finalization cannot replace text or retire the newer preview", async () => {
  const { room } = setup();
  await room.commitBatch(entry("start", [create]));
  const change = (tag: string, streamId?: number) => {
    const write = entry(tag, [patch(id, { title: tag })]);
    (write.mutations[0] as StreamMutation)[streamChange] = { fields: ["title"], streamId,
      preview: streamId === undefined ? () => {} : undefined };
    return room.commitBatch(write);
  };
  await change("first");
  await change("second");
  const stale = await change("stale", 2);
  expect(stale.rejected[0]?.reason).toBe("superseded stream");
  expect(await room.sequencer.getAuthoritativeRow("Issue", id)).toMatchObject({ fields: { title: { value: "initial" } },
    fieldStreamFence: { title: { streamId: 3, state: "open" } } });
  room.dispose();
});

test("stream splitting preserves the original mutation budget", async () => {
  const room = new ScopedSyncRoom({ ...common, acl, objectStore: new MemoryObjectStore(), scopeKey: source.scopeKey,
    sql: bunSqlite(), maxMutationsPerBatch: 1, streamCoalescing: { fields: ["Issue.title"] } });
  const result = await room.submitMutations(entry("limit", [create, create]));
  expect(result.rejected).toEqual([{ clientEventId: "limit-1", reason: "batch limit exceeded (max 1)" }]);
  expect(result.events).toHaveLength(1);
  const rejected: string[] = [];
  let att: unknown;
  const ws = { send(message: unknown) {
    for (const r of JSON.parse(String(message)).batch?.rejected ?? []) rejected.push(r.clientEventId);
  }, close() {}, serializeAttachment(a: unknown) { att = a; }, deserializeAttachment: () => att };
  await room.acceptClient(ws, { clientId: "writer", userId: "alice", syncGroups: acl.syncGroups, subscriptions: [] });
  await room.onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations: entry("ws", [create, create]).mutations }));
  await room.fanout.flushStreamBuffers();
  expect(rejected).toEqual(["ws-1"]);
  expect(room.sequencer.durableSeq).toBe(2);
  room.dispose();
});

test("stream relays immediately; a scalar barrier flushes one FIFO event with every id", async () => {
  const { room } = setup();
  const messages: string[] = [];
  let att: unknown;
  const ws = { send: (msg: unknown) => { messages.push(String(msg)); }, close() {},
    serializeAttachment(a: unknown) { att = a; }, deserializeAttachment: () => att };
  await room.acceptClient(ws, { clientId: "observer", userId: "b", syncGroups: acl.syncGroups, subscriptions: [] });
  await room.onWebSocketMessage(ws, JSON.stringify({ type: "hello", capabilities: ["stream_v2"], subscriptions: [], lastSeq: 0 }));
  const burst = Array.from({ length: 50 }, (_, i) => patch(id, { title: String(i) }));
  const batch = await room.submitMutations(entry("burst", [create, ...burst, patch(id, { votes: 1 })]));
  expect(messages.filter(m => m.includes("streamRelay"))).toHaveLength(50);
  expect(batch.events.map(e => e.seq)).toEqual([1, 3, 4]);
  expect(batch.events[1]?.fieldStreamFence).toEqual({ title: { streamId: 2, state: "closed" } });
  expect(batch.events[1]?.op).toMatchObject({ fields: { title: "49" } });
  expect(new Set(batch.events[1]?.coalescedClientEventIds).size).toBe(50);
  // A retry of an earlier token gets an ack, never a preview over the newer confirmed text.
  const retry = entry("burst", [create, burst[0]!]);
  retry.mutations.shift();
  for (const cold of [false, true]) {
    if (cold) await room.flushL0ToR2();
    const row = await room.sequencer.getAuthoritativeRow("Issue", id);
    expect(row?.fieldStreamFence).toEqual({ title: { streamId: 2, state: "closed" } });
    expect(await room.submitMutations(retry)).toMatchObject({ events: [], ackedClientEventIds: ["burst-1"] });
    expect(messages.filter(m => m.includes("streamRelay"))).toHaveLength(50);
  }
  room.dispose();
});

test("peers only see approved, rewritten stream values and a refused finalization retires the preview", async () => {
  const previews: string[] = [];
  const room = new ScopedSyncRoom({ ...common, acl, objectStore: new MemoryObjectStore(), scopeKey: source.scopeKey, sql: bunSqlite(),
    streamCoalescing: { fields: ["Issue.title", "Issue.secret"], flushIntervalMs: 10000 },
    policies: { Issue: { serverOnlyFields: ["secret"] } },
    async beforeWrite({ op }) {
      if (op.op !== "patch" || typeof op.fields.title !== "string") return { ok: true };
      if (op.fields.title === "blocked" || previews.includes("safe:expire")) return { ok: false, reason: "denied" };
      return { ok: true, op: { ...op, fields: { ...op.fields, title: `safe:${op.fields.title}` } } };
    },
  });
  let att: unknown;
  const peer = { send(raw: unknown) {
    const msg = JSON.parse(String(raw));
    if (msg.type === "streamRelay") previews.push(msg.frame.value);
  }, close() {}, serializeAttachment(a: unknown) { att = a; }, deserializeAttachment: () => att };
  await room.acceptClient(peer, { clientId: "observer", userId: "b", syncGroups: acl.syncGroups, subscriptions: [] });
  await room.onWebSocketMessage(peer, JSON.stringify({ type: "hello", capabilities: ["stream_v2"], subscriptions: [], lastSeq: 0 }));
  const result = await room.submitMutations(entry("stream", [create, patch(id, { secret: "private" }),
    patch(id, { title: "first" }), patch(id, { title: "blocked" }), patch(id, { title: "last" }), patch(id, { votes: 1 }),
    patch(id, { title: "expire" }), patch(id, { votes: 2 })]));
  expect(result.rejected.map(r => r.clientEventId)).toEqual(["stream-1", "stream-3", "stream-6"]);
  expect(previews).toEqual(["safe:first", "safe:last", "safe:expire"]);
  const row = await room.sequencer.getAuthoritativeRow("Issue", id);
  expect(row?.fields.title?.value).toBe("safe:last");
  expect(row?.fieldStreamFence).toEqual({ title: { streamId: 5, state: "closed" } });
  room.dispose();
});

test("scope projection and consolidation share the earliest DO alarm", async () => {
  const alarms: number[] = [];
  const room = new ScopedSyncRoom({ ...common, acl, scopeKey: source.scopeKey, objectStore: new MemoryObjectStore(),
    ctx: { storage: { sql: bunSqlite(), async getAlarm() { return alarms.at(-1) ?? null; }, async setAlarm(at) { alarms.push(at); } } },
    flushMode: "alarm", flushThresholdEvents: 1, alarmFlushDelayMs: 100,
    searchProjection: { projectionDebounceMs: 60000, projector: () => ({ upserts: [], deletes: [] }), sink: { async emit() {} } },
  });
  await room.commitBatch(entry("seed", [create]));
  expect(alarms).toHaveLength(1);
  expect(alarms[0]!).toBeLessThanOrEqual(Date.now() + 100);
  await room.onAlarm();
  expect(room.sequencer.manifest.flushedSeq).toBe(1);
  room.dispose();
});
