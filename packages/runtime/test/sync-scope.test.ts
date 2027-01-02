import { expect, test } from "bun:test";
import { type DeclarativeMigration, PnCounterCrdtCodec, type RowKey, type RowState, SYNCBASE_BINARY_MIME, SYNCBASE_BINARY_STREAM_ACCEPT, type SchemaDescriptor, type SchemaMigration, decodeWire, defineMigration } from "@syncbase/client";
import { EdgeSegmentReader, MemoryObjectStore, SyncScope, createSyncbaseWorker, deleteScope, objectStoreAsR2Bucket, scopeStoragePrefix, scopeTombstoneKey, workspaceStoragePrefix } from "../src/index.ts";
import { DoSqliteScopeStateStore, type ScopeMeta } from "../src/scope-state.ts";
import { bunSqlite, del, entry, patch, put } from "./phase3-helpers.ts";
import { acl, common, source } from "./scope-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const id = rid("01H00000000000000000000000");
const create = put(id, { teamId: "eng", title: "initial" }, ["team:forged"]);
const setup = () => {
  const objectStore = new MemoryObjectStore();
  const scope = new SyncScope({ ...common, acl, objectStore, scopeKey: source.scopeKey, sql: bunSqlite() });
  return { scope, objectStore };
};

test("scope ACL replaces historical groups on writes and reads, limited deltas cover only returned events", async () => {
  const { scope } = setup();
  const first = await scope.commitBatch(entry("p", [create]));
  expect(first.events[0]?.op.syncGroups).toEqual(acl.syncGroups);
  await scope.updateScopeAcl({ aclSeq: 2, syncGroups: ["team:b"] });
  expect((await scope.commitBatch(entry("denied", [del(id)], ["team:a"]))).rejected).toHaveLength(1);
  const [second, third] = await Promise.all([scope.commitBatch(entry("update", [patch(id, { title: "new" })], ["team:b"])),
    scope.commitBatch(entry("delete", [del(id)], ["team:b"]))]);
  expect([second.headSeq, third.headSeq]).toEqual([2, 3]);
  const page = await scope.readScopeDelta(0, { limit: 1 });
  expect(page).toMatchObject({ hasMore: true, headSeq: 1 });
  expect(page.events[0]?.op.syncGroups).toEqual(["team:b"]);
  expect((await scope.readScopeDelta(1)).events.map(e => e.op.syncGroups)).toEqual([["team:b"], ["team:b"]]);
  await scope.updateScopeAcl({ aclSeq: 3, syncGroups: [] });
  expect((await scope.commitBatch(entry("deny-all", [create]))).rejected).toHaveLength(1);
  scope.dispose();
});

test("ACL stamping covers CRDT writes and each primitive of an atomic batch", async () => {
  const { scope } = setup();
  const counter = PnCounterCrdtCodec.createDoc();
  const batch = await scope.commitBatch(entry("batch", [create, {
    op: "batch", model: "Issue", id, ops: [patch(id, { title: "changed" }, ["forged"]), {
      op: "crdtUpdate", model: "Issue", field: "counter", id, update: counter.increment("alice", 4), syncGroups: ["forged"],
    }],
  }]));
  expect(batch.rejected).toBeEmpty();
  const op = batch.events[1]!.op;
  expect(op.op === "batch" && op.ops.map(o => o.syncGroups)).toEqual([acl.syncGroups, acl.syncGroups]);
  const invalid = await scope.commitBatch(entry("mixed", [{ op: "batch", model: "Issue", id,
    ops: [del(id), patch(id, { teamId: "other" })] }]));
  expect(invalid.rejected[0]?.reason).toContain("immutable");
  expect(await scope.sequencer.getAuthoritativeRow("Issue", id)).toBeTruthy();
  scope.dispose();
});

test.each([true, false])("every narrowed read must pass the scope ACL (cold: %s)", async cold => {
  const { scope, objectStore } = setup();
  await scope.commitBatch(entry("a", [create]));
  await scope.flushL0ToR2();
  const worker = createSyncbaseWorker({ ...common, authenticate: async () => ({ workspaceId: "org", userId: "u", syncGroups: ["team:a", "team:b"] }),
    authorizeScope: () => ({ allowed: true, cold, acl }), getR2: () => objectStoreAsR2Bucket(objectStore), getObjectStore: () => objectStore,
    getScope: () => scope, getSequencer: () => { throw Error("workspace"); }, upgradeToFanout: async () => new Response() });
  const read = (path: string, body?: unknown) => worker.fetch(new Request(`https://app/sync/scopes/session%3Aeng/${path}`, body ? {
    method: "POST", body: JSON.stringify(body), headers: { "content-type": "application/json" } } : {}), undefined);
  const item = { model: "Issue", indexName: "teamId", keyValue: "eng", syncGroups: ["team:a"] };
  expect((await read("partial?model=Issue&index=teamId&value=eng&syncGroups=team:b")).status).toBe(403);
  expect(await (await read("partial-batch", { requests: [item] })).text()).toContain(id);
  for (const syncGroups of [["team:b"], []]) {
    expect((await read("partial-batch", { requests: [item, { ...item, syncGroups }] })).status).toBe(403);
    for (const path of ["query", "aggregate", "explain"]) {
      expect((await read(path, { spec: { model: "Issue" }, syncGroups })).status).toBe(403);
    }
  }
  scope.dispose();
});

test.each([true, false])("a scope opens without the rows of a model that loads in parts, only for a client that asks (cold: %s)", async cold => {
  const issue = common.schema.models.Issue!;
  const schema: SchemaDescriptor = { models: { ...common.schema.models,
    Issue: { ...issue, scope: { ...issue.scope!, load: "partial" } }, Label: { ...issue, name: "Label" } } };
  const objectStore = new MemoryObjectStore();
  const scope = new SyncScope({ ...common, schema, acl, objectStore, scopeKey: source.scopeKey, sql: bunSqlite() });
  const issues = Array.from({ length: 30 }, (_, i) => put(rid(`part-${i}`), { teamId: "eng", title: `t${i}` }, acl.syncGroups));
  const label = { ...put(rid("label"), { teamId: "eng", title: "label" }, acl.syncGroups), model: "Label" };
  await scope.commitBatch(entry("a", [label, ...issues.slice(0, 20)]));
  await scope.flushL0ToR2();
  // The newest are only in the log of a scope that runs.
  if (!cold) await scope.commitBatch(entry("b", issues.slice(20)));
  const count = cold ? 20 : 30;
  const worker = createSyncbaseWorker({ ...common, schema, authenticate: async () => ({ workspaceId: "org", userId: "u", syncGroups: acl.syncGroups }),
    authorizeScope: () => ({ allowed: true, cold, acl }), getR2: () => objectStoreAsR2Bucket(objectStore), getObjectStore: () => objectStore,
    getScope: () => scope, getSequencer: () => { throw Error("workspace"); }, upgradeToFanout: async () => new Response() });
  const boot = async (query = "") => (await worker.fetch(new Request(`https://app/sync/scopes/session%3Aeng/bootstrap${query}`), undefined)).json() as Promise<any>;
  const all = await boot(), parts = await boot("?partial=1");
  expect(all.rows).toHaveLength(count + 1);
  expect(parts.rows.map((r: any) => [r.key.model, r.row.syncGroups])).toEqual([["Label", acl.syncGroups]]);
  // From the same place in the log, so no change is missed between it and the pages.
  expect([parts.headSeq, parts.dataIds, parts.partitionSeqs]).toEqual([all.headSeq, all.dataIds, all.partitionSeqs]);
  const page = await (await worker.fetch(new Request("https://app/sync/scopes/session%3Aeng/query", { method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ spec: { model: "Issue", limit: 5 } }) }), undefined)).json() as any;
  expect(page.hits).toHaveLength(5);
  expect(page).toMatchObject({ hasNext: true, headSeq: all.headSeq });
  scope.dispose();
});

test.each([true, false])("a scope's bootstrap is streamed, with the rows of one read at once (cold: %s)", async cold => {
  const { scope, objectStore } = setup();
  const ids = Array.from({ length: 300 }, (_, i) => rid(`stream-${i}`));
  const write = async (name: string, ops: ReturnType<typeof put>[]) => { expect((await scope.commitBatch(entry(name, ops))).rejected).toBeEmpty(); };
  const text = (i: number) => `${i} “…” `.repeat(200);
  for (let from = 0; from < 300; from += 100) { await write(`p${from}`, ids.slice(from, from + 100).map((id, i) => put(id, { teamId: "eng", title: text(from + i) }, acl.syncGroups))); await scope.flushL0ToR2(); }
  await scope.compactLeveled();
  // Newer versions and deletions, in files over it and in the log.
  await write("newer", ids.slice(50, 90).map((id) => patch(id, { title: "newer" }))); await scope.flushL0ToR2();
  await write("gone", ids.slice(80, 120).map((id) => del(id))); await scope.flushL0ToR2();
  if (!cold) { await write("hot", ids.slice(0, 10).map((id) => patch(id, { title: "hot" }))); await write("hot-gone", [del(ids[299]!)]); }
  const reads: Array<{ key: string; whole: boolean }> = [], r2 = objectStoreAsR2Bucket(objectStore);
  const worker = createSyncbaseWorker({ ...common, authenticate: async () => ({ workspaceId: "org", userId: "u", syncGroups: acl.syncGroups }),
    authorizeScope: () => ({ allowed: true, cold, acl }), getR2: () => ({ ...r2, put: r2.put.bind(r2), delete: r2.delete.bind(r2), get: (key, options) => { if (key.endsWith(".sbseg")) reads.push({ key, whole: !options?.range }); return r2.get(key, options); } }),
    getObjectStore: () => objectStore, getScope: () => scope, getSequencer: () => { throw Error("workspace"); }, upgradeToFanout: async () => new Response() });
  const boot = async (accept: string) => {
    const res = await worker.fetch(new Request("https://app/sync/scopes/session%3Aeng/bootstrap", { headers: { accept } }), undefined);
    const { rows, ...rest } = (accept.startsWith(SYNCBASE_BINARY_MIME) ? decodeWire(new Uint8Array(await res.arrayBuffer())) : await res.json()) as any;
    return { rest, rows: Object.fromEntries(rows.map((r: any) => [`${r.key.model} ${r.key.id}`, r.row])), count: rows.length };
  };
  const streamed = await boot("application/json"), binary = await boot(`${SYNCBASE_BINARY_STREAM_ACCEPT}, application/json`);
  expect(reads.length).toBeGreaterThan(0);
  expect(reads.filter((r) => r.whole)).toBeEmpty();
  // A client of before reads no stream in SBW1, so it gets all of it at once.
  const atOnce = await boot(SYNCBASE_BINARY_MIME);
  expect(reads.some((r) => r.whole)).toBe(true);
  expect(streamed.count).toBe(cold ? 260 : 259);
  expect(streamed).toEqual(JSON.parse(JSON.stringify(atOnce)));
  expect(binary).toEqual(atOnce);
  // One that stops early leaves nothing open.
  const res = await worker.fetch(new Request("https://app/sync/scopes/session%3Aeng/bootstrap"), undefined), reader = res.body!.getReader();
  await reader.read(); await reader.cancel();
  scope.dispose();
});

test("a scope's bootstrap is streamed while its files wait for a migration, unless that may change row IDs", async () => {
  const issue = common.schema.models.Issue!;
  const older = { ...common, schema: { models: { ...common.schema.models, ...Object.fromEntries(["Card", "Note", "Task"].map((name) => [name, { ...issue, name }])) } } };
  const objectStore = new MemoryObjectStore(), sql = bunSqlite();
  const first = new SyncScope({ ...older, acl, objectStore, scopeKey: source.scopeKey, sql });
  const ids = Array.from({ length: 240 }, (_, i) => rid(`move-${i}`)), models = ["Card", "Issue", "Note", "Task"];
  const write = async (scope: SyncScope, name: string, ops: ReturnType<typeof put>[]) => { expect((await scope.commitBatch(entry(name, ops))).rejected).toBeEmpty(); await scope.flushL0ToR2(); };
  const row = (i: number, title: string) => ({ ...put(ids[i]!, { teamId: "eng", title: `${title} `.repeat(300) }, acl.syncGroups), model: models[i % 4]! });
  const some = (from: number, to: number, title: string) => Array.from({ length: to - from }, (_, i) => row(from + i, title));
  await write(first, "a", some(0, 120, "first")); await first.compactLeveled();
  await write(first, "b", some(100, 240, "second"));
  // A task and a card with one ID become one row.
  await write(first, "c", [{ ...row(0, "card as task"), model: "Task" }, ...some(8, 20, "gone").map((op) => ({ ...del(op.id), model: op.model }))]);
  first.dispose();
  const reader = (schemaVersion: number, migrations: Array<DeclarativeMigration | SchemaMigration>) => {
    const r2 = objectStoreAsR2Bucket(objectStore), reads: boolean[] = [];
    const counted = { ...r2, put: r2.put.bind(r2), delete: r2.delete.bind(r2), get: ((key, options) => { if (key.endsWith(".sbseg")) reads.push(!!options?.range); return r2.get(key, options); }) as typeof r2.get };
    return { reads, edge: new EdgeSegmentReader(counted, common.segmentCodec, { schemaVersion, migrations, storagePrefix: scopeStoragePrefix("org", source.scopeKey) }) };
  };
  const steps: DeclarativeMigration["steps"] = [{ kind: "renameModel", from: "Task", to: "Aim" }, { kind: "renameModel", from: "Card", to: "Aim" }, { kind: "dropModel", model: "Note" }, { kind: "renameField", model: "Aim", from: "title", to: "name" }];
  const hand = (version: number, keepsKeys?: boolean) => defineMigration({ fromVersion: version, toVersion: version + 1, model: "Issue", keepsKeys, up: (r) => ({ ...r, fields: { ...r.fields, votes: { seq: 1, kind: "scalar", value: 7 } } }) });
  const hot = [{ key: { model: "Aim", id: ids[3]! }, row: { fields: { name: { seq: 900, kind: "scalar" as const, value: "hot" } }, deletedAt: null, recreatedSeq: 0, syncGroupsSeq: 0, syncGroups: [], updatedSeq: 900 } }];
  const check = async (version: number, migrations: Array<DeclarativeMigration | SchemaMigration>) => {
    const { edge, reads } = reader(version, migrations);
    const stream = (await edge.streamScopeBootstrap("org", hot, acl.syncGroups))!, rows: Array<{ key: RowKey; row: RowState }> = [];
    for await (const batch of stream.rows) rows.push(...batch);
    expect(reads.every((ranged) => ranged)).toBe(true);
    const atOnce = await edge.readScopeBootstrap("org", hot, acl.syncGroups);
    const sorted = (all: typeof rows) => [...all].sort((a, b) => (`${a.key.model} ${a.key.id}` < `${b.key.model} ${b.key.id}` ? -1 : 1));
    // In key order, which the merge depends on.
    expect(rows).toEqual(sorted(atOnce.rows));
    expect([stream.headSeq, stream.schemaVersion]).toEqual([atOnce.headSeq, version]);
    return rows;
  };
  const rows = await check(3, [{ fromVersion: 1, toVersion: 2, steps }, hand(2, true)]);
  expect(new Set(rows.map((r) => r.key.model))).toEqual(new Set(["Aim", "Issue"]));
  expect(rows.find((r) => r.key.id === ids[0])!.row.fields.name).toMatchObject({ value: "card as task ".repeat(300) });
  expect(rows.filter((r) => r.key.model === "Issue").every((r) => r.row.fields.votes?.value === 7)).toBe(true);
  // Without `keepsKeys` only reading everything tells where its rows go.
  expect(await reader(3, [{ fromVersion: 1, toVersion: 2, steps }, hand(2)]).edge.streamScopeBootstrap("org", hot, acl.syncGroups)).toBeNull();

  // The scope itself finds the row of a write under its old name, without reading a file whole.
  const aim = { ...issue, name: "Aim", fields: issue.fields.map((f) => (f.name === "title" ? { ...f, name: "name" } : f)) };
  const migrations = [{ fromVersion: 1, toVersion: 2, steps }];
  const second = new SyncScope({ ...common, schema: { models: { ...common.schema.models, Aim: aim } }, schemaVersion: 2, migrations, acl, objectStore, scopeKey: source.scopeKey, sql });
  await write(second, "d", [{ ...patch(ids[4]!, { name: "changed" }), model: "Aim" }]);
  expect((await second.sequencer.getAuthoritativeRow("Aim", ids[4]!))!.fields).toMatchObject({ name: { value: "changed" }, teamId: { value: "eng" } });
  // Files of both versions side by side.
  const mixed = await check(2, migrations);
  expect(mixed.find((r) => r.key.id === ids[4])!.row.fields).toMatchObject({ name: { value: "changed" }, teamId: { value: "eng" } });
  second.dispose();
});

test("cold scope snapshots, partial and query bypass the owner; external tombstone survives prefix sweep", async () => {
  const { scope, objectStore } = setup();
  const other = `${workspaceStoragePrefix("org", "session:eng")}/untouched`;
  await objectStore.put(other, "ok");
  await scope.commitBatch(entry("a", [create]));
  await scope.flushL0ToR2();
  const worker = createSyncbaseWorker({ ...common, authenticate: async () => ({ workspaceId: "org", userId: "a", syncGroups: acl.syncGroups }),
    authorizeScope: () => ({ allowed: true, cold: true, acl }), getR2: () => objectStoreAsR2Bucket(objectStore), getObjectStore: () => objectStore,
    getScope: () => { throw new Error("woke scope"); }, getSequencer: () => { throw new Error("woke workspace"); },
    upgradeToFanout: async () => new Response() });
  const read = (path: string) => worker.fetch(new Request(`https://app/sync/scopes/session%3Aeng/${path}`, path === "query" ? {
    method: "POST", body: JSON.stringify({ model: "Issue" }), headers: { "content-type": "application/json" } } : {}), undefined);
  for (const path of ["bootstrap", "partial?model=Issue&index=teamId&value=eng", "query"]) {
    const response = await read(path);
    expect(await response.text()).toContain(id);
  }
  const events: string[] = [];
  await deleteScope({ ...source, objectStore, scope, gracePeriodMs: 0, searchSink: { emit: async ev => { events.push(ev.kind); } } });
  expect(events).toEqual(["scopeDelete"]);
  expect((await read("bootstrap")).status).toBe(410);
  expect(await objectStore.get(scopeTombstoneKey("org", source.scopeKey))).toBeTruthy();
  expect((await objectStore.list({ prefix: `${scopeStoragePrefix("org", source.scopeKey)}/` })).objects).toBeEmpty();
  expect(await objectStore.get(other)).toBeTruthy();
  await expect(scope.commitBatch(entry("late", [create]))).rejects.toThrow("scope_deleted");
});

test("deletion fences a flush paused before manifest publication", async () => {
  const { scope, objectStore } = setup();
  await scope.commitBatch(entry("seed", [create]));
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
  const flush = scope.flushL0ToR2();
  await started.promise;
  const removal = scope.destroyScope(0);
  for (let i = 0; i < 20 && !await scope.isDeleted(); i++) await Promise.resolve();
  expect(await scope.isDeleted()).toBeTrue();
  resume.resolve();
  await expect(flush).rejects.toThrow("scope_deleted");
  expect((await removal).finalSeq).toBe(1);
  await scope.finishDeletion();
  expect((await objectStore.list({ prefix: scopeStoragePrefix("org", source.scopeKey) })).objects).toBeEmpty();
});

test("a scope whose deletion cannot be saved stays active and keeps running its jobs", async () => {
  const objectStore = new MemoryObjectStore();
  let ran = 0;
  const scope = new SyncScope({ ...common, acl, objectStore, scopeKey: source.scopeKey, sql: bunSqlite(), outboxHost: { changed() {} },
    serverCommands: [{ name: "send", model: "Issue", execute: () => ({ mutations: [], outbox: [{ id: "1", topic: "mail", payload: {} }] }) }],
    outbox: { handlers: [{ topic: "mail", async run() { ran++; return { kind: "ack" }; } }] },
    stateStore: Object.assign(new DoSqliteScopeStateStore(bunSqlite()), { failing: true, async save(this: { failing: boolean }, meta: ScopeMeta) {
      if (this.failing && meta.state === "deleting") throw new Error("disk full");
    } }) });
  await expect(scope.destroyScope(0)).rejects.toThrow("disk full");
  expect((await scope.commitBatch(entry("send", [{ op: "command", name: "send", model: "Issue", id, payload: {} }]))).rejected).toBeEmpty();
  await scope.outboxRunner.wake();
  expect(ran).toBe(1);
  scope.dispose();
});

test("read-only rejections carry no cursor, and ACL changes close denied sockets", async () => {
  const { scope } = setup();
  await scope.commitBatch(entry("seed", [create]));
  let att: unknown, code: number | undefined;
  const messages: string[] = [];
  const ws = { send: (msg: unknown) => { messages.push(String(msg)); }, close(n?: number) { code = n; },
    serializeAttachment(a: unknown) { att = a; }, deserializeAttachment: () => att };
  await scope.acceptClient(ws, { clientId: "reader", readOnly: true, userId: "u", syncGroups: acl.syncGroups, subscriptions: [] });
  await scope.onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations: entry("attempt", [del(id)]).mutations }));
  const reply = JSON.parse(messages.at(-1)!).batch;
  expect(reply.headSeq).toBe(0);
  expect(reply.partitionSeqs).toBeUndefined();
  expect(reply.rejected).toHaveLength(1);
  await scope.updateScopeAcl({ aclSeq: 2, syncGroups: [] });
  expect(code).toBe(4403);
  expect(JSON.parse(messages.at(-1)!).type).toBe("scope_revoked");
  scope.dispose();
});

test("switching writers on one field commits every write in FIFO order", async () => {
  const { scope } = setup();
  await scope.commitBatch(entry("start", [create]));
  const results = await Promise.all(["A1", "B1", "A2"].map(title => scope.submitMutations({
    ...entry(title, [patch(id, { title })]), userId: title[0]!,
  })).concat(scope.submitMutations(entry("end", [patch(id, { votes: 1 })]))));
  expect(results.map(r => r.events[0]?.seq)).toEqual([2, 3, 4, 5]);
  expect((await scope.sequencer.getAuthoritativeRow("Issue", id))?.fields.title?.value).toBe("A2");
  scope.dispose();
});

test("HTTP and socket writes enforce the batch limit after dedup", async () => {
  const scope = new SyncScope({ ...common, acl, objectStore: new MemoryObjectStore(), scopeKey: source.scopeKey,
    sql: bunSqlite(), maxMutationsPerBatch: 1,
    serverCommands: [{ name: "rename", model: "Issue", execute: () => [patch(id, { title: "new" })] }] });
  const result = await scope.submitMutations(entry("limit", [create, create]));
  expect(result.rejected).toEqual([{ clientEventId: "limit-1", reason: "batch limit exceeded (max 1)" }]);
  expect(result.events).toHaveLength(1);
  const rejected: string[] = [];
  let att: unknown;
  const ws = { send(message: unknown) {
    for (const r of JSON.parse(String(message)).batch?.rejected ?? []) rejected.push(r.clientEventId);
  }, close() {}, serializeAttachment(a: unknown) { att = a; }, deserializeAttachment: () => att };
  await scope.acceptClient(ws, { clientId: "writer", userId: "alice", syncGroups: acl.syncGroups, subscriptions: [] });
  await scope.onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations: entry("ws", [create, create]).mutations }));
  expect(rejected).toEqual(["ws-1"]);
  expect(scope.sequencer.durableSeq).toBe(2);
  const first = entry("rename", [{ op: "command", model: "Issue", name: "rename", id, payload: null }]);
  expect((await scope.submitMutations(first)).ackedClientEventIds).toEqual(["rename-0"]);
  const retry = entry("another", [create]);
  retry.mutations.push(first.mutations[0]!);
  expect(await scope.submitMutations(retry)).toMatchObject({ rejected: [], ackedClientEventIds: ["rename-0"] });
  expect(scope.sequencer.durableSeq).toBe(4);
  scope.dispose();
});

test("client patches pass field policy and beforeWrite without relaying previews", async () => {
  const previews: string[] = [];
  const scope = new SyncScope({ ...common, acl, objectStore: new MemoryObjectStore(), scopeKey: source.scopeKey, sql: bunSqlite(),
    policies: { Issue: { serverOnlyFields: ["secret"] } },
    async beforeWrite({ op }) {
      if (op.op !== "patch" || typeof op.fields.title !== "string") return { ok: true };
      if (op.fields.title === "blocked") return { ok: false, reason: "denied" };
      return { ok: true, op: { ...op, fields: { ...op.fields, title: `safe:${op.fields.title}` } } };
    },
  });
  let att: unknown;
  const peer = { send(raw: unknown) {
    const msg = JSON.parse(String(raw));
    if (msg.type === "streamRelay") previews.push(msg.frame.value);
  }, close() {}, serializeAttachment(a: unknown) { att = a; }, deserializeAttachment: () => att };
  await scope.acceptClient(peer, { clientId: "observer", userId: "b", syncGroups: acl.syncGroups, subscriptions: [] });
  await scope.onWebSocketMessage(peer, JSON.stringify({ type: "hello", capabilities: ["stream_relay"], subscriptions: [], lastSeq: 0 }));
  const result = await scope.submitMutations(entry("stream", [create, patch(id, { secret: "private" }),
    patch(id, { title: "first" }), patch(id, { title: "blocked" }), patch(id, { title: "last" }), patch(id, { votes: 1 })]));
  expect(result.rejected.map(r => r.clientEventId)).toEqual(["stream-1", "stream-3"]);
  expect(previews).toBeEmpty();
  const row = await scope.sequencer.getAuthoritativeRow("Issue", id);
  expect(row?.fields.title?.value).toBe("safe:last");
  scope.dispose();
});

test("scope projection and consolidation share the earliest DO alarm", async () => {
  const alarms: number[] = [];
  const scope = new SyncScope({ ...common, acl, scopeKey: source.scopeKey, objectStore: new MemoryObjectStore(),
    ctx: { storage: { sql: bunSqlite(), async getAlarm() { return alarms.at(-1) ?? null; }, async setAlarm(at) { alarms.push(at); } } },
    flushMode: "alarm", flushThresholdEvents: 1, alarmFlushDelayMs: 100,
    searchProjection: { projectionDebounceMs: 60000, projector: () => ({ upserts: [], deletes: [] }), sink: { async emit() {} } },
  });
  await scope.commitBatch(entry("seed", [create]));
  expect(alarms).toHaveLength(1);
  expect(alarms[0]!).toBeLessThanOrEqual(Date.now() + 100);
  await scope.onAlarm();
  expect(scope.sequencer.manifest.flushedSeq).toBe(1);
  scope.dispose();
});
