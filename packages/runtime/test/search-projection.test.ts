import { expect, test } from "bun:test";
import { MemoryObjectStore, ObjectEpochWalStore, ScopedSyncRoom, WorkspaceSequencer, SearchProjectionIngestor,
  DoSqliteProjectionStateStore, ObjectProjectionStateStore, scopeStoragePrefix, createSyncbaseWorker, objectStoreAsR2Bucket,
  type SearchProjectionEvent, type SearchProjectionOptions } from "../src/index.ts";
import { bunSqlite, entry, put, del } from "./phase3-helpers.ts";
import { acl, common, docs, source, targets } from "./scope-helpers.ts";
import { rid } from "../../client/test/rid.ts";

for (const backend of ["sql", "object"]) {
  test(`${backend}: deleted rows remain dirty across WAL trim and owner restart`, async () => {
    const objectStore = new MemoryObjectStore();
    const sql = bunSqlite();
    const emitted: SearchProjectionEvent[] = [];
    const searchProjection: SearchProjectionOptions = {
      projector: ({ rows }) => ({ upserts: [], deletes: rows.filter(d => d.deleted).map(d => d.key) }),
      sink: { emit: async e => { emitted.push(e); } },
    };
    const open = (epoch: number) => new ScopedSyncRoom({ ...common, acl, objectStore, scopeKey: source.scopeKey, searchProjection,
      deltaPacks: true, ...(backend === "sql" ? { sql } : { ownerEpoch: epoch, walStore: new ObjectEpochWalStore(objectStore, scopeStoragePrefix("org", source.scopeKey)) }) });
    const first = open(1);
    await first.commitBatch(entry("create", [put(rid("m"), { teamId: "eng" }, []), del(rid("m"))]));
    await first.flushL0ToR2();
    first.dispose();
    const next = open(2);
    await next.flushSearchProjection();
    await next.flushSearchProjection();
    expect(emitted).toHaveLength(1);
    expect(emitted[0]).toMatchObject({ kind: "upsert", sourceSeq: 2, deletes: [{ model: "Issue", id: rid("m") }] });
    next.dispose();
  });

  test(`${backend}: staged ACL updates, late events and terminal fences survive reload`, async () => {
    const sql = bunSqlite();
    const objectStore = new MemoryObjectStore();
    const sequencer = new WorkspaceSequencer({ ...common, sql, objectStore, partitionId: "_search" });
    const open = (epoch: number) => new SearchProjectionIngestor({ sequencer, targets, stateStore: backend === "sql"
      ? new DoSqliteProjectionStateStore(sql) : new ObjectProjectionStateStore(objectStore, "search", epoch) });
    const first = open(1);
    const change = { ...source, kind: "aclUpdate" as const, aclSeq: 2, scopeSyncGroups: ["team:2"] };
    const named = { ...docs(1), upserts: [{ model: "Doc", id: "eng-0", fields: { teamId: "eng" } }] };
    await expect(first.applyBatch([docs(1), named])).rejects.toThrow("invalid row ID 'eng-0'");
    await first.applyBatch([docs(1, 2), change]);
    const visible = (team: number) => sequencer.readHotRows([`team:${team}`], "Doc").filter(r => r.row.fields.title && !r.row.deletedAt);
    expect(visible(1)).toBeEmpty();
    expect(visible(2)).toHaveLength(2);
    await first.emit(docs(2, 1, "eng", 3));
    expect(visible(3)).toHaveLength(2);
    await first.emit({ ...change, aclSeq: 4, scopeSyncGroups: ["team:4"] });
    const next = open(2);
    await next.emit(docs(3, 3));
    expect(visible(4)).toHaveLength(3);
    const gone = { ...source, kind: "scopeDelete" as const, sourceSeq: 6 };
    await next.applyBatch([docs(4), gone, docs(5)]);
    await open(3).emit(docs(5));
    expect(sequencer.readHotRows(undefined, "Doc").every(r => r.row.deletedAt)).toBeTrue();
  });
}

test("deny-all hides documents across reload until an explicit public grant", async () => {
  const sql = bunSqlite();
  const sequencer = new WorkspaceSequencer({ ...common, sql, objectStore: new MemoryObjectStore(), partitionId: "_search" });
  const open = () => new SearchProjectionIngestor({ sequencer, targets, stateStore: new DoSqliteProjectionStateStore(sql) });
  const first = open();
  await first.emit(docs(1));
  const change = { ...source, kind: "aclUpdate" as const, aclSeq: 2, scopeSyncGroups: [] };
  await first.emit(change);
  expect(await sequencer.getAuthoritativeRow("Doc", rid("eng-0"))).toBeNull();
  const next = open();
  await next.emit({ ...change, aclSeq: 3, scopePublic: true });
  expect(await sequencer.getAuthoritativeRow("Doc", rid("eng-0"))).toMatchObject({ syncGroups: [], fields: { title: { value: "1" } } });
  await next.emit(docs(2, 1, "eng", 4));
  await next.emit({ ...docs(3, 1, "eng", 5), scopePublic: true });
  expect(await sequencer.getAuthoritativeRow("Doc", rid("eng-0"))).toMatchObject({ syncGroups: [], fields: { title: { value: "3" } } });
});

test("replaying an interrupted multi-chunk ACL rewrite finishes all docs, including a late upsert", async () => {
  const objectStore = new MemoryObjectStore();
  const sequencer = new WorkspaceSequencer({ ...common, objectStore, sql: bunSqlite(), partitionId: "_search", flushThresholdEvents: 10000, flushThresholdBytes: 0 });
  const stateStore = new ObjectProjectionStateStore(objectStore, "search", 1);
  const first = new SearchProjectionIngestor({ sequencer, targets, stateStore });
  await first.emit(docs(1, 401));
  const save = stateStore.commit.bind(stateStore);
  let calls = 0;
  stateStore.commit = async (...args) => {
    if (++calls === 2) throw new Error("owner lost");
    await save(...args);
  };
  await expect(first.emit(docs(2, 1, "eng", 2))).rejects.toThrow("owner lost");
  const next = new SearchProjectionIngestor({ sequencer, targets, stateStore: new ObjectProjectionStateStore(objectStore, "search", 2) });
  await next.resume();
  expect(sequencer.readHotRows(["team:2"], "Doc").filter(r => r.row.fields.title)).toHaveLength(401);
  await next.emit({ ...source, kind: "upsert", sourceSeq: 4, aclSeq: 2, scopeSyncGroups: ["team:2"], upserts: [], deletes: [{ model: "Doc", id: rid("eng-401") }] });
  const late = docs(3);
  late.upserts[0]!.id = rid("eng-401");
  await next.emit(late);
  expect(await sequencer.getAuthoritativeRow("Doc", rid("eng-401"))).toBeNull();
});

test("query-only models distinguish absent and empty partition resolvers", async () => {
  const run = (resolveQueryOnlyPartitions?: () => string[]) => createSyncbaseWorker({ ...common,
    resolveQueryOnlyPartitions, getR2: () => objectStoreAsR2Bucket(new MemoryObjectStore()),
    authenticate: async () => ({ workspaceId: "org", userId: "a", syncGroups: [] }),
    getSequencer: () => { throw new Error("workspace read"); }, upgradeToFanout: async () => new Response(),
  }).fetch(new Request("https://app/sync/query", { method: "POST", body: JSON.stringify({ model: "Doc", includeTotal: true }) }), undefined);
  expect((await run()).status).toBe(400);
  expect(await (await run(() => [])).json()).toMatchObject({ total: 0, hits: [] });
});
