import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  Model,
  type MutationOp,
  type RustWasmModule,
  type SchemaMigration,
  SyncedStore,
  UpgradeRequiredError,
  buildSchemaDescriptor,
  createInProcessHost,
  defineMigration,
  field,
  model,
} from "../src/index.ts";
import { ScriptedServer, memoryOpfs } from "./scripted-server.ts";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

@model({ name: "Task", loadStrategy: "instant" })
class Task extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
  @field({ type: "number", default: () => 0 }) accessor priority = 0;
  @field() accessor status = "todo";
}

/** A store on an in-process engine host (RFC 0004): reads come from its cache. */
function hostStore(syncGroups: string[]): SyncedStore {
  const host = createInProcessHost({ models: [Task], wasm, opfsOptions: { getOpfsRoot: async () => null } });
  return new SyncedStore({ models: [Task], host, syncGroups });
}

/** Read once (subscribes), wait for the host's answers, read again from the cache. */
async function cached<T>(store: SyncedStore, read: () => T): Promise<T> {
  read();
  await store.settled();
  return read();
}

describe("@syncbase/client query builder, schema migrations & sync-group revocation", () => {
  test("SyncbaseQuery supports where, whereIn, whereRange, search, orderBy, offset, limit, first, count", async () => {
    const store = hostStore(["team:eng", "team:design"]);
    const rows = [
      { id: "t1", title: "Rust segment range reader", teamId: "eng", priority: 1, status: "in_progress" },
      { id: "t2", title: "Cloudflare R2 range cache", teamId: "eng", priority: 2, status: "todo" },
      { id: "t3", title: "Linear dark theme polish", teamId: "design", priority: 3, status: "done" },
      { id: "t4", title: "OPFS offline queue replay", teamId: "eng", priority: 4, status: "todo" },
    ];
    for (const r of rows) {
      const m = store.create(Task, r, { id: r.id, syncGroups: [`team:${r.teamId}`] });
      await m.save();
    }

    const q = store
      .query(Task)
      .where("teamId", "eng")
      .whereIn("status", ["todo", "in_progress"])
      .whereRange("priority", { gte: 1, lte: 3 })
      .search("range")
      .orderBy("priority", "desc");

    // Nothing cached yet: a read outside a render answers empty and reports pending.
    expect(q.all()).toEqual([]);
    expect(store.queryStatus(q)).toBe("pending");
    await store.preload(q);
    expect(store.queryStatus(q)).toBe("ready");
    expect(q.all().map((t) => t.id)).toEqual(["t2", "t1"]);
    expect((await cached(store, () => q.first()))?.id).toBe("t2");
    expect(await cached(store, () => q.count())).toBe(2);
    const paged = store.query(Task).orderBy("priority", "asc").offset(1).limit(2);
    await store.preload(paged);
    expect(paged.all().map((t) => t.id)).toEqual(["t2", "t3"]);
    store.dispose();
  });

  // On the host (RFC 0004 Phase 2b): the host migrates the replica it saved when it opens it.
  test("schema migrations upgrade a host's persisted v1 replica to v2 and discard it on a downgrade", async () => {
    const opfs = memoryOpfs();
    const srv = new ScriptedServer(wasm, buildSchemaDescriptor([Task]));
    srv.commit([
      { op: { op: "put", model: "Task", id: "t1", fields: { title: "Legacy task", teamId: "eng", status: "open", priority: 1 }, syncGroups: ["team:eng"] } as MutationOp },
    ]);
    const open = (schemaVersion: number, migrations?: SchemaMigration[], transport = true) =>
      createInProcessHost({
        models: [Task],
        wasm,
        dbName: "migrations",
        schemaVersion,
        ...(migrations ? { migrations } : {}),
        ...(transport ? { transport: srv.transport() } : {}),
        opfsOptions: { getOpfsRoot: async () => opfs, idleFlushMs: 0 },
      });

    // v1: the host bootstraps the row and saves its replica.
    const hostV1 = open(1);
    const storeV1 = new SyncedStore({ models: [Task], host: hostV1, schemaVersion: 1, syncGroups: ["team:eng"] });
    await storeV1.connect();
    expect((await storeV1.load(Task, "t1"))?.status).toBe("open");
    await hostV1.host.opfsHost!.handle({ id: 0, type: "flushL0" });
    storeV1.dispose();
    hostV1.host.dispose();

    const migrateOpenToTodo = defineMigration({
      fromVersion: 1,
      toVersion: 2,
      model: "Task",
      up(row) {
        if (row.fields.status?.kind === "scalar" && row.fields.status.value === "open") {
          return {
            ...row,
            fields: {
              ...row.fields,
              status: { seq: row.fields.status.seq, kind: "scalar", value: "todo" },
            },
          };
        }
        return row;
      },
    });

    // v2, offline: the host migrates the replica as it opens it; the tab reads it at once.
    const hostV2 = open(2, [migrateOpenToTodo], false);
    const storeV2 = new SyncedStore({ models: [Task], host: hostV2, schemaVersion: 2, syncGroups: ["team:eng"] });
    expect((await storeV2.load(Task, "t1"))?.status).toBe("todo");
    expect(hostV2.host.opfsHost!.openedReplica).toEqual({ savedVersion: 1, outcome: "migrated" });
    // A tab of the old version is refused by the new host.
    const oldTab = new SyncedStore({ models: [Task], host: hostV2, schemaVersion: 1, syncGroups: ["team:eng"] });
    await expect(oldTab.connect()).rejects.toBeInstanceOf(UpgradeRequiredError);
    expect(oldTab.upgradeRequired?.serverSchemaVersion).toBe(2);
    oldTab.dispose();
    await hostV2.settled();
    storeV2.dispose();
    hostV2.host.dispose();

    // The migrated replica was saved at v2: reopening v2 needs no migration.
    const hostV2b = open(2, [migrateOpenToTodo], false);
    const storeV2b = new SyncedStore({ models: [Task], host: hostV2b, schemaVersion: 2 });
    expect((await storeV2b.load(Task, "t1"))?.status).toBe("todo");
    expect(hostV2b.host.opfsHost!.openedReplica).toEqual({ savedVersion: 2, outcome: "same" });
    storeV2b.dispose();
    hostV2b.host.dispose();

    // Downgrade to v1 without a migration path: the replica is discarded, not misread.
    const hostDown = open(1, undefined, false);
    const storeDown = new SyncedStore({ models: [Task], host: hostDown, schemaVersion: 1 });
    expect(await storeDown.load(Task, "t1")).toBeUndefined();
    expect(hostDown.host.opfsHost!.openedReplica).toEqual({ savedVersion: 2, outcome: "discarded" });
    storeDown.dispose();
    hostDown.host.dispose();
  });

  test("revokeSyncGroups purges unauthorized cached rows immediately", async () => {
    const store = hostStore(["team:eng", "team:secret"]);
    await store.create(Task, { title: "Public eng", teamId: "eng" }, { id: "t1", syncGroups: ["team:eng"] }).save();
    await store.create(Task, { title: "Top secret", teamId: "secret" }, { id: "t2", syncGroups: ["team:secret"] }).save();

    expect((await cached(store, () => store.all(Task))).length).toBe(2);
    const evicted = await store.revokeSyncGroups(["team:secret"]);
    expect(evicted).toBe(1);
    expect(store.all(Task).map((t) => t.id)).toEqual(["t1"]);
    expect(store.get(Task, "t2")).toBeUndefined();
    store.dispose();
  });
});
