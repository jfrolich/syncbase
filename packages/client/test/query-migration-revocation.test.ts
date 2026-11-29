import { describe, expect, test } from "bun:test";
import {
  MemoryPersistence,
  Model,
  SyncedStore,
  defineMigration,
  field,
  model,
} from "../src/index.ts";

@model({ name: "Task", loadStrategy: "instant" })
class Task extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
  @field({ type: "number", default: () => 0 }) accessor priority = 0;
  @field() accessor status = "todo";
}

describe("@syncbase/client query builder, schema migrations & sync-group revocation", () => {
  test("SyncbaseQuery supports where, whereIn, whereRange, search, orderBy, offset, limit, first, count", async () => {
    const store = new SyncedStore({
      models: [Task],
      syncGroups: ["team:eng", "team:design"],
    });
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

    expect(q.all().map((t) => t.id)).toEqual(["t2", "t1"]);
    expect(q.first()?.id).toBe("t2");
    expect(q.count()).toBe(2);
    expect(store.query(Task).orderBy("priority", "asc").offset(1).limit(2).all().map((t) => t.id)).toEqual(["t2", "t3"]);
  });

  test("schema migrations upgrade persisted v1 snapshots to v2 and clear incompatible downgrades", async () => {
    const persistence = new MemoryPersistence();
    const storeV1 = new SyncedStore({
      models: [Task],
      schemaVersion: 1,
      persistence,
      syncGroups: ["team:eng"],
    });
    // Hydrate confirmed v1 server row into persisted snapshot
    await storeV1.applyServerBatch({
      events: [
        {
          seq: 1,
          clientEventId: null,
          op: {
            op: "put",
            model: "Task",
            id: "t1",
            fields: { title: "Legacy task", teamId: "eng", status: "open", priority: 1 },
            syncGroups: ["team:eng"],
          },
        },
      ],
      rejected: [],
      headSeq: 1,
    });
    await storeV1.flushPersistence();
    storeV1.dispose();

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

    const storeV2 = new SyncedStore({
      models: [Task],
      schemaVersion: 2,
      migrations: [migrateOpenToTodo],
      persistence,
      syncGroups: ["team:eng"],
    });
    expect(await storeV2.restoreFromPersistence()).toBe(true);
    expect(storeV2.get(Task, "t1")?.status).toBe("todo");
    await storeV2.flushPersistence();
    storeV2.dispose();

    // Downgrade to v1 without migration path -> clears stale snapshot cleanly instead of corrupting
    const storeDowngrade = new SyncedStore({
      models: [Task],
      schemaVersion: 1,
      persistence,
    });
    expect(await storeDowngrade.restoreFromPersistence()).toBe(false);
    expect(storeDowngrade.all(Task).length).toBe(0);
  });

  test("revokeSyncGroups purges unauthorized cached rows immediately", async () => {
    const store = new SyncedStore({
      models: [Task],
      syncGroups: ["team:eng", "team:secret"],
    });
    await store.create(Task, { title: "Public eng", teamId: "eng" }, { id: "t1", syncGroups: ["team:eng"] }).save();
    await store.create(Task, { title: "Top secret", teamId: "secret" }, { id: "t2", syncGroups: ["team:secret"] }).save();

    expect(store.all(Task).length).toBe(2);
    const evicted = store.revokeSyncGroups(["team:secret"]);
    expect(evicted).toBe(1);
    expect(store.all(Task).map((t) => t.id)).toEqual(["t1"]);
    expect(store.get(Task, "t2")).toBeUndefined();
  });
});
