import { describe, expect, test } from "bun:test";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  MigrationRegistry,
  Model,
  type ModelClass,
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
import { rid } from "./rid.ts";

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
  return new SyncedStore({ userId: "u", models: [Task], host, syncGroups });
}

/** Read once (subscribes), wait for the host's answers, read again from the cache. */
async function cached<T>(store: SyncedStore, read: () => T): Promise<T> {
  read();
  await store.settled();
  return read();
}

describe("@syncbase/client query builder, schema migrations & sync-group revocation", () => {
  test("a registry refuses a migration that does not raise the version", () => {
    for (const toVersion of [0, 1]) {
      expect(() => new MigrationRegistry([{ fromVersion: 1, toVersion, up: (row) => row }])).toThrow("must be > fromVersion");
    }
  });

  test("SyncbaseQuery supports where, whereIn, whereRange, search, orderBy, offset, limit, first, count", async () => {
    const store = hostStore(["team:eng", "team:design"]);
    const rows = [
      { id: rid("t1"), title: "Rust segment range reader", teamId: "eng", priority: 1, status: "in_progress" },
      { id: rid("t2"), title: "Cloudflare R2 range cache", teamId: "eng", priority: 2, status: "todo" },
      { id: rid("t3"), title: "Linear dark theme polish", teamId: "design", priority: 3, status: "done" },
      { id: rid("t4"), title: "OPFS offline queue replay", teamId: "eng", priority: 4, status: "todo" },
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
    expect(q.all().map((t) => t.id)).toEqual([rid("t2"), rid("t1")]);
    expect((await cached(store, () => q.first()))?.id).toBe(rid("t2"));
    expect(await cached(store, () => q.count())).toBe(2);
    const paged = store.query(Task).orderBy("priority", "asc").offset(1).limit(2);
    await store.preload(paged);
    expect(paged.all().map((t) => t.id)).toEqual([rid("t2"), rid("t3")]);
    store.dispose();
  });

  // On the host (RFC 0004 Phase 2b): the host migrates the replica it saved when it opens it.
  test("schema migrations upgrade a host's persisted v1 replica to v2 and discard it on a downgrade", async () => {
    const opfs = memoryOpfs();
    const srv = new ScriptedServer(wasm, buildSchemaDescriptor([Task]));
    srv.commit([
      { op: { op: "put", model: "Task", id: rid("t1"), fields: { title: "Legacy task", teamId: "eng", status: "open", priority: 1 }, syncGroups: ["team:eng"] } as MutationOp },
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
    const storeV1 = new SyncedStore({ userId: "u", models: [Task], host: hostV1, schemaVersion: 1, syncGroups: ["team:eng"] });
    await storeV1.connect();
    expect((await storeV1.load(Task, rid("t1")))?.status).toBe("open");
    await hostV1.host.opfsHost!.flushL0();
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
    const storeV2 = new SyncedStore({ userId: "u", models: [Task], host: hostV2, schemaVersion: 2, syncGroups: ["team:eng"] });
    expect((await storeV2.load(Task, rid("t1")))?.status).toBe("todo");
    expect(hostV2.host.opfsHost!.openedReplica).toEqual({ savedVersion: 1, outcome: "migrated" });
    // A tab of the old version is refused by the new host.
    const oldTab = new SyncedStore({ userId: "u", models: [Task], host: hostV2, schemaVersion: 1, syncGroups: ["team:eng"] });
    await expect(oldTab.connect()).rejects.toBeInstanceOf(UpgradeRequiredError);
    expect(oldTab.upgradeRequired?.serverSchemaVersion).toBe(2);
    oldTab.dispose();
    await hostV2.settled();
    storeV2.dispose();
    hostV2.host.dispose();

    // The migrated replica was saved at v2: reopening v2 needs no migration.
    const hostV2b = open(2, [migrateOpenToTodo], false);
    const storeV2b = new SyncedStore({ userId: "u", models: [Task], host: hostV2b, schemaVersion: 2 });
    expect((await storeV2b.load(Task, rid("t1")))?.status).toBe("todo");
    expect(hostV2b.host.opfsHost!.openedReplica).toEqual({ savedVersion: 2, outcome: "same" });
    storeV2b.dispose();
    hostV2b.host.dispose();

    // Downgrade to v1 without a migration path: the replica is discarded, not misread.
    const hostDown = open(1, undefined, false);
    const storeDown = new SyncedStore({ userId: "u", models: [Task], host: hostDown, schemaVersion: 1 });
    expect(await storeDown.load(Task, rid("t1"))).toBeUndefined();
    expect(hostDown.host.opfsHost!.openedReplica).toEqual({ savedVersion: 2, outcome: "discarded" });
    storeDown.dispose();
    hostDown.host.dispose();
  });

  test("a replica saved under another schema of the same version is rebuilt: new indexes answer, unsent writes stay", async () => {
    @model({ name: "Card", loadStrategy: "instant" })
    class CardV1 extends Model {
      @field() accessor title = "";
      @field() accessor status = "todo";
    }
    // A later build at the same schemaVersion: `status` indexed, a new indexed field, a new model.
    @model({ name: "Card", loadStrategy: "instant" })
    class Card extends Model {
      @field() accessor title = "";
      @field({ indexed: true }) accessor status = "todo";
      @field({ type: "number", indexed: true }) accessor rank = 0;
    }
    @model({ name: "Label", loadStrategy: "instant" })
    class Label extends Model {
      @field({ indexed: true }) accessor cardId = "";
    }

    const opfs = memoryOpfs();
    // The server runs the new schema and holds values the old build does not read.
    const srv = new ScriptedServer(wasm, buildSchemaDescriptor([Card, Label]));
    const put = (name: string, id: string, fields: Record<string, string | number>) => ({
      op: { op: "put", model: name, id, fields, syncGroups: ["team:eng"] } as MutationOp,
    });
    srv.commit([
      put("Card", rid("c1"), { title: "Alpha", status: "todo", rank: 2 }),
      put("Card", "c2", { title: "Beta", status: "done", rank: 5 }),
      put("Label", "l1", { cardId: rid("c1") }),
    ]);
    const open = (models: ModelClass[], online: boolean) =>
      createInProcessHost({
        models,
        wasm,
        dbName: "rebuild",
        ...(online ? { transport: srv.transport() } : {}),
        opfsOptions: { getOpfsRoot: async () => opfs, idleFlushMs: 0 },
      });
    const settle = async (host: ReturnType<typeof open>, store: SyncedStore) => {
      for (let i = 0; i < 4; i++) {
        await host.settled();
        await store.settled();
      }
    };

    // The old build bootstraps, saves its replica, then goes offline with one unsent write.
    const online = open([CardV1], true);
    const first = new SyncedStore({ userId: "u", models: [CardV1], host: online, syncGroups: ["team:eng"] });
    await first.connect();
    expect((await first.load(CardV1, "c2"))?.status).toBe("done");
    await online.host.opfsHost!.flushL0();
    first.dispose();
    online.host.dispose();

    const offline = open([CardV1], false);
    const second = new SyncedStore({ userId: "u", models: [CardV1], host: offline, syncGroups: ["team:eng"] });
    const c1 = await second.load(CardV1, rid("c1"));
    expect(offline.host.opfsHost!.openedReplica).toEqual({ savedVersion: 1, outcome: "same" });
    c1!.status = "done";
    void c1!.save();
    await settle(offline, second);
    second.dispose();
    offline.host.dispose();

    // The new build opens that replica offline.
    const host = open([Card, Label], false);
    const store = new SyncedStore({ userId: "u", models: [Card, Label], host, syncGroups: ["team:eng"] });
    const read = async <T,>(f: () => T): Promise<T> => {
      f();
      await settle(host, store);
      return f();
    };
    await store.load(Card, rid("c1"));
    expect(host.host.opfsHost!.openedReplica).toEqual({ savedVersion: 1, outcome: "rebuilt" });
    const ids = (rows: ReadonlyArray<Model>) => rows.map((r) => r.id).sort();
    // The confirmed rows, by the indexes this schema added; the unsent write over them.
    expect(ids(await read(() => store.query(Card).where("status", "done").all()))).toEqual([rid("c1"), "c2"]);
    expect(ids(await read(() => store.query(Card).where("status", "todo").all()))).toEqual([]);
    expect(ids(await read(() => store.query(Card).where("rank", 5).all()))).toEqual(["c2"]);
    expect(ids(await read(() => store.query(Card).whereRange("rank", { gte: 2 }).all()))).toEqual([rid("c1"), "c2"]);
    expect(ids(await read(() => store.query(Label).where("cardId", rid("c1")).all()))).toEqual(["l1"]);
    expect(store.pendingCount).toBe(1);
    await host.host.opfsHost!.flushL0();
    store.dispose();
    host.host.dispose();

    // Saved under the new schema now: the next open takes it as it is.
    const again = open([Card, Label], false);
    const last = new SyncedStore({ userId: "u", models: [Card, Label], host: again, syncGroups: ["team:eng"] });
    await last.load(Card, rid("c1"));
    expect(again.host.opfsHost!.openedReplica).toEqual({ savedVersion: 1, outcome: "same" });
    expect(ids(await (async () => {
      last.query(Card).where("rank", 5).all();
      await settle(again, last);
      return last.query(Card).where("rank", 5).all();
    })())).toEqual(["c2"]);
    last.dispose();
    again.host.dispose();

    // A replica saved before the schema's hash was recorded may be any schema's: rebuilt once.
    const files = opfs as unknown as { keys(): string[]; get(k: string): Uint8Array | undefined };
    const manifestKey = files.keys().find((k) => k.endsWith("manifest.json"))!;
    const { schemaHash, ...manifest } = JSON.parse(new TextDecoder().decode(files.get(manifestKey)));
    expect(typeof schemaHash).toBe("string");
    const dirs = manifestKey.split("/");
    let dir = opfs;
    for (const name of dirs.slice(0, -1)) dir = await dir.getDirectoryHandle(name, { create: false });
    const writable = await (await dir.getFileHandle(dirs.at(-1)!, { create: false })).createWritable!();
    await writable.write(new TextEncoder().encode(JSON.stringify(manifest)));
    await writable.close();
    const legacy = open([Card, Label], false);
    const legacyStore = new SyncedStore({ userId: "u", models: [Card, Label], host: legacy, syncGroups: ["team:eng"] });
    expect((await legacyStore.load(Card, "c2"))?.rank).toBe(5);
    expect(legacy.host.opfsHost!.openedReplica).toEqual({ savedVersion: 1, outcome: "rebuilt" });
    legacyStore.dispose();
    legacy.host.dispose();
  });

  test("revokeSyncGroups purges unauthorized cached rows immediately", async () => {
    const store = hostStore(["team:eng", "team:secret"]);
    await store.create(Task, { title: "Public eng", teamId: "eng" }, { id: rid("t1"), syncGroups: ["team:eng"] }).save();
    await store.create(Task, { title: "Top secret", teamId: "secret" }, { id: rid("t2"), syncGroups: ["team:secret"] }).save();

    expect((await cached(store, () => store.all(Task))).length).toBe(2);
    const evicted = await store.revokeSyncGroups(["team:secret"]);
    expect(evicted).toBe(1);
    expect(store.all(Task).map((t) => t.id)).toEqual([rid("t1")]);
    expect(store.get(Task, rid("t2"))).toBeUndefined();
    store.dispose();
  });
});
