import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DoSqliteWalStore, MemoryObjectStore, WorkspaceSequencer, defineServerCommand } from "@syncbase/runtime";
import { rid } from "../../client/test/rid.ts";
import { entry, put, schema } from "../../runtime/test/phase3-helpers.ts";
import { openDiskSqlite } from "../src/index.ts";

test("a statement failure after the domain and receipt inserts rolls back the real disk transaction", async () => {
  const dir = mkdtempSync(join(tmpdir(), "syncbase-tx-"));
  const file = join(dir, "source.sqlite");
  let db = openDiskSqlite(file);
  try {
    expect(() => new DoSqliteWalStore({ exec: db.sql.exec })).toThrow("transactionSync");
    expect(db.sql.exec("PRAGMA synchronous").toArray()).toEqual([{ synchronous: 2 }]);
    const request = entry("publish", [{ op: "command", model: "Issue", id: rid("a"), name: "publish", payload: {} }]);
    const serverCommands = [defineServerCommand({ name: "publish", model: "Issue",
      execute: ({ id }) => ({ mutations: [put(id, { title: "new" }, ["team:a"])], outbox: [{ id, topic: "publish", payload: {} }] }) })];
    const options = { workspaceId: "w", schema, objectStore: new MemoryObjectStore(), serverCommands };
    const seq = new WorkspaceSequencer({ ...options, sql: db.sql });
    await seq.ensureInitialized();
    db.sql.exec(`CREATE TRIGGER fail_clock BEFORE UPDATE ON sb_meta
      WHEN EXISTS (SELECT 1 FROM sb_wal) AND EXISTS (SELECT 1 FROM sb_receipts) AND EXISTS (SELECT 1 FROM sb_outbox)
      BEGIN SELECT RAISE(ABORT, 'failed clock'); END`);
    await expect(seq.commitBatch(request)).rejects.toThrow("failed clock");
    for (const table of ["sb_wal", "sb_dedup", "sb_receipts", "sb_outbox"]) expect(db.sql.exec(`SELECT * FROM ${table}`).toArray()).toEqual([]);
    expect(seq.readHotRows(undefined)).toEqual([]);
    expect(seq.commitPosition).toBe(0);
    expect(seq.walBroken).toBe(false);
    db.sql.exec("DROP TRIGGER fail_clock");
    expect((await seq.commitBatch(request)).headSeq).toBe(1);
    const head = await seq.getHeadSeq();
    db.close();
    db = openDiskSqlite(file, "NORMAL");
    expect(db.sql.exec("PRAGMA synchronous").toArray()).toEqual([{ synchronous: 1 }]);
    const restarted = new WorkspaceSequencer({ ...options, sql: db.sql });
    expect(await restarted.commitBatch(request)).toMatchObject({ events: [], ackedClientEventIds: ["publish-0"] });
    expect(restarted.commitPosition).toBe(1);
    // With the same data ID: no client loads everything again after a restart.
    expect(await restarted.getHeadSeq()).toEqual({ headSeq: 1, dataIds: { "": expect.any(String) } });
    expect(await restarted.getHeadSeq()).toEqual(head);
    expect(db.sql.exec("SELECT * FROM sb_meta").toArray()[0]).toMatchObject({ workspaceId: "w", scopeKey: null, formatVersion: 4, commitPosition: 1 });
  } finally {
    db.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
