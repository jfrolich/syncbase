import { Database } from "bun:sqlite";
import type { MutationOp, PendingMutation, RowKey, SchemaDescriptor } from "@syncbase/client";
import type { CommitBatchEntry, SqlStorageLike } from "../src/index.ts";
import { RustEngine } from "../src/rust-engine.ts";

/** Allow the scratch apply, then fail the owner's apply after the SQLite commit. */
export async function failAdoption(commit: () => Promise<unknown>) {
  const apply = RustEngine.prototype.applyCommitted;
  let calls = 0;
  RustEngine.prototype.applyCommitted = function (batch) {
    if (++calls === 2) throw new Error("adoption failed");
    return apply.call(this, batch);
  };
  try { await commit(); } finally { RustEngine.prototype.applyCommitted = apply; }
}

export function bunSqlite(): SqlStorageLike & { count(table: string): number } {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        const rows = stmt.all(...(bindings as any[])) as T[];
        return { toArray: () => rows };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      db.exec("BEGIN");
      try {
        const res = fn();
        db.exec("COMMIT");
        return res;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    },
    count(table: string): number {
      return (db.query(`SELECT COUNT(*) AS n FROM ${table}`).get() as { n: number }).n;
    },
  };
}

export const schema: SchemaDescriptor = {
  models: {
    Issue: {
      name: "Issue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "votes", fieldType: "number", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        { name: "counter", fieldType: "crdt", indexed: false, lazy: false, crdtCodec: "pn_counter" },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

export const ALL_GROUPS = ["team:a", "team:b"];

export function put(id: string, fields: Record<string, string | number>, groups: string[]): MutationOp {
  return { op: "put", model: "Issue", id, fields, syncGroups: groups };
}

export function patch(id: string, fields: Record<string, string | number>, groups?: string[]): MutationOp {
  return { op: "patch", model: "Issue", id, fields, ...(groups ? { syncGroups: groups } : {}) };
}

export function del(id: string): MutationOp {
  return { op: "delete", model: "Issue", id };
}

/** `op` naming the partition it goes to. */
export function at(partition: string, op: MutationOp): MutationOp {
  return { ...op, partition };
}

let eventCounter = 0;

/** One user entry; client event ids are deterministic per `tag`. */
export function entry(tag: string, ops: MutationOp[], syncGroups: string[] = ALL_GROUPS): CommitBatchEntry {
  const mutations: PendingMutation[] = ops.map((op, i) => ({
    localSeq: i + 1,
    clientEventId: `${tag}-${i}`,
    op,
  }));
  return { userId: "alice", syncGroups, mutations };
}

export function uniqueTag(prefix: string): string {
  return `${prefix}-${++eventCounter}`;
}

export function sortRows<T extends { key: RowKey }>(rows: T[]): T[] {
  return [...rows].sort((a, b) =>
    a.key.model < b.key.model ? -1 : a.key.model > b.key.model ? 1 : a.key.id < b.key.id ? -1 : a.key.id > b.key.id ? 1 : 0,
  );
}

export function pad(n: number, width = 4): string {
  return String(n).padStart(width, "0");
}
