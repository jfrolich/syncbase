import type { CommittedEvent, RowKey } from "@syncbase/client";
import type { SqlStorageLike } from "./bindings.ts";
import type { ScopeAcl } from "./commit-pipeline.ts";
import type { ObjectStoreLike } from "./object-store.ts";

export interface ScopeMeta {
  state: "active" | "deleting" | "deleted";
  epoch: number;
  acl: ScopeAcl;
  projectedAclSeq: number;
  finalSeq: number;
  projectedSeq: number;
  searchDeleteAcked: boolean;
  sweepAfterMs: number | null;
  sweepComplete: boolean;
}

export interface DirtyRow { key: RowKey; seq: number; deleted: boolean }

export interface ScopeStateStore {
  load(): Promise<ScopeMeta | null>;
  save(meta: ScopeMeta): Promise<void>;
  record(events: CommittedEvent[]): void;
  dirty(through: number): DirtyRow[];
  clear(): void;
}

function touched(events: CommittedEvent[], put: (row: DirtyRow) => void) {
  for (const { op, seq } of events) {
    for (const p of op.op === "batch" ? op.ops : [op]) {
      put({ key: { model: p.model, id: p.id }, seq, deleted: p.op === "delete" });
    }
  }
}

export class DoSqliteScopeStateStore implements ScopeStateStore {
  constructor(private sql: SqlStorageLike) {
    sql.exec("CREATE TABLE IF NOT EXISTS sb_scope_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
    sql.exec("CREATE TABLE IF NOT EXISTS sb_proj_dirty (model TEXT NOT NULL, id TEXT NOT NULL, last_seq INTEGER NOT NULL, deleted INTEGER NOT NULL, PRIMARY KEY(model,id))");
  }
  async load(): Promise<ScopeMeta | null> {
    const row = this.sql.exec<{ value: string }>("SELECT value FROM sb_scope_meta WHERE key='meta'").toArray()[0];
    return row ? JSON.parse(row.value) : null;
  }
  async save(meta: ScopeMeta) {
    const write = () => {
      this.sql.exec("INSERT OR REPLACE INTO sb_scope_meta VALUES ('meta', ?)", JSON.stringify(meta));
      this.sql.exec("DELETE FROM sb_proj_dirty WHERE last_seq <= ?", meta.projectedSeq);
    };
    if (this.sql.transactionSync) this.sql.transactionSync(write);
    else write();
  }
  record(events: CommittedEvent[]) {
    touched(events, ({ key, seq, deleted }) => {
      this.sql.exec("INSERT OR REPLACE INTO sb_proj_dirty VALUES (?,?,?,?)", key.model, key.id, seq, Number(deleted));
    });
  }
  dirty(through: number) {
    return this.sql.exec<RowKey & { last_seq: number; deleted: number }>("SELECT * FROM sb_proj_dirty WHERE last_seq <= ?", through)
      .toArray().map(({ model, id, last_seq, deleted }) => ({ key: { model, id }, seq: last_seq, deleted: !!deleted }));
  }
  clear() {
    // A room whose deletion began on an earlier release never created the newer tables.
    const tables = this.sql.exec<{ name: string }>("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('sb_wal','sb_dedup','sb_proj_dirty','sb_outbox','sb_receipts')").toArray();
    for (const { name } of tables) this.sql.exec(`DELETE FROM ${name}`);
  }
}

/** The lease holder claims this key once at activation. Every subsequent
 * write must use its last etag, never a refreshed etag after a conflict. */
export class OwnerRecord<T extends { epoch: number }> {
  private etag?: string;
  constructor(private store: ObjectStoreLike, private key: string, private epoch: number) {}
  async load(): Promise<T | null> {
    const obj = await this.store.get(this.key);
    if (!obj || obj === "not-modified") return null;
    const data: T = JSON.parse(await obj.text());
    if (data.epoch > this.epoch) throw new Error("owner fenced");
    this.etag = obj.etag;
    return data;
  }
  async save(data: T) {
    const result = await this.store.put(this.key, JSON.stringify({ ...data, epoch: this.epoch }), {
      onlyIf: this.etag ? { etag: this.etag } : { absent: true },
    });
    if (result === "conflict") throw new Error("owner fenced");
    this.etag = result.etag;
  }
}

export class ObjectScopeStateStore implements ScopeStateStore {
  private meta: OwnerRecord<ScopeMeta>;
  private rows = new Map<string, DirtyRow>();
  constructor(store: ObjectStoreLike, prefix: string, epoch: number) {
    this.meta = new OwnerRecord(store, `${prefix}/scope-meta.json`, epoch);
  }
  load() { return this.meta.load(); }
  async save(meta: ScopeMeta) {
    await this.meta.save(meta);
    for (const [k, r] of this.rows) if (r.seq <= meta.projectedSeq) this.rows.delete(k);
  }
  record(events: CommittedEvent[]) {
    touched(events, row => {
      const k = JSON.stringify(row.key);
      if ((this.rows.get(k)?.seq ?? 0) <= row.seq) this.rows.set(k, row);
    });
  }
  dirty(through: number) { return [...this.rows.values()].filter(r => r.seq <= through); }
  clear() { this.rows.clear(); }
}
