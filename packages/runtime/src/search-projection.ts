import { decodeWire, encodeWire, generateId, parseScopeKey, rowIdError, type PendingMutation, type RowKey, type RowState, type ScalarValue } from "@syncbase/client";
import type { SqlStorageLike } from "./bindings.ts";
import type { ScopeAcl } from "./commit-pipeline.ts";
import type { ObjectStoreLike } from "./object-store.ts";
import { OwnerRecord, type DirtyRow } from "./scope-state.ts";
import type { WorkspaceSequencer } from "./sequencer.ts";

interface EventBase { workspaceId: string; scopeKey: string; emittedAtMs: number }
interface Access { aclSeq: number; scopeSyncGroups: string[]; scopePublic?: boolean }
interface Changes {
  upserts: Array<RowKey & { fields: Record<string, ScalarValue> }>;
  deletes: RowKey[];
}
export type SearchProjectionEvent = EventBase & (
  | ({ kind: "upsert"; sourceSeq: number } & Access & Changes)
  | ({ kind: "aclUpdate" } & Access)
  | { kind: "scopeDelete"; sourceSeq: number }
);
export interface SearchProjectionSink { emit(event: SearchProjectionEvent): Promise<void> }
export interface SearchProjectionOptions {
  projector(ctx: { workspaceId: string; scopeKey: string; acl: ScopeAcl; sourceSeq: number; rows: Array<DirtyRow & { row: RowState | null }> }): Changes | Promise<Changes>;
  sink: SearchProjectionSink;
  projectionDebounceMs?: number;
}
export type ProjectionTargets = ReadonlyMap<string, readonly { model: string; scopeIdField: string }[]>;

interface Scope extends ScopeAcl {
  scopeKey: string;
  appliedAclSeq: number;
  deletedAtSeq: number | null;
  deleteComplete: boolean;
}
interface Doc extends RowKey {
  scopeKey: string;
  docSeq: number;
  deleted: boolean;
  aclSeq: number;
  // A deny-all ACL cannot be represented by [] (public). Retain the
  // unpublished content until a later grant can make it visible again.
  hidden?: Record<string, ScalarValue>;
}
interface Chunk { scopes: Scope[]; docs: Doc[]; writes: PendingMutation[] }
const docKey = (d: RowKey) => JSON.stringify([d.model, d.id]);

class ProjectionIndex {
  scopes = new Map<string, Scope>();
  docs = new Map<string, Doc>();
  merge(chunk: Chunk) {
    for (const s of chunk.scopes) this.scopes.set(s.scopeKey, s);
    for (const d of chunk.docs) this.docs.set(docKey(d), d);
  }
}

export interface ProjectionStateStore {
  load(seq: WorkspaceSequencer): Promise<ProjectionIndex>;
  commit(seq: WorkspaceSequencer, chunk: Chunk, index: ProjectionIndex): Promise<void>;
}

async function commit(seq: WorkspaceSequencer, chunk: Chunk, tx?: () => void) {
  const result = await seq.commitSystemMutations(chunk.writes, tx);
  if (result.rejected.length) throw new Error(result.rejected[0]!.reason);
}

export class DoSqliteProjectionStateStore implements ProjectionStateStore {
  constructor(private sql: SqlStorageLike) {
    sql.exec(`CREATE TABLE IF NOT EXISTS sb_proj_scopes(scope_key TEXT PRIMARY KEY, known_acl_seq INTEGER, applied_acl_seq INTEGER,
      acl_sync_groups TEXT, acl_public INTEGER, deleted_at_seq INTEGER, delete_complete INTEGER)`);
    sql.exec(`CREATE TABLE IF NOT EXISTS sb_proj_docs(model TEXT, id TEXT, scope_key TEXT, doc_seq INTEGER, deleted INTEGER,
      acl_seq INTEGER, hidden BLOB, PRIMARY KEY(model,id))`);
    sql.exec("CREATE INDEX IF NOT EXISTS idx_sb_proj_docs_scope ON sb_proj_docs(scope_key)");
  }
  async load() {
    const index = new ProjectionIndex();
    for (const r of this.sql.exec<{ scope_key: string; known_acl_seq: number; applied_acl_seq: number; acl_sync_groups: string; acl_public: number; deleted_at_seq: number | null; delete_complete: number }>("SELECT * FROM sb_proj_scopes").toArray()) {
      index.scopes.set(r.scope_key, { scopeKey: r.scope_key, aclSeq: r.known_acl_seq, appliedAclSeq: r.applied_acl_seq,
        syncGroups: JSON.parse(r.acl_sync_groups), public: !!r.acl_public, deletedAtSeq: r.deleted_at_seq, deleteComplete: !!r.delete_complete });
    }
    for (const r of this.sql.exec<RowKey & { scope_key: string; doc_seq: number; deleted: number; acl_seq: number; hidden: ArrayBuffer | null }>("SELECT * FROM sb_proj_docs").toArray()) {
      index.docs.set(docKey(r), { model: r.model, id: r.id, scopeKey: r.scope_key, docSeq: r.doc_seq, deleted: !!r.deleted, aclSeq: r.acl_seq,
        hidden: r.hidden ? decodeWire(new Uint8Array(r.hidden)) : undefined });
    }
    return index;
  }
  async commit(seq: WorkspaceSequencer, chunk: Chunk) {
    await commit(seq, chunk, () => {
      for (const s of chunk.scopes) this.sql.exec("INSERT OR REPLACE INTO sb_proj_scopes VALUES(?,?,?,?,?,?,?)",
        s.scopeKey, s.aclSeq, s.appliedAclSeq, JSON.stringify(s.syncGroups), Number(!!s.public), s.deletedAtSeq, Number(s.deleteComplete));
      for (const d of chunk.docs) this.sql.exec("INSERT OR REPLACE INTO sb_proj_docs VALUES(?,?,?,?,?,?,?)",
        d.model, d.id, d.scopeKey, d.docSeq, Number(d.deleted), d.aclSeq, d.hidden ? encodeWire(d.hidden) : null);
    });
  }
}

interface JournalHead { epoch: number; chunks: string[] }

/** Publish immutable redo records *before* applying the WAL batch. The last
 * referenced batch can always be retried, including after a lost response. */
export class ObjectProjectionStateStore implements ProjectionStateStore {
  private head: OwnerRecord<JournalHead>;
  private chunks: string[] = [];
  constructor(private store: ObjectStoreLike, private prefix: string, private epoch: number) {
    this.head = new OwnerRecord(store, `${prefix}/proj-state/head.json`, epoch);
  }
  async load(seq: WorkspaceSequencer) {
    const index = new ProjectionIndex();
    this.chunks = (await this.head.load())?.chunks ?? [];
    await this.head.save({ epoch: this.epoch, chunks: this.chunks });
    for (const key of this.chunks) {
      const obj = await this.store.get(key);
      if (!obj || obj === "not-modified") throw new Error("projection journal gap");
      const chunk = decodeWire<Chunk>(new Uint8Array(await obj.arrayBuffer()));
      if (key === this.chunks.at(-1)) await commit(seq, chunk);
      index.merge(chunk);
    }
    return index;
  }
  async commit(seq: WorkspaceSequencer, chunk: Chunk, index: ProjectionIndex) {
    const compact = this.chunks.length >= 64;
    const key = `${this.prefix}/proj-state/${generateId()}${compact ? ".checkpoint" : ""}.sbw1`;
    const record = compact ? { ...chunk, scopes: [...index.scopes.values(), ...chunk.scopes], docs: [...index.docs.values(), ...chunk.docs] } : chunk;
    await this.store.put(key, encodeWire(record), { onlyIf: { absent: true } });
    const chunks = compact ? [key] : [...this.chunks, key];
    await this.head.save({ epoch: this.epoch, chunks });
    const old = this.chunks;
    this.chunks = chunks;
    await commit(seq, chunk);
    if (compact) await this.store.delete(old);
  }
}

export interface SearchProjectionIngestorOptions {
  sequencer: WorkspaceSequencer;
  stateStore: ProjectionStateStore;
  targets: ProjectionTargets;
}

export class SearchProjectionIngestor implements SearchProjectionSink {
  private index?: ProjectionIndex;
  private chain = Promise.resolve();
  constructor(private opts: SearchProjectionIngestorOptions) {}
  emit(event: SearchProjectionEvent) { return this.applyBatch([event]); }
  resume() { return this.applyBatch([]); }
  applyBatch(events: SearchProjectionEvent[]) {
    const run = this.chain.then(() => this.apply(events));
    this.chain = run.catch(() => { this.index = undefined; });
    return run;
  }

  private async apply(events: SearchProjectionEvent[]) {
    const { sequencer, targets, stateStore } = this.opts;
    await sequencer.ensureInitialized();
    const index = this.index ??= await stateStore.load(sequencer);
    const changed = new Map<string, Scope>();
    const staged = new Map<string, Doc>();
    for (const ev of events) {
      const { kind, id } = parseScopeKey(ev.scopeKey);
      const models = targets.get(kind);
      if (ev.workspaceId !== sequencer.workspaceId || !models) throw new Error("invalid projection source");
      const scope: Scope = changed.get(ev.scopeKey) ?? { ...index.scopes.get(ev.scopeKey) ?? {
        scopeKey: ev.scopeKey, aclSeq: -1, appliedAclSeq: -1, syncGroups: [], deletedAtSeq: null, deleteComplete: false,
      } };
      if (scope.deletedAtSeq !== null) continue;
      changed.set(ev.scopeKey, scope);
      if (ev.kind === "scopeDelete") {
        scope.deletedAtSeq = ev.sourceSeq;
        continue;
      }
      if (ev.aclSeq > scope.aclSeq) {
        scope.aclSeq = ev.aclSeq;
        scope.syncGroups = ev.scopeSyncGroups;
        scope.public = ev.scopePublic === true;
      }
      if (ev.kind !== "upsert") continue;
      const stage = (key: RowKey, fields?: Record<string, ScalarValue>) => {
        const target = models.find(m => m.model === key.model);
        if (!target || (fields && fields[target.scopeIdField] !== id)) throw new Error("invalid projection target");
        const invalid = rowIdError(key.id);
        if (invalid) throw new Error(invalid);
        const k = docKey(key);
        const prev = staged.get(k) ?? index.docs.get(k);
        if (prev && prev.scopeKey !== ev.scopeKey) throw new Error("projection id belongs to another scope");
        if (prev && prev.docSeq >= ev.sourceSeq) return;
        staged.set(k, { model: key.model, id: key.id, scopeKey: ev.scopeKey, docSeq: ev.sourceSeq, deleted: !fields, aclSeq: -1, hidden: fields });
      };
      for (const doc of ev.upserts) stage(doc, doc.fields);
      for (const doc of ev.deletes) stage(doc);
    }

    const save = async (chunk: Chunk) => {
      await stateStore.commit(sequencer, chunk, index);
      index.merge(chunk);
    };
    // Resume any incomplete scope, even if this delivery was for a different one.
    for (const [key, s] of index.scopes) {
      if (!changed.has(key) && (s.deletedAtSeq !== null ? !s.deleteComplete : s.appliedAclSeq < s.aclSeq)) changed.set(key, { ...s });
    }
    for (const [k, doc] of index.docs) {
      const s = changed.get(doc.scopeKey);
      if (s && !doc.deleted && !staged.has(k) && (s.deletedAtSeq !== null || doc.aclSeq < s.aclSeq)) staged.set(k, { ...doc });
    }
    if (!changed.size) return;
    const todo = [...staged.values()];
    for (let i = 0; i < todo.length; i += 400) {
      const docs = todo.slice(i, i + 400);
      const writes: PendingMutation[] = [];
      for (const d of docs) {
        const s = changed.get(d.scopeKey)!;
        const { model, id } = d;
        const syncGroups = s.public ? [] : s.syncGroups;
        if (s.deletedAtSeq !== null) {
          d.docSeq = Math.max(d.docSeq, s.deletedAtSeq);
          d.deleted = true;
        }
        const deny = !s.public && !syncGroups.length;
        if (d.deleted) delete d.hidden;
        else if (deny && !d.hidden) {
          const row = await sequencer.getAuthoritativeRow(model, id);
          if (!row) throw new Error("missing projection document");
          d.hidden = Object.fromEntries(Object.entries(row.fields).map(([k, v]) => [k, v.value as ScalarValue]));
        }
        const op = d.deleted || deny ? { op: "delete" as const, model, id, syncGroups }
          : d.hidden ? { op: "put" as const, model, id, fields: d.hidden, syncGroups }
          : { op: "patch" as const, model, id, fields: {}, syncGroups };
        if (!deny) delete d.hidden;
        d.aclSeq = s.aclSeq;
        writes.push({ op, localSeq: 0, clientEventId: JSON.stringify(["projection", d.scopeKey, model, id, d.docSeq, d.aclSeq, op.op, s.deletedAtSeq]) });
      }
      await save({ docs, writes, scopes: i === 0 ? [...changed.values()] : [] });
    }
    await save({ docs: [], writes: [], scopes: [...changed.values()].map(s => ({ ...s,
      appliedAclSeq: s.aclSeq, deleteComplete: s.deletedAtSeq !== null })) });
  }
}
