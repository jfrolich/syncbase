import type { CommandDefinition } from "./command.ts";
import {
  type AffectedRow,
  type CommittedEvent,
  type CrdtFieldState,
  type MutationOp,
  type PendingMutation,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type ServerBatch,
  subscriptionHash,
} from "./types.ts";

/**
 * Storage + optimistic-overlay engine contract implemented by both:
 * 1. `WasmWorkerLocalEngine` (browser dedicated Worker running `syncbase-wasm` on OPFS)
 * 2. `MemoryLocalEngine` (pure TS implementation with identical semantics for SSR & tests)
 */
export interface LocalEngineAdapter {
  headSeq(): number;
  registerCommand(def: CommandDefinition<any>): void;
  applyLocal(
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }>;
  applyServerBatch(batch: ServerBatch): Promise<AffectedRow[]>;
  /** Merge bootstrap or partial-load snapshot rows into confirmed state (even when updatedSeq <= headSeq). */
  hydrateRows(
    rows: Array<{ key: RowKey; row: RowState }>,
    headSeq?: number,
  ): Promise<AffectedRow[]>;
  get(model: string, id: string): RowState | null;
  scanModel(model: string): Array<{ key: RowKey; row: RowState }>;
  scanIndex(model: string, indexName: string, keyValue: string): Array<{ key: RowKey; row: RowState }>;
  markPartialLoaded(model: string, indexName: string, keyValue: string): number;
  isPartialLoaded(model: string, indexName: string, keyValue: string): boolean;
  loadedSubscriptionHashes(): number[];
  pendingMutations(): PendingMutation[];
  /** Export confirmed rows (without optimistic overlay) for durable local snapshots. */
  exportConfirmedRows?(): Array<{ key: RowKey; row: RowState }>;
  /** Export hydrated partial slice descriptors for durable local snapshots. */
  loadedPartialSlices?(): Array<{ model: string; indexName: string; keyValue: string }>;
  /** Evict all rows whose non-empty `syncGroups` no longer intersect `allowedSyncGroups`. */
  purgeUnauthorizedRows?(allowedSyncGroups: ReadonlySet<string>): AffectedRow[];
  /** Clear confirmed rows + partial markers while keeping unconfirmed pending mutations (for re-bootstrap). */
  resetConfirmedState?(): AffectedRow[];
}

function rowKeyStr(model: string, id: string): string {
  return `${model}\x1f${id}`;
}

function cloneRow(row: RowState): RowState {
  const fields: RowState["fields"] = {};
  for (const [k, entry] of Object.entries(row.fields)) {
    if (entry.kind === "scalar") {
      fields[k] = { ...entry };
    } else {
      fields[k] = {
        seq: entry.seq,
        kind: "crdt",
        value: {
          checkpoint: new Uint8Array(entry.value.checkpoint),
          updates: entry.value.updates.map((u) => ({
            seq: u.seq,
            bytes: new Uint8Array(u.bytes),
          })),
        },
      };
    }
  }
  return {
    fields,
    deletedAt: row.deletedAt,
    syncGroups: [...row.syncGroups],
    updatedSeq: row.updatedSeq,
  };
}

function isRowDeleted(row: RowState): boolean {
  if (row.deletedAt === null) return false;
  let maxFieldSeq = 0;
  for (const f of Object.values(row.fields)) {
    if (f.seq > maxFieldSeq) maxFieldSeq = f.seq;
  }
  return row.deletedAt >= maxFieldSeq;
}

function applyPrimitiveToRow(row: RowState, seq: number, op: MutationOp): string[] {
  const changed: string[] = [];
  if (seq > row.updatedSeq) row.updatedSeq = seq;

  switch (op.op) {
    case "put": {
      if (row.deletedAt !== null && seq > row.deletedAt) {
        row.deletedAt = null;
      }
      if (op.syncGroups.length > 0) {
        row.syncGroups = [...op.syncGroups];
      }
      for (const [k, v] of Object.entries(op.fields)) {
        const existing = row.fields[k];
        if (!existing || seq >= existing.seq) {
          row.fields[k] = { seq, kind: "scalar", value: v };
          changed.push(k);
        }
      }
      break;
    }
    case "patch": {
      if (op.syncGroups) {
        row.syncGroups = [...op.syncGroups];
      }
      for (const [k, v] of Object.entries(op.fields)) {
        const existing = row.fields[k];
        if (!existing || seq >= existing.seq) {
          row.fields[k] = { seq, kind: "scalar", value: v };
          changed.push(k);
        }
      }
      break;
    }
    case "delete": {
      if (op.syncGroups) {
        row.syncGroups = [...op.syncGroups];
      }
      if (row.deletedAt === null || seq >= row.deletedAt) {
        row.deletedAt = seq;
        changed.push("__deleted");
      }
      break;
    }
    case "crdtUpdate": {
      if (op.syncGroups) {
        row.syncGroups = [...op.syncGroups];
      }
      const existing = row.fields[op.field];
      let state: CrdtFieldState;
      if (existing && existing.kind === "crdt") {
        state = existing.value;
      } else {
        state = { checkpoint: new Uint8Array(0), updates: [] };
        row.fields[op.field] = { seq, kind: "crdt", value: state };
      }
      const dup = state.updates.some(
        (u) => u.seq === seq && bytesEqual(u.bytes, op.update),
      );
      if (!dup) {
        state.updates.push({ seq, bytes: new Uint8Array(op.update) });
        state.updates.sort((a, b) => a.seq - b.seq);
      }
      row.fields[op.field]!.seq = Math.max(row.fields[op.field]!.seq, seq);
      changed.push(op.field);
      break;
    }
    case "crdtCheckpoint": {
      const existing = row.fields[op.field];
      const remaining =
        existing && existing.kind === "crdt"
          ? existing.value.updates.filter((u) => u.seq > op.coveredSeq)
          : [];
      row.fields[op.field] = {
        seq: Math.max(existing?.seq ?? 0, seq),
        kind: "crdt",
        value: { checkpoint: new Uint8Array(op.checkpoint), updates: remaining },
      };
      changed.push(op.field);
      break;
    }
    case "command":
      throw new Error(`Command '${op.name}' must be expanded before primitive apply`);
  }
  return changed;
}

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function mergeRowsInPlace(target: RowState, incoming: RowState): void {
  const incomingNewer = incoming.updatedSeq >= target.updatedSeq;
  if (incoming.updatedSeq > target.updatedSeq) {
    target.updatedSeq = incoming.updatedSeq;
  }
  if (incoming.deletedAt !== null) {
    target.deletedAt =
      target.deletedAt === null
        ? incoming.deletedAt
        : Math.max(target.deletedAt, incoming.deletedAt);
  }
  if ((incoming.syncGroups.length > 0 && incomingNewer) || target.syncGroups.length === 0) {
    target.syncGroups = [...incoming.syncGroups];
  }
  for (const [k, entry] of Object.entries(incoming.fields)) {
    const existing = target.fields[k];
    if (!existing) {
      target.fields[k] =
        entry.kind === "scalar"
          ? { ...entry }
          : {
              seq: entry.seq,
              kind: "crdt",
              value: {
                checkpoint: new Uint8Array(entry.value.checkpoint),
                updates: entry.value.updates.map((u) => ({
                  seq: u.seq,
                  bytes: new Uint8Array(u.bytes),
                })),
              },
            };
    } else if (existing.kind === "crdt" && entry.kind === "crdt") {
      if (entry.value.checkpoint.length > 0 && existing.value.checkpoint.length === 0) {
        existing.value.checkpoint = new Uint8Array(entry.value.checkpoint);
      }
      for (const u of entry.value.updates) {
        if (!existing.value.updates.some((e) => e.seq === u.seq && bytesEqual(e.bytes, u.bytes))) {
          existing.value.updates.push({ seq: u.seq, bytes: new Uint8Array(u.bytes) });
        }
      }
      existing.value.updates.sort((a, b) => a.seq - b.seq);
      existing.seq = Math.max(existing.seq, entry.seq);
    } else if (entry.seq >= existing.seq) {
      target.fields[k] =
        entry.kind === "scalar"
          ? { ...entry }
          : {
              seq: entry.seq,
              kind: "crdt",
              value: {
                checkpoint: new Uint8Array(entry.value.checkpoint),
                updates: entry.value.updates.map((u) => ({
                  seq: u.seq,
                  bytes: new Uint8Array(u.bytes),
                })),
              },
            };
    }
  }
}

/**
 * In-memory engine implementing the exact confirmed-state + optimistic-overlay
 * discard-and-replay contract of `crates/syncbase-core`.
 */
export class MemoryLocalEngine implements LocalEngineAdapter {
  private readonly _schema: SchemaDescriptor;
  private _headSeq = 0;
  private _nextLocalSeq = 1;
  private readonly _appliedSeqs = new Set<number>();
  private readonly _confirmed = new Map<string, { key: RowKey; row: RowState }>();
  private readonly _overlay = new Map<string, { key: RowKey; row: RowState }>();
  private _pending: PendingMutation[] = [];
  private readonly _commands = new Map<string, CommandDefinition<any>>();
  private readonly _loadedPartials = new Set<number>();
  private readonly _loadedPartialSlices = new Map<
    number,
    { model: string; indexName: string; keyValue: string }
  >();

  constructor(schema: SchemaDescriptor) {
    this._schema = schema;
  }

  headSeq(): number {
    return this._headSeq;
  }

  registerCommand(def: CommandDefinition<any>): void {
    this._commands.set(def.name, def);
  }

  pendingMutations(): PendingMutation[] {
    return [...this._pending];
  }

  markPartialLoaded(model: string, indexName: string, keyValue: string): number {
    const h = subscriptionHash(model, indexName, keyValue);
    this._loadedPartials.add(h);
    this._loadedPartialSlices.set(h, { model, indexName, keyValue });
    return h;
  }

  isPartialLoaded(model: string, indexName: string, keyValue: string): boolean {
    return this._loadedPartials.has(subscriptionHash(model, indexName, keyValue));
  }

  loadedSubscriptionHashes(): number[] {
    return Array.from(this._loadedPartials).sort((a, b) => a - b);
  }

  async applyLocal(
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }> {
    const localSeq = this._nextLocalSeq++;
    const pending: PendingMutation = { localSeq, clientEventId, op };
    this._pending.push(pending);
    const touched = this.applyToOverlay(op, this._headSeq + localSeq);
    return { pending, affected: this.buildAffected(touched) };
  }

  async applyServerBatch(batch: ServerBatch): Promise<AffectedRow[]> {
    const touched = new Map<string, { key: RowKey; fields: Set<string> }>();
    const doneIds = new Set<string>();

    for (const rej of batch.rejected) {
      doneIds.add(rej.clientEventId);
    }

    // Track previously overlaid rows so dropped/reverted optimistic writes notify listeners.
    for (const [k, entry] of this._overlay) {
      const fset = new Set<string>(Object.keys(entry.row.fields));
      if (entry.row.deletedAt !== null) fset.add("__deleted");
      touched.set(k, { key: entry.key, fields: fset });
    }

    let maxEventSeq = this._headSeq;
    for (const ev of batch.events) {
      if (ev.clientEventId) doneIds.add(ev.clientEventId);
      if (this._appliedSeqs.has(ev.seq)) continue;
      this._appliedSeqs.add(ev.seq);
      this.applyConfirmedEvent(ev, touched);
      if (ev.seq > maxEventSeq) maxEventSeq = ev.seq;
    }
    this._headSeq = maxEventSeq;
    if (batch.events.length === 0 && batch.headSeq > this._headSeq) {
      this._headSeq = batch.headSeq;
    }

    // Discard overlay, prune confirmed/rejected pending ops, and replay remaining ones!
    this._pending = this._pending.filter((p) => !doneIds.has(p.clientEventId));
    this._overlay.clear();

    for (const p of this._pending) {
      const sub = this.applyToOverlay(p.op, this._headSeq + p.localSeq);
      for (const [k, info] of sub) {
        let existing = touched.get(k);
        if (!existing) {
          existing = { key: info.key, fields: new Set() };
          touched.set(k, existing);
        }
        for (const f of info.fields) existing.fields.add(f);
      }
    }

    return this.buildAffected(touched);
  }

  async hydrateRows(
    rows: Array<{ key: RowKey; row: RowState }>,
    headSeq?: number,
  ): Promise<AffectedRow[]> {
    const touched = new Map<string, { key: RowKey; fields: Set<string> }>();
    for (const { key, row } of rows) {
      const k = rowKeyStr(key.model, key.id);
      const existing = this._confirmed.get(k);
      if (!existing) {
        this._confirmed.set(k, { key, row: cloneRow(row) });
      } else {
        mergeRowsInPlace(existing.row, row);
      }
      const fset = new Set<string>(Object.keys(row.fields));
      if (row.deletedAt !== null) fset.add("__deleted");
      touched.set(k, { key, fields: fset });
    }
    if (headSeq !== undefined && headSeq > this._headSeq) {
      this._headSeq = headSeq;
    }

    // Re-materialize optimistic overlay on top of newly hydrated confirmed rows.
    if (this._pending.length > 0) {
      this._overlay.clear();
      for (const p of this._pending) {
        const sub = this.applyToOverlay(p.op, this._headSeq + p.localSeq);
        for (const [k, info] of sub) {
          let existing = touched.get(k);
          if (!existing) {
            existing = { key: info.key, fields: new Set() };
            touched.set(k, existing);
          }
          for (const f of info.fields) existing.fields.add(f);
        }
      }
    }

    return this.buildAffected(touched);
  }

  get(model: string, id: string): RowState | null {
    const k = rowKeyStr(model, id);
    const entry = this._overlay.get(k) ?? this._confirmed.get(k);
    if (!entry || isRowDeleted(entry.row)) return null;
    return cloneRow(entry.row);
  }

  scanModel(model: string): Array<{ key: RowKey; row: RowState }> {
    const merged = new Map<string, { key: RowKey; row: RowState }>();
    for (const [k, v] of this._confirmed) {
      if (v.key.model === model) merged.set(k, v);
    }
    for (const [k, v] of this._overlay) {
      if (v.key.model === model) merged.set(k, v);
    }
    const out: Array<{ key: RowKey; row: RowState }> = [];
    for (const entry of merged.values()) {
      if (!isRowDeleted(entry.row)) {
        out.push({ key: entry.key, row: cloneRow(entry.row) });
      }
    }
    return out;
  }

  scanIndex(
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }> {
    return this.scanModel(model).filter(({ row }) => {
      const f = row.fields[indexName];
      if (!f || f.kind !== "scalar" || f.value === null || f.value === undefined) {
        return false;
      }
      return String(f.value) === keyValue;
    });
  }

  private expandOp(
    op: MutationOp,
    lookup: (model: string, id: string) => RowState | null,
  ): MutationOp[] {
    if (op.op !== "command") return [op];
    const def = this._commands.get(op.name);
    if (!def) {
      throw new Error(`Unknown semantic command '${op.name}'`);
    }
    const current = lookup(op.model, op.id);
    return def.apply({
      model: op.model,
      id: op.id,
      current,
      payload: op.payload,
    });
  }

  private applyConfirmedEvent(
    ev: CommittedEvent,
    touched: Map<string, { key: RowKey; fields: Set<string> }>,
  ): void {
    const expanded = this.expandOp(ev.op, (m, id) => {
      const found = this._confirmed.get(rowKeyStr(m, id));
      return found ? cloneRow(found.row) : null;
    });
    for (const prim of expanded) {
      const k = rowKeyStr(prim.model, prim.id);
      let entry = this._confirmed.get(k);
      if (!entry) {
        entry = {
          key: { model: prim.model, id: prim.id },
          row: { fields: {}, deletedAt: null, syncGroups: [], updatedSeq: 0 },
        };
        this._confirmed.set(k, entry);
      }
      const changed = applyPrimitiveToRow(entry.row, ev.seq, prim);
      let t = touched.get(k);
      if (!t) {
        t = { key: entry.key, fields: new Set() };
        touched.set(k, t);
      }
      for (const f of changed) t.fields.add(f);
    }
  }

  private applyToOverlay(
    op: MutationOp,
    effSeq: number,
  ): Map<string, { key: RowKey; fields: Set<string> }> {
    const expanded = this.expandOp(op, (m, id) => {
      const k = rowKeyStr(m, id);
      const found = this._overlay.get(k) ?? this._confirmed.get(k);
      return found ? cloneRow(found.row) : null;
    });
    const touched = new Map<string, { key: RowKey; fields: Set<string> }>();
    for (const prim of expanded) {
      const k = rowKeyStr(prim.model, prim.id);
      let entry = this._overlay.get(k);
      if (!entry) {
        const base = this._confirmed.get(k);
        entry = {
          key: { model: prim.model, id: prim.id },
          row: base
            ? cloneRow(base.row)
            : { fields: {}, deletedAt: null, syncGroups: [], updatedSeq: 0 },
        };
        this._overlay.set(k, entry);
      }
      const changed = applyPrimitiveToRow(entry.row, effSeq, prim);
      let t = touched.get(k);
      if (!t) {
        t = { key: entry.key, fields: new Set() };
        touched.set(k, t);
      }
      for (const f of changed) t.fields.add(f);
    }
    return touched;
  }

  private buildAffected(
    touched: Map<string, { key: RowKey; fields: Set<string> }>,
  ): AffectedRow[] {
    const out: AffectedRow[] = [];
    for (const [k, info] of touched) {
      const cur = this._overlay.get(k) ?? this._confirmed.get(k);
      const deleted = !cur || isRowDeleted(cur.row);
      out.push({
        key: info.key,
        changedFields: Array.from(info.fields),
        deleted,
      });
    }
    return out;
  }

  get schema(): SchemaDescriptor {
    return this._schema;
  }

  exportConfirmedRows(): Array<{ key: RowKey; row: RowState }> {
    const out: Array<{ key: RowKey; row: RowState }> = [];
    for (const entry of this._confirmed.values()) {
      out.push({ key: entry.key, row: cloneRow(entry.row) });
    }
    return out;
  }

  loadedPartialSlices(): Array<{ model: string; indexName: string; keyValue: string }> {
    return Array.from(this._loadedPartialSlices.values());
  }

  purgeUnauthorizedRows(allowedSyncGroups: ReadonlySet<string>): AffectedRow[] {
    const affected: AffectedRow[] = [];
    const removeFrom = (map: Map<string, { key: RowKey; row: RowState }>) => {
      for (const [k, entry] of Array.from(map.entries())) {
        if (
          entry.row.syncGroups.length > 0 &&
          !entry.row.syncGroups.some((g) => allowedSyncGroups.has(g))
        ) {
          map.delete(k);
          affected.push({ key: entry.key, changedFields: [], deleted: true });
        }
      }
    };
    removeFrom(this._confirmed);
    removeFrom(this._overlay);
    return affected;
  }

  resetConfirmedState(): AffectedRow[] {
    const affected: AffectedRow[] = [];
    for (const entry of this._confirmed.values()) {
      affected.push({ key: entry.key, changedFields: [], deleted: true });
    }
    this._confirmed.clear();
    this._overlay.clear();
    this._headSeq = 0;
    this._loadedPartials.clear();
    this._loadedPartialSlices.clear();
    // Replay still-unconfirmed pending mutations onto the clean overlay
    let pendingIdx = 0;
    for (const p of this._pending) {
      pendingIdx++;
      this.applyToOverlay(p.op, pendingIdx);
    }
    return affected;
  }
}

/**
 * Protocol messages for running `syncbase-wasm` inside a dedicated browser Web Worker
 * backed by OPFS (`FileSystemSyncAccessHandle`).
 */
export type OpfsWorkerRequest =
  | { id: number; type: "init"; schemaJson: string; dbName: string }
  | { id: number; type: "applyLocal"; clientEventId: string; opJson: string }
  | { id: number; type: "applyServerBatch"; batchJson: string }
  | { id: number; type: "importSegment"; segmentId: string; level: number; bytes: Uint8Array }
  | { id: number; type: "flushL0" }
  | { id: number; type: "compactAll"; tombstoneWatermark: number }
  | { id: number; type: "get"; model: string; rowId: string }
  | { id: number; type: "scanIndex"; model: string; indexName: string; keyValue: string };

export type OpfsWorkerResponse =
  | { id: number; ok: true; result: unknown }
  | { id: number; ok: false; error: string };
