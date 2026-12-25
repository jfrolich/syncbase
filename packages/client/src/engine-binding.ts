/**
 * The Rust engine's binding as the engine host sees it (`syncbase-wasm`'s `WasmEngine`), and the
 * engine's JSON forms of values, rows and ops (`opToRustJson`, `rustJsonToRowState`, ...). The
 * host (`opfs-worker.ts`, `shared-syncbase-host.ts`, `host-sync.ts`) calls the engine directly;
 * the server's wrapper is `RustEngine` in `@syncbase/runtime`.
 */
import type { CommandDefinition } from "./command.ts";
import { type QueryResult, type WireQueryResult, fromWireQueryResult } from "./query-types.ts";
import { decodeQueryFrame, decodeRow } from "./row-codec.ts";
import { type CrdtFieldState, type FieldEntry, type MutationOp, type RowState, type ScalarValue } from "./types.ts";

/**
 * Structural interface matching the compiled `syncbase-wasm` `WasmEngine` class.
 */
export interface RustWasmEngineInstance {
  headSeq(): bigint;
  /** Keep confirmed rows without postings (`true`); queries then fail. */
  setRowsOnly?(rowsOnly: boolean): void;
  manifestJson(): string;
  /** `opJson` of a saved write also holds the `localSeq` it had: it goes back to that place. */
  applyLocal(clientEventId: string, opJson: string): string;
  applyServerBatch(batchJson: string, completions?: Uint8Array): string;
  /** `rows`: rows frame (`encodeRows`); returns affected rows JSON. */
  hydrateRows(rows: Uint8Array, headSeq?: bigint | null): string;
  replaceScopeConfirmed?(modelsJson: string, id: string, rows: Uint8Array): string;
  flushL0(): string | undefined;
  /**
   * Resumable jobs (RFC 0004 section 10.3): `kind` is `flush`, `checkpoint`,
   * `compact` (`arg`: tombstone watermark), `indexMerge` (`arg` 1: every run),
   * `evict` (`keysJson`) or `due`. False when there is nothing to do.
   */
  startJob(kind: string, arg?: number | null, keysJson?: string | null): boolean;
  /** One step of about `budgetMs`: JSON `{ state: "idle" | "running" | "done", kind?, segment?, affectedCount? }`. */
  stepJob(budgetMs: number): string;
  /** JSON `AffectedRow[]` of the last finished job (an eviction's rows), once. */
  takeJobAffected(): string;
  abandonJob(): void;
  jobKind(): string | undefined;
  dueJob(): string | undefined;
  setDeferJobs(defer: boolean): void;
  reclaimStep(max: number): boolean;
  /** Register a command: `apply(model, id, rowBytes?, payloadJson)` returns the primitive ops' JSON (`commandApply`). */
  registerCommand?(name: string, apply: (model: string, id: string, row: Uint8Array | undefined, payloadJson: string) => string): void;
  /** Apply a server batch (`beginServerBatch`) or rows frame (`beginHydrate`) in slices with `ingestStep`. */
  beginServerBatch(batchJson: string): void;
  beginHydrate(rows: Uint8Array, headSeq?: bigint): void;
  /** Slices of at most `maxSlice` for about `budgetMs`; once done the number of rows they changed, else undefined. */
  ingestStep(budgetMs: number, maxSlice: number): number | undefined;
  memtableRows(): number;
  exportSegment(segmentId: string): Uint8Array;
  importSegment(segmentId: string, level: number, bytes: Uint8Array): string;
  compactAll(tombstoneWatermark: bigint): string | undefined;
  get(model: string, id: string): Uint8Array | undefined;
  getConfirmed?(model: string, id: string): Uint8Array | undefined;
  getRawConfirmed?(model: string, id: string): Uint8Array | undefined;
  uncoveredRows(modelsJson: string, slicesJson: string): string;
  exportConfirmedRows?(includeTombstones?: boolean | null): Uint8Array;
  purgeUnauthorizedRows?(allowedGroupsJson: string): string;
  evictRows?(keysJson: string): string;
  pendingMutations?(): string;
  /** Changes with `pendingMutations`. */
  pendingVersion(): number;
  /** The writes of a named overlay, as `pendingMutations`. */
  overlayPending(name: string): string;
  /** JSON `string[]`: `clientEventId`s of the default view's pending writes. */
  pendingClientEventIds?(): string;
  scanModel(model: string, filterJson?: string | null): Uint8Array;
  scanIndex(model: string, indexName: string, keyValue: string, filterJson?: string | null): Uint8Array;
  scanIndexRange?(
    model: string,
    indexName: string,
    minKey?: string | null,
    maxKey?: string | null,
    inclusiveMin?: boolean,
    inclusiveMax?: boolean,
    limit?: number | null,
    descending?: boolean,
    filterJson?: string | null,
  ): Uint8Array;
  scanRange?(
    model: string,
    startId?: string | null,
    endId?: string | null,
    limit?: number | null,
    filterJson?: string | null,
  ): Uint8Array;
  scanSyncGroup?(syncGroup: string, model?: string | null): Uint8Array;
  countIndex?(model: string, indexName: string, keyValue: string, filterJson?: string | null): number;
  createOverlay?(name: string, fromOptimistic: boolean): void;
  listOverlays?(): string;
  discardOverlay?(name: string): boolean;
  applyLocalToOverlay?(name: string, clientEventId: string, opJson: string): string;
  promoteOverlay?(name: string): string;
  getInOverlay?(name: string, model: string, id: string): Uint8Array | undefined;
  scanModelInOverlay?(name: string, model: string, filterJson?: string | null): Uint8Array;
  scanIndexInOverlay?(
    name: string,
    model: string,
    indexName: string,
    keyValue: string,
    filterJson?: string | null,
  ): Uint8Array;
  scanRangeInOverlay?(
    name: string,
    model: string,
    startId?: string | null,
    endId?: string | null,
    limit?: number | null,
    filterJson?: string | null,
  ): Uint8Array;
  scanSyncGroupInOverlay?(name: string, syncGroup: string, model?: string | null): Uint8Array;
  /** Query frame (`decodeQueryFrame`). */
  query?(specJson: string, filterJson?: string | null): Uint8Array;
  /**
   * Fill the engine `beginLoad` returns beside this one, then show its rows instead of this one's
   * in one step with `finishLoad` (throws when a clear, a lost group or another load came in
   * between), or drop it (RFC 0007). Both take the copy.
   */
  beginLoad(): RustWasmEngineInstance;
  finishLoad(copy: RustWasmEngineInstance): void;
  discardLoad(): void;
  /** Forget the rows, what they cover and the pending writes (`takeDroppedWrites`). */
  clear(): void;
  /**
   * Taken before rows are fetched. `checkRead`: they may go in (without the ones the server took
   * away meanwhile, which the engine leaves out). `checkLoad`: no clear, lost group or load since.
   */
  readToken(): bigint;
  checkRead(token: bigint): boolean;
  checkLoad(token: bigint): boolean;
  /** What the rows cover, saved with them (JSON `Coverage` of the engine): all of it, or a part. */
  coverage(): string;
  restoreCoverage(coverageJson: string): void;
  /** The sync groups (`undefined` before a bootstrap is whole). */
  groups(): string | undefined;
  /** A bootstrap of these groups is in. */
  complete(groupsJson: string): void;
  isComplete(): boolean;
  /** The instant models of the schema, and those of them not held whole. */
  instantModels(): string;
  missingModels(): string;
  /** The hello named the groups `given` of those `asked` for: the rows of others go. Whether the host must bootstrap. */
  confirmGroups(askedJson: string, givenJson: string): boolean;
  /** Whether the host must bootstrap to hold the groups `asked` of those it is `given`. */
  lacksGroups(askedJson: string, givenJson: string): boolean;
  /** Whether an answer for the groups `given` covers all that the replica holds. */
  coversGroups(givenJson: string): boolean;
  cursors(): string;
  setCursors(cursorsJson: string): void;
  /** The lists of partial models held whole (`SavedSlice[]`). */
  slices(): string;
  holdsSlice(model: string, index: string, key: string): boolean;
  coverSlice(model: string, index: string, key: string): void;
  dropSlices(slicesJson: string): void;
  /** What the host keeps beside the rows. */
  setNote(note: string): void;
  /** Live queries (RFC 0004 section 6, `host-protocol.ts`). */
  liveConnect?(tab: number): void;
  liveDisconnect?(tab: number): void;
  /** Keep no WAL and no replay log: the store is reopened from its flushed state only. */
  setUnlogged?(unlogged: boolean): void;
  setReplica?(replica: boolean): void;
  /** The flushed state a saved store reopens with (`undefined`: it is not a whole replica, flush first), the objects it names, and their bytes. */
  storedManifestJson?(): string | undefined;
  storedObjectKeys?(): string;
  exportObject?(key: string): Uint8Array;
  liveSubscribe?(tab: number, requestJson: string): void;
  liveUnsubscribe?(tab: number, subId: number): void;
  /** RFC 0004 section 6.8: hold a query whose slice is not loaded; the server's answer; the slice is in. */
  liveHoldRemote?(tab: number, subId: number): boolean;
  liveRemoteAnswer?(tab: number, subId: number, resultJson: string, rows: Uint8Array): boolean;
  liveGoLocal?(tab: number, subId: number): void;
  /**
   * RFC 0004 section 6.8, "What a view keeps": the tab keeps the result of the host before this
   * one (`liveKeep`), and a page that a server's change makes shorter (`liveAsked`), until the
   * server's answer, `liveGoLocal`, a write that changes the result, or `liveUnanswered`.
   */
  liveKeep?(tab: number, subId: number): boolean;
  liveAsked?(tab: number, subId: number): void;
  liveUnanswered?(tab: number, subId: number): void;
  /**
   * RFC 0004 section 6.8, windows: the replica holds a part of the rows the query reads (the
   * server's answer among them), so the engine runs it, with the server's facts (`SubResult`
   * JSON: `count`, `aggregate`, `total`, `hasNext`, `nextCursor`).
   */
  liveWindowAnswer?(tab: number, subId: number, factsJson: string): boolean;
  /**
   * RFC 0004 section 6.8: a query of a partial model that names no slice runs on the rows the
   * replica holds until the server's first answer (`liveWindowAnswer`); an empty first result
   * is not sent.
   */
  liveLocalFirst?(tab: number, subId: number): boolean;
  liveRelease?(tab: number, view: string | null | undefined, keysJson: string): void;
  liveRead?(tab: number, reqId: number, view: string | null | undefined, keysJson: string): void;
  liveMutate?(tab: number, localSeq: bigint, clientEventId: string, opJson: string, overlay?: string | null): string | undefined;
  /** Refuse a write of a tab. */
  liveReject?(tab: number, localSeq: bigint, clientEventId: string, error: string): void;
  /** With `budgetMs`, a part of the update: `liveHasUpdate` says whether more follows. */
  liveTakeUpdate?(tab: number, budgetMs?: number): Uint8Array | undefined;
  liveHasUpdate?(tab: number): boolean;
  liveRunFresh?(requestJson: string): string;
  liveSetMaxHeldRows?(n: number): void;
  liveStats?(reset: boolean): string;
  liveHeldRows?(tab: number): string;
  queryInOverlay?(overlay: string, specJson: string, filterJson?: string | null): Uint8Array;
  setBlockCacheBytes?(bytes: number): void;
  /** JSON `IdClash[]`: the IDs two partitions share, met since the last call. */
  takeIdClashes?(): string | undefined;
  /** JSON `PendingMutation[]`: unconfirmed writes that went with their row since the last call. */
  takeDroppedWrites?(): string | undefined;
  countQueryJson?(specJson: string, filterJson?: string | null): number;
  countQueryInOverlayJson?(overlay: string, specJson: string, filterJson?: string | null): number;
  aggregateJson?(specJson: string, filterJson?: string | null): string;
  aggregateInOverlayJson?(overlay: string, specJson: string, filterJson?: string | null): string;
  explainJson?(specJson: string, filterJson: string | null | undefined, analyze: boolean): string;
  explainInOverlayJson?(
    overlay: string,
    specJson: string,
    filterJson: string | null | undefined,
    analyze: boolean,
  ): string;
  free?(): void;
}

/** A `QueryResult` from a WASM query frame (`decodeQueryFrame`). */
export function queryResultFromFrame(bytes: Uint8Array): QueryResult {
  const { result, rows } = decodeQueryFrame<WireQueryResult>(bytes);
  const out = fromWireQueryResult(result);
  rows.forEach((row, i) => {
    if (row) out.hits[i]!.row = row;
  });
  return out;
}

export interface RustWasmModule {
  WasmEngine: {
    new (schemaJson: string): RustWasmEngineInstance;
    /** Open a store saved with `storedManifestJson` and `storedObjectKeys` (RFC 0004 section 10.6). */
    openStored?(schemaJson: string, manifestJson: string, keysJson: string, blobs: Uint8Array[]): RustWasmEngineInstance;
  };
  subscription_hash(model: string, indexName: string, keyValue: string): number;
  /** Declarative migrations (`setMigrationWasm`, RFC 0004 section 10.10). */
  migrateRowsFrame(rows: Uint8Array, fromVersion: number, toVersion: number, migrationsJson: string): Uint8Array;
  migratePendingOpJson(opJson: string, fromVersion: number, toVersion: number, migrationsJson: string): string;
}

export type RustValueJson =
  | { t: "Null" }
  | { t: "Bool"; v: boolean }
  | { t: "I64"; v: number }
  | { t: "F64"; v: number }
  | { t: "String"; v: string }
  | { t: "Bytes"; v: number[] }
  | { t: "Json"; v: string };

export interface RustRowStateJson {
  fields: Record<
    string,
    {
      seq: number;
      value:
        | { kind: "Scalar"; data: RustValueJson }
        | {
            kind: "Crdt";
            data: {
              checkpoint: number[];
              checkpoint_covered_seq?: number;
              updates: Array<[number, number[]]>;
            };
          };
    }
  >;
  deleted_at: number | null;
  recreated_seq?: number;
  sync_groups_seq?: number;
  sync_groups: string[];
  updated_seq: number;
  partition?: string;
}

export function scalarToRustValue(v: ScalarValue): RustValueJson {
  if (v === null || v === undefined) return { t: "Null" };
  if (typeof v === "boolean") return { t: "Bool", v };
  if (typeof v === "number") {
    return Number.isInteger(v) ? { t: "I64", v } : { t: "F64", v };
  }
  if (typeof v === "string") return { t: "String", v };
  if (v instanceof Uint8Array) return { t: "Bytes", v: Array.from(v) };
  return { t: "Json", v: JSON.stringify(v) };
}

export function rustValueToScalar(rv: RustValueJson): ScalarValue {
  switch (rv.t) {
    case "Null":
      return null;
    case "Bool":
    case "I64":
    case "F64":
    case "String":
      return rv.v;
    case "Bytes":
      return new Uint8Array(rv.v);
    case "Json":
      return JSON.parse(rv.v) as Record<string, unknown>;
  }
}

export function rowStateToRustJson(row: RowState): RustRowStateJson {
  const fields: RustRowStateJson["fields"] = {};
  for (const [k, entry] of Object.entries(row.fields)) {
    if (entry.kind === "scalar") {
      fields[k] = {
        seq: entry.seq,
        value: { kind: "Scalar", data: scalarToRustValue(entry.value) },
      };
    } else {
      fields[k] = {
        seq: entry.seq,
        value: {
          kind: "Crdt",
          data: {
            checkpoint: Array.from(entry.value.checkpoint),
            checkpoint_covered_seq: entry.value.checkpointCoveredSeq ?? 0,
            updates: entry.value.updates.map((u) => [u.seq, Array.from(u.bytes)]),
          },
        },
      };
    }
  }
  return {
    fields,
    deleted_at: row.deletedAt,
    recreated_seq: row.recreatedSeq ?? 0,
    sync_groups_seq: row.syncGroupsSeq ?? 0,
    sync_groups: [...row.syncGroups],
    updated_seq: row.updatedSeq,
    ...(row.partition !== undefined && { partition: row.partition }),
  };
}

export function rustJsonToRowState(raw: RustRowStateJson): RowState {
  const fields: Record<string, FieldEntry> = {};
  for (const [k, entry] of Object.entries(raw.fields)) {
    if (entry.value.kind === "Scalar") {
      fields[k] = {
        seq: entry.seq,
        kind: "scalar",
        value: rustValueToScalar(entry.value.data),
      };
    } else {
      const crdt: CrdtFieldState = {
        checkpoint: new Uint8Array(entry.value.data.checkpoint),
        checkpointCoveredSeq: entry.value.data.checkpoint_covered_seq ?? 0,
        updates: entry.value.data.updates.map(([seq, bytes]) => ({
          seq,
          bytes: new Uint8Array(bytes),
        })),
      };
      fields[k] = { seq: entry.seq, kind: "crdt", value: crdt };
    }
  }
  return {
    fields,
    deletedAt: raw.deleted_at,
    recreatedSeq: raw.recreated_seq ?? 0,
    syncGroupsSeq: raw.sync_groups_seq ?? 0,
    syncGroups: [...raw.sync_groups],
    updatedSeq: raw.updated_seq,
    ...(raw.partition !== undefined && { partition: raw.partition }),
  };
}

/** The inverse of `opToRustJson`: an op as the engine reports it (`pendingMutations`). */
export function rustJsonToOp(raw: Record<string, any>): MutationOp {
  const scalars = (f: Record<string, RustValueJson>) =>
    Object.fromEntries(Object.entries(f).map(([k, v]) => [k, rustValueToScalar(v)]));
  const groups = (g: string[] | null | undefined) => (g ? { syncGroups: g } : {});
  switch (raw.op as MutationOp["op"]) {
    case "put":
      return { op: "put", model: raw.model, id: raw.id, fields: scalars(raw.fields), syncGroups: raw.sync_groups ?? [] };
    case "patch":
      return { op: "patch", model: raw.model, id: raw.id, fields: scalars(raw.fields), ...groups(raw.sync_groups) };
    case "delete":
      return { op: "delete", model: raw.model, id: raw.id, ...groups(raw.sync_groups) };
    case "crdtUpdate":
      return { op: "crdtUpdate", model: raw.model, id: raw.id, field: raw.field, update: new Uint8Array(raw.update), ...groups(raw.sync_groups) };
    case "crdtCheckpoint":
      return { op: "crdtCheckpoint", model: raw.model, id: raw.id, field: raw.field, checkpoint: new Uint8Array(raw.checkpoint), coveredSeq: raw.covered_seq, ...groups(raw.sync_groups) };
    case "command":
      return { op: "command", name: raw.name, model: raw.model, id: raw.id, payload: rustValueToScalar(raw.payload), ...groups(raw.sync_groups) };
    case "batch":
      return { op: "batch", model: raw.model, id: raw.id, ops: (raw.ops as Array<Record<string, any>>).map(rustJsonToOp), ...groups(raw.sync_groups) };
  }
  throw new Error(`unknown op ${String(raw.op)}`);
}

/**
 * A command as the Rust engine calls it (`registerCommand`): the row it reads arrives as bytes
 * (row codec) and the payload as Rust value JSON; the ops it returns go back as Rust JSON.
 */
export function commandApply(
  def: CommandDefinition<any>,
): (model: string, id: string, row: Uint8Array | undefined, payloadJson: string) => string {
  return (model, id, row, payloadJson) => {
    return JSON.stringify(def.apply({ model, id, current: row ? decodeRow(row) : null, payload: rustValueToScalar(JSON.parse(payloadJson) as RustValueJson) }).map(opToRustJson));
  };
}

export function opToRustJson(op: MutationOp): Record<string, unknown> {
  switch (op.op) {
    case "put":
      return {
        op: "put",
        model: op.model,
        id: op.id,
        fields: Object.fromEntries(
          Object.entries(op.fields).map(([k, v]) => [k, scalarToRustValue(v)]),
        ),
        sync_groups: op.syncGroups,
      };
    case "patch":
      return {
        op: "patch",
        model: op.model,
        id: op.id,
        fields: Object.fromEntries(
          Object.entries(op.fields).map(([k, v]) => [k, scalarToRustValue(v)]),
        ),
        sync_groups: op.syncGroups ?? null,
      };
    case "delete":
      return {
        op: "delete",
        model: op.model,
        id: op.id,
        sync_groups: op.syncGroups ?? null,
      };
    case "crdtUpdate":
      return {
        op: "crdtUpdate",
        model: op.model,
        id: op.id,
        field: op.field,
        update: Array.from(op.update),
        sync_groups: op.syncGroups ?? null,
      };
    case "crdtCheckpoint":
      return {
        op: "crdtCheckpoint",
        model: op.model,
        id: op.id,
        field: op.field,
        checkpoint: Array.from(op.checkpoint),
        covered_seq: op.coveredSeq,
        sync_groups: op.syncGroups ?? null,
      };
    case "command":
      return {
        op: "command",
        name: op.name,
        model: op.model,
        id: op.id,
        payload: scalarToRustValue(op.payload as ScalarValue),
        sync_groups: op.syncGroups ?? null,
      };
    case "batch":
      return {
        op: "batch",
        model: op.model,
        id: op.id,
        ops: op.ops.map(opToRustJson),
        sync_groups: op.syncGroups ?? null,
      };
  }
}
