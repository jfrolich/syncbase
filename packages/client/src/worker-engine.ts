/**
 * Main-thread `LocalEngineAdapter` that delegates durable Rust WASM `SBSEG001`
 * storage & OPFS I/O to an off-main-thread `OpfsWorkerHost` (inside either a
 * `SharedWorker` leader or a Dedicated Worker / Web-Locks leader) while keeping
 * a synchronous reactive read mirror for 0 ms React renders.
 */

import type { CommandDefinition } from "./command.ts";
import {
  type LocalEngineAdapter,
  MemoryLocalEngine,
  type OpfsWorkerQueryKind,
  type OpfsWorkerRequest,
  type OpfsWorkerResponse,
  type ScanRangeOptions,
} from "./storage.ts";
import {
  type AggregateResult,
  type ExplainReport,
  type QueryResult,
  type QuerySpec,
  type WireAggregateResult,
  type WireQueryResult,
  fromWireAggregateResult,
  fromWireExplainReport,
  fromWireQueryResult,
  toWireQuerySpec,
} from "./query-types.ts";
import type {
  AffectedRow,
  MutationOp,
  PartitionCursorMap,
  PendingMutation,
  RowKey,
  RowState,
  SchemaDescriptor,
  ServerBatch,
} from "./types.ts";
import {
  type RustRowStateJson,
  opToRustJson,
  rowStateToRustJson,
  rustJsonToRowState,
} from "./wasm-engine.ts";
import { decodeWire, encodeWire } from "./wire.ts";

export interface WorkerPortLike {
  postMessage(message: unknown): void;
  addEventListener(type: "message", listener: (ev: { data: OpfsWorkerResponse }) => void): void;
  removeEventListener?(type: "message", listener: (ev: { data: OpfsWorkerResponse }) => void): void;
  terminate?(): void;
}

/** Optional pluggable RPC sender used when sharing one multiplexed port with `SharedSyncbaseClient`. */
export type OpfsEngineRpcSender = (
  req: OpfsWorkerRequest,
  localOp?: { clientEventId: string; op: MutationOp },
) => Promise<OpfsWorkerResponse>;

export interface OpfsWorkerClientOptions {
  schema: SchemaDescriptor;
  dbName: string;
  /** Standalone Dedicated Worker port (legacy / single-tab mode). */
  worker?: WorkerPortLike;
  /** Multiplexed SharedWorker / Leader-tab RPC sender. */
  sendRpc?: OpfsEngineRpcSender;
  /** Human-readable backend label (e.g. `shared-worker:opfs`, `leader-tab:opfs`, `opfs-worker`). */
  backendLabel?: string;
}

export class OpfsWorkerClient implements LocalEngineAdapter {
  private readonly _mirror: MemoryLocalEngine;
  private readonly _worker?: WorkerPortLike;
  private readonly _sendRpc?: OpfsEngineRpcSender;
  private readonly _dbName: string;
  private _backendLabel: string;
  private readonly _pendingRpc = new Map<
    number,
    { resolve: (v: unknown) => void; reject: (e: Error) => void }
  >();
  private _nextRpcId = 1;
  private readonly _peerLocalListeners = new Set<(affected: AffectedRow[]) => void>();
  /**
   * `uninitialized --init()--> initializing --ok--> ready`
   * (`--error--> uninitialized`, so a later `init()` retries). Concurrent
   * `init()` calls share one worker round trip.
   */
  private _init:
    | { status: "uninitialized" }
    | { status: "initializing"; promise: Promise<{ headSeq: number }> }
    | { status: "ready" } = { status: "uninitialized" };

  constructor(options: OpfsWorkerClientOptions) {
    this._mirror = new MemoryLocalEngine(options.schema);
    this._worker = options.worker;
    this._sendRpc = options.sendRpc;
    this._dbName = options.dbName;
    this._backendLabel = options.backendLabel ?? "opfs-worker";

    if (this._worker) {
      this._worker.addEventListener("message", (ev) => {
        const resp = ev.data;
        const pending = this._pendingRpc.get(resp.id);
        if (!pending) return;
        this._pendingRpc.delete(resp.id);
        if (resp.ok) pending.resolve(resp.result);
        else pending.reject(new Error(resp.error ?? "Worker RPC failed"));
      });
    }
  }

  get backendName(): string {
    return this._backendLabel;
  }

  /** Subscribe to 0 ms cross-tab optimistic writes pushed from sibling tabs via SharedWorker. */
  onPeerLocal(listener: (affected: AffectedRow[]) => void): () => void {
    this._peerLocalListeners.add(listener);
    return () => this._peerLocalListeners.delete(listener);
  }

  /** Apply an optimistic local write echoed from a sibling tab into this tab's mirror. */
  async receivePeerLocal(clientEventId: string, op: MutationOp): Promise<AffectedRow[]> {
    const { affected } = await this._mirror.applyLocal(clientEventId, op);
    for (const l of this._peerLocalListeners) l(affected);
    return affected;
  }

  /**
   * Initialize the off-main-thread Rust WASM + OPFS engine and warm this tab's
   * synchronous read mirror from the single shared Rust memory image / OPFS segments.
   */
  async init(): Promise<{ headSeq: number }> {
    if (this._init.status === "ready") return { headSeq: this._mirror.headSeq() };
    if (this._init.status === "initializing") return this._init.promise;

    const runInit = async () => {
      const initRes = await this.rpc<{
        headSeq: number;
        opfs?: boolean;
        hasSnapshot?: boolean;
        resetEpoch?: number;
      }>({
        id: 0,
        type: "init",
        schemaJson: JSON.stringify(this._mirror.schema),
        dbName: this._dbName,
      });
      this._resetEpoch = initRes.resetEpoch;
      if (initRes.opfs === false && this._backendLabel.endsWith(":opfs")) {
        this._backendLabel = this._backendLabel.replace(/:opfs$/, ":wasm-mem");
      }

      // Hydrate this tab's read mirror from the single shared Rust WASM engine when it has state!
      if (initRes.hasSnapshot) {
        try {
          const snap = await this.rpc<{
            headSeq: number;
            confirmedJson: string;
            pendingBytes: Uint8Array | null;
            slicesJson?: string;
          }>({ id: 0, type: "exportSnapshot" });

          const rawPairs = JSON.parse(snap.confirmedJson) as Array<[RowKey, RustRowStateJson]>;
          if (rawPairs.length > 0 || snap.headSeq > 0) {
            const rows = rawPairs.map(([key, r]) => ({ key, row: rustJsonToRowState(r) }));
            await this._mirror.hydrateRows(rows, snap.headSeq);
          }
          // Slices that were fully loaded before can be read locally at once; delta catch-up refreshes them.
          if (snap.slicesJson) {
            const slices = JSON.parse(snap.slicesJson) as Array<{
              model: string;
              indexName: string;
              keyValue: string;
            }>;
            for (const sl of slices) {
              this._mirror.markPartialLoaded(sl.model, sl.indexName, sl.keyValue);
            }
          }
          if (snap.pendingBytes && snap.pendingBytes.length > 0) {
            const pending = decodeWire<PendingMutation[]>(snap.pendingBytes);
            for (const p of pending) {
              await this._mirror.applyLocal(p.clientEventId, p.op);
            }
          }
        } catch {
          // Standalone older OpfsWorkerHost without exportSnapshot still works cleanly.
        }
      }
      return { headSeq: Math.max(initRes.headSeq, this._mirror.headSeq()) };
    };

    const promise = (this._sendRpc ? runInit() : this.withTabLock(runInit)).then(
      (result) => {
        this._init = { status: "ready" };
        return result;
      },
      (err: unknown) => {
        this._init = { status: "uninitialized" };
        throw err;
      },
    );
    this._init = { status: "initializing", promise };
    return promise;
  }

  private get isReady(): boolean {
    return this._init.status === "ready";
  }

  headSeq(): number {
    return this._mirror.headSeq();
  }

  partitionSeqs(): PartitionCursorMap {
    return this._mirror.partitionSeqs();
  }

  registerCommand(def: CommandDefinition<any>): void {
    this._mirror.registerCommand(def);
  }

  async applyLocal(
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }> {
    const res = await this._mirror.applyLocal(clientEventId, op);
    if (this.isReady) {
      this.forwardLocalOp(clientEventId, op);
      void this.persistPendingQueue();
    }
    return res;
  }

  /** Ship one optimistic mutation (already applied to the mirror) to the worker's engine. */
  private forwardLocalOp(clientEventId: string, op: MutationOp): void {
    const rustOp = this.expandOpForRust(op);
    for (let i = 0; i < rustOp.length; i++) {
      const subId = rustOp.length === 1 ? clientEventId : `${clientEventId}#${i}`;
      void this.rpc(
        {
          id: 0,
          type: "applyLocal",
          clientEventId: subId,
          opJson: JSON.stringify(opToRustJson(rustOp[i]!)),
        },
        i === 0 ? { clientEventId, op } : undefined,
      ).catch(() => {});
    }
  }

  async applyServerBatch(batch: ServerBatch): Promise<AffectedRow[]> {
    const affected = await this._mirror.applyServerBatch(batch);
    if (this.isReady) {
      const rustEvents: Array<{
        seq: number;
        clientEventId: string | null;
        op: Record<string, unknown>;
      }> = [];
      for (const ev of batch.events) {
        const expanded = this.expandOpForRust(ev.op);
        for (let i = 0; i < expanded.length; i++) {
          rustEvents.push({
            seq: ev.seq,
            clientEventId:
              ev.clientEventId && expanded.length > 1
                ? `${ev.clientEventId}#${i}`
                : ev.clientEventId,
            op: opToRustJson(expanded[i]!),
          });
        }
      }
      await this.rpc({
        id: 0,
        type: "applyServerBatch",
        batchJson: JSON.stringify({
          events: rustEvents,
          rejected: batch.rejected,
          headSeq: batch.headSeq,
        }),
      }).catch(() => {});
      void this.persistPendingQueue();
    }
    return affected;
  }

  async hydrateRows(
    rows: Array<{ key: RowKey; row: RowState }>,
    headSeq?: number,
    partitionSeqs?: PartitionCursorMap,
  ): Promise<AffectedRow[]> {
    const affected = await this._mirror.hydrateRows(rows, headSeq, partitionSeqs);
    if (this.isReady && (rows.length > 0 || headSeq !== undefined)) {
      const pairs = rows.map(({ key, row }) => [key, rowStateToRustJson(row)]);
      await this.rpc({
        id: 0,
        type: "hydrateRows",
        rowsJson: JSON.stringify(pairs),
        headSeq,
      }).catch(() => {});
    }
    return affected;
  }

  async flushL0ToOpfs(): Promise<{ id: string } | null> {
    if (!this.isReady) return null;
    await this.persistPendingQueue();
    const call = () => this.rpc<{ id: string } | null>({ id: 0, type: "flushL0" });
    return this._sendRpc ? call() : this.withTabLock(call);
  }

  async compactOpfs(tombstoneWatermark = 0): Promise<{ id: string } | null> {
    if (!this.isReady) return null;
    const call = () =>
      this.rpc<{ id: string } | null>({ id: 0, type: "compactAll", tombstoneWatermark });
    return this._sendRpc ? call() : this.withTabLock(call);
  }

  async clearOpfs(): Promise<void> {
    if (!this.isReady) return;
    const res = await this.rpc<{ resetEpoch?: number } | null>({ id: 0, type: "clearOpfs" }).catch(
      () => null,
    );
    if (res?.resetEpoch !== undefined) this._resetEpoch = res.resetEpoch;
  }

  get(model: string, id: string): RowState | null {
    return this._mirror.get(model, id);
  }

  scanModel(model: string): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.scanModel(model);
  }

  scanIndex(model: string, indexName: string, keyValue: string): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.scanIndex(model, indexName, keyValue);
  }

  scanIndexRange(
    model: string,
    indexName: string,
    options?: import("./storage.ts").ScanIndexRangeOptions,
  ): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.scanIndexRange(model, indexName, options);
  }

  searchFullText(
    model: string,
    fieldName: string,
    query: string,
    limit?: number,
  ): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.searchFullText(model, fieldName, query, limit);
  }

  unmarkPartialLoaded(model: string, indexName: string, keyValue: string): void {
    this.scheduleSaveSlices();
    this._mirror.unmarkPartialLoaded(model, indexName, keyValue);
  }

  scanRange(
    model: string,
    options?: ScanRangeOptions,
  ): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.scanRange(model, options);
  }

  scanSyncGroup(syncGroup: string, model?: string): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.scanSyncGroup(syncGroup, model);
  }

  countIndex(model: string, indexName: string, keyValue: string): number {
    return this._mirror.scanIndex(model, indexName, keyValue).length;
  }

  markPartialLoaded(model: string, indexName: string, keyValue: string): number {
    this.scheduleSaveSlices();
    return this._mirror.markPartialLoaded(model, indexName, keyValue);
  }

  isPartialLoaded(model: string, indexName: string, keyValue: string): boolean {
    return this._mirror.isPartialLoaded(model, indexName, keyValue);
  }

  loadedSubscriptionHashes(): number[] {
    return this._mirror.loadedSubscriptionHashes();
  }

  pendingMutations(): PendingMutation[] {
    return this._mirror.pendingMutations();
  }

  exportConfirmedRows(): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.exportConfirmedRows();
  }

  loadedPartialSlices(): Array<{ model: string; indexName: string; keyValue: string }> {
    return this._mirror.loadedPartialSlices();
  }

  purgeUnauthorizedRows(allowedSyncGroups: ReadonlySet<string>): AffectedRow[] {
    return this._mirror.purgeUnauthorizedRows(allowedSyncGroups);
  }

  evictRows(keys: RowKey[]): AffectedRow[] {
    return this._mirror.evictRows(keys);
  }

  resetConfirmedState(): AffectedRow[] {
    const affected = this._mirror.resetConfirmedState();
    if (this.isReady) {
      // The shared engine and its OPFS files hold the same rows. Clear them too, or a row
      // deleted on the server while this client was away would come back from disk next start.
      void this.rpc<{ resetEpoch?: number } | null>({ id: 0, type: "clearOpfs", keepPending: true })
        .then((res) => {
          if (res?.resetEpoch !== undefined) this._resetEpoch = res.resetEpoch;
        })
        .catch(() => {});
    }
    return affected;
  }

  // ---------------------------------------------------------------------------
  // Declarative queries: served synchronously by this tab's read mirror, which
  // holds the same confirmed rows + optimistic overlay as the worker's engine.
  // ---------------------------------------------------------------------------

  query(spec: QuerySpec): QueryResult {
    return this._mirror.query(spec);
  }

  queryInOverlay(overlay: string, spec: QuerySpec): QueryResult {
    return this._mirror.queryInOverlay(overlay, spec);
  }

  countQuery(spec: QuerySpec): number {
    return this._mirror.countQuery(spec);
  }

  countQueryInOverlay(overlay: string, spec: QuerySpec): number {
    return this._mirror.countQueryInOverlay(overlay, spec);
  }

  aggregate(spec: QuerySpec): AggregateResult {
    return this._mirror.aggregate(spec);
  }

  aggregateInOverlay(overlay: string, spec: QuerySpec): AggregateResult {
    return this._mirror.aggregateInOverlay(overlay, spec);
  }

  explain(spec: QuerySpec, opts?: { analyze?: boolean }): ExplainReport {
    return this._mirror.explain(spec, opts);
  }

  explainInOverlay(overlay: string, spec: QuerySpec, opts?: { analyze?: boolean }): ExplainReport {
    return this._mirror.explainInOverlay(overlay, spec, opts);
  }

  /**
   * Run a query inside the worker's Rust engine (segments + confirmed memtable +
   * optimistic overlay) instead of this tab's mirror, e.g. for an `EXPLAIN
   * ANALYZE` with real posting / Bloom IO counters. `overlay` names an overlay
   * inside the worker's engine, not a tab-local mirror overlay.
   */
  async queryInWorker(spec: QuerySpec, opts?: { overlay?: string }): Promise<QueryResult> {
    const raw = await this.workerQuery<WireQueryResult>("query", spec, opts?.overlay);
    return fromWireQueryResult(raw);
  }

  async countQueryInWorker(spec: QuerySpec, opts?: { overlay?: string }): Promise<number> {
    return this.workerQuery<number>("count", spec, opts?.overlay);
  }

  async aggregateInWorker(spec: QuerySpec, opts?: { overlay?: string }): Promise<AggregateResult> {
    const raw = await this.workerQuery<WireAggregateResult>("aggregate", spec, opts?.overlay);
    return fromWireAggregateResult(raw);
  }

  async explainInWorker(
    spec: QuerySpec,
    opts?: { overlay?: string; analyze?: boolean },
  ): Promise<ExplainReport> {
    const raw = await this.workerQuery<ExplainReport>("explain", spec, opts?.overlay, opts?.analyze);
    return fromWireExplainReport(raw);
  }

  private async workerQuery<T>(
    kind: OpfsWorkerQueryKind,
    spec: QuerySpec,
    overlay?: string,
    analyze?: boolean,
  ): Promise<T> {
    if (!this.isReady) throw new Error("OpfsWorkerClient not initialized");
    return this.rpc<T>({
      id: 0,
      type: "query",
      kind,
      specJson: JSON.stringify(toWireQuerySpec(spec)),
      ...(overlay !== undefined ? { overlay } : {}),
      ...(analyze !== undefined ? { analyze } : {}),
    });
  }

  // ---------------------------------------------------------------------------
  // Named overlays: tab-local drafts in the read mirror. Promoting one forwards
  // its mutations to the worker exactly like `applyLocal`.
  // ---------------------------------------------------------------------------

  createOverlay(name: string, opts?: { fromOptimistic?: boolean }): void {
    this._mirror.createOverlay(name, opts);
  }

  listOverlays(): string[] {
    return this._mirror.listOverlays();
  }

  discardOverlay(name: string): boolean {
    return this._mirror.discardOverlay(name);
  }

  applyLocalToOverlay(
    name: string,
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }> {
    return this._mirror.applyLocalToOverlay(name, clientEventId, op);
  }

  async promoteOverlay(
    name: string,
  ): Promise<{ pending: PendingMutation[]; affected: AffectedRow[] }> {
    const res = await this._mirror.promoteOverlay(name);
    if (this.isReady && res.pending.length > 0) {
      for (const p of res.pending) this.forwardLocalOp(p.clientEventId, p.op);
      void this.persistPendingQueue();
    }
    return res;
  }

  getInOverlay(name: string, model: string, id: string): RowState | null {
    return this._mirror.getInOverlay(name, model, id);
  }

  scanModelInOverlay(name: string, model: string): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.scanModelInOverlay(name, model);
  }

  scanIndexInOverlay(
    name: string,
    model: string,
    indexName: string,
    keyValue: string,
  ): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.scanIndexInOverlay(name, model, indexName, keyValue);
  }

  scanRangeInOverlay(
    name: string,
    model: string,
    options?: ScanRangeOptions,
  ): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.scanRangeInOverlay(name, model, options);
  }

  scanSyncGroupInOverlay(
    name: string,
    syncGroup: string,
    model?: string,
  ): Array<{ key: RowKey; row: RowState }> {
    return this._mirror.scanSyncGroupInOverlay(name, syncGroup, model);
  }

  terminate(): void {
    this._worker?.terminate?.();
  }

  private _saveSlicesQueued = false;
  /** Last confirmed-state reset of the shared host this tab has taken part in or attached after. */
  private _resetEpoch: number | undefined;

  /** Report this tab's loaded-slice markers to the host once per tick; it persists them with its next flush. */
  private scheduleSaveSlices(): void {
    if (this._saveSlicesQueued) return;
    this._saveSlicesQueued = true;
    queueMicrotask(() => {
      this._saveSlicesQueued = false;
      if (!this.isReady) return;
      const slicesJson = JSON.stringify(this._mirror.loadedPartialSlices());
      void this.rpc({ id: 0, type: "saveSlices", slicesJson, resetEpoch: this._resetEpoch }).catch(() => {});
    });
  }

  private async persistPendingQueue(): Promise<void> {
    if (!this.isReady) return;
    const bytes = encodeWire(this._mirror.pendingMutations());
    await this.rpc({ id: 0, type: "savePending", bytes }).catch(() => {});
  }

  private expandOpForRust(op: MutationOp): MutationOp[] {
    if (op.op !== "command") return [op];
    // For semantic commands, snapshot the post-command fields from the mirror so Rust WASM
    // stores the exact resulting scalar state even without custom JS callbacks inside WASM.
    const row = this._mirror.get(op.model, op.id);
    if (!row) return [];
    const fields: Record<string, any> = {};
    for (const [k, entry] of Object.entries(row.fields)) {
      if (entry.kind === "scalar") fields[k] = entry.value;
    }
    return [
      {
        op: "patch",
        model: op.model,
        id: op.id,
        fields,
        syncGroups: row.syncGroups.length > 0 ? row.syncGroups : op.syncGroups,
      },
    ];
  }

  /** Requests wait here while a replacement host is re-seeded, so they apply on top of the seed. */
  private _hostGate: Promise<void> = Promise.resolve();

  /**
   * The shared host was replaced (the leader tab closed and another took over). The new
   * host rebuilt its engine from OPFS, which can be behind this tab or empty. Hand it
   * everything this tab has confirmed, so it does not apply new batches on top of a gap,
   * pass that gap on to tabs that attach later, or save it as a complete replica.
   */
  reseedHost(): Promise<void> {
    if (!this.isReady) return Promise.resolve();
    const seed = async () => {
      const initRes = await this.rpcNow<{ resetEpoch?: number }>({
        id: 0,
        type: "init",
        schemaJson: JSON.stringify(this._mirror.schema),
        dbName: this._dbName,
      });
      this._resetEpoch = initRes.resetEpoch;
      const pairs = this._mirror.exportConfirmedRows().map(({ key, row }) => [key, rowStateToRustJson(row)]);
      await this.rpcNow({
        id: 0,
        type: "hydrateRows",
        rowsJson: JSON.stringify(pairs),
        headSeq: this._mirror.headSeq(),
      });
      await this.rpcNow({
        id: 0,
        type: "saveSlices",
        slicesJson: JSON.stringify(this._mirror.loadedPartialSlices()),
        resetEpoch: this._resetEpoch,
      });
      await this.rpcNow({ id: 0, type: "savePending", bytes: encodeWire(this._mirror.pendingMutations()) });
    };
    const run = this._hostGate.then(seed).catch(() => {});
    this._hostGate = run;
    return run;
  }

  private async rpc<T>(
    req: OpfsWorkerRequest,
    localOp?: { clientEventId: string; op: MutationOp },
  ): Promise<T> {
    await this._hostGate;
    return this.rpcNow<T>(req, localOp);
  }

  private async rpcNow<T>(
    req: OpfsWorkerRequest,
    localOp?: { clientEventId: string; op: MutationOp },
  ): Promise<T> {
    const id = this._nextRpcId++;
    const msg = { ...req, id };
    if (this._sendRpc) {
      const resp = await this._sendRpc(msg, localOp);
      if (resp.ok) return resp.result as T;
      throw new Error(resp.error ?? "SharedWorker engine RPC failed");
    }
    if (!this._worker) {
      throw new Error("OpfsWorkerClient requires either `worker` or `sendRpc`");
    }
    return new Promise<T>((resolve, reject) => {
      this._pendingRpc.set(id, { resolve: resolve as (v: unknown) => void, reject });
      this._worker!.postMessage(msg);
    });
  }

  private async withTabLock<T>(fn: () => Promise<T>): Promise<T> {
    const locks =
      typeof navigator !== "undefined"
        ? (navigator as { locks?: { request<R>(name: string, cb: () => Promise<R>): Promise<R> } })
            .locks
        : undefined;
    if (locks?.request) {
      return locks.request(`syncbase-opfs:${this._dbName}`, fn);
    }
    return fn();
  }
}
