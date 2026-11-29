/**
 * Main-thread `LocalEngineAdapter` that delegates durable Rust WASM `SBSEG001`
 * storage & OPFS I/O to a dedicated Web Worker (`OpfsWorkerHost`) while keeping
 * a synchronous in-memory read mirror for zero-latency React renders and using
 * the Web Locks API (`navigator.locks`) for safe multi-tab OPFS coordination.
 */

import type { CommandDefinition } from "./command.ts";
import {
  type LocalEngineAdapter,
  MemoryLocalEngine,
  type OpfsWorkerRequest,
  type OpfsWorkerResponse,
} from "./storage.ts";
import type {
  AffectedRow,
  MutationOp,
  PendingMutation,
  RowKey,
  RowState,
  SchemaDescriptor,
  ServerBatch,
} from "./types.ts";

export interface WorkerPortLike {
  postMessage(message: unknown): void;
  addEventListener(type: "message", listener: (ev: { data: OpfsWorkerResponse }) => void): void;
  removeEventListener?(type: "message", listener: (ev: { data: OpfsWorkerResponse }) => void): void;
  terminate?(): void;
}

export class OpfsWorkerClient implements LocalEngineAdapter {
  private readonly _mirror: MemoryLocalEngine;
  private readonly _worker: WorkerPortLike;
  private readonly _dbName: string;
  private readonly _pendingRpc = new Map<
    number,
    { resolve: (v: unknown) => void; reject: (e: Error) => void }
  >();
  private _nextRpcId = 1;
  /**
   * `uninitialized --init()--> initializing --ok--> ready`
   * (`--error--> uninitialized`, so a later `init()` retries). Until `ready`,
   * writes only hit the in-memory mirror and OPFS flush/compaction are no-ops;
   * concurrent `init()` calls share one worker round trip.
   */
  private _init:
    | { status: "uninitialized" }
    | { status: "initializing"; promise: Promise<{ headSeq: number }> }
    | { status: "ready" } = { status: "uninitialized" };

  constructor(options: {
    schema: SchemaDescriptor;
    worker: WorkerPortLike;
    dbName: string;
  }) {
    this._mirror = new MemoryLocalEngine(options.schema);
    this._worker = options.worker;
    this._dbName = options.dbName;

    this._worker.addEventListener("message", (ev) => {
      const resp = ev.data;
      const pending = this._pendingRpc.get(resp.id);
      if (!pending) return;
      this._pendingRpc.delete(resp.id);
      if (resp.ok) pending.resolve(resp.result);
      else pending.reject(new Error(resp.error ?? "Worker RPC failed"));
    });
  }

  /** Initialize the Rust WASM + OPFS worker under a Web Lock (if available). */
  async init(): Promise<{ headSeq: number }> {
    if (this._init.status === "ready") return { headSeq: this._mirror.headSeq() };
    if (this._init.status === "initializing") return this._init.promise;
    const promise = this.withTabLock(async () =>
      this.rpc<{ headSeq: number }>({
        id: 0,
        type: "init",
        schemaJson: JSON.stringify(this._mirror.schema),
        dbName: this._dbName,
      }),
    ).then(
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

  registerCommand(def: CommandDefinition<any>): void {
    this._mirror.registerCommand(def);
  }

  async applyLocal(
    clientEventId: string,
    op: MutationOp,
  ): Promise<{ pending: PendingMutation; affected: AffectedRow[] }> {
    const res = await this._mirror.applyLocal(clientEventId, op);
    if (this.isReady) {
      void this.rpc({
        id: 0,
        type: "applyLocal",
        clientEventId,
        opJson: JSON.stringify(op),
      }).catch(() => {});
    }
    return res;
  }

  async applyServerBatch(batch: ServerBatch): Promise<AffectedRow[]> {
    const affected = await this._mirror.applyServerBatch(batch);
    if (this.isReady) {
      await this.rpc({
        id: 0,
        type: "applyServerBatch",
        batchJson: JSON.stringify(batch),
      }).catch(() => {});
    }
    return affected;
  }

  async hydrateRows(
    rows: Array<{ key: RowKey; row: RowState }>,
    headSeq?: number,
  ): Promise<AffectedRow[]> {
    return this._mirror.hydrateRows(rows, headSeq);
  }

  async flushL0ToOpfs(): Promise<{ id: string } | null> {
    if (!this.isReady) return null;
    return this.withTabLock(() => this.rpc<{ id: string } | null>({ id: 0, type: "flushL0" }));
  }

  async compactOpfs(tombstoneWatermark = 0): Promise<{ id: string } | null> {
    if (!this.isReady) return null;
    return this.withTabLock(() =>
      this.rpc<{ id: string } | null>({ id: 0, type: "compactAll", tombstoneWatermark }),
    );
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

  markPartialLoaded(model: string, indexName: string, keyValue: string): number {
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

  resetConfirmedState(): AffectedRow[] {
    return this._mirror.resetConfirmedState();
  }

  terminate(): void {
    this._worker.terminate?.();
  }

  private rpc<T>(req: OpfsWorkerRequest): Promise<T> {
    const id = this._nextRpcId++;
    const msg = { ...req, id };
    return new Promise<T>((resolve, reject) => {
      this._pendingRpc.set(id, { resolve: resolve as (v: unknown) => void, reject });
      this._worker.postMessage(msg);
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
