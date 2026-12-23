/**
 * RFC 0002 Phase 1: host adapter contracts. A workspace partition has one
 * owner at a time; these interfaces are what differs per host (Cloudflare
 * Durable Object, multi-node `@syncbase/node`, single node) around the shared
 * commit core in `commit-pipeline.ts`.
 */

import type { CommittedEvent, MutationOp } from "@syncbase/client";
import type { SegmentMeta, SqlStorageLike, WorkspaceManifest } from "./bindings.ts";
import type { RowEviction } from "./commit-pipeline.ts";
import type { OutboxWalOp, StoredJob } from "./outbox.ts";

// -----------------------------------------------------------------------------
// WAL
// -----------------------------------------------------------------------------

/** Proof that a command committed. Rejections leave none: they changed nothing, so a retry validates again. */
export interface CommandReceipt {
  jobId?: string;
  key: string;
  fingerprint: string;
  /** Version the request was made with: a retry from another version may hold a migrated payload. */
  clientSchemaVersion?: number;
  commitPosition: number;
  /** Domain head once the command committed. */
  domainSeq: number;
  createdAt: number;
}

export interface TransactionSnapshot {
  commitPosition: number;
  receipts: CommandReceipt[];
  outbox?: StoredJob[];
}

/** One committed batch of the hot WAL: contiguous `firstSeq..lastSeq`, in seq order. */
export interface WalBatch {
  formatVersion?: 4;
  commitPosition?: number;
  receipts?: CommandReceipt[];
  outboxOps?: OutboxWalOp[];
  /** Unique per append attempt, so an owner can recognize its own batch after an ambiguous write. */
  batchId: string;
  epoch: number;
  /** Position of the batch inside its epoch, starting at 1. */
  batchNum: number;
  firstSeq: number;
  lastSeq: number;
  events: CommittedEvent[];
  subHashesBySeq?: Record<number, number[]>;
  evictionsBySeq?: Record<number, RowEviction[]>;
  createdAtMs?: number;
}

export interface WalBatchV4 extends WalBatch {
  formatVersion: 4;
  commitPosition: number;
}

export function walPosition(batch: WalBatch): number {
  return batch.commitPosition ?? batch.lastSeq;
}

/** Durable hot WAL for committed batches above `manifest.flushedSeq`. */
export interface WalStore {
  nextSlot?(epoch: number): number;
  /** Seal any prior epochs (where the host needs it) and load the batches after `flushedSeq`. */
  recover(epoch: number, manifestEpoch: number, flushedSeq: number, flushedCommitPosition?: number): Promise<WalBatch[]>;
  /** Persist one committed batch under `epoch`. `"fenced"` means a newer owner took over. */
  append(epoch: number, batchNum: number, batch: WalBatch): Promise<"ok" | "fenced">;
  /** Remove WAL data covered by `upToSeq` once consolidation has committed to `manifest.json`. */
  trim(upToSeq: number): Promise<void>;
  /** Batches holding events after `afterSeq`, for delta catch-up from the hot tail. */
  readFrom?(afterSeq: number): Promise<WalBatch[]>;
}

/**
 * One workspace's WAL batch inside a cross-workspace bundle
 * (`nodes/<nodeId>/bundles/<seq>.sbwal`): a `FollowerWalStore` streams these
 * frames to follower nodes and a node bundler packs the frames of every active
 * workspace on the node into one object-store PUT.
 */
export interface WorkspaceWalFrame {
  /** Storage prefix of the workspace partition the batch belongs to. */
  workspaceKey: string;
  batch: WalBatch;
}

/** A bundle of frames from one node, in the order the node committed them. */
export interface WalBundle {
  nodeId: string;
  /** Position of the bundle in the node's bundle log, starting at 1. */
  bundleSeq: number;
  frames: WorkspaceWalFrame[];
  createdAtMs?: number;
}

/** Where bundled WAL uploads go. Implemented by bundling `WalStore`s. */
export interface WalBundleTarget {
  /** Key prefix of the node's bundle log, e.g. `nodes/<nodeId>/bundles/`. */
  readonly bundleKeyPrefix: string;
}

/** Key of bundle `bundleSeq` under `bundleKeyPrefix` (10-digit, zero-padded, so keys list in order). */
export function walBundleKey(bundleKeyPrefix: string, bundleSeq: number): string {
  const prefix = bundleKeyPrefix.endsWith("/") ? bundleKeyPrefix : `${bundleKeyPrefix}/`;
  return `${prefix}${String(bundleSeq).padStart(10, "0")}.sbwal`;
}

/** Bundle log prefix of one node: `nodes/<nodeId>/bundles/`. */
export function nodeBundleKeyPrefix(nodeId: string): string {
  return `nodes/${encodeURIComponent(nodeId)}/bundles/`;
}

// -----------------------------------------------------------------------------
// Ownership
// -----------------------------------------------------------------------------

/**
 * Per-node lease at `nodes/<nodeId>.json`, renewed by the node itself. One per
 * cluster node, however many workspaces it owns; a node that cannot renew it
 * stops serving all of them.
 */
export interface NodeLeaseRecord {
  nodeId: string;
  ownerUrl: string;
  /** Wall-clock ms. Only a liveness hint: safety rests on epoch fencing. */
  expiresAt: number;
}

/**
 * Static per-workspace ownership record at `<workspace prefix>/own.json`.
 * Written (CAS) only on activation or takeover, never renewed.
 */
export interface OwnershipRecord {
  nodeId: string;
  ownerUrl: string;
  /** Monotonic owner epoch; a takeover writes `epoch + 1`. */
  epoch: number;
}

export function nodeLeaseKey(nodeId: string): string {
  return `nodes/${encodeURIComponent(nodeId)}.json`;
}

export function ownershipKey(workspacePrefix: string): string {
  return `${workspacePrefix}/own.json`;
}

export type OwnerResolution = { local: true; epoch: number } | { local: false; ownerUrl: string };

/** Coordinates single-owner assignment and request routing for a workspace partition. */
export interface OwnerCoordinator {
  /** Ensure an owner exists; returns local ownership with its epoch, or where to forward. */
  resolve(workspaceKey: string): Promise<OwnerResolution>;
  /** Release ownership during graceful shutdown or deploy handoff. */
  release(workspaceKey: string, epoch: number): Promise<void>;
}

/** Always-local owner for a single node, and for a Durable Object (routing is `idFromName`). */
export class LocalOwnerCoordinator implements OwnerCoordinator {
  constructor(private readonly _epoch = 0) {}
  async resolve(): Promise<OwnerResolution> {
    return { local: true, epoch: this._epoch };
  }
  async release(): Promise<void> {}
}

// -----------------------------------------------------------------------------
// Manifest
// -----------------------------------------------------------------------------

/** Loads and CAS-swaps the mutable manifest root of a workspace partition. */
export interface ManifestStore<M = WorkspaceManifest> {
  load(): Promise<{ manifest: M; etag: string } | null>;
  /** `expectedEtag: null` creates the manifest (`If-None-Match: *`). */
  swap(expectedEtag: string | null, next: M): Promise<{ etag: string } | "conflict">;
}

export type { SegmentMeta };

// -----------------------------------------------------------------------------
// Fan-out
// -----------------------------------------------------------------------------

export interface FanoutMessage {
  workspaceKey: string;
  scopeAcl?: import("./commit-pipeline.ts").ScopeAcl;
  streamRelay?: import("@syncbase/client").StreamRelayFrame;
  scopeDeleted?: boolean;
  /** A committed batch, or an empty one (`events: []`) carrying only a `durableSeq` advance. */
  batch: WalBatch;
  /**
   * Speculative relay: the owner's durable watermark when it published this.
   * Events above it are provisional. Absent: the batch is durable.
   */
  durableSeq?: number;
}

/** Carries committed batches from an owner to the nodes holding WebSockets. */
export interface FanoutBus {
  publish(message: FanoutMessage): Promise<void>;
  /** Returns an unsubscribe function. */
  subscribe(workspaceKey: string, handler: (message: FanoutMessage) => void | Promise<void>): () => void;
}

/** In-process `FanoutBus`: the owner and its fan-out run in one process. */
export class InProcessFanoutBus implements FanoutBus {
  private readonly _handlers = new Map<string, Set<(message: FanoutMessage) => void | Promise<void>>>();

  async publish(message: FanoutMessage): Promise<void> {
    const handlers = this._handlers.get(message.workspaceKey);
    if (!handlers) return;
    await Promise.all(Array.from(handlers, (h) => h(message)));
  }

  subscribe(workspaceKey: string, handler: (message: FanoutMessage) => void | Promise<void>): () => void {
    let set = this._handlers.get(workspaceKey);
    if (!set) {
      set = new Set();
      this._handlers.set(workspaceKey, set);
    }
    set.add(handler);
    return () => {
      set.delete(handler);
      if (set.size === 0) this._handlers.delete(workspaceKey);
    };
  }
}

// -----------------------------------------------------------------------------
// Output gate
// -----------------------------------------------------------------------------

export interface OutputGateLike {
  /**
   * Hold a side effect (HTTP ack, WebSocket broadcast) until `durability`
   * resolves and every earlier gated output has been released.
   */
  gate<T>(
    durability: Promise<unknown>,
    release: () => T | Promise<T>,
    onDurable?: () => void,
  ): Promise<T>;
}

/** Thrown for outputs queued behind a batch whose durability failed. */
export class OutputGateBrokenError extends Error {
  readonly reason: unknown;
  constructor(reason: unknown) {
    super(`output gate broken: ${reason instanceof Error ? reason.message : String(reason)}`);
    this.name = "OutputGateBrokenError";
    this.reason = reason;
  }
}

/**
 * Ordered release queue for side effects of committed batches.
 *
 * Outputs are released strictly in the order they were gated. Without
 * `speculativeRelay`, output `k` is released only once the durability of
 * `1..k` has resolved; if the durability of `k` fails, `k` and everything
 * after it rejects (the owner has lost the WAL and must stop). With
 * `speculativeRelay`, outputs are released at once, still in order, and
 * `onDurable` fires in order as durability catches up (the `durableSeq`
 * watermark).
 */
export class OutputGate implements OutputGateLike {
  readonly speculativeRelay: boolean;
  private _releaseTail: Promise<void> = Promise.resolve();
  private _durableTail: Promise<void> = Promise.resolve();
  private _broken: { reason: unknown } | null = null;
  private _pending = 0;

  constructor(options: { speculativeRelay?: boolean } = {}) {
    this.speculativeRelay = options.speculativeRelay ?? false;
  }

  /** Outputs gated but not yet released (or failed). */
  get pending(): number {
    return this._pending;
  }

  get broken(): boolean {
    return this._broken !== null;
  }

  gate<T>(
    durability: Promise<unknown>,
    release: () => T | Promise<T>,
    onDurable?: () => void,
  ): Promise<T> {
    this._pending++;
    // In-order durability: `k` is durable once `1..k` all are.
    const durable = this._durableTail.then(async () => {
      if (this._broken) throw new OutputGateBrokenError(this._broken.reason);
      try {
        await durability;
      } catch (err) {
        this._broken ??= { reason: err };
        throw err;
      }
      onDurable?.();
    });
    this._durableTail = durable.catch(() => {});
    // A rejected `durability` is always observed here, never unhandled.
    durability.catch(() => {});

    const released = this._releaseTail.then(async () => {
      if (!this.speculativeRelay) await durable;
      return release();
    });
    this._releaseTail = released.then(
      () => {},
      () => {},
    );
    const settle = () => {
      this._pending--;
    };
    released.then(settle, settle);
    return released;
  }

  /** Resolves once every output gated so far has been released or has failed. */
  async idle(): Promise<void> {
    await this._releaseTail;
    await this._durableTail;
  }
}

// -----------------------------------------------------------------------------
// Durable Object SQLite WAL
// -----------------------------------------------------------------------------

type RawOp = MutationOp & { update?: number[]; checkpoint?: number[]; ops?: unknown[] };

function serializeOpValue(op: MutationOp): unknown {
  if (op.op === "crdtUpdate") {
    return { ...op, update: Array.from(op.update) };
  }
  if (op.op === "crdtCheckpoint") {
    return { ...op, checkpoint: Array.from(op.checkpoint) };
  }
  if (op.op === "batch") {
    return { ...op, ops: op.ops.map(serializeOpValue) };
  }
  return op;
}

function deserializeOpValue(raw: RawOp): MutationOp {
  if (raw.op === "crdtUpdate" && Array.isArray(raw.update)) {
    return { ...raw, update: new Uint8Array(raw.update) };
  }
  if (raw.op === "crdtCheckpoint" && Array.isArray(raw.checkpoint)) {
    return { ...raw, checkpoint: new Uint8Array(raw.checkpoint) };
  }
  if (raw.op === "batch" && Array.isArray(raw.ops)) {
    return { ...raw, ops: raw.ops.map((inner) => deserializeOpValue(inner as RawOp)) };
  }
  return raw;
}

/** `sb_wal.op_json` encoding of one committed event (binary CRDT payloads as number arrays). */
export function serializeWalPayload(
  op: MutationOp,
  syncGroups?: string[],
  removedSyncGroups?: string[],
  routes?: CommittedEvent["routes"],
): string {
  if (routes || syncGroups?.length || removedSyncGroups) {
    return JSON.stringify({
      __sbEv: 1,
      routes: routes?.map(r => r.full ? { ...r, full: serializeOpValue(r.full) } : r),
      op: serializeOpValue(op),
      ...(syncGroups && syncGroups.length > 0 ? { syncGroups } : {}),
      removedSyncGroups,
    });
  }
  return JSON.stringify(serializeOpValue(op));
}

export function deserializeWalPayload(json: string): {
  op: MutationOp;
  routes?: CommittedEvent["routes"];
  syncGroups?: string[];
  removedSyncGroups?: string[];
} {
  const raw = JSON.parse(json) as
    | ({ __sbEv: 1; op: RawOp } & Pick<CommittedEvent, "routes" | "syncGroups" | "removedSyncGroups">)
    | RawOp;
  if (raw && typeof raw === "object" && "__sbEv" in raw && raw.__sbEv === 1) {
    return {
      op: deserializeOpValue(raw.op),
      ...(raw.routes ? { routes: raw.routes.map(r => r.full ? { ...r, full: deserializeOpValue(r.full as RawOp) } : r) } : {}),
      ...(Array.isArray(raw.syncGroups) && raw.syncGroups.length > 0
        ? { syncGroups: raw.syncGroups }
        : {}),
      ...(Array.isArray(raw.removedSyncGroups)
        ? { removedSyncGroups: raw.removedSyncGroups }
        : {}),
    };
  }
  return { op: deserializeOpValue(raw as RawOp) };
}

/** Every client event id an event acknowledges (its own plus coalesced ones). */
export function eventClientIds(ev: CommittedEvent): string[] {
  const ids = new Set<string>();
  if (ev.clientEventId) ids.add(ev.clientEventId);
  for (const id of ev.coalescedClientEventIds ?? []) ids.add(id);
  return Array.from(ids);
}

/**
 * `WalStore` over Durable Object SQLite (`sb_wal`, `sb_dedup`), also used on
 * `bun:sqlite` by the single-node server. There is one instance per Durable
 * Object, so `epoch` is not checked and `append` never returns `"fenced"`.
 *
 * `sb_wal` stores one row per event and no batch boundaries, sub hashes or
 * evictions, so `recover` returns the surviving events as a single batch.
 */
export class DoSqliteWalStore implements WalStore {
  readonly sql: SqlStorageLike;
  private readonly _partitionId?: string;

  constructor(sql: SqlStorageLike, options: { partitionId?: string } = {}) {
    if (!sql.transactionSync) throw new Error("SQLite WAL requires transactionSync");
    this.sql = sql;
    this._partitionId = options.partitionId;
  }

  /** Create `sb_wal` and `sb_dedup` (idempotent). */
  ensureSchema(): void {
    this.sql.exec(`CREATE TABLE IF NOT EXISTS sb_meta (
      id INTEGER PRIMARY KEY CHECK (id = 1), workspaceId TEXT NOT NULL, scopeKey TEXT,
      commitPosition INTEGER NOT NULL, formatVersion INTEGER NOT NULL, receiptsFrom INTEGER)`);
    this.sql.exec("CREATE TABLE IF NOT EXISTS sb_receipts (key TEXT PRIMARY KEY, json TEXT NOT NULL)");
    this.sql.exec("CREATE TABLE IF NOT EXISTS sb_outbox (id TEXT PRIMARY KEY, json TEXT NOT NULL)");
    this.sql.exec(`
        CREATE TABLE IF NOT EXISTS sb_wal (
          seq INTEGER PRIMARY KEY,
          client_event_id TEXT,
          op_json TEXT NOT NULL
        );
      `);
    this.sql.exec(`
        CREATE TABLE IF NOT EXISTS sb_dedup (
          client_event_id TEXT PRIMARY KEY,
          seq INTEGER NOT NULL
        );
      `);
  }

  /** `receipts` turns receipts on for good: `receiptsFrom` is the head when they started (null: not yet). */
  openSource(workspaceId: string, scopeKey: string | undefined, head: number, receipts: boolean) {
    this.sql.exec("INSERT OR IGNORE INTO sb_meta VALUES (1, ?, ?, ?, 4, NULL)", workspaceId, scopeKey ?? null, head);
    if (receipts) this.sql.exec("UPDATE sb_meta SET receiptsFrom = ? WHERE receiptsFrom IS NULL", head);
    const [meta] = this.sql.exec<{ workspaceId: string; scopeKey: string | null; formatVersion: number; commitPosition: number; receiptsFrom: number | null }>(
      "SELECT * FROM sb_meta WHERE id = 1").toArray();
    if (!meta || meta.workspaceId !== workspaceId || meta.scopeKey !== (scopeKey ?? null) || meta.formatVersion !== 4) {
      throw new Error("SQLite source identity or format mismatch");
    }
    return { commitPosition: meta.commitPosition, receiptsFrom: meta.receiptsFrom };
  }

  readReceipts(): CommandReceipt[] {
    return this.sql.exec<{ json: string }>("SELECT json FROM sb_receipts").toArray()
      .map((r): CommandReceipt => JSON.parse(r.json)).sort((a, b) => a.commitPosition - b.commitPosition);
  }

  readOutbox(): StoredJob[] {
    return this.sql.exec<{ json: string }>("SELECT json FROM sb_outbox").toArray().map(r => JSON.parse(r.json));
  }

  recordTransaction(position: number, receipts: CommandReceipt[], ops: OutboxWalOp[]): void {
    for (const receipt of receipts) {
      this.sql.exec("INSERT INTO sb_receipts (key, json) VALUES (?, ?)", receipt.key, JSON.stringify(receipt));
    }
    for (const op of ops) {
      if ("job" in op) this.sql.exec("INSERT OR REPLACE INTO sb_outbox VALUES (?, ?)", op.job.id, JSON.stringify(op.job));
      else {
        if (op.prune) this.sql.exec("DELETE FROM sb_outbox WHERE id = ?", op.prune);
        for (const key of op.receiptKeys) this.sql.exec("DELETE FROM sb_receipts WHERE key = ?", key);
      }
    }
    this.sql.exec("UPDATE sb_meta SET commitPosition = ? WHERE id = 1", position);
  }

  transaction<T>(fn: () => T): T {
    return this.sql.transactionSync!(fn);
  }

  /** Every event still in `sb_wal`, in seq order. */
  readEvents(afterSeq = 0): CommittedEvent[] {
    const rows =
      afterSeq > 0
        ? this.sql
            .exec<{ seq: number; client_event_id: string | null; op_json: string }>(
              "SELECT seq, client_event_id, op_json FROM sb_wal WHERE seq > ? ORDER BY seq ASC",
              afterSeq,
            )
            .toArray()
        : this.sql
            .exec<{ seq: number; client_event_id: string | null; op_json: string }>(
              "SELECT seq, client_event_id, op_json FROM sb_wal ORDER BY seq ASC",
            )
            .toArray();
    return rows.map((w) => {
      const parsed = deserializeWalPayload(w.op_json);
      return {
        seq: w.seq,
        clientEventId: w.client_event_id,
        ...parsed,
        ...(this._partitionId ? { partitionId: this._partitionId } : {}),
      };
    });
  }

  /** Every `(clientEventId, seq)` still in `sb_dedup`. */
  readDedup(): Array<{ clientEventId: string; seq: number }> {
    return this.sql
      .exec<{ client_event_id: string; seq: number }>("SELECT client_event_id, seq FROM sb_dedup")
      .toArray()
      .map((d) => ({ clientEventId: d.client_event_id, seq: d.seq }));
  }

  /**
   * Insert WAL rows and dedup rows (multi-row INSERTs chunked under the
   * Durable Object SQLite limit of 100 bound parameters). Not wrapped in a
   * transaction: callers combine it with a manifest write in `transaction`.
   */
  insertEvents(events: readonly CommittedEvent[]): void {
    const sql = this.sql;
    // 3 params per row -> max 33 rows = 99 bound params.
    const WAL_CHUNK = 33;
    for (let i = 0; i < events.length; i += WAL_CHUNK) {
      const slice = events.slice(i, i + WAL_CHUNK);
      const placeholders = slice.map(() => "(?, ?, ?)").join(", ");
      const params: unknown[] = [];
      for (const ev of slice) {
        params.push(
          ev.seq,
          ev.clientEventId,
          serializeWalPayload(ev.op, ev.syncGroups, ev.removedSyncGroups, ev.routes),
        );
      }
      sql.exec(
        `INSERT INTO sb_wal (seq, client_event_id, op_json) VALUES ${placeholders}`,
        ...params,
      );
    }

    const dedupRows: Array<{ clientEventId: string; seq: number }> = [];
    for (const ev of events) {
      for (const cid of eventClientIds(ev)) dedupRows.push({ clientEventId: cid, seq: ev.seq });
    }
    // 2 params per row -> max 50 rows = 100 bound params.
    const DEDUP_CHUNK = 50;
    for (let i = 0; i < dedupRows.length; i += DEDUP_CHUNK) {
      const slice = dedupRows.slice(i, i + DEDUP_CHUNK);
      const placeholders = slice.map(() => "(?, ?)").join(", ");
      const params: unknown[] = [];
      for (const r of slice) {
        params.push(r.clientEventId, r.seq);
      }
      sql.exec(
        `INSERT OR IGNORE INTO sb_dedup (client_event_id, seq) VALUES ${placeholders}`,
        ...params,
      );
    }
  }

  /**
   * Delete WAL rows `<= upToSeq`. With `trimDedup`, also delete the dedup rows
   * of those events (only once they live on as `__sb_dedup` segment rows).
   */
  deleteUpTo(upToSeq: number, options: { trimDedup?: boolean } = {}): void {
    this.sql.exec("DELETE FROM sb_wal WHERE seq <= ?", upToSeq);
    if (options.trimDedup) {
      this.sql.exec("DELETE FROM sb_dedup WHERE seq <= ?", upToSeq);
    }
  }

  async recover(epoch: number, _manifestEpoch: number, flushedSeq: number): Promise<WalBatch[]> {
    this.ensureSchema();
    return this.batchesAfter(epoch, flushedSeq);
  }

  async append(_epoch: number, _batchNum: number, batch: WalBatch): Promise<"ok" | "fenced"> {
    this.transaction(() => this.insertEvents(batch.events));
    return "ok";
  }

  async trim(upToSeq: number): Promise<void> {
    this.transaction(() => this.deleteUpTo(upToSeq));
  }

  async readFrom(afterSeq: number): Promise<WalBatch[]> {
    return this.batchesAfter(0, afterSeq);
  }

  private batchesAfter(epoch: number, afterSeq: number): WalBatch[] {
    const events = this.readEvents(afterSeq);
    if (events.length === 0) return [];
    return [
      {
        batchId: `sqlite-${events[0]!.seq}-${events[events.length - 1]!.seq}`,
        epoch,
        batchNum: 1,
        firstSeq: events[0]!.seq,
        lastSeq: events[events.length - 1]!.seq,
        events,
      },
    ];
  }
}
