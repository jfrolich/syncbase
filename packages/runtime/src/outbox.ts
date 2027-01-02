import type { MutationOp, QueryResult, QuerySpec, RowState, ServerBatch } from "@syncbase/client";
import type { CommandReceipt } from "./host-adapters.ts";

export interface OutboxEmit {
  id: string;
  topic: string;
  payload: unknown;
  version?: number;
  lane?: string;
  deliverAt?: number;
}

export type OutboxStatus = "pending" | "running" | "done" | "dead";
export type FailureDisposition = "retry" | "permanent" | "ambiguous";
export interface OutboxJob<Payload = unknown> {
  readonly id: string;
  readonly topic: string;
  readonly version: number;
  readonly lane?: string;
  readonly payload: Payload;
  readonly commitPosition: number;
  readonly emitOrdinal: number;
  readonly domainSeq: number;
  readonly status: OutboxStatus;
  readonly deliverAt: number;
  readonly replay: "safe" | "unsafe";
  readonly leaseToken: string;
  readonly leaseExpiresAt: number;
  /** Durable claim ordinal, including reclaims. Sent as `attempt` on stream previews. */
  readonly leaseEpoch: number;
  /** Counted nacks only. Controls maxAttempts and retry backoff. */
  readonly attempts: number;
  readonly restarts: number;
  readonly interrupted: boolean;
  readonly lastError?: string;
  readonly createdAt: number;
  readonly updatedAt: number;
}

export interface OutboxCommand {
  name: string; id: string; payload: unknown;
  /** The partition of `id`, in a workspace whose writes must name it. */
  partition?: string;
}
export interface WorkspaceCommand extends OutboxCommand {
  idempotencyKey: string;
  /** The payload replaces what earlier jobs sent. Does nothing once a later job of this scope ran the same command on the same row. */
  latest?: boolean;
}
/** Where a job is in the order of its scope. A scope that lost its data counts from the start again, under another `dataId`. */
export type JobPosition = Pick<OutboxJob, "commitPosition" | "emitOrdinal"> & { dataId?: string };
export interface OutboxWrite { operationId?: string; mutations?: MutationOp[]; command?: OutboxCommand }
export interface NackOptions { deliverAt?: number; error?: string; countAttempt?: boolean }
export type OutboxRunOutcome = { kind: "ack" } | ({ kind: "nack" } & NackOptions) | { kind: "dead"; error: string };
export interface OutboxContext {
  readonly workspaceId: string;
  readonly scopeKey?: string;
  readonly scopeId?: string;
  readonly signal: AbortSignal;
  now(): number;
  getRow(model: string, id: string): Promise<RowState | null>;
  /** Reads every row, also of `server-only` models. `syncGroups` keeps to the rows in one of them and those in none. */
  query(spec: QuerySpec, options?: { syncGroups?: string[] }): Promise<QueryResult>;
  /** Pass the original row.updatedSeq across retries to reject previews after a durable change. */
  stream(model: string, id: string, field: string, value: string, expectedBaseSeq?: number): Promise<void>;
  commit(write: OutboxWrite & { operationId: string }): Promise<ServerBatch>;
  commitAndAck(write: OutboxWrite): Promise<ServerBatch>;
  heartbeat(): Promise<void>;
  ack(): Promise<void>;
  nack(options?: NackOptions): Promise<void>;
  deadLetter(error: string): Promise<void>;
  readonly workspace?: { commitCommand(command: WorkspaceCommand): Promise<ServerBatch> };
  /** The app's own object in this scope, from the `scopeObject` option of `createCloudflareSyncbase`. */
  readonly scopeObject?: unknown;
}

export interface OutboxWorker { userId: string; syncGroups: string[] }

/**
 * Jobs that a signed-in client runs instead of the server, such as an agent on someone's own computer.
 * The worker holds the same lease as a handler here, and settles through the job route of its scope.
 */
export interface RemoteJobs<Payload = unknown> {
  /** Whether this user may claim the job. Asked again on every call about it. */
  allow(worker: OutboxWorker, job: OutboxJob<Payload>): boolean;
  /** The commands a worker may commit. They run trusted, `internalOnly` ones too. */
  commands: readonly string[];
}

export interface OutboxHandler<Payload = unknown> {
  topic: string;
  version?: number;
  leaseMs?: number;
  maxAttempts?: number;
  restartLimit?: number;
  backoffBaseMs?: number;
  backoffMaxMs?: number;
  replay?: "safe" | "unsafe";
  classifyError?(error: unknown): FailureDisposition;
  /** Required, unless the job is `remote`. */
  run?(job: OutboxJob<Payload>, ctx: OutboxContext): Promise<OutboxRunOutcome | void>;
  /** A client runs these jobs. The server only leases them and counts restarts. Scopes only. */
  remote?: RemoteJobs<Payload>;
  onInterrupted?(job: OutboxJob<Payload>, ctx: OutboxContext): Promise<OutboxRunOutcome | void>;
  /**
   * The runner gave up on this job. The returned write commits in the same transaction that makes the job a
   * dead letter. If the write is rejected or this throws, `onReport` receives the reason and the job still dies.
   */
  onDead?(job: OutboxJob<Payload>, source: Pick<OutboxContext, "workspaceId" | "scopeKey" | "scopeId">):
    Pick<OutboxWrite, "mutations" | "command"> | void;
}

export function defineOutboxHandler<T = unknown>(handler: OutboxHandler<T>): OutboxHandler<T> {
  return handler;
}

export interface OutboxOptions {
  handlers: readonly OutboxHandler<any>[];
  concurrency?: number;
  maxOutboxPayloadBytes?: number;
  maxOutboxSnapshotBytes?: number;
  maxLastErrorBytes?: number;
  outboxDoneRetentionMs?: number;
  maxRetainedDoneIds?: number;
  authorizeAdmin?(principal: unknown, source: { workspaceId: string; scopeKey?: string }): boolean | Promise<boolean>;
  onReport?(error: unknown, jobId?: string): void;
}

export interface OutboxFilter { status?: OutboxStatus; topic?: string; lane?: string; limit?: number; cursor?: string }
export class LeaseLostError extends Error {
  constructor() { super("outbox lease lost"); this.name = "LeaseLostError"; }
}

export const encodeTuple = (parts: readonly string[]) => JSON.stringify(parts);
const utf8 = new TextEncoder();
export function truncateError(error: string, limit = 2048) {
  const bytes = utf8.encode(error);
  return bytes.length <= limit ? error : new TextDecoder().decode(bytes.subarray(0, limit), { stream: true });
}

export async function fingerprint(input: unknown): Promise<string> {
  const json = JSON.stringify(input, (_, value) => value && typeof value === "object" && !Array.isArray(value)
    ? Object.fromEntries(Object.keys(value).sort().map(k => [k, value[k]])) : value);
  const hash = await crypto.subtle.digest("SHA-256", utf8.encode(json));
  return Array.from(new Uint8Array(hash), b => b.toString(16).padStart(2, "0")).join("");
}

// Terminal records retain the logical fingerprint instead of the provider payload.
export interface StoredJob extends OutboxJob { digest: string; donePosition?: number; aborted?: boolean; /** The lease a worker outside the server settled with. */ settledWith?: string }
/** Without `prune`, only receipts that no job owns are dropped. */
export type OutboxWalOp = { job: StoredJob } | { prune?: string; receiptKeys: string[] };

export interface ReceiptRetention {
  /** How long a receipt that belongs to no outbox job answers retries (default 7 days). */
  receiptRetentionMs?: number;
  /** Newest such receipts kept per source (default 10 000). */
  maxRetainedReceipts?: number;
}

/** Receipts by key, in commit order. Those of no job are also apart: each commit looks for the ones to drop. */
export class ReceiptMap extends Map<string, CommandReceipt> {
  readonly jobless = new Map<string, CommandReceipt>();

  override set(key: string, receipt: CommandReceipt): this {
    if (receipt.jobId) this.jobless.delete(key);
    else this.jobless.set(key, receipt);
    return super.set(key, receipt);
  }
  override delete(key: string): boolean {
    this.jobless.delete(key);
    return super.delete(key);
  }
  override clear(): void {
    this.jobless.clear();
    super.clear();
  }
}

/** Keys past retention once `added` are in. A job's receipts go with the job. */
export function expiredReceipts({ jobless }: ReceiptMap, added: readonly CommandReceipt[], options: ReceiptRetention): string[] {
  const cutoff = Date.now() - (options.receiptRetentionMs ?? 604800000);
  const fresh = added.filter(r => !r.jobId);
  const excess = jobless.size + fresh.length - (options.maxRetainedReceipts ?? 10000);
  const keys: string[] = [];
  for (const receipts of [jobless.values(), fresh]) for (const r of receipts) {
    if (keys.length >= excess && r.createdAt > cutoff) return keys;
    keys.push(r.key);
  }
  return keys;
}

// Reserve the longest lifecycle representation so claiming or retrying a job
// never needs additional capacity. Diagnostics use only the remaining bytes.
function reservedBytes(job: StoredJob) {
  if (job.status === "done") return 0;
  const max = Number.MAX_SAFE_INTEGER;
  return 1 + utf8.encode(JSON.stringify({ ...job, status: "running", replay: "unsafe", interrupted: false,
    leaseToken: "0".repeat(36), leaseExpiresAt: max, leaseEpoch: max, attempts: max, restarts: max, deliverAt: -max, updatedAt: max })).length;
}

/** Private changes in a prepared transaction. A command adds its entire expansion or nothing. */
export class OutboxStage {
  readonly changes = new Map<string, StoredJob>();
  readonly abortLanes = new Set<string>();
  private ordinal = 0;

  constructor(private jobs: ReadonlyMap<string, StoredJob>, readonly position: number,
    private options?: OutboxOptions) {}

  *merged() {
    for (const job of this.jobs.values()) if (!this.changes.has(job.id)) yield job;
    yield* this.changes.values();
  }

  async emit(emits: OutboxEmit[], lanes: string[], domainSeq: number) {
    if (!Array.isArray(lanes) || lanes.some(lane => typeof lane !== "string") || !Array.isArray(emits)) throw new Error("invalid outbox expansion");
    const additions = new Map<string, StoredJob>();
    const now = Date.now();
    const limit = this.options?.maxOutboxSnapshotBytes ?? 4194304;
    let size = 1; // opening bracket, then a comma or closing bracket per record
    const account = (job: StoredJob) => {
      size += reservedBytes(job);
      if (size > limit) throw new Error("outbox_snapshot_too_large");
    };
    for (const { id, topic, version = 1, payload, lane, deliverAt = now } of emits) {
      if (!id || typeof id !== "string" || !topic || typeof topic !== "string" ||
          !Number.isSafeInteger(version) || !Number.isSafeInteger(deliverAt) ||
          (lane !== undefined && (!lane || typeof lane !== "string"))) throw new Error("invalid outbox emit");
      const json = JSON.stringify(payload, (_, value) => {
        if (value instanceof Uint8Array || value === undefined || typeof value === "function" || typeof value === "symbol" ||
            (typeof value === "number" && !Number.isFinite(value)) ||
            (value && typeof value === "object" && typeof value.__sbU8 === "string")) throw new Error("invalid outbox payload");
        return value;
      });
      if (utf8.encode(json).length > (this.options?.maxOutboxPayloadBytes ?? 65536)) throw new Error("outbox_payload_too_large");
      const copy = JSON.parse(json);
      const digest = await fingerprint([topic, version, copy]);
      const existing = additions.get(id) ?? this.changes.get(id) ?? this.jobs.get(id);
      if (existing) {
        if (existing.digest !== digest) throw new Error("outbox_id_conflict");
        continue;
      }
      const job: StoredJob = { id, topic, version, payload: copy, lane, deliverAt, digest, domainSeq,
        commitPosition: this.position, emitOrdinal: this.ordinal + additions.size, status: "pending",
        leaseToken: "", leaseExpiresAt: 0, leaseEpoch: 0, attempts: 0, restarts: 0, interrupted: false,
        replay: "safe", createdAt: now, updatedAt: now };
      account(job);
      additions.set(id, job);
    }
    if (additions.size) {
      for (const job of this.merged()) account(job);
      for (const [id, job] of additions) this.changes.set(id, job);
      this.ordinal += additions.size;
    }
    for (const lane of lanes) this.abortLanes.add(lane);
    // A worker elsewhere has no signal to abort: it hears on its next call.
    const remote = (job: StoredJob) => this.options?.handlers.some(h => h.remote && h.topic === job.topic && (h.version ?? 1) === job.version);
    if (lanes.length) for (const job of [...this.merged()]) {
      if (job.status === "running" && job.lane && lanes.includes(job.lane) && !job.aborted && remote(job)) this.changes.set(job.id, { ...job, aborted: true });
    }
  }

  finish(receipts: ReadonlyMap<string, CommandReceipt>, staged: CommandReceipt[]): OutboxWalOp[] {
    if (!this.changes.size) return [];
    let remaining = (this.options?.maxOutboxSnapshotBytes ?? 4194304) - 1;
    for (const job of this.merged()) remaining -= reservedBytes(job);
    // A redeploy may lower the cap below outstanding reservations. Existing
    // work can drain without growing that backlog; emit still enforces the cap.
    if (remaining < 0) {
      let growth = 0;
      for (const [id, job] of this.changes) {
        const old = this.jobs.get(id);
        growth += reservedBytes(job) - (old ? reservedBytes(old) : 0);
      }
      remaining = Math.max(remaining, -growth);
    }
    if (remaining < 0) {
      for (const [id, job] of this.changes) {
        if (job.lastError === undefined) continue;
        remaining += reservedBytes(job);
        const chars = Array.from(job.lastError);
        let lo = 0, hi = chars.length;
        while (lo < hi) {
          const mid = Math.ceil((lo + hi) / 2);
          if (reservedBytes({ ...job, lastError: chars.slice(0, mid).join("") }) <= remaining) lo = mid;
          else hi = mid - 1;
        }
        const bounded = { ...job, lastError: chars.slice(0, lo).join("") || undefined };
        this.changes.set(id, bounded);
        remaining -= reservedBytes(bounded);
        if (remaining >= 0) break;
      }
      if (remaining < 0) throw new Error("outbox_snapshot_too_large");
    }
    const ops: OutboxWalOp[] = Array.from(this.changes.values(), job => ({ job }));
    const done = [...this.merged()].filter(j => j.status === "done").sort((a,b) => b.donePosition! - a.donePosition!);
    const cutoff = Date.now() - (this.options?.outboxDoneRetentionMs ?? 86400000);
    const expired = done.filter((job, i) => job.updatedAt <= cutoff || i >= (this.options?.maxRetainedDoneIds ?? 10000));
    if (expired.length) {
      const keys = new Map(expired.map(job => [job.id, [] as string[]]));
      for (const r of [...receipts.values(), ...staged]) if (r.jobId) keys.get(r.jobId)?.push(r.key);
      for (const [prune, receiptKeys] of keys) ops.push({ prune, receiptKeys });
    }
    return ops;
  }
}
