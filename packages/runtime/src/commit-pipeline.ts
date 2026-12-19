/**
 * RFC 0002 Phase 1 (shared with RFC 0001): the storage-independent commit
 * core. `planCommit` validates, migrates, authorizes, expands and applies a
 * coalesced multi-user batch against a `CommitView`, and returns what was
 * committed. It never touches a WAL, a manifest or an object store: the host
 * (`WorkspaceSequencer`, an RFC 0001 backend, a multi-node owner) persists the
 * returned plan and delivers it.
 */

import {
  type CommandDefinition,
  type CommittedEvent,
  type MigrationRegistry,
  type MutationOp,
  type PendingMutation,
  type RejectedEvent,
  type RowKey,
  type RowState,
  type ScalarValue,
  type SchemaDescriptor,
  isRowDeleted,
  modelSubscriptionHash,
  parseScopeKey,
  subscriptionHash,
} from "@syncbase/client";
import { isSystemModel } from "./row-source.ts";
import { createPolicyBeforeWriteHook, type ModelWritePolicy } from "./auth.ts";
import type { CommandReceipt } from "./host-adapters.ts";
import { encodeTuple, fingerprint, type OutboxEmit, type OutboxStage, type OutboxWalOp } from "./outbox.ts";

type Expansion = { mutations: MutationOp[]; outbox?: OutboxEmit[]; abortLanes?: string[] };
type ServerCommandResult = MutationOp[] | Expansion;

export interface ServerCommandDefinition<T = unknown> {
  name: string;
  model: string;
  internalOnly?: boolean;
  execute(ctx: {
    workspaceId: string; partitionId?: string; scopeKey?: string; scopeId?: string;
    nowMs: number; userId: string; userSyncGroups: ReadonlySet<string>; trusted: boolean;
    model: string; id: string; current: RowState | null; payload: T;
    getRow(model: string, id: string): Promise<RowState | null>;
    reject(reason: string): never;
  }): ServerCommandResult | Promise<ServerCommandResult>;
}

export function defineServerCommand<T = unknown>(command: ServerCommandDefinition<T>): ServerCommandDefinition<T> {
  return command;
}

// Only the local scope owner can attach this marker, never a wire mutation.
export const streamChange = Symbol("streamChange");
export type StreamMutation = PendingMutation & { [streamChange]?: {
  fields: string[];
  streamId?: number;
  preview?(streamId: number, fields: Record<string, ScalarValue>): void;
} };

export interface WriteHookContext {
  workspaceId: string;
  userId: string;
  userSyncGroups: ReadonlySet<string>;
  op: MutationOp;
  currentRow: RowState | null;
}

export type BeforeWriteHook = (
  ctx: WriteHookContext,
) => Promise<{ ok: true; op?: MutationOp } | { ok: false; reason: string }> | { ok: true; op?: MutationOp } | { ok: false; reason: string };

export interface RowEviction {
  key: RowKey;
  /** Empty when the row used to be public. */
  removedFromGroups: string[];
  keptGroups: string[];
}

export interface CommitBatchEntry {
  /** Internal RPC correlation only. Never a client identity or a receipt key. */
  requestId?: string;
  userId: string;
  syncGroups: string[];
  mutations: PendingMutation[];
  /** Optional client schema version for expand/contract migration & min-version enforcement. */
  clientSchemaVersion?: number;
}

export interface SyncbaseMetricEvent {
  type: "commit" | "flush_l0" | "compact" | "reject";
  workspaceId: string;
  partitionId?: string;
  durationMs: number;
  count: number;
  bytes?: number;
  reason?: string;
}

/**
 * The owner's authoritative state as the commit core sees it. Reads are
 * synchronous; a lazily loading view implements `prefetchRows`, which
 * `planCommit` awaits before it reads the rows of an op.
 */
export interface CommitView {
  /** Sequence number of the last committed event. */
  headSeq(): number;
  /** Live row (null when absent or deleted). */
  getRow(model: string, id: string): RowState | null;
  /** Raw row including tombstones (null when the row never existed). */
  getRawRow(model: string, id: string): RowState | null;
  /** Load rows that are not in memory yet. Return nothing when there is nothing to load. */
  prefetchRows?(keys: RowKey[]): Promise<void> | void;
  /** True when every id was already committed (a client retry). */
  hasClientEventIds(ids: string[]): boolean | Promise<boolean>;
  /** Apply one committed event with per-field LWW. */
  applyEvent(ev: CommittedEvent): Promise<void>;
  /**
   * Apply events in seq order, as `applyEvent` one by one would (optional:
   * one engine call for many). `planCommit` passes events of distinct rows.
   */
  applyEvents?(events: CommittedEvent[]): Promise<void>;
  /**
   * Called synchronously once `ev` is final (sync groups attached, op
   * materialized). The view advances `headSeq()` to `ev.seq` and records the
   * event and its client event ids.
   */
  recordCommitted(ev: CommittedEvent, clientEventIds: string[]): void;
}

export interface ScopeAcl {
  aclSeq: number;
  syncGroups: string[];
  public?: boolean;
}

export function scopeAclAllows(acl: ScopeAcl, groups: readonly string[]): boolean {
  return acl.public === true || groups.some(g => acl.syncGroups.includes(g));
}

export function stampScopeOp(op: MutationOp, syncGroups: string[]): MutationOp {
  return op.op === "batch"
    ? { ...op, syncGroups, ops: op.ops.map(inner => stampScopeOp(inner, syncGroups)) }
    : { ...op, syncGroups };
}

function hasPrivateMetadata(value: object) {
  return "fieldStreamFence" in value || "rowStreamFences" in value || "fence" in value || "ack" in value || "acks" in value ||
    "outboxAck" in value || "leaseToken" in value;
}

function sourceError(ctx: CommitPipelineContext, op: MutationOp, inner = false): string | undefined {
  if (!op || typeof op.id !== "string" || typeof op.model !== "string" ||
      !["put", "patch", "delete", "crdtUpdate", "crdtCheckpoint", "batch", "command"].includes(op.op)) return "invalid mutation";
  if (hasPrivateMetadata(op)) return "forbidden: private metadata";
  if ((op.op === "put" || op.op === "patch") && (!op.fields || typeof op.fields !== "object" || Array.isArray(op.fields))) return "invalid fields";
  if ((op.op === "put" || op.syncGroups !== undefined) &&
    (!Array.isArray(op.syncGroups) || op.syncGroups.some(g => typeof g !== "string"))) return "invalid sync groups";
  if (op.op === "batch" && (!Array.isArray(op.ops) || !op.ops.length)) return "invalid batch";
  if ((op.op === "crdtUpdate" || op.op === "crdtCheckpoint") && typeof op.field !== "string") return "invalid CRDT field";
  if (op.op === "crdtUpdate" && !(op.update instanceof Uint8Array)) return "invalid CRDT update";
  if (op.op === "crdtCheckpoint" && (!(op.checkpoint instanceof Uint8Array) || !Number.isSafeInteger(op.coveredSeq) || op.coveredSeq < 0)) return "invalid CRDT checkpoint";
  const model = ctx.schema.models[op.model];
  if (isSystemModel(op.model)) return "forbidden: reserved system model";
  if (model?.syncMode === "query-only" && !ctx.allowQueryOnlyWrites) return "forbidden: query-only model";
  if (ctx.authMode === "scope") {
    const { kind, id } = parseScopeKey(ctx.scopeKey!);
    if (model?.scope?.kind !== kind) return "forbidden: model outside scope";
    const fk = model.scope.foreignKey;
    if (op.op === "put" && op.fields[fk] !== id) return "scope foreign key mismatch";
    if (op.op === "patch" && fk in op.fields && op.fields[fk] !== id) return "scope foreign key is immutable";
  } else if (model?.scope) return "forbidden: scoped model must be written to its scope room";
  if (inner && (op.op === "batch" || op.op === "command")) return "expected primitive batch operation";
  if (op.op === "batch") {
    for (const child of op.ops) {
      const error = sourceError(ctx, child, true);
      if (error) return error;
    }
  }
}

export interface CommitPipelineContext {
  stage?: OutboxStage;
  streams?: Readonly<Record<string, number>>;
  terminal?: boolean;
  serverCommands?: ReadonlyMap<string, ServerCommandDefinition<any>>;
  policies?: Record<string, ModelWritePolicy>;
  trusted?: boolean;
  resolvePartition?: (op: MutationOp, groups: readonly string[]) => string;
  authMode?: "row" | "scope";
  scopeKey?: string;
  scopeAcl?: ScopeAcl;
  allowQueryOnlyWrites?: boolean;
  workspaceId: string;
  partitionId?: string;
  schema: SchemaDescriptor;
  schemaVersion: number;
  minClientSchemaVersion: number;
  migrations: MigrationRegistry;
  commands: ReadonlyMap<string, CommandDefinition<any>>;
  beforeWrite?: BeforeWriteHook;
  maxMutationBytes: number;
  maxMutationsPerBatch: number;
  /** Per-user sustained writes/sec (0 = unlimited). */
  rateLimitPerSec: number;
  /** Take one rate token for `userId`; false rejects the mutation. */
  consumeRateToken(userId: string): boolean;
  onMetric?: (event: SyncbaseMetricEvent) => void;
  view: CommitView;
}

export interface CommitPlan {
  /** Committed events in seq order, already applied to the view. */
  events: CommittedEvent[];
  rejected: RejectedEvent[];
  /** Retried client event ids that were committed earlier and are only acknowledged. */
  ackedClientEventIds: string[];
  /** FNV-1a subscription hashes per committed seq, for fan-out filtering. */
  subHashesBySeq: Record<number, number[]>;
  /** Rows that left sync groups, per committed seq. */
  evictionsBySeq: Record<number, RowEviction[]>;
}

export interface RequestResult {
  requestId: string;
  rejected: RejectedEvent[];
  ackedClientEventIds: string[];
  seqs: number[];
  partitionId?: string;
}

function commandHash({ op, name, model, id, payload, syncGroups }: Extract<MutationOp, { op: "command" }>) {
  return fingerprint({ op, name, model, id, payload, syncGroups });
}

interface TransactionPlan extends CommitPlan {
  receipts: CommandReceipt[];
  requestResults: RequestResult[];
  outboxOps: OutboxWalOp[];
  abort?: () => void;
  replayHead?: number;
}

/** A command's entire expansion is validated before its one event enters the staged view. */
export async function planTransaction(ctx: CommitPipelineContext, entries: CommitBatchEntry[],
  position: number, prior: ReadonlyMap<string, CommandReceipt>, durable: boolean): Promise<TransactionPlan> {
  const plan: CommitPlan = { events: [], rejected: [], ackedClientEventIds: [], subHashesBySeq: {}, evictionsBySeq: {} };
  const staged = new Map<string, CommandReceipt>();
  const requestResults: RequestResult[] = [];
  for (const entry of entries) {
    const start = plan.events.length, rejected = plan.rejected.length, acked = plan.ackedClientEventIds.length;
    for (let i = 0; i < entry.mutations.length;) {
      const mut = entry.mutations[i]!;
      const command = mut.op?.op === "command";
      let end = i + 1;
      if (!command) while (end < entry.mutations.length && entry.mutations[end]!.op?.op !== "command") end++;
      const mutations = entry.mutations.slice(i, end);
      const maxMutationsPerBatch = ctx.maxMutationsPerBatch - i;
      i = end;
      const id = mut.clientEventId;
      const key = JSON.stringify([[ctx.trusted ? "trusted" : "client", entry.userId], id]);
      const hash = durable && mut.op?.op === "command" && !hasPrivateMetadata(mut) && !hasPrivateMetadata(mut.op)
        ? await commandHash(mut.op) : undefined;
      if (hash) {
        const receipt = staged.get(key) ?? prior.get(key);
        if (receipt) {
          if (receipt.fingerprint !== hash) plan.rejected.push({ clientEventId: id, reason: "receipt_conflict" });
          else if (receipt.outcome.accepted) plan.ackedClientEventIds.push(id);
          else plan.rejected.push({ clientEventId: id, reason: receipt.outcome.reason! });
          continue;
        }
      }
      // A command's public event must not settle an unrelated client's identically named write.
      if (hash) mutations[0] = { ...mut, clientEventId: crypto.randomUUID(), coalescedClientEventIds: undefined };
      const part = await planCommit({ ...ctx, maxMutationsPerBatch }, [{ ...entry, mutations }]);
      const stream = (mut as StreamMutation)[streamChange];
      if (stream?.streamId !== undefined && !stream.preview && !part.events.length) {
        const fences = ctx.view.getRawRow(mut.op.model, mut.op.id)?.fieldStreamFence;
        const fields = stream.fields.filter(f => fences?.[f]?.state === "open" && fences[f].streamId === stream.streamId);
        if (fields.length) {
          // A refused final write still retires its own preview. Trust only the empty patch.
          const close: StreamMutation = { localSeq: 0, clientEventId: crypto.randomUUID(), [streamChange]: { ...stream, fields },
            op: { op: "patch", model: mut.op.model, id: mut.op.id, fields: {} } };
          const cleanup = await planCommit({ ...ctx, trusted: true, rateLimitPerSec: 0, maxMutationBytes: Infinity },
            [{ userId: entry.userId, syncGroups: [], mutations: [close] }]);
          if (!cleanup.events.length) throw new Error("stream cleanup failed");
          part.events.push(...cleanup.events);
          Object.assign(part.subHashesBySeq, cleanup.subHashesBySeq);
        }
      }
      if (hash) {
        const failure = part.rejected[0];
        if (failure) failure.clientEventId = id;
        else plan.ackedClientEventIds.push(id);
        staged.set(key, { key, fingerprint: hash, commitPosition: position,
          outcome: { accepted: !failure, reason: failure?.reason, domainSeq: ctx.view.headSeq() } });
      }
      plan.events.push(...part.events);
      plan.rejected.push(...part.rejected);
      plan.ackedClientEventIds.push(...part.ackedClientEventIds);
      Object.assign(plan.subHashesBySeq, part.subHashesBySeq);
      Object.assign(plan.evictionsBySeq, part.evictionsBySeq);
    }
    if (entry.requestId) requestResults.push({ requestId: entry.requestId, partitionId: ctx.partitionId,
      rejected: plan.rejected.slice(rejected), ackedClientEventIds: plan.ackedClientEventIds.slice(acked),
      seqs: plan.events.slice(start).map(ev => ev.seq) });
  }
  return { ...plan, receipts: [...staged.values()], requestResults, outboxOps: [] };
}

/** Row keys an op reads or writes (the op's own row and the rows of a batch's inner ops). */
export function mutationOpRowKeys(op: MutationOp): RowKey[] {
  const keys: RowKey[] = [{ model: op.model, id: op.id }];
  if (op.op === "batch") {
    for (const inner of op.ops) {
      if (inner.model !== op.model || inner.id !== op.id) {
        keys.push({ model: inner.model, id: inner.id });
      }
    }
  }
  return keys;
}

/**
 * Run the commit pipeline over a coalesced multi-user batch.
 *
 * Each user's mutations are validated under that user's own identity, sync
 * groups, rate bucket, per-user batch limit and `beforeWrite` hook, so one bad
 * write rejects only itself. Order: client schema floor, idempotency, batch
 * and rate limits, payload size, schema migration, sync-group ACL,
 * `beforeWrite`, command expansion, tombstone guard, LWW apply, effective
 * sync groups, evictions and materialization, subscription hashes.
 */
export async function planCommit(
  ctx: CommitPipelineContext,
  entries: CommitBatchEntry[],
): Promise<CommitPlan> {
  const view = ctx.view;
  const scoped = ctx.authMode === "scope";
  const rowAuth = !scoped && !ctx.allowQueryOnlyWrites && !ctx.trusted;
  const policy = ctx.policies && createPolicyBeforeWriteHook(ctx.policies, { enforceSyncGroups: rowAuth });
  const committed: CommittedEvent[] = [];
  const rejected: RejectedEvent[] = [];
  const ackedClientEventIds: string[] = [];
  const subHashesBySeq: Record<number, number[]> = {};
  const evictionsBySeq: Record<number, RowEviction[]> = {};

  // Events planned but not applied yet: single-row ops on distinct rows, applied together
  // (`applyEvents`) before anything reads one of their rows, their ids, or the view as a whole.
  const pending: PendingEvent[] = [];
  const pendingKeys = new Set<string>();
  const pendingIds = new Set<string>();
  const touches = (keys: RowKey[]) => keys.some((k) => pendingKeys.has(`${k.model}\x1f${k.id}`));
  const flush = async () => {
    if (pending.length === 0) return;
    if (pending.length === 1 || !view.applyEvents) {
      for (const p of pending) await view.applyEvent(p.ev);
    } else {
      await view.applyEvents(pending.map((p) => p.ev));
    }
    for (const p of pending.splice(0)) finishEvent(p);
    pendingKeys.clear();
    pendingIds.clear();
  };
  // One transition per distinct row, even if several primitives touched it.
  const finishEvent = ({ ev, allEventIds, rows }: PendingEvent) => {
    const primary = ev.op;
    const ops: MutationOp[] = [];
    const hashes = new Set<number>();
    ev.routes = [];
    for (const { model, id, prev, primitives } of rows.values()) {
      const raw = view.getRawRow(model, id);
      const live = raw && !isRowDeleted(raw) ? raw : null;
      const before = prev && !isRowDeleted(prev)
        ? { groups: prev.syncGroups, hashes: computeRowSubHashes(ctx.schema, model, id, prev) } : null;
      // A delete goes to the last live audience, even if the tombstone has no fields.
      const groups = live?.syncGroups ?? before?.groups ?? raw?.syncGroups ?? extractOpSyncGroups(primitives[0]!);
      const after = { groups, hashes: computeRowSubHashes(ctx.schema, model, id, live ?? prev) };
      ev.routes.push({ model, id, before, after });
      for (const h of before?.hashes ?? []) hashes.add(h);
      for (const h of after.hashes) hashes.add(h);
      const own = model === primary.model && id === primary.id;
      if (own && groups.length) ev.syncGroups = groups;
      if (before && groups.length) {
        const removed = before.groups.filter(g => !groups.includes(g));
        if (removed.length || !before.groups.length) {
          if (own) ev.removedSyncGroups = removed;
          (evictionsBySeq[ev.seq] ??= []).push({ key: { model, id }, removedFromGroups: removed, keptGroups: groups });
        }
      }
      const gainedHash = before && after.hashes.some(h => !before.hashes.includes(h));
      const gained = prev && (!before || (before.groups.length && (!groups.length || groups.some(g => !before.groups.includes(g)))));
      if (!scoped && live && gainedHash && !gained) {
        ev.routes.at(-1)!.full = buildFullRowSyncOp(model, id, live, groups, "put")!;
      }
      if (!scoped && live && gained) {
        const full = buildFullRowSyncOp(model, id, live, groups, "put")!;
        ops.push(...(full.op === "batch" ? full.ops : [full]));
        // An empty group list on a put preserves the old groups.
        if (!groups.length && prev.syncGroups.length) ops.push({ op: "patch", model, id, fields: {}, syncGroups: [] });
      } else {
        for (const op of primitives) ops.push(!own && groups.length && op.syncGroups === undefined ? withOpSyncGroups(op, groups) : op);
      }
    }
    if (!scoped) ev.op = primary.op !== "batch" && ops.length === 1 ? ops[0]! : {
      op: "batch", model: primary.model, id: primary.id, ops, ...(ev.syncGroups ? { syncGroups: ev.syncGroups } : {}),
    };
    view.recordCommitted(ev, allEventIds);
    committed.push(ev);
    subHashesBySeq[ev.seq] = scoped ? [] : [...hashes];
  };

  for (const entry of entries) {
    const allowedGroups = new Set(entry.syncGroups);
    const clientVer = entry.clientSchemaVersion;

    if (clientVer !== undefined && clientVer < ctx.minClientSchemaVersion) {
      for (const mut of entry.mutations) {
        const ids = mut.coalescedClientEventIds?.length
          ? Array.from(new Set([mut.clientEventId, ...mut.coalescedClientEventIds]))
          : [mut.clientEventId];
        for (const cid of ids) {
          rejected.push({
            clientEventId: cid,
            reason: `upgrade_required: client schema v${clientVer} < min v${ctx.minClientSchemaVersion}`,
          });
        }
      }
      continue;
    }

    for (let idx = 0; idx < entry.mutations.length; idx++) {
      const mut = entry.mutations[idx]!;
      const stream = (mut as StreamMutation)[streamChange];
      let allEventIds = mut.coalescedClientEventIds?.length
        ? Array.from(new Set([mut.clientEventId, ...mut.coalescedClientEventIds]))
        : [mut.clientEventId];

      // `__sb_*` models are engine-internal (e.g. `__sb_dedup`): no client may write them.
      const denied = scoped && (!ctx.scopeAcl || (!ctx.trusted && !scopeAclAllows(ctx.scopeAcl, entry.syncGroups)));
      const initialError = denied ? "forbidden: caller does not have access to scope" :
        hasPrivateMetadata(mut) ? "forbidden: private metadata" : sourceError(ctx, mut.op);
      if (initialError) {
        for (const cid of allEventIds) {
          rejected.push({
            clientEventId: cid,
            reason: initialError,
          });
        }
        continue;
      }

      // Idempotency check for client retries: do not re-apply, but acknowledge
      // the already-committed IDs so clients whose original delta was dropped
      // (or who rebootstrapped from R2) can drain their pending queue cleanly.
      if (allEventIds.some((cid) => pendingIds.has(cid))) await flush();
      const seenBefore = view.hasClientEventIds(allEventIds);
      if (typeof seenBefore === "boolean" ? seenBefore : await seenBefore) {
        for (const cid of allEventIds) ackedClientEventIds.push(cid);
        continue;
      }

      if (idx >= ctx.maxMutationsPerBatch) {
        for (const cid of allEventIds) {
          rejected.push({
            clientEventId: cid,
            reason: `batch limit exceeded (max ${ctx.maxMutationsPerBatch})`,
          });
        }
        continue;
      }

      // Stream previews already consumed a token for each original patch.
      if ((!stream || stream.preview) && ctx.rateLimitPerSec > 0 && !ctx.consumeRateToken(entry.userId)) {
        for (const cid of allEventIds) {
          rejected.push({
            clientEventId: cid,
            reason: "rate limit exceeded",
          });
        }
        ctx.onMetric?.({
          type: "reject",
          workspaceId: ctx.workspaceId,
          partitionId: ctx.partitionId,
          durationMs: 0,
          count: allEventIds.length,
          reason: "rate_limit",
        });
        continue;
      }

      const estBytes = estimateOpBytes(mut.op);
      if (estBytes > ctx.maxMutationBytes) {
        for (const cid of allEventIds) {
          rejected.push({
            clientEventId: cid,
            reason: `mutation payload too large (${estBytes} > ${ctx.maxMutationBytes} bytes)`,
          });
        }
        ctx.onMetric?.({
          type: "reject",
          workspaceId: ctx.workspaceId,
          partitionId: ctx.partitionId,
          durationMs: 0,
          count: allEventIds.length,
          bytes: estBytes,
          reason: "payload_too_large",
        });
        continue;
      }

      let opToApply = mut.op;
      if (clientVer !== undefined && clientVer < ctx.schemaVersion) {
        if (!ctx.migrations.canMigrate(clientVer, ctx.schemaVersion)) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: `no migration path from client schema v${clientVer} to v${ctx.schemaVersion}`,
            });
          }
          continue;
        }
        const upgraded = ctx.migrations.migrateMutationOp(
          opToApply,
          clientVer,
          ctx.schemaVersion,
        );
        if (!upgraded) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: `mutation dropped by schema migration v${clientVer}->v${ctx.schemaVersion}`,
            });
          }
          continue;
        }
        opToApply = upgraded;
      }
      const migrationError = sourceError(ctx, opToApply);
      if (migrationError) {
        for (const clientEventId of allEventIds) rejected.push({ clientEventId, reason: migrationError });
        continue;
      }
      if (touches(mutationOpRowKeys(opToApply))) await flush();
      // Read-through views load the rows this op touches before they are read.
      if (view.prefetchRows) {
        const loading = view.prefetchRows(mutationOpRowKeys(opToApply));
        if (loading) await loading;
      }
      const original = opToApply;
      const prevRawRow = view.getRawRow(original.model, original.id);
      // The live row (`getRow`'s), from the one read.
      const currentRow = prevRawRow && !isRowDeleted(prevRawRow) ? prevRawRow : null;
      if (stream?.streamId !== undefined && stream.fields.some(field => {
        const fence = prevRawRow?.fieldStreamFence?.[field];
        return fence?.state !== "open" || fence.streamId !== stream.streamId;
      })) {
        for (const clientEventId of allEventIds) rejected.push({ clientEventId, reason: "superseded stream" });
        continue;
      }

      // Default authorization check #1: if the existing row has syncGroups, user must intersect them.
      if (
        rowAuth && currentRow &&
        currentRow.syncGroups.length > 0 &&
        !currentRow.syncGroups.some((g) => allowedGroups.has(g))
      ) {
        for (const cid of allEventIds) {
          rejected.push({
            clientEventId: cid,
            reason: "forbidden: user lacks sync group access to target row",
          });
        }
        continue;
      }

      // Default authorization check #2: user cannot create rows in, or move rows into,
      // syncGroups they do not belong to (unless explicitly rewritten by a beforeWrite hook).
      const requestedTargetGroups = extractOpSyncGroups(opToApply);
      if (
        rowAuth && requestedTargetGroups.length > 0 &&
        !requestedTargetGroups.every((g) => allowedGroups.has(g))
      ) {
        for (const cid of allEventIds) {
          rejected.push({
            clientEventId: cid,
            reason: "forbidden: user lacks sync group access to target sync groups",
          });
        }
        continue;
      }

      // Default authorization check #3: enforce the model's `allowedSyncGroupPrefixes` when declared.
      const allowedPrefixes = ctx.schema.models[opToApply.model]?.allowedSyncGroupPrefixes;
      if (
        rowAuth && allowedPrefixes &&
        allowedPrefixes.length > 0 &&
        requestedTargetGroups.length > 0 &&
        !requestedTargetGroups.every((g) => allowedPrefixes.some((p) => g.startsWith(p)))
      ) {
        for (const cid of allEventIds) {
          rejected.push({
            clientEventId: cid,
            reason: `forbidden: target sync groups must match allowed prefixes (${allowedPrefixes.join(", ")})`,
          });
        }
        continue;
      }

      if (!ctx.trusted && !ctx.allowQueryOnlyWrites && (ctx.beforeWrite || policy)) {
        await flush();
        const checked: MutationOp[] = [];
        try {
          for (let op of original.op === "batch" ? original.ops : [original]) {
            const currentRow = view.getRow(op.model, op.id);
            for (const hook of [ctx.beforeWrite, policy]) {
              if (!hook) continue;
              const verdict = await hook({ workspaceId: ctx.workspaceId, userId: entry.userId,
                userSyncGroups: allowedGroups, op, currentRow });
              if (!verdict.ok) throw new Error(verdict.reason);
              if (verdict.op) {
                const next = verdict.op;
                if (next.model !== op.model || next.id !== op.id || next.op !== op.op) throw new Error("invalid hook target");
                op = next;
              }
            }
            checked.push(op);
          }
          opToApply = original.op === "batch" ? { ...original, ops: checked } : checked[0]!;
        } catch (err) {
          for (const clientEventId of allEventIds) rejected.push({ clientEventId, reason: err instanceof Error ? err.message : String(err) });
          continue;
        }
      }

      // Bug 5 fix: expand semantic Command ops authoritatively on the Sequencer so
      // WAL and broadcast deltas carry deterministic primitive ops (clients with
      // partial/filtered state never re-run commands against incomplete views).
      const server = opToApply.op === "command" ? ctx.serverCommands?.get(opToApply.name) : undefined;
      let expansion: Expansion | undefined;
      const stageExpansion = async (domainSeq: number) => {
        if (!expansion?.outbox && !expansion?.abortLanes) return true;
        try {
          if (!ctx.stage) throw new Error("outbox unavailable");
          await ctx.stage.emit(expansion.outbox ?? [], expansion.abortLanes ?? [], domainSeq);
          return true;
        } catch (err) {
          for (const clientEventId of allEventIds) rejected.push({ clientEventId, reason: (err as Error).message });
          return false;
        }
      };
      if (opToApply.op === "command") {
        await flush();
        const def = ctx.commands.get(opToApply.name);
        if ((server ?? def)?.model !== opToApply.model || (!server && def?.serverOnly)) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: `unknown command '${opToApply.name}'`,
            });
          }
          continue;
        }
        let expanded: MutationOp[];
        let readFailure: unknown;
        try {
          const input = { model: opToApply.model, id: opToApply.id, current: currentRow, payload: opToApply.payload };
          if (server?.internalOnly && !ctx.trusted) throw new Error("forbidden: internalOnly");
          if (server && ctx.partitionId && !scoped && !ctx.resolvePartition) throw new Error("partitioned server commands require resolvePartition");
          const result = server ? await server.execute({ ...input, workspaceId: ctx.workspaceId,
            partitionId: ctx.partitionId, scopeKey: ctx.scopeKey, scopeId: ctx.scopeKey && parseScopeKey(ctx.scopeKey).id,
            nowMs: Date.now(), userId: entry.userId, userSyncGroups: allowedGroups, trusted: !!ctx.trusted,
            getRow: async (model, id) => {
              try {
                await view.prefetchRows?.([{ model, id }]);
                return view.getRow(model, id);
              } catch (err) {
                readFailure = err;
                throw err;
              }
            },
            reject(reason) { throw new Error(reason); },
          }) : def!.apply(input);
          expansion = Array.isArray(result) ? { mutations: result } : result;
          expanded = expansion.mutations;
          if (readFailure) throw readFailure;
          if (!Array.isArray(expanded) || expanded.some(op => !op || op.op === "batch" || op.op === "command")) {
            throw new Error("expected primitive command operations");
          }
        } catch (err) {
          if (readFailure) throw readFailure;
          const msg = err instanceof Error ? err.message : String(err);
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: server ? msg : `command '${opToApply.name}' failed: ${msg}`,
            });
          }
          continue;
        }
        if (expanded.length === 0) {
          if (server && (expansion.outbox?.length || (ctx.trusted && ctx.terminal))) {
            await stageExpansion(view.headSeq());
            continue;
          }
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: `command '${opToApply.name}' produced no operations`,
            });
          }
          continue;
        }
        const cmdGroups = opToApply.syncGroups;
        if (expanded.length === 1) {
          const single = expanded[0]!;
          opToApply =
            !server && single.model === opToApply.model && single.id === opToApply.id && cmdGroups?.length && extractOpSyncGroups(single).length === 0
              ? withOpSyncGroups(single, cmdGroups)
              : single;
        } else {
          opToApply = {
            op: "batch",
            model: opToApply.model,
            id: opToApply.id,
            ops: expanded,
          };
        }
      }

      const error = sourceError(ctx, opToApply);
      if (error) {
        for (const clientEventId of allEventIds) rejected.push({ clientEventId, reason: error });
        continue;
      }
      if (scoped) opToApply = stampScopeOp(opToApply, ctx.scopeAcl!.public ? [] : [...ctx.scopeAcl!.syncGroups]);
      // An empty put preserves the old groups. A public projection needs an
      // explicit group assignment even when updating a previously private doc.
      if (ctx.allowQueryOnlyWrites && opToApply.op === "put" && !opToApply.syncGroups.length && prevRawRow?.syncGroups.length) {
        const { model, id } = opToApply;
        opToApply = { op: "batch", model, id, ops: [opToApply, { op: "patch", model, id, fields: {}, syncGroups: [] }] };
      }

      // A hook or a command may have redirected the op to rows not loaded yet.
      if (touches(mutationOpRowKeys(opToApply))) await flush();
      if (view.prefetchRows) {
        const loading = view.prefetchRows(mutationOpRowKeys(opToApply));
        if (loading) await loading;
      }
      let invalid: string | undefined;
      const deleted = new Map<string, boolean>();
      for (const op of opToApply.op === "batch" ? opToApply.ops : [opToApply]) {
        const row = op.model === original.model && op.id === original.id ? prevRawRow : view.getRawRow(op.model, op.id);
        const key = JSON.stringify([op.model, op.id]);
        const prefixes = ctx.schema.models[op.model]?.allowedSyncGroupPrefixes;
        if (server && !Object.hasOwn(ctx.schema.models, op.model)) invalid = "unknown command target model";
        if (ctx.resolvePartition && ctx.resolvePartition(op, entry.syncGroups) !== ctx.partitionId) invalid = "cross-partition write";
        if (!scoped && prefixes?.length && op.syncGroups?.some(g => !prefixes.some(p => g.startsWith(p)))) invalid = "forbidden: invalid group prefix";
        if (rowAuth && !server && ((row?.syncGroups.length && !row.syncGroups.some(g => allowedGroups.has(g))) ||
          op.syncGroups?.some(g => !allowedGroups.has(g)))) invalid = "forbidden: unauthorized inner row";
        if (op.op === "delete" || op.op === "put") deleted.set(key, op.op === "delete");
        else if (!(ctx.trusted && stream) && (deleted.get(key) ?? (row && isRowDeleted(row)))) invalid = "conflict: cannot patch or update a deleted row";
        if (invalid) break;
      }
      if (invalid) {
        for (const clientEventId of allEventIds) rejected.push({ clientEventId, reason: invalid });
        continue;
      }
      const seq = view.headSeq() + 1 + pending.length;
      if (expansion && !await stageExpansion(seq)) continue;
      if (scoped && stream?.preview) {
        if (opToApply.op !== "patch" || opToApply.id !== mut.op.id || opToApply.model !== mut.op.model) {
          for (const clientEventId of allEventIds) rejected.push({ clientEventId, reason: "invalid stream target" });
          continue;
        }
        stream.preview(stream.streamId ?? seq, opToApply.fields);
        if (stream.streamId !== undefined) continue;
        // Only the opening fence is durable here. Client IDs settle with the final value.
        allEventIds = [crypto.randomUUID()];
        opToApply = { ...opToApply, fields: {} };
      }
      const ev: CommittedEvent = {
        seq,
        clientEventId: allEventIds[0]!,
        op: opToApply,
        ...(ctx.partitionId ? { partitionId: ctx.partitionId } : {}),
        ...(!stream?.preview && mut.coalescedClientEventIds?.length
          ? { coalescedClientEventIds: [...allEventIds] }
          : {}),
      };

      if (scoped && stream) {
        ev.fieldStreamFence = Object.fromEntries(stream.fields.map(field => [field,
          { streamId: stream.streamId ?? seq, state: stream.streamId === undefined ? "open" : "closed" },
        ]));
      }
      const rows: PendingEvent["rows"] = new Map();
      for (const op of opToApply.op === "batch" ? opToApply.ops : [opToApply]) {
        const { model, id } = op;
        const k = JSON.stringify([model, id]);
        const existing = rows.get(k);
        if (existing) existing.primitives.push(op);
        else {
          const prev = model === original.model && id === original.id ? prevRawRow : view.getRawRow(model, id);
          rows.set(k, { model, id, prev, primitives: [op] });
        }
      }
      if (scoped && ctx.streams) {
        for (const { model, id, primitives } of rows.values()) {
          const fences: NonNullable<RowState["fieldStreamFence"]> = Object.create(null);
          for (const op of primitives) {
            if (op.op !== "patch" && op.op !== "put") continue;
            for (const [field, value] of Object.entries(op.fields)) {
              const streamId = ctx.streams[encodeTuple([model, id, field])];
              if (ctx.terminal && streamId !== undefined) {
                const active = view.getRawRow(model, id)?.fieldStreamFence?.[field];
                if (active?.state === "open" && active.streamId === streamId) fences[field] = { streamId, state: "closed" };
              }
              else if (!ctx.terminal && !server && op.op === "patch" && typeof value === "string") {
                fences[field] = { streamId: seq, state: "open" };
              }
            }
          }
          if (!Object.keys(fences).length) continue;
          if (opToApply.op === "batch") (ev.rowStreamFences ??= []).push([{ model, id }, fences]);
          else ev.fieldStreamFence = fences;
        }
      }
      pending.push({ ev, allEventIds, rows });
      for (const k of mutationOpRowKeys(opToApply)) pendingKeys.add(`${k.model}\x1f${k.id}`);
      for (const cid of allEventIds) pendingIds.add(cid);
      // A batch reads other rows once applied; without `applyEvents` nothing waits.
      if (opToApply.op === "batch" || !view.applyEvents) await flush();
    }
  }

  await flush();
  return { events: committed, rejected, ackedClientEventIds, subHashesBySeq, evictionsBySeq };
}

/** An event `planCommit` planned, with what it read before applying it. */
interface PendingEvent {
  ev: CommittedEvent;
  allEventIds: string[];
  rows: Map<string, RowKey & { prev: RowState | null; primitives: MutationOp[] }>;
}

/**
 * The subscription hashes of an event (fan-out filtering, RFC 0004 section 8.9): the model's
 * (`modelSubscriptionHash`, which a client holding the whole model subscribes with), the row's
 * id, and each indexed value of the row after the event and before it (`prev`): a row leaving a
 * slice reaches the clients holding that slice.
 */
export function computeRowSubHashes(
  schema: SchemaDescriptor,
  model: string,
  id: string,
  row: RowState | null,
  prev: RowState | null = null,
): number[] {
  const hashes = new Set([modelSubscriptionHash(model), subscriptionHash(model, "id", id)]);
  const m = schema.models[model];
  if (!m) return [...hashes];
  for (const r of [row, prev]) {
    if (!r) continue;
    for (const f of m.fields) {
      if (!f.indexed) continue;
      const entry = r.fields[f.name];
      if (entry && entry.kind === "scalar" && entry.value !== null && entry.value !== undefined) {
        hashes.add(subscriptionHash(model, f.name, String(entry.value)));
      }
    }
  }
  return [...hashes];
}

export function buildFullRowSyncOp(
  model: string,
  id: string,
  row: RowState,
  syncGroups: string[],
  scalarKind: "put" | "patch",
): MutationOp | null {
  const scalarFields: Record<string, ScalarValue> = {};
  const crdtOps: MutationOp[] = [];
  for (const [name, fv] of Object.entries(row.fields)) {
    if (fv.kind === "scalar") {
      scalarFields[name] = fv.value;
    } else if (fv.kind === "crdt") {
      const updates = fv.value.updates;
      const checkpoint = fv.value.checkpoint;
      if (checkpoint && checkpoint.byteLength > 0) {
        crdtOps.push({
          op: "crdtUpdate",
          model,
          id,
          field: name,
          update: new Uint8Array(checkpoint),
          ...(syncGroups.length > 0 ? { syncGroups: [...syncGroups] } : {}),
        });
      }
      for (const u of updates) {
        crdtOps.push({
          op: "crdtUpdate",
          model,
          id,
          field: name,
          update: new Uint8Array(u.bytes),
          ...(syncGroups.length > 0 ? { syncGroups: [...syncGroups] } : {}),
        });
      }
    }
  }
  const scalarOp: MutationOp =
    scalarKind === "put"
      ? {
          op: "put",
          model,
          id,
          fields: scalarFields,
          syncGroups: [...syncGroups],
        }
      : {
          op: "patch",
          model,
          id,
          fields: scalarFields,
          ...(syncGroups.length > 0 ? { syncGroups: [...syncGroups] } : {}),
        };
  if (crdtOps.length === 0) return scalarOp;
  return {
    op: "batch",
    model,
    id,
    ops: [scalarOp, ...crdtOps],
    ...(syncGroups.length > 0 ? { syncGroups: [...syncGroups] } : {}),
  };
}

export function extractOpSyncGroups(op: MutationOp): string[] {
  if ("syncGroups" in op && Array.isArray(op.syncGroups)) {
    return op.syncGroups;
  }
  return [];
}

export function withOpSyncGroups(op: MutationOp, groups: string[]): MutationOp {
  return { ...op, syncGroups: [...groups] };
}

export function estimateOpBytes(op: MutationOp): number {
  if (op.op === "crdtUpdate") return op.update.byteLength + 128;
  if (op.op === "crdtCheckpoint") return op.checkpoint.byteLength + 128;
  if (op.op === "batch") return op.ops.reduce((acc, inner) => acc + estimateOpBytes(inner), 64);
  return JSON.stringify(op).length;
}
