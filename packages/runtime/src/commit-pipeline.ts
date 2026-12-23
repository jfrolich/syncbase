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
  type PartitionResolver,
  type PendingMutation,
  type RejectedEvent,
  type RowKey,
  type RowState,
  type ScalarValue,
  type SchemaDescriptor,
  isPartitioned,
  isRowDeleted,
  modelSubscriptionHash,
  parseScopeKey,
  partitionAccessError,
  encodeCompositeIndexKey,
  subscriptionHash,
  validSyncGroups,
  writeError,
} from "@syncbase/client";
import { isSystemModel } from "./row-source.ts";
import { createPolicyBeforeWriteHook, type ModelWritePolicy } from "./auth.ts";
import type { CommandReceipt } from "./host-adapters.ts";
import { fingerprint, type OutboxEmit, type OutboxStage, type OutboxWalOp } from "./outbox.ts";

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
  /** Whether `id` committed before the source kept receipts, when its dedup entry is its only proof. */
  committedBeforeReceipts?(id: string): boolean | Promise<boolean>;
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
  return acl.public === true || (validSyncGroups(acl.syncGroups) && groups.some(g => acl.syncGroups.includes(g)));
}

export function stampScopeOp(op: MutationOp, syncGroups: string[]): MutationOp {
  return op.op === "batch"
    ? { ...op, syncGroups, ops: op.ops.map(inner => stampScopeOp(inner, syncGroups)) }
    : { ...op, syncGroups };
}

function hasPrivateMetadata(value: object) {
  return "fence" in value || "ack" in value || "acks" in value ||
    "outboxAck" in value || "leaseToken" in value;
}

/** Why `op` is malformed, whatever the schema: a client's write comes in its own schema version. */
function shapeError(op: MutationOp, inner = false): string | undefined {
  if (!op || typeof op.id !== "string" || typeof op.model !== "string" ||
      !["put", "patch", "delete", "crdtUpdate", "crdtCheckpoint", "batch", "command"].includes(op.op)) return "invalid mutation";
  if (hasPrivateMetadata(op)) return "forbidden: private metadata";
  if ((op.op === "put" || op.op === "patch") && (!op.fields || typeof op.fields !== "object" || Array.isArray(op.fields))) return "invalid fields";
  if ((op.op === "put" || op.syncGroups !== undefined) && !validSyncGroups(op.syncGroups)) return "invalid sync groups";
  if (op.op === "batch" && (!Array.isArray(op.ops) || !op.ops.length)) return "invalid batch";
  if ((op.op === "crdtUpdate" || op.op === "crdtCheckpoint") && typeof op.field !== "string") return "invalid CRDT field";
  if (op.op === "crdtUpdate" && !(op.update instanceof Uint8Array)) return "invalid CRDT update";
  if (op.op === "crdtCheckpoint" && (!(op.checkpoint instanceof Uint8Array) || !Number.isSafeInteger(op.coveredSeq) || op.coveredSeq < 0)) return "invalid CRDT checkpoint";
  if (isSystemModel(op.model)) return "forbidden: reserved system model";
  if (inner && (op.op === "batch" || op.op === "command")) return "expected primitive batch operation";
  if (op.op === "batch") return firstError(op.ops, child => shapeError(child, true));
}

/** Why this source does not take `op`, which is in the source's own schema version. */
function sourceError(ctx: CommitPipelineContext, op: MutationOp): string | undefined {
  const shape = shapeError(op);
  if (shape) return shape;
  const model = ctx.schema.models[op.model];
  const invalid = writeError(model, op);
  if (invalid) return invalid;
  if (model?.syncMode === "query-only" && !ctx.allowQueryOnlyWrites) return "forbidden: query-only model";
  if (ctx.authMode === "scope") {
    const { kind, id } = parseScopeKey(ctx.scopeKey!);
    if (model?.scope?.kind !== kind) return "forbidden: model outside scope";
    const fk = model.scope.foreignKey;
    if (op.op === "put" && op.fields[fk] !== id) return "scope foreign key mismatch";
    if (op.op === "patch" && fk in op.fields && op.fields[fk] !== id) return "scope foreign key is immutable";
  } else if (model?.scope) return "forbidden: scoped model must be written to its scope room";
  if (op.op === "batch") return firstError(op.ops, child => sourceError(ctx, child));
}

function firstError(ops: MutationOp[], check: (op: MutationOp) => string | undefined): string | undefined {
  for (const op of ops) {
    const error = check(op);
    if (error) return error;
  }
}

/**
 * `op` with a batch's groups on the operations that assign them, so every check reads what is
 * stored. The rows they go to are the engine's (`expand_into`): the batch's own row, or, when it
 * does not write that one, each row it gives no groups of its own.
 */
function withRowGroups(op: MutationOp): MutationOp {
  if (op.op !== "batch" || !op.syncGroups) return op;
  const { syncGroups, ...batch } = op;
  const last = new Map<string, { at: number; own: boolean }>();
  op.ops.forEach((inner, at) => {
    const key = JSON.stringify([inner.model, inner.id]);
    last.set(key, { at, own: last.get(key)?.own || !!inner.syncGroups?.length });
  });
  const primary = last.get(JSON.stringify([op.model, op.id]));
  const ops = [...op.ops];
  for (const { at } of primary ? [primary] : [...last.values()].filter(row => !row.own)) {
    const inner = ops[at]!;
    // The engine keeps a row's groups on a put without any, and reads none of a checkpoint.
    if ((inner.op === "put" && !syncGroups.length) || inner.op === "crdtCheckpoint") ops.push({ op: "patch", model: inner.model, id: inner.id, fields: {}, syncGroups });
    else ops[at] = { ...inner, syncGroups };
  }
  return { ...batch, ops };
}

/** The partition is on the event (`partitionId`), never in the log's ops. */
function withoutPartition(op: MutationOp): MutationOp {
  if (op.op === "batch" && op.ops.some(inner => "partition" in inner)) op = { ...op, ops: op.ops.map(withoutPartition) };
  if (!("partition" in op)) return op;
  const { partition: _, ...rest } = op;
  return rest;
}

type RoutedRow = Pick<RowState, "fields" | "syncGroups">;

/** `row` after `op`, with what a resolver reads of it. */
function routedRow(op: MutationOp, row: RoutedRow | null, pid = ""): RoutedRow {
  let groups = op.syncGroups;
  // Rows keep their groups sorted, so a caller cannot know the order they were created with:
  // a row stays where it is while its partition's group is still one of them.
  if (row && groups?.includes(pid)) groups = [pid, ...groups.filter(g => g !== pid)];
  return {
    fields: op.op === "put" || op.op === "patch"
      ? { ...row?.fields, ...Object.fromEntries(Object.entries(op.fields).map(([k, value]) => [k, { kind: "scalar" as const, value, seq: 0 }])) }
      : row?.fields ?? {},
    syncGroups: groups?.length && !(row && groups.length === row.syncGroups.length && groups.every(g => row.syncGroups.includes(g)))
      ? groups : row?.syncGroups ?? [],
  };
}

/** Why `op` may not write `row` in partition `pid`. `row` is the live row; `held` counts a deleted one. */
function partitionError(resolver: PartitionResolver, pid: string | undefined, groups: readonly string[],
  op: MutationOp, row: RoutedRow | null, next: RoutedRow | null, held: boolean): string | undefined {
  if (!row && op.op !== "put") return held ? undefined : `row_not_in_partition: '${pid}' has no ${op.model} '${op.id}'`;
  const owner = (r: RoutedRow) => {
    const put: MutationOp = { op: "put", model: op.model, id: op.id, syncGroups: r.syncGroups, fields: Object.fromEntries(
      Object.entries(r.fields).flatMap(([k, f]) => f.kind === "scalar" ? [[k, f.value]] : [])) };
    try {
      const own = resolver.resolveOp(put, groups);
      // Without groups of its own, a row may live in any partition the caller named.
      return own === pid || pid === undefined ? own : resolver.resolveOp(put, [pid]);
    } catch {
      return undefined;
    }
  };
  const target = owner(next!);
  if (target === pid) return;
  if (!row) return `cross-partition write: the data of ${op.model} '${op.id}' ${target === undefined ? "gives no partition" : `belongs in '${target}', not '${pid}'`}`;
  // A row with several groups is stored without their order, so its data alone can point elsewhere.
  if (next!.syncGroups !== row.syncGroups || target !== owner(row)) return "immutable_partition_key";
}

export interface CommitPipelineContext {
  stage?: OutboxStage;
  terminal?: boolean;
  serverCommands?: ReadonlyMap<string, ServerCommandDefinition<any>>;
  policies?: Record<string, ModelWritePolicy>;
  trusted?: boolean;
  /** How the workspace is split, to check that each write belongs in this partition. */
  partitions?: PartitionResolver;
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
          // An app upgrade can rewrite a saved command, so only one version's requests compare.
          if (receipt.fingerprint !== hash && receipt.clientSchemaVersion === entry.clientSchemaVersion) plan.rejected.push({ clientEventId: id, reason: "receipt_conflict" });
          else plan.ackedClientEventIds.push(id);
          continue;
        }
        if (await ctx.view.committedBeforeReceipts?.(id)) {
          plan.ackedClientEventIds.push(id);
          continue;
        }
      }
      // The event carries the command's ID, so its sender drops the preview as the result shows.
      // An ID already committed (another caller's, or this one's whose receipt was pruned) must not stop the command.
      if (hash) mutations[0] = { ...mut, clientEventId: await ctx.view.hasClientEventIds([id]) ? crypto.randomUUID() : id, coalescedClientEventIds: undefined };
      const part = await planCommit({ ...ctx, maxMutationsPerBatch }, [{ ...entry, mutations }]);
      if (hash) {
        const failure = part.rejected[0];
        if (failure) failure.clientEventId = id;
        else {
          plan.ackedClientEventIds.push(id);
          staged.set(key, { key, fingerprint: hash, commitPosition: position, domainSeq: ctx.view.headSeq(), createdAt: Date.now(),
            clientSchemaVersion: entry.clientSchemaVersion });
        }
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
    const invalidGroups = !validSyncGroups(entry.syncGroups) ||
      (scoped && ctx.scopeAcl && !ctx.scopeAcl.public && !validSyncGroups(ctx.scopeAcl.syncGroups));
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
      const allEventIds = mut.coalescedClientEventIds?.length
        ? Array.from(new Set([mut.clientEventId, ...mut.coalescedClientEventIds]))
        : [mut.clientEventId];

      // `__sb_*` models are engine-internal (e.g. `__sb_dedup`): no client may write them.
      const denied = scoped && (!ctx.scopeAcl || (!ctx.trusted && !scopeAclAllows(ctx.scopeAcl, entry.syncGroups)));
      const initialError = invalidGroups ? "invalid sync groups" : denied ? "forbidden: caller does not have access to scope" :
        hasPrivateMetadata(mut) ? "forbidden: private metadata" : shapeError(mut.op);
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

      if (ctx.rateLimitPerSec > 0 && !ctx.consumeRateToken(entry.userId)) {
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
      // The primitives of a batch or a command go where the write itself does. Trusted code
      // picked the partition when it called this sequencer.
      const named = mut.op.partition ?? (ctx.trusted ? ctx.partitionId : undefined);
      const routeError = (op: MutationOp) => {
        if (op.partition !== undefined && (!ctx.partitions || scoped)) return "partition_not_supported: this source takes no partition";
        if ((op.partition ?? named ?? ctx.partitionId) !== ctx.partitionId) return "cross-partition write";
        if (!ctx.partitions || scoped) return;
        const fixed = !isPartitioned(ctx.partitions, op.model);
        if (fixed && ctx.partitions.resolveOp(op, entry.syncGroups) !== ctx.partitionId) return "cross-partition write";
        if (rowAuth) return partitionAccessError(ctx.partitions, op.model, fixed ? ctx.partitionId : named, entry.syncGroups);
      };
      const migrationError = sourceError(ctx, opToApply) ?? routeError(opToApply);
      if (migrationError) {
        for (const clientEventId of allEventIds) rejected.push({ clientEventId, reason: migrationError });
        continue;
      }
      // A scope stamps its own groups below.
      if (!scoped) opToApply = withRowGroups(opToApply);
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
      // syncGroups they do not belong to. The final check below holds batches, `beforeWrite` and
      // shared commands to the same rule; only a server command or a trusted write may assign others.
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
          if (server && ctx.partitionId && !scoped && !ctx.partitions) throw new Error("partitioned server commands require `partitions`");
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
      const routed = new Map<string, RoutedRow | null>();
      for (const op of opToApply.op === "batch" ? opToApply.ops : [opToApply]) {
        const row = op.model === original.model && op.id === original.id ? prevRawRow : view.getRawRow(op.model, op.id);
        const key = JSON.stringify([op.model, op.id]);
        const prefixes = ctx.schema.models[op.model]?.allowedSyncGroupPrefixes;
        if (server && !Object.hasOwn(ctx.schema.models, op.model)) invalid = "unknown command target model";
        invalid ??= routeError(op);
        if (!invalid && ctx.partitions && !scoped && !ctx.allowQueryOnlyWrites && isPartitioned(ctx.partitions, op.model)) {
          const live = routed.has(key) ? routed.get(key)! : row && !isRowDeleted(row) ? row : null;
          const next = op.op === "delete" ? live : routedRow(op, live, ctx.partitionId);
          invalid = partitionError(ctx.partitions, ctx.partitionId, entry.syncGroups, op, live, next, !!row || routed.has(key));
          routed.set(key, op.op === "delete" ? null : next);
        }
        if (!scoped && prefixes?.length && op.syncGroups?.some(g => !prefixes.some(p => g.startsWith(p)))) invalid = "forbidden: invalid group prefix";
        if (rowAuth && !server) {
          const foreign = op.syncGroups?.find(g => !allowedGroups.has(g));
          if (row?.syncGroups.length && !row.syncGroups.some(g => allowedGroups.has(g))) invalid = "forbidden: unauthorized inner row";
          else if (foreign !== undefined) invalid = `forbidden: cannot assign sync group '${foreign}': the caller is not in it (use a server command)`;
        }
        if (op.op === "delete" || op.op === "put") deleted.set(key, op.op === "delete");
        else if ((deleted.get(key) ?? (row && isRowDeleted(row)))) invalid = "conflict: cannot patch or update a deleted row";
        if (invalid) break;
      }
      if (invalid) {
        for (const clientEventId of allEventIds) rejected.push({ clientEventId, reason: invalid });
        continue;
      }
      opToApply = withoutPartition(opToApply);
      const seq = view.headSeq() + 1 + pending.length;
      if (expansion && !await stageExpansion(seq)) continue;
      const ev: CommittedEvent = {
        seq,
        clientEventId: allEventIds[0]!,
        op: opToApply,
        ...(ctx.partitionId ? { partitionId: ctx.partitionId } : {}),
        ...(mut.coalescedClientEventIds?.length
          ? { coalescedClientEventIds: [...allEventIds] }
          : {}),
      };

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
 * id, and the key of each index (an indexed field, or a declared index over one or more fields)
 * of the row after the event and before it (`prev`): a row leaving a slice reaches the clients
 * holding that slice.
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
    const add = (name: string, fields: readonly string[]) => {
      const key: string[] = [];
      for (const f of fields) {
        const entry = r.fields[f];
        if (entry?.kind !== "scalar" || entry.value === null || entry.value === undefined) return;
        key.push(String(entry.value));
      }
      hashes.add(subscriptionHash(model, name, encodeCompositeIndexKey(key)));
    };
    for (const f of m.fields) if (f.indexed) add(f.name, [f.name]);
    for (const i of m.indexes ?? []) if (i.fields.length) add(i.name, i.fields);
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
