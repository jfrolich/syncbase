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

function sourceError(ctx: CommitPipelineContext, op: MutationOp, inner = false): string | undefined {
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
  const rowAuth = !scoped && !ctx.allowQueryOnlyWrites;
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
  // After the event is applied: effective sync groups, group transitions, record, hashes.
  const finishEvent = ({ ev, allEventIds, prevRawRow, currentRow }: PendingEvent) => {
    let opToApply = ev.op;
    const seq = ev.seq;
    if (scoped) {
      ev.syncGroups = [...(ev.op.syncGroups ?? [])];
      view.recordCommitted(ev, allEventIds);
      committed.push(ev);
      subHashesBySeq[seq] = [];
      return;
    }

    // An expanded command's ops on other rows carry those rows' groups after the event, so the
    // fan-out and the catch-up send each connection the ops on rows it may see and no others
    // (RFC 0004 section 10.9; `eventForGroups`). The rows' groups do not change by it.
    if (opToApply.op === "batch") {
      const primary = opToApply;
      let stamped = false;
      const ops = primary.ops.map((o) => {
        if ((o.model === primary.model && o.id === primary.id) || extractOpSyncGroups(o).length > 0) return o;
        const groups = view.getRawRow(o.model, o.id)?.syncGroups ?? [];
        if (groups.length === 0) return o;
        stamped = true;
        return withOpSyncGroups(o, groups);
      });
      if (stamped) {
        opToApply = { ...primary, ops };
        ev.op = opToApply;
      }
    }

    // Attach the row's effective syncGroups onto the committed event so Fan-out and
    // /sync/delta never leak Patch/Delete/CrdtUpdate ops that omitted syncGroups.
    const updatedRaw = view.getRawRow(opToApply.model, opToApply.id);
    const effectiveGroups =
      updatedRaw && (updatedRaw.syncGroups.length > 0 || !isRowDeleted(updatedRaw))
        ? [...updatedRaw.syncGroups]
        : prevRawRow && prevRawRow.syncGroups.length > 0
          ? [...prevRawRow.syncGroups]
          : extractOpSyncGroups(opToApply);
    if (effectiveGroups.length > 0) {
      ev.syncGroups = effectiveGroups;
    }

    // Detect row sync-group transitions:
    // (1) Removal: record removedSyncGroups so Fan-out and /sync/delta evict stale copies.
    // (2) Addition: when an existing row becomes visible to new syncGroups, materialize
    //     its full live scalar + CRDT state on ev.op so newly-authorized online clients
    //     receive prior fields (like CRDT counters/docs) instead of a partial delta.
    const prevGroups = prevRawRow?.syncGroups ?? [];
    if (prevGroups.length > 0 || (currentRow && effectiveGroups.length > 0)) {
      const nextGroupSet = new Set(effectiveGroups);
      const removedFromGroups = prevGroups.filter((g) => !nextGroupSet.has(g));
      if (removedFromGroups.length > 0 || !prevGroups.length) {
        ev.removedSyncGroups = removedFromGroups;
        evictionsBySeq[seq] = [
          {
            key: { model: opToApply.model, id: opToApply.id },
            removedFromGroups,
            keptGroups: effectiveGroups,
          },
        ];
      }
    }
    if (
      prevRawRow &&
      updatedRaw &&
      !isRowDeleted(updatedRaw) &&
      (isRowDeleted(prevRawRow) ||
        (prevGroups.length > 0 &&
          (effectiveGroups.length === 0 ||
            effectiveGroups.some((g) => !prevGroups.includes(g)))))
    ) {
      const materialized = buildFullRowSyncOp(
        opToApply.model,
        opToApply.id,
        updatedRaw,
        effectiveGroups,
        // A put: a replica that never held the row keeps a patch of it incomplete and hidden
        // (RFC 0004 section 10.9), so a row a command or patch moved into its groups never showed.
        "put",
      );
      if (materialized) {
        // A command's ops on other rows stay in the event next to the row's full state
        // (they were dropped from the event and the log when the command moved its own row).
        const own = opToApply;
        const others = own.op === "batch" ? own.ops.filter((o) => !(o.model === own.model && o.id === own.id)) : [];
        // A put with no groups preserves the old groups on replicas that already held the row.
        if (prevGroups.length && !effectiveGroups.length) {
          others.push({ op: "patch", model: own.model, id: own.id, fields: {}, syncGroups: [] });
        }
        opToApply =
          others.length === 0
            ? materialized
            : {
                op: "batch",
                model: own.model,
                id: own.id,
                ops: [...(materialized.op === "batch" ? materialized.ops : [materialized]), ...others],
                ...(effectiveGroups.length > 0 ? { syncGroups: [...effectiveGroups] } : {}),
              };
        ev.op = opToApply;
      }
    }

    // The view advances its head, WAL, dedup map and dirty keys in one synchronous step.
    view.recordCommitted(ev, allEventIds);
    committed.push(ev);

    // Compute FNV-1a subscription hashes for Fan-out DO filtering (the live row: `getRow`'s).
    const updatedRow = updatedRaw && !isRowDeleted(updatedRaw) ? updatedRaw : null;
    subHashesBySeq[seq] = computeRowSubHashes(ctx.schema, opToApply.model, opToApply.id, updatedRow ?? currentRow, currentRow);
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
      const allEventIds = mut.coalescedClientEventIds?.length
        ? Array.from(new Set([mut.clientEventId, ...mut.coalescedClientEventIds]))
        : [mut.clientEventId];

      // `__sb_*` models are engine-internal (e.g. `__sb_dedup`): no client may write them.
      const denied = scoped && (!ctx.scopeAcl || !scopeAclAllows(ctx.scopeAcl, entry.syncGroups));
      const initialError = denied ? "forbidden: caller does not have access to scope" : sourceError(ctx, mut.op);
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
      if (touches(mutationOpRowKeys(opToApply))) await flush();
      // Read-through views load the rows this op touches before they are read.
      if (view.prefetchRows) {
        const loading = view.prefetchRows(mutationOpRowKeys(opToApply));
        if (loading) await loading;
      }
      const prevRawRow = view.getRawRow(opToApply.model, opToApply.id);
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

      if (ctx.beforeWrite) {
        // The hook may read the view: everything planned before is in it.
        await flush();
        const verdict = await ctx.beforeWrite({
          workspaceId: ctx.workspaceId,
          userId: entry.userId,
          userSyncGroups: allowedGroups,
          op: opToApply,
          currentRow,
        });
        if (!verdict.ok) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: verdict.reason,
            });
          }
          continue;
        }
        if (verdict.op) {
          opToApply = verdict.op;
        }
      }

      // Bug 5 fix: expand semantic Command ops authoritatively on the Sequencer so
      // WAL and broadcast deltas carry deterministic primitive ops (clients with
      // partial/filtered state never re-run commands against incomplete views).
      if (opToApply.op === "command") {
        await flush();
        const def = ctx.commands.get(opToApply.name);
        if (!def) {
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: `unknown command '${opToApply.name}'`,
            });
          }
          continue;
        }
        let expanded: MutationOp[];
        try {
          expanded = def.apply({
            model: opToApply.model,
            id: opToApply.id,
            current: currentRow,
            payload: opToApply.payload,
          });
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          for (const cid of allEventIds) {
            rejected.push({
              clientEventId: cid,
              reason: `command '${opToApply.name}' failed: ${msg}`,
            });
          }
          continue;
        }
        if (expanded.length === 0) {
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
            cmdGroups && cmdGroups.length > 0 && extractOpSyncGroups(single).length === 0
              ? withOpSyncGroups(single, cmdGroups)
              : single;
        } else {
          opToApply = {
            op: "batch",
            model: opToApply.model,
            id: opToApply.id,
            ops: expanded,
            ...(cmdGroups && cmdGroups.length > 0 ? { syncGroups: cmdGroups } : {}),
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

      // Decision 1A guard: Patch and CrdtUpdate never revive a deleted row.
      // Rejecting them at the Sequencer prevents broadcasting dead-row patches that
      // would create ghost partial rows on freshly bootstrapped clients (which do not
      // hold server-side tombstones).
      if (
        prevRawRow &&
        isRowDeleted(prevRawRow) &&
        (opToApply.op === "patch" || opToApply.op === "crdtUpdate")
      ) {
        for (const cid of allEventIds) {
          rejected.push({
            clientEventId: cid,
            reason: "conflict: cannot patch or update a deleted row",
          });
        }
        continue;
      }

      // A hook or a command may have redirected the op to rows not loaded yet.
      if (touches(mutationOpRowKeys(opToApply))) await flush();
      if (view.prefetchRows) {
        const loading = view.prefetchRows(mutationOpRowKeys(opToApply));
        if (loading) await loading;
      }
      const seq = view.headSeq() + 1 + pending.length;
      const ev: CommittedEvent = {
        seq,
        clientEventId: mut.clientEventId,
        op: opToApply,
        ...(ctx.partitionId ? { partitionId: ctx.partitionId } : {}),
        ...(mut.coalescedClientEventIds?.length
          ? { coalescedClientEventIds: [...allEventIds] }
          : {}),
      };

      pending.push({ ev, allEventIds, prevRawRow, currentRow });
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
  prevRawRow: RowState | null;
  currentRow: RowState | null;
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
