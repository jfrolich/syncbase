import { DurableObject } from "cloudflare:workers";
import { createPolicyBeforeWriteHook, EdgeSegmentReader, FanoutShardRegistry, WorkspaceSequencer, type BeforeWriteHook, type CommitBatchEntry, type CompactionSliceCheckpoint, type WriteHookContext } from "@syncbase/cf";
import type { CommittedEvent, DeltaOptions } from "@syncbase/client";
import { CONTROL_WORKSPACE_ID, controlRow } from "../shared/control-schema.ts";
import type { PartitionStats, ServerBatch } from "../shared/types.ts";
import { evaluatePolicy } from "../shared/policies.ts";
import { found, permit } from "./http.ts";
import { Records, migrations, root, shardName, shardNames, type ConditionalMutation, type EngineConfig, type Identity } from "./platform.ts";
import { resolver } from "./partitions.ts";
import { segmentCodec, storage, wasm } from "./storage.ts";
import { WebhookQueue } from "./webhook-queue.ts";
import { webhookChanges, type WebhookActor } from "./webhooks.ts";

function compile(config: EngineConfig) {
  const hooks = new Map<string, BeforeWriteHook>();
  for (const [model, schema] of Object.entries(config.schema.models)) {
    const allow = ({ userId, op, currentRow, userSyncGroups }: WriteHookContext) => {
      if (op.op === "batch") return false;
      const identity: Identity = JSON.parse(userId);
      if (identity.trusted) return true;
      const verdict = evaluatePolicy(config.policies, {
        workspaceId: config.workspaceId, model, userId: identity.userId, roles: identity.roles, syncGroups: [...userSyncGroups],
        op: op.op === "crdtCheckpoint" || op.op === "crdtUpdate" ? "crdt" : op.op,
        proposedFields: op.op === "put" || op.op === "patch" ? op.fields : {}, proposedSyncGroups: op.syncGroups,
        existingRow: currentRow && { syncGroups: currentRow.syncGroups, fields: Object.fromEntries(Object.entries(currentRow.fields).map(([k,v]) => [k, v.value])) },
      }, schema.allowedSyncGroupPrefixes);
      return verdict.allowed || verdict.reason;
    };
    hooks.set(model, createPolicyBeforeWriteHook({ [model]: {
      allowPut: allow, allowPatch: allow, allowDelete: allow, allowCrdt: allow, allowCommand: allow,
    } }, { enforceSyncGroups: config.policies[model]?.enforceSyncGroups }));
  }
  return hooks;
}

const CONFLICT = "conflict:";

export class SequencerDO extends DurableObject {
  private db = new Records(this.ctx);
  private config = this.db.get<EngineConfig>("config");
  private engine?: Promise<WorkspaceSequencer>;
  private active = !!this.db.get("active");
  private maintenance?: Promise<void>;
  private webhooks = new WebhookQueue(this.ctx, this.db);
  /** What the commits under way asked and who made them, by client event ID. */
  private writes = new Map<string, { actor: WebhookActor; ifSeq?: number }>();

  private async start(c: EngineConfig, pid: string) {
    const registry = new FanoutShardRegistry({ staleTtlMs: Infinity });
    // Every shard is also an active delta mirror, even without a socket.
    for (const shardKey of shardNames(c)) registry.register({
      shardKey,
      broadcastDelta: (batch) => this.env.FANOUT.getByName(shardKey).broadcast(c, batch),
    });
    const hooks = compile(c);
    const sql = this.ctx.storage.sql;
    const seq = new WorkspaceSequencer({
      workspaceId: root(c), partitionId: pid || undefined, keyPrefixMode: "hashed", schema: c.schema, schemaVersion: c.schemaVersion,
      migrations: migrations(c.schemaVersion),
      sql: { exec: (q, ...args) => sql.exec(q, ...args), transactionSync: fn => this.ctx.storage.transactionSync(fn) },
      r2: storage(this.env.SEGMENTS, c), wasm: wasm(), segmentCodec: segmentCodec(),
      flushMode: "background", fanoutMode: c.workspaceId === CONTROL_WORKSPACE_ID ? "inline" : "background",
      flushThresholdEvents: 64, fanoutTargets: [registry],
      waitUntil: p => this.ctx.waitUntil(p), maxMutationsPerBatch: 500, maxMutationBytes: 1 << 20,
      onCommittedInSqlTx: (_, events) => this.queueWebhooks(events),
      beforeWrite: async context => {
        const { op, currentRow } = context;
        const hook = hooks.get(op.model);
        if (!hook || op.op === "batch") return { ok: false, reason: "Invalid mutation" };
        const ifSeq = this.writes.get(context.clientEventId ?? "")?.ifSeq;
        const at = currentRow?.updatedSeq ?? 0;
        if (ifSeq !== undefined && (ifSeq === 0 ? currentRow : at > ifSeq)) return { ok: false, reason: `${CONFLICT} the row is at seq ${at}` };
        const result = await hook(context);
        if (!result.ok) return result;
        if (!currentRow && op.op !== "put") return { ok: false, reason: "Row not found" };
        const field = c.partitions.strategy === "field" && c.partitions.fields[op.model];
        if (field && currentRow && "fields" in op && field in op.fields && currentRow.fields[field]?.value !== op.fields[field]) {
          return { ok: false, reason: "immutable_partition_key" };
        }
        // A row stays where it is while its partition's group is one of its groups, in any order.
        // The claim below keeps a new row out of a partition the directory did not choose.
        if (c.partitions.strategy === "syncGroup" && op.syncGroups !== undefined && !op.syncGroups.includes(pid) &&
            resolver(c.partitions).resolveOp(op, [...context.userSyncGroups]) !== pid) {
          return { ok: false, reason: "immutable_partition_key" };
        }
        // Claim only after checking policy. Two concurrent puts on different
        // partitions must never create two owners of one logical row.
        if (!currentRow && (field || c.partitions.strategy === "syncGroup")) {
          const key = JSON.stringify([op.model, op.id]);
          const owner = await this.env.FANOUT.getByName(shardName(c, key)).locate(key, pid);
          if (owner !== pid) return { ok: false, reason: "immutable_partition_key" };
        }
        return result;
      },
    });
    await seq.ensureInitialized();
    return seq;
  }
  async configure(c: EngineConfig, pid: string) {
    // A partition from before webhooks were queued has a config without them.
    if (this.config?.webhooks && this.config.version >= c.version) return;
    const old = this.config;
    this.config = c;
    this.db.set("config", c);
    this.db.set("pid", pid);
    if (old && (old.schemaVersion !== c.schemaVersion || old.fanoutShards !== c.fanoutShards || JSON.stringify(old.policies) !== JSON.stringify(c.policies))) {
      await this.ctx.blockConcurrencyWhile(async () => {
        await this.maintenance;
        await (await this.engine)?.waitForBackgroundWork();
        this.engine = undefined;
        if (old.schemaVersion !== c.schemaVersion) {
          this.db.remove("checkpoint");
          await this.schedule("compactAt", Date.now() + 1);
        }
      });
    }
  }
  private async get(c: EngineConfig, pid: string) {
    permit(!this.db.get("deleted"));
    await this.configure(c, pid);
    return this.engine ??= this.start(this.config!, pid).catch(e => { this.engine = undefined; throw e; });
  }
  async commit(c: EngineConfig, pid: string, entries: CommitBatchEntry[]): Promise<ServerBatch> {
    if (c.workspaceId === CONTROL_WORKSPACE_ID) permit(entries.every(entry => (JSON.parse(entry.userId) as Identity).trusted));
    if (!this.active) {
      c = await this.env.PROJECT.getByName(c.projectId).activate(c, pid);
      this.db.set("active", true);
      this.active = true;
    }
    const seq = await this.get(c, pid);
    // Trusted patches need existing group access only in their target partition.
    for (const entry of entries) {
      if (!(JSON.parse(entry.userId) as Identity).trusted) continue;
      entry.syncGroups = [...new Set([...entry.syncGroups, ...this.groups()])];
      entry.allSyncGroups = true;
    }
    const mine = new Map<string, { actor: WebhookActor; ifSeq?: number }>();
    for (const entry of entries) {
      const { trusted, userId } = JSON.parse(entry.userId) as Identity;
      for (const { clientEventId, ifSeq } of entry.mutations as ConditionalMutation[]) {
        mine.set(clientEventId, { actor: { type: trusted ? "server" : "client", userId }, ifSeq });
      }
    }
    for (const [key, write] of mine) this.writes.set(key, write);
    const batch = await seq.commitMultiUserBatch(entries).finally(() => {
      // The same write may have been sent again meanwhile.
      for (const [key, write] of mine) if (this.writes.get(key) === write) this.writes.delete(key);
    });
    if (this.config!.webhooks.length && this.webhooks.idle()) this.ctx.waitUntil(this.sendWebhooks());
    this.ctx.storage.transactionSync(() => {
      const groups = new Set<string>();
      for (const { op, syncGroups } of batch.events) {
        const key = `live:${JSON.stringify([op.model, op.id])}`;
        if (op.op === "delete") this.db.remove(key);
        if (op.op === "put") this.db.set(key, 1);
        for (const g of syncGroups ?? []) groups.add(g);
      }
      for (const g of groups) this.db.set(`group:${g}`, g);
    });
    if (batch.events.length) {
      const at = this.db.get<number>("compactAt");
      if (!at || at > Date.now() + 10000) await this.schedule("compactAt", Date.now() + 10000);
    }
    if (batch.rejected.length && c.workspaceId !== CONTROL_WORKSPACE_ID) {
      const denied = new Set(batch.rejected.filter(r => !r.reason.startsWith(CONFLICT)).map(r => r.clientEventId));
      for (const entry of entries) {
        if (!entry.mutations.some(m => denied.has(m.clientEventId))) continue;
        this.ctx.waitUntil(this.env.PROJECT.getByName(c.projectId).record({
          category: "policy", level: "warn", status: 403, message: "Mutation rejected", workspaceId: c.workspaceId,
          userId: (JSON.parse(entry.userId) as Identity).userId,
        }));
      }
    }
    return batch;
  }
  // Rebuild the projector's cache after eviction, including rows already flushed out of the hot log.
  async controlRows(c: EngineConfig) {
    permit(c.workspaceId === CONTROL_WORKSPACE_ID);
    const seq = await this.get(c, "");
    const reader = new EdgeSegmentReader(storage(this.env.SEGMENTS, c), segmentCodec(), { keyPrefixMode: "hashed" });
    const { rows } = await reader.readBootstrap(root(c), [], seq.readHotRows([]));
    return rows.map(({ key, row }) => controlRow(key.model, row));
  }
  groups() { return this.db.list<string>("group:"); }
  async tail(c: EngineConfig, pid: string, model: string) { return (await this.get(c, pid)).readTail(model); }
  async hot(c: EngineConfig, pid: string, groups: string[], model?: string) { return (await this.get(c, pid)).readHotRows(groups, model); }
  async snapshot(c: EngineConfig, pid: string) { return (await this.get(c, pid)).readHotSnapshot(); }
  async delta(c: EngineConfig, pid: string, cursor: number, groups: string[], options?: DeltaOptions) { return (await this.get(c, pid)).readDelta(cursor, groups, options); }
  async row(c: EngineConfig, pid: string, model: string, key: string) { return (await this.get(c, pid)).getAuthoritativeRow(model, key); }
  async migration(c: EngineConfig, pid: string) { return (await this.get(c, pid)).getMigrationStatus(); }
  async stats(c: EngineConfig, pid: string, force: boolean): Promise<PartitionStats> {
    const seq = await this.get(c, pid);
    if (force) await this.compact(seq, true);
    const { headSeq, flushedSeq, segments, generation } = seq.manifest;
    const rows = this.ctx.storage.sql.exec<{ n: number }>("SELECT count(*) n FROM records WHERE k GLOB 'live:*'").toArray()[0]!.n;
    return { partitionId: pid || "default", rows, headSeq, flushedSeq, generation, hotEvents: seq.walSize, segments: segments.length,
      storageBytes: segments.reduce((n, s) => n + s.byteSize, 0), compactAt: this.db.get<number>("compactAt") ?? null };
  }
  async alarm() {
    const c = this.config;
    if (!c) return;
    const now = Date.now();
    const compactAt = this.db.get<number>("compactAt"), deliverAt = this.db.get<number>("deliverAt");
    const work: Promise<unknown>[] = [];
    // An alarm from before the two had a time each is for compaction.
    if (compactAt === undefined ? deliverAt === undefined : compactAt <= now) {
      // Removed first, so that a commit during it asks for the next one.
      this.db.remove("compactAt");
      work.push(this.get(c, found(this.db.get<string>("pid"))).then(seq => this.compact(seq, false)).catch(async e => {
        await this.schedule("compactAt", Date.now() + 10000);
        throw e;
      }));
    }
    if (deliverAt !== undefined && deliverAt <= now) work.push(this.sendWebhooks());
    const failed = (await Promise.allSettled(work)).find(r => r.status === "rejected");
    await this.arm();
    if (failed) throw failed.reason;
  }
  /** One alarm serves compaction and webhooks: it is set for whichever is due first. */
  private schedule(what: "compactAt" | "deliverAt", at: number) {
    this.db.set(what, at);
    return this.arm();
  }
  private async arm() {
    const at = Math.min(this.db.get<number>("compactAt") ?? Infinity, this.db.get<number>("deliverAt") ?? Infinity);
    if (Number.isFinite(at)) await this.ctx.storage.setAlarm(at);
  }
  /** Runs in the transaction of the commit, so a committed change is always sent, also after a crash. */
  private queueWebhooks(events: CommittedEvent[]) {
    const c = this.config!;
    if (!c.webhooks.length) return;
    const changes = webhookChanges(c.webhooks, c.projectId, c.workspaceId, events,
      ({ clientEventId }) => this.writes.get(clientEventId ?? "")?.actor ?? { type: "server", userId: "server" });
    if (!changes.length) return;
    this.webhooks.push(changes);
    // The commit starts sending at once. The alarm is for a crash before that.
    if (this.db.get("deliverAt") === undefined) void this.schedule("deliverAt", Date.now() + 10000);
  }
  private async sendWebhooks() {
    const control = this.env.PROJECT.getByName(this.config!.projectId);
    try {
      await this.webhooks.run(await control.listWebhooks(), delivery => control.recordWebhookDelivery(delivery));
    } finally {
      const next = this.webhooks.next();
      if (next === undefined) this.db.remove("deliverAt");
      else await this.schedule("deliverAt", Math.max(next, Date.now() + 1000));
    }
  }
  private compact(seq: WorkspaceSequencer, force: boolean) {
    return this.maintenance ??= this.slice(seq, force).finally(() => { this.maintenance = undefined; });
  }
  private async slice(seq: WorkspaceSequencer, force: boolean) {
    const c = this.config!;
    const resume = this.db.get<CompactionSliceCheckpoint>("checkpoint");
    if (!resume) await seq.flushL0ToR2();
    // compactStep drives the sequencer's fenced WorkspaceCompactor, including
    // checkpoint reclamation, tombstone retention, leveled merges and reindex.
    const result = await seq.compactStep({ resume, force, forceIndex: force, slice: { maxBytes: 16 << 20, maxRequests: 200 },
      rowOptions: { maxSegmentBytes: 4 << 20 }, indexOptions: { maxFileBytes: 4 << 20 } });
    if (result.checkpoint) this.db.set("checkpoint", result.checkpoint);
    else this.db.remove("checkpoint");
    if (result.moreDue || result.status === "in_progress") await this.schedule("compactAt", Date.now() + 100);
    else if (result.status === "compacted") await this.schedule("compactAt", Date.now() + 16 * 60000);
    if (c.workspaceId === CONTROL_WORKSPACE_ID) return;
    this.ctx.waitUntil(this.env.PROJECT.getByName(c.projectId).record({ category: "compaction", status: 200, level: "info",
      message: `Partition maintenance: ${result.kind} ${result.status}`, workspaceId: c.workspaceId }));
  }
  async erase(c: EngineConfig) {
    await this.maintenance;
    const seq = await this.engine;
    await seq?.waitForBackgroundWork();
    const pid = this.db.get<string>("pid");
    if (pid !== undefined) {
      const prefix = (await this.get(c, pid)).r2Prefix() + "/";
      const store = storage(this.env.SEGMENTS, c);
      for (;;) {
        const page = await store.list({ prefix, limit: 500 });
        if (page.objects.length) await store.delete(page.objects.map(o => o.key));
        if (!page.truncated) break;
      }
    }
    await this.ctx.storage.deleteAlarm();
    await this.ctx.storage.deleteAll();
    this.db = new Records(this.ctx);
    this.webhooks = new WebhookQueue(this.ctx, this.db);
    this.db.set("deleted", true);
    this.config = undefined;
    this.engine = undefined;
  }
}
