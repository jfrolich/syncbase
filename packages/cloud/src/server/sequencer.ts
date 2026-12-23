import { DurableObject } from "cloudflare:workers";
import { createPolicyBeforeWriteHook, EdgeSegmentReader, FanoutShardRegistry, WorkspaceSequencer, type BeforeWriteHook, type CommitBatchEntry, type CompactionSliceCheckpoint, type WriteHookContext } from "@syncbase/cf";
import type { DeltaOptions } from "@syncbase/client";
import { CONTROL_WORKSPACE_ID, controlRow } from "../shared/control-schema.ts";
import type { PartitionStats, ServerBatch } from "../shared/types.ts";
import { evaluatePolicy } from "../shared/policies.ts";
import { found, permit } from "./http.ts";
import { Records, migrations, root, shardName, shardNames, type EngineConfig, type Identity } from "./platform.ts";
import { resolver } from "./partitions.ts";
import { segmentCodec, storage, wasm } from "./storage.ts";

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

export class SequencerDO extends DurableObject {
  private db = new Records(this.ctx);
  private config = this.db.get<EngineConfig>("config");
  private engine?: Promise<WorkspaceSequencer>;
  private active = !!this.db.get("active");
  private maintenance?: Promise<void>;

  private async start(c: EngineConfig, pid: string) {
    const registry = new FanoutShardRegistry({ staleTtlMs: Infinity });
    // Every shard is also an active delta mirror, even without a socket.
    for (const shardKey of shardNames(c)) registry.register({
      shardKey,
      broadcastDelta: (batch, hashes, evictions) => this.env.FANOUT.getByName(shardKey).broadcast(c, batch, hashes, evictions),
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
      waitUntil: p => this.ctx.waitUntil(p), maxMutationsPerBatch: 500,
      beforeWrite: async context => {
        const { op, currentRow } = context;
        const hook = hooks.get(op.model);
        if (!hook || op.op === "batch") return { ok: false, reason: "Invalid mutation" };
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
    if (this.config && this.config.version >= c.version) return;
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
          await this.ctx.storage.setAlarm(Date.now() + 1);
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
      if ((JSON.parse(entry.userId) as Identity).trusted) entry.syncGroups = [...new Set([...entry.syncGroups, ...this.groups()])];
    }
    const batch = await seq.commitMultiUserBatch(entries);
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
      const alarm = await this.ctx.storage.getAlarm();
      if (!alarm || alarm > Date.now() + 10000) await this.ctx.storage.setAlarm(Date.now() + 10000);
    }
    if (batch.rejected.length && c.workspaceId !== CONTROL_WORKSPACE_ID) {
      const denied = new Set(batch.rejected.map(r => r.clientEventId));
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
    return rows.map(({ key, row }) => controlRow(key.model, key.id, row));
  }
  groups() { return this.db.list<string>("group:"); }
  async tail(c: EngineConfig, pid: string, model: string) { return (await this.get(c, pid)).readTail(model); }
  async hot(c: EngineConfig, pid: string, groups: string[], model?: string) { return (await this.get(c, pid)).readHotRows(groups, model); }
  async delta(c: EngineConfig, pid: string, cursor: number, groups: string[], options?: DeltaOptions) { return (await this.get(c, pid)).readDelta(cursor, groups, options); }
  async row(c: EngineConfig, pid: string, model: string, key: string) { return (await this.get(c, pid)).getAuthoritativeRow(model, key); }
  async migration(c: EngineConfig, pid: string) { return (await this.get(c, pid)).getMigrationStatus(); }
  async stats(c: EngineConfig, pid: string, force: boolean): Promise<PartitionStats> {
    const seq = await this.get(c, pid);
    if (force) await this.compact(seq, true);
    const { headSeq, flushedSeq, segments, generation } = seq.manifest;
    const rows = this.ctx.storage.sql.exec<{ n: number }>("SELECT count(*) n FROM records WHERE k GLOB 'live:*'").toArray()[0]!.n;
    return { partitionId: pid || "default", rows, headSeq, flushedSeq, generation, hotEvents: seq.walSize, segments: segments.length,
      storageBytes: segments.reduce((n, s) => n + s.byteSize, 0), compactAt: await this.ctx.storage.getAlarm() };
  }
  async alarm() {
    const c = this.config;
    if (c) await this.compact(await this.get(c, found(this.db.get<string>("pid"))), false);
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
    if (result.moreDue || result.status === "in_progress") await this.ctx.storage.setAlarm(Date.now() + 100);
    else if (result.status === "compacted") await this.ctx.storage.setAlarm(Date.now() + 16 * 60000);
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
    this.db.set("deleted", true);
    this.config = undefined;
    this.engine = undefined;
  }
}
