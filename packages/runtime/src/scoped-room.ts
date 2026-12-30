import { LeaseLostError, type OutboxWorker } from "./outbox.ts";
import { parseScopeKey, type RemoteJobAnswer, type RemoteJobRequest, type RowKey, type RowState, type ServerBatch, type StreamRelayFrame, type SyncHead } from "@syncbase/client";
import type { DurableObjectStateLike, HibernatableWebSocket } from "./bindings.ts";
import { scopeAclAllows, stampScopeOp, type CommitBatchEntry, type ScopeAcl } from "./commit-pipeline.ts";
import { WorkspaceFanout, type SocketAttachment } from "./fanout.ts";
import { scopeStoragePrefix, scopeTombstoneKey, wrapR2Bucket, type KeyPrefixMode, type ObjectStoreLike } from "./object-store.ts";
import { DoSqliteScopeStateStore, ObjectScopeStateStore, type ScopeMeta, type ScopeStateStore } from "./scope-state.ts";
import type { TailSnapshot } from "./search-index.ts";
import type { SearchProjectionOptions, SearchProjectionSink } from "./search-projection.ts";
import { WorkspaceSequencer, type WorkspaceSequencerOptions } from "./sequencer.ts";

export interface ScopeAuthorization { allowed: boolean; acl?: ScopeAcl; readOnly?: boolean; cold?: boolean }

/** A bounded listing of unfinished object-store deletions, independent of tenant key layout. */
export function pendingScopeDeletionPrefix(mode: KeyPrefixMode = "plain") {
  return `scope-deletions/${mode}/`;
}

export interface ScopeReadTarget {
  readScopeHotRows(model?: string): Promise<Array<{ key: RowKey; row: RowState }>>;
  readScopeDelta(afterSeq: number, options?: import("@syncbase/client").DeltaOptions): Promise<ServerBatch>;
  readScopeTail(model: string): Promise<TailSnapshot>;
}
export interface ScopedRoomClient extends ScopeReadTarget {
  getHeadSeq(): Promise<SyncHead>;
  isDeleted(): Promise<boolean>;
  updateScopeAcl(acl: ScopeAcl): Promise<ScopeAcl>;
  submitMutations(entry: CommitBatchEntry): Promise<ServerBatch>;
  remoteJob?(worker: OutboxWorker, request: RemoteJobRequest): Promise<RemoteJobAnswer | { error: string }>;
  destroyScope(gracePeriodMs?: number): Promise<{ closedSockets: number; finalSeq: number }>;
  finishDeletion(sink?: SearchProjectionSink): Promise<void>;
}

export interface ScopedSyncRoomOptions extends Omit<WorkspaceSequencerOptions, "scopeAcl" | "scopeKey"> {
  scopeKey: string;
  acl: ScopeAcl;
  ctx?: DurableObjectStateLike;
  stateStore?: ScopeStateStore;
  searchProjection?: SearchProjectionOptions;
  onStreamRelay?(frame: StreamRelayFrame): void;
  onAclChange?(acl: ScopeAcl): void;
  createSequencer?(options: WorkspaceSequencerOptions): WorkspaceSequencer;
}

export function stampScopeDelta(batch: ServerBatch, key: string, acl: ScopeAcl): ServerBatch {
  const partitionId = `$scope:${key}`;
  const syncGroups = acl.public ? [] : [...acl.syncGroups];
  return { ...batch, partitionId, partitionSeqs: { [partitionId]: batch.headSeq },
    events: batch.events.map(ev => ({ ...ev, partitionId, syncGroups, op: stampScopeOp(ev.op, syncGroups) })) };
}

export class ScopedSyncRoom implements ScopedRoomClient {
  readonly sequencer: WorkspaceSequencer;
  readonly fanout: WorkspaceFanout;
  private state: ScopeStateStore;
  private meta: ScopeMeta;
  private store: ObjectStoreLike;
  private marker: string;
  private ready?: Promise<void>;
  private drain?: Promise<void>;
  private requested = false;
  private timer?: ReturnType<typeof setTimeout>;
  private readonly scheduleAlarm?: WorkspaceSequencerOptions["scheduleAlarm"];
  private retryMs = 1000;
  private stopped = false;
  private deletion?: Promise<{ closedSockets: number; finalSeq: number }>;

  constructor(private opts: ScopedSyncRoomOptions) {
    const { workspaceId, scopeKey, keyPrefixMode, ctx, searchProjection } = opts;
    const storagePrefix = scopeStoragePrefix(workspaceId, scopeKey, keyPrefixMode);
    this.marker = scopeTombstoneKey(workspaceId, scopeKey, keyPrefixMode);
    this.store = opts.objectStore ?? wrapR2Bucket(opts.r2!);
    const storage = ctx?.storage;
    this.scheduleAlarm = opts.scheduleAlarm;
    if (!this.scheduleAlarm && storage?.setAlarm) {
      let queue = Promise.resolve();
      this.scheduleAlarm = at => queue = queue.then(async () => {
        if ((await storage.getAlarm?.() ?? Infinity) > at) await storage.setAlarm!(at);
      });
    }
    const sql = opts.sql ?? (storage?.transactionSync ? {
      exec: storage.sql.exec.bind(storage.sql), transactionSync: storage.transactionSync.bind(storage),
    } : storage?.sql);
    const epoch = opts.ownerEpoch ?? 0;
    this.state = opts.stateStore ?? (sql ? new DoSqliteScopeStateStore(sql) : new ObjectScopeStateStore(this.store, storagePrefix, epoch));
    if (searchProjection && !sql && opts.deltaPacks === false) throw new Error("object scope projection requires deltaPacks");
    this.meta = { state: "active", acl: opts.acl, epoch, finalSeq: 0, projectedSeq: 0, projectedAclSeq: opts.acl.aclSeq,
      searchDeleteAcked: false, sweepAfterMs: null, sweepComplete: false };
    this.fanout = new WorkspaceFanout(ctx ?? {}, this, {
      scope: { key: scopeKey, acl: () => this.meta.acl },
      schemaVersion: opts.schemaVersion, minClientSchemaVersion: opts.minClientSchemaVersion,
    });
    const options: WorkspaceSequencerOptions = {
      ...opts, sql, partitionId: `$scope:${scopeKey}`, storagePrefix, scopeAcl: () => this.meta.acl,
      outboxHost: { ...opts.outboxHost, relay: frame => {
        if (opts.schema.models[frame.model]?.syncMode === "server-only") throw new Error("forbidden: server-only model");
        this.fanout.broadcastStreamRelay(frame);
        opts.onStreamRelay?.(frame);
      } },
      waitUntil: opts.waitUntil ?? ctx?.waitUntil?.bind(ctx),
      scheduleAlarm: this.scheduleAlarm,
      speculativeRelay: false, isFenced: () => this.stopped || this.meta.state !== "active",
      fanoutTargets: [this.fanout, ...opts.fanoutTargets ?? []],
      onCommittedInSqlTx: (_, events) => { if (searchProjection) this.state.record(events); },
      onDurableEvents: events => { if (searchProjection) this.state.record(events); },
      onMetric: ev => {
        opts.onMetric?.(ev);
        if (searchProjection && ev.type === "commit") this.schedule(searchProjection.projectionDebounceMs ?? 2000);
        if (ev.type === "flush_l0" && searchProjection) this.schedule(0);
      },
    };
    this.sequencer = opts.createSequencer?.(options) ?? new WorkspaceSequencer(options);
  }

  get acl() { return this.meta.acl; }
  get outboxRunner() { return this.sequencer.outboxRunner; }
  get deletionPending() { return this.meta.state !== "active" && !this.meta.sweepComplete; }
  ensureInitialized() { return this.ready ??= this.initialize().catch(err => { this.ready = undefined; throw err; }); }
  private async initialize() {
    const marker = await this.store.get(this.marker);
    const saved = await this.state.load();
    if (saved) this.meta = { ...saved, epoch: this.meta.epoch };
    if (marker && marker !== "not-modified") {
      if (this.meta.state === "deleting") this.state.clear();
      this.meta.state = "deleted";
      this.meta.finalSeq = JSON.parse(await marker.text()).finalSeq;
      if (!saved) this.meta.sweepComplete = true;
    }
    if (this.meta.state !== "active") {
      this.outboxRunner.stop();
      if (!this.meta.sweepComplete) {
        await this.state.save(this.meta);
        this.schedule(0);
      }
      return;
    }
    await this.sequencer.ensureInitialized();
    if (this.opts.acl.aclSeq > this.meta.acl.aclSeq) this.meta.acl = this.opts.acl;
    await this.state.save(this.meta);
    this.fanout.kickUnauthorizedSockets(this.meta.acl);
    if (!this.opts.searchProjection) return;
    if (this.state instanceof ObjectScopeStateStore && this.sequencer.durableSeq > this.meta.projectedSeq) {
      const delta = await this.sequencer.readDelta(this.meta.projectedSeq, undefined, { serverOnly: true });
      if (delta.rebootstrapRequired || delta.events.length !== this.sequencer.durableSeq - this.meta.projectedSeq) throw new Error("scope projection log gap");
      this.state.record(delta.events);
    }
    if (this.meta.projectedSeq < this.sequencer.durableSeq || this.meta.projectedAclSeq < this.acl.aclSeq) this.schedule(0);
  }
  async isDeleted() { await this.ensureInitialized(); return this.meta.state !== "active"; }
  private async active() {
    if (await this.isDeleted()) throw new Error("scope_deleted");
    if (this.stopped) throw new Error("owner unavailable");
  }
  private async save(change: Partial<ScopeMeta>) {
    const next = { ...this.meta, ...change };
    await this.state.save(next);
    this.meta = next;
  }
  async updateScopeAcl(acl: ScopeAcl) {
    await this.ensureInitialized();
    const unlock = await this.sequencer.lockCommits();
    try {
      if (this.meta.state === "active" && acl.aclSeq > this.acl.aclSeq) {
        await this.save({ acl });
        this.opts.onAclChange?.(acl);
        this.fanout.kickUnauthorizedSockets(acl);
        if (this.opts.searchProjection) this.schedule(0);
      }
      return this.acl;
    } finally { unlock(); }
  }
  async acceptClient(ws: HibernatableWebSocket, att: SocketAttachment) {
    await this.active();
    if (!scopeAclAllows(this.acl, att.syncGroups)) throw new Error("scope_revoked");
    this.fanout.acceptClient(ws, { ...att, scopeAuthorized: true });
  }
  async onWebSocketMessage(ws: HibernatableWebSocket, raw: string | ArrayBuffer | Uint8Array) {
    await this.active();
    return this.fanout.onWebSocketMessage(ws, raw);
  }
  onWebSocketClose(ws: HibernatableWebSocket) { this.fanout.onWebSocketClose(ws); }
  /** Take groups from a user's sockets here, or end all of them (no `removedGroups`). */
  async revokeUser(userId: string, removedGroups?: string[]) {
    if (!removedGroups) { this.fanout.disconnectUser(userId); return; }
    await this.ensureInitialized();
    await this.fanout.revokeSyncGroups(userId, removedGroups);
    this.fanout.kickUnauthorizedSockets(this.acl);
  }
  async submitMutations(entry: CommitBatchEntry) {
    await this.active();
    return this.fanout.submitMutations(entry);
  }
  /** A call of a worker outside the server about one of this room's jobs. */
  async remoteJob(worker: OutboxWorker, request: RemoteJobRequest): Promise<RemoteJobAnswer | { error: string }> {
    await this.active();
    // An error's class does not survive a call between objects.
    try { return await this.outboxRunner.remote(worker, request); } catch (err) {
      return { error: err instanceof LeaseLostError ? "lease_lost" : err instanceof Error ? err.message : String(err) };
    }
  }
  commitBatch(entry: CommitBatchEntry) { return this.commitMultiUserBatch([entry]); }
  async commitMultiUserBatch(entries: CommitBatchEntry[]) {
    await this.active();
    return this.sequencer.commitMultiUserBatch(entries);
  }
  async getHeadSeq(): Promise<SyncHead> {
    await this.active();
    const { durableSeq: headSeq, dataId } = this.sequencer;
    return { headSeq, ...(dataId && { dataIds: { "": dataId } }) };
  }
  async readScopeHotRows(model?: string) {
    await this.active();
    return this.sequencer.withDurableSnapshot(() => this.sequencer.readHotRows(undefined, model));
  }
  async readScopeDelta(after: number, options?: import("@syncbase/client").DeltaOptions) {
    await this.active();
    return stampScopeDelta(await this.sequencer.readDelta(after, undefined, options), this.opts.scopeKey, this.acl);
  }
  async readScopeTail(model: string) {
    await this.active();
    return (await this.sequencer.readDurableTail(model))[`$scope:${this.opts.scopeKey}`]!;
  }
  async flushL0ToR2() { await this.active(); return this.sequencer.flushL0ToR2(); }
  async compactLeveled() { await this.active(); return this.sequencer.compactLeveled(); }
  private schedule(ms: number) {
    if (this.stopped) return;
    clearTimeout(this.timer);
    const at = Date.now() + ms;
    if (this.scheduleAlarm) {
      const scheduled = this.scheduleAlarm(at);
      if (scheduled) this.opts.ctx?.waitUntil?.(scheduled);
    } else {
      this.timer = setTimeout(() => void this.onAlarm().catch(() => this.schedule(this.retryMs)), ms);
      this.timer.unref?.();
    }
  }
  async onAlarm() {
    if (await this.isDeleted()) {
      await this.destroyScope();
      return this.finishDeletion();
    }
    // A host that owns activation (e.g. cluster takeover) starts its runner only after fencing.
    await Promise.all([this.sequencer.onAlarm(), this.flushSearchProjection(),
      this.opts.outboxHost?.manualStart ? undefined : this.outboxRunner.wake()]);
  }
  async flushSearchProjection(): Promise<void> {
    await this.active();
    if (!this.opts.searchProjection) return;
    this.requested = true;
    return this.drain ??= (async () => {
      while (this.requested && this.meta.state === "active") {
        this.requested = false;
        await this.project();
        this.retryMs = 1000;
      }
    })().catch(err => {
      this.schedule(this.retryMs);
      this.retryMs = Math.min(30000, this.retryMs * 2);
      throw err;
    }).finally(() => { this.drain = undefined; });
  }
  private async project() {
    const { workspaceId, scopeKey } = this.opts;
    const { sink, projector } = this.opts.searchProjection!;
    const { rows, sourceSeq, acl } = await this.sequencer.withDurableSnapshot(async () => {
      const sourceSeq = this.sequencer.durableSeq;
      const rows = [];
      for (const dirty of this.state.dirty(sourceSeq)) {
        const row = dirty.deleted ? null : await this.sequencer.getAuthoritativeRow(dirty.key.model, dirty.key.id);
        if (!dirty.deleted && !row) throw new Error("missing dirty scope row");
        rows.push({ ...dirty, row });
      }
      return { rows, sourceSeq, acl: this.acl };
    });
    if (this.stopped || this.meta.state !== "active") return;
    const base = { workspaceId, scopeKey, aclSeq: acl.aclSeq, scopeSyncGroups: acl.public ? [] : acl.syncGroups, scopePublic: !!acl.public, emittedAtMs: Date.now() };
    if (rows.length) {
      const changes = await projector({ workspaceId, scopeKey, rows, sourceSeq, acl });
      await sink.emit({ kind: "upsert", ...base, sourceSeq, ...changes });
    } else if (this.meta.projectedAclSeq < acl.aclSeq) await sink.emit({ kind: "aclUpdate", ...base });
    else return;
    const release = await this.sequencer.lockCommits();
    try {
      if (this.meta.state === "active") await this.save({ projectedSeq: rows.length ? sourceSeq : this.meta.projectedSeq, projectedAclSeq: acl.aclSeq });
    } finally { release(); }
  }
  async destroyScope(gracePeriodMs = 900_000) {
    await this.ensureInitialized();
    return this.deletion ??= this.destroy(gracePeriodMs).catch(err => { this.deletion = undefined; throw err; });
  }
  private async destroy(grace: number) {
    const release = await this.sequencer.lockCommits();
    try {
      if (this.meta.state === "active") {
        const sweepAfterMs = Date.now() + grace;
        if (this.state instanceof ObjectScopeStateStore) {
          // Persist intent before fencing. A replacement node can discover it without scanning all tenants.
          const { workspaceId, scopeKey, keyPrefixMode } = this.opts;
          const key = pendingScopeDeletionPrefix(keyPrefixMode) + scopeStoragePrefix(workspaceId, scopeKey, keyPrefixMode);
          await this.store.put(key, JSON.stringify({ workspaceId, scopeKey, sweepAfterMs }), { onlyIf: { absent: true } });
        }
        await this.save({ state: "deleting", finalSeq: this.sequencer.manifest.headSeq, sweepAfterMs });
      }
      // Only now: a scope whose deletion could not be saved is still active and keeps its jobs running.
      this.outboxRunner.stop();
    } finally { release(); }
    const { finalSeq } = this.meta;
    const closedSockets = this.fanout.kickAllSockets(4410, "scope_deleted", { type: "scope_revoked", scopeKey: this.opts.scopeKey, reason: "scope_deleted" });
    this.fanout.dispose();
    clearTimeout(this.timer);
    await this.drain?.catch(() => {});
    await this.sequencer.waitForBackgroundWork();
    if (this.meta.state !== "deleted") {
      await this.store.put(this.marker, JSON.stringify({ finalSeq }), { onlyIf: { absent: true } });
      this.state.clear();
      await this.save({ state: "deleted" });
    }
    return { closedSockets, finalSeq };
  }
  async finishDeletion(sink = this.opts.searchProjection?.sink) {
    if (this.meta.state !== "deleted" || this.meta.sweepComplete) return;
    return this.finishing ??= this.finish(sink).catch(err => {
      this.schedule(this.retryMs);
      throw err;
    }).finally(() => { this.finishing = undefined; });
  }
  private finishing?: Promise<void>;
  private async finish(sink?: SearchProjectionSink) {
    const { workspaceId, scopeKey, keyPrefixMode } = this.opts;
    if (!this.meta.searchDeleteAcked) {
      await sink?.emit({ kind: "scopeDelete", workspaceId, scopeKey, sourceSeq: this.meta.finalSeq, emittedAtMs: Date.now() });
      await this.save({ searchDeleteAcked: true });
    }
    const delay = (this.meta.sweepAfterMs ?? 0) - Date.now();
    if (delay > 0) return this.schedule(delay);
    await sweepDeletedScopePrefix({ workspaceId, scopeKey, keyPrefixMode, objectStore: this.store });
    if (this.state instanceof ObjectScopeStateStore) {
      await this.store.delete(pendingScopeDeletionPrefix(keyPrefixMode) + scopeStoragePrefix(workspaceId, scopeKey, keyPrefixMode));
    }
    this.meta.sweepComplete = true;
    if (this.state instanceof DoSqliteScopeStateStore) await this.state.save(this.meta);
  }
  dispose() { this.stopped = true; this.outboxRunner.stop(); clearTimeout(this.timer); this.fanout.dispose(); }
}

export interface DeleteScopeParams {
  workspaceId: string;
  scopeKey: string;
  room: ScopedRoomClient;
  objectStore: ObjectStoreLike;
  keyPrefixMode?: KeyPrefixMode;
  searchSink?: SearchProjectionSink;
  gracePeriodMs?: number;
}

export async function sweepDeletedScopePrefix({ workspaceId, scopeKey, objectStore, keyPrefixMode }: Omit<DeleteScopeParams, "room">) {
  parseScopeKey(scopeKey);
  if (!await objectStore.get(scopeTombstoneKey(workspaceId, scopeKey, keyPrefixMode))) throw new Error("scope is not deleted");
  const prefix = `${scopeStoragePrefix(workspaceId, scopeKey, keyPrefixMode)}/`;
  for (;;) {
    const page = await objectStore.list({ prefix, limit: 500 });
    if (!page.objects.length) break;
    await objectStore.delete(page.objects.map(o => o.key));
    if (!page.truncated) break;
  }
}

export async function deleteScope(params: DeleteScopeParams) {
  const result = await params.room.destroyScope(params.gracePeriodMs);
  await params.room.finishDeletion(params.searchSink);
  return result;
}
