import { parseScopeKey } from "./decorators.ts";
import type { HostSyncTabParams } from "./host-sync.ts";
import type { OpfsWorkerHost } from "./opfs-worker.ts";
import { decodeRow, decodeRows, encodeRows } from "./row-codec.ts";
import { RETRY_RESET_MS, retryDelay } from "./retry.ts";
import { syncFetchSignal, SyncHttpError, type SyncTransport } from "./transport.ts";
import { isRowDeleted, type RowKey, type ServerBatch, type StreamRelayFrame, type MutationOp } from "./types.ts";

export interface ScopeSyncStatus {
  state: "detached" | "bootstrapping" | "catchingUp" | "live" | "revoked" | "error" | "evicting";
  error: string | null;
}

class Slot implements ScopeSyncStatus {
  state: ScopeSyncStatus["state"] = "detached";
  error: string | null = null;
  tabs = new Set<string>();
  transport?: SyncTransport;
  unsub: Array<() => void> = [];
  sent = new Set<string>();
  generation = 0;
  attempt = 0;
  /** When it went live, `Infinity` while it is not. */
  since = Infinity;
  timer?: ReturnType<typeof setTimeout>;
  retry?: ReturnType<typeof setTimeout>;
  /** Reads the scope's log up to there, while it is live. */
  catchUp?: (target: number) => Promise<void>;
  constructor(readonly key: string, readonly host: OpfsWorkerHost) {}
  pending() { return this.host.liveWrites().filter(p => p.scopeKey === this.key); }
  drafts() { return this.host.draftWrites().filter(p => p.scopeKey === this.key); }
}

function affected(op: MutationOp): RowKey[] {
  return op.op === "batch" ? op.ops.flatMap(affected) : [{ model: op.model, id: op.id }];
}

/** A socket owns its own inbox. Only publishing an answer waits on other sources. */
export class ScopeSources {
  private slots = new Map<string, Slot>();
  /** When the last tab left each scope, saved with the replica: past `limit`, the one left first goes. */
  left: Record<string, number> = {};
  /** Which data the rows of each scope are of (`SyncHead.dataIds`), saved with them. */
  dataIds: Record<string, string> = {};
  constructor(private deps: {
    transport(key: string): SyncTransport;
    params(): HostSyncTabParams;
    online(): boolean;
    publish(fn: () => Promise<void>): Promise<void>;
    apply(host: OpfsWorkerHost, batch: ServerBatch, key: string): Promise<void>;
    status(): void;
    flush(): void;
    relay(frame: StreamRelayFrame): void;
    clear(key: string, rows?: RowKey[], seq?: number): void;
    limit(): number;
    grace(): number;
    /** The rows of a scope are about to be replaced: those of models that load in parts leave. */
    replacing(key: string): void;
    /** Its rows left the replica. */
    removed(key: string): void;
    /** The server can answer queries of the scope from now on. */
    live(key: string): void;
  }) {}

  /** The connection that answers queries of a live scope. */
  live(key: string): SyncTransport | undefined {
    const s = this.slots.get(key);
    return s?.state === "live" ? s.transport : undefined;
  }

  /**
   * An answer of the server joins the rows of its scope. The scope first follows its log up to the
   * answer: an older event would otherwise come after the rows it is already in.
   */
  async hydrate(key: string, headSeq: number, write: () => Promise<void>): Promise<void> {
    const s = this.slots.get(key), gen = s?.generation;
    if (!s?.catchUp || s.state !== "live") throw new Error("the scope closed");
    await s.catchUp(headSeq);
    await this.deps.publish(async () => {
      // Its rows may have left with the access to it.
      if (gen !== s.generation) throw new Error("the scope closed");
      await write();
    });
  }

  status(): Record<string, ScopeSyncStatus> {
    return Object.fromEntries([...this.slots].map(([key, { state, error }]) => [key, { state, error }]));
  }

  private slot(host: OpfsWorkerHost, key: string) {
    let s = this.slots.get(key);
    if (!s) {
      if (!host.scopeModels(key).length) throw new Error(`Unknown scope: ${key}`);
      this.slots.set(key, s = new Slot(key, host));
    }
    return s;
  }

  attach(host: OpfsWorkerHost, tab: string, key: string) {
    const s = this.slot(host, key);
    clearTimeout(s.timer);
    s.tabs.add(tab);
    if (s.state === "revoked") this.set(s, "detached");
    this.start(s);
  }

  detach(tab: string, key: string) {
    const s = this.slots.get(key);
    if (!s?.tabs.delete(tab)) return;
    if (s.tabs.size || s.pending().length) return;
    const close = () => {
      if (s.state === "revoked" || s.state === "evicting" || s.pending().length) return;
      this.close(s);
      this.leave(s);
    };
    if (this.deps.grace() && s.state === "live") s.timer = setTimeout(close, this.deps.grace());
    else close();
  }

  private leave({ key, host }: Slot) {
    this.left[key] = Date.now();
    host.noteChanged();
    this.trim(host);
  }

  releaseTab(tab: string) { for (const key of this.slots.keys()) this.detach(tab, key); }
  stop() {
    for (const s of this.slots.values()) if (s.state !== "evicting" && s.state !== "revoked") this.close(s);
  }
  /** The saved data was cleared: the scopes and their names were the last user's. */
  clear() {
    for (const s of this.slots.values()) this.close(s);
    this.slots.clear();
    this.left = {};
    this.dataIds = {};
  }
  resume(host: OpfsWorkerHost) {
    for (const s of this.slots.values()) if (s.tabs.size) this.start(s);
    this.sendPending(host);
  }
  sendPending(host: OpfsWorkerHost) {
    for (const key of new Set(host.liveWrites().map(p => p.scopeKey))) {
      if (!key) continue;
      const s = this.slot(host, key);
      if (s.state === "live") this.send(s);
      else this.start(s);
    }
  }

  private send(s: Slot) {
    const gen = s.generation;
    const pending = s.pending();
    const todo = pending.filter(p => !s.sent.has(p.clientEventId));
    if (!pending.length && !s.tabs.size && !s.timer) {
      this.close(s);
      this.leave(s);
    }
    if (!todo.length) return;
    for (const p of todo) s.sent.add(p.clientEventId);
    void s.transport!.sendMutations(todo).then(sent => {
      if (sent === false) throw new Error("scope disconnected");
    }).catch(err => this.fail(s, gen, err));
  }

  private set(s: Slot, state: Slot["state"], error: string | null = null) {
    s.state = state;
    s.error = error;
    this.deps.status();
  }
  private close(s: Slot) {
    s.generation++;
    clearTimeout(s.timer);
    s.timer = undefined;
    clearTimeout(s.retry);
    for (const off of s.unsub.splice(0)) off();
    s.transport?.disconnect();
    s.transport = undefined;
    s.catchUp = undefined;
    s.sent.clear();
    this.deps.clear(s.key);
    this.set(s, "detached");
  }

  private fail(s: Slot, gen: number, err: unknown) {
    if (s.generation !== gen) return;
    if (err instanceof SyncHttpError && [403, 410].includes(err.status)) return this.remove(s, true);
    this.close(s);
    if (Date.now() - s.since >= RETRY_RESET_MS) s.attempt = 0;
    s.since = Infinity;
    this.set(s, "error", String(err));
    s.retry = setTimeout(() => {
      this.set(s, "detached");
      this.start(s);
    }, retryDelay(s.attempt++, 250, 30_000));
  }

  private start(s: Slot) {
    if (!this.deps.online() || s.state !== "detached" || (!s.tabs.size && !s.pending().length)) return;
    const gen = ++s.generation;
    void this.open(s, gen).catch(err => this.fail(s, gen, err));
  }

  private async open(s: Slot, gen: number) {
    const { host, key } = s;
    let signal: AbortSignal | undefined;
    const current = () => gen === s.generation && !signal?.aborted;
    const cursor = () => host.scopeSeqs[key] ?? 0;
    this.set(s, cursor() ? "catchingUp" : "bootstrapping");
    const transport = s.transport = this.deps.transport(key);
    const params = this.deps.params();
    const inbox: (ServerBatch | StreamRelayFrame)[] = [];
    const load = async () => {
      const request = syncFetchSignal(signal, undefined, false);
      const boot = await transport.fetchBootstrap(params.syncGroups, host.schemaVersion, request, host.scopeModels(key).some(m => m.scope!.load === "partial"));
      request.throwIfAborted();
      if (!current()) return;
      await this.deps.publish(async () => {
        if (!current()) return;
        this.deps.replacing(key);
        await host.replaceScopeConfirmed(key, encodeRows(boot.rows), boot.headSeq);
        this.deps.clear(key);
        this.deps.flush();
      });
    };
    const snapshot = () => transport.whileLoading?.(load) ?? load();
    const apply = (batch: ServerBatch) => this.deps.publish(async () => {
      if (!current()) return;
      await this.deps.apply(host, batch, key);
      const answered = (id?: string | null) => { if (id && s.sent.delete(id)) s.attempt = 0; };
      for (const ev of batch.events) {
        this.deps.clear(key, affected(ev.op), ev.seq);
        answered(ev.clientEventId);
      }
      for (const id of batch.ackedClientEventIds ?? []) answered(id);
      for (const r of batch.rejected) answered(r.clientEventId);
      this.deps.status();
    });
    const catchUp = async (target?: number) => {
      let replaced = false;
      while (current() && (target === undefined || cursor() < target)) {
        const from = cursor();
        const request = syncFetchSignal(signal);
        const page = await transport.fetchDelta?.(from, params.syncGroups, { signal: request, schemaVersion: host.schemaVersion, through: target === undefined ? undefined : { headSeq: target } });
        request.throwIfAborted();
        if (!current()) return;
        if (!page || page.rebootstrapRequired || page.rebootstrapPartitions?.length || page.headSeq < from) {
          if (replaced) throw new Error("repeated scope snapshot behind hello");
          replaced = true;
          await snapshot();
          if (target === undefined || !current()) return;
          if (cursor() <= from) throw new Error("scope snapshot made no progress");
          continue;
        }
        await apply(page);
        if (!page.hasMore && target === undefined) return;
        if (cursor() <= from) throw new Error("scope delta made no progress");
      }
    };
    let draining = false;
    const drain = async (handshake = false) => {
      if (draining) return;
      draining = true;
      while (current() && inbox.length) {
        const b = inbox.shift()!;
        if ("baseSeq" in b) {
          this.deps.relay(b);
          continue;
        }
        const prev = Math.max(b.prevSeq ?? 0, b.prevPartitionSeqs?.[`$scope:${key}`] ?? 0);
        if (prev > cursor()) await catchUp(prev);
        if (!current()) return;
        if (prev > cursor()) throw new Error("gap in scope stream");
        await apply(b);
      }
      draining = false;
      if (!current() || handshake) return;
      const opened = s.state !== "live";
      if (opened) s.since = Date.now();
      s.catchUp = catchUp;
      this.set(s, "live");
      if (opened) this.deps.live(key);
      this.send(s);
    };
    // A preview can arrive before the durable row update reaches the tabs.
    const enqueue = (b: ServerBatch | StreamRelayFrame) => {
      inbox.push(b);
      if (s.state === "live") void drain().catch(err => this.fail(s, gen, err));
    };
    s.unsub.push(transport.onServerBatch(enqueue));
    if (transport.onStreamRelay) s.unsub.push(transport.onStreamRelay(frame => {
      if (current() && frame.scopeKey === key) enqueue(frame);
    }));
    if (transport.onScopeRevoked) s.unsub.push(transport.onScopeRevoked(() => { if (gen === s.generation) this.remove(s, true); }));
    let connected = false;
    if (transport.onConnectionState) s.unsub.push(transport.onConnectionState((state, reason) => {
      if (state === "connected") connected = true;
      if (connected && state === "disconnected") queueMicrotask(() => this.fail(s, gen, reason ?? state));
    }));
    try {
      await transport.connect({ ...params, lastSeq: cursor(), subscriptions: [],
        repair: async (_groups, target, attempt) => {
          signal = attempt;
          const dataId = target?.dataIds?.[""];
          if (!cursor() || (dataId && dataId !== this.dataIds[key])) {
            await snapshot();
            if (!current()) return;
            // Not before the rows are of that data: a load that fails is tried again.
            if (dataId) {
              this.dataIds[key] = dataId;
              host.noteChanged();
            }
            if (!target) return;
          }
          // A server that is behind this replica lost its newest events: only an answer without a target says so.
          await catchUp(target && target.headSeq < cursor() ? undefined : target?.headSeq);
        },
        drained: () => drain(true),
      });
    } catch (err) {
      // Browsers hide the HTTP status of a failed WebSocket upgrade. A
      // one-event delta distinguishes revoked access from an outage.
      if (current() && !(err instanceof SyncHttpError)) {
        const diagnostic = new AbortController();
        const timeout = setTimeout(() => diagnostic.abort(), 1000);
        s.unsub.push(() => diagnostic.abort());
        try {
          await transport.fetchDelta?.(cursor(), params.syncGroups, {
            schemaVersion: host.schemaVersion, limit: 1, signal: diagnostic.signal,
          });
        } finally { clearTimeout(timeout); }
      }
      throw err;
    }
    if (!current()) return;
    await drain();
  }

  parentsChanged(host: OpfsWorkerHost, keys?: RowKey[]) {
    for (const key of new Set([...Object.keys(host.scopeSeqs), ...this.slots.keys()])) {
      const { id } = parseScopeKey(key);
      const model = host.scopeModels(key)[0]?.scope?.parent;
      if (!model || (keys && !keys.some(k => k.model === model && k.id === id))) continue;
      const row = host.engine!.getConfirmed!(model, id);
      if (!row || isRowDeleted(decodeRow(row))) this.remove(this.slot(host, key), true);
    }
  }

  /** The server ended the user's access: the scopes that are open close until a tab attaches them again. */
  revokeOpen() {
    for (const s of this.slots.values()) if (s.transport) this.remove(s, true);
  }

  private trim(host: OpfsWorkerHost) {
    const keys = Object.keys(host.scopeSeqs);
    if (keys.length <= this.deps.limit()) return;
    const age = (key: string) => this.left[key] ?? 0;
    for (const key of keys.sort((a, b) => age(a) - age(b))) {
      const s = this.slot(host, key);
      if (s.state === "evicting") return;
      if (s.state !== "detached" || s.tabs.size || s.pending().length || s.drafts().length) continue;
      this.remove(s, false);
      return;
    }
  }

  private remove(s: Slot, revoke: boolean) {
    if (s.state === "revoked" || (s.state === "evicting" && !revoke)) return;
    this.close(s);
    this.set(s, "evicting");
    const { host, key, generation } = s;
    void this.deps.publish(async () => {
      if (generation !== s.generation) return;
      delete this.left[key];
      delete this.dataIds[key];
      await host.forgetScope(key);
      if (generation !== s.generation) return;
      const writes = [...s.pending(), ...s.drafts()];
      if (!writes.length || revoke) {
        this.deps.removed(key);
        const { id } = parseScopeKey(key);
        const fks = new Map(host.scopeModels(key).map(m => [m.name, m.scope!.foreignKey]));
        const keys = writes.flatMap(w => affected(w.op));
        for (const r of decodeRows(host.engine!.exportConfirmedRows!(true))) {
          const fk = fks.get(r.key.model);
          if (fk && r.row.fields[fk]?.value === id) keys.push(r.key);
        }
        if (keys.length) await host.evictRows(keys);
        this.deps.flush();
      }
      this.set(s, revoke ? "revoked" : "detached");
      if (!revoke) this.start(s);
      this.trim(host);
    }).catch(err => this.set(s, "error", String(err)));
  }
}
