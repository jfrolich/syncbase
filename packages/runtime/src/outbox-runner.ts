import { parseScopeKey, type ServerBatch, type StreamRelayFrameV2 } from "@syncbase/client";
import { encodeTuple, fingerprint, LeaseLostError, truncateError, type OutboxContext, type OutboxFilter,
  type OutboxHandler, type OutboxOptions, type OutboxRunOutcome, type OutboxStage, type OutboxWrite,
  type StoredJob, type WorkspaceCommand } from "./outbox.ts";

export interface OutboxTransaction {
  write?: OutboxWrite;
  receipt?: { key: string; fingerprint: string; jobId?: string };
  terminal?: boolean;
  streams?: ReadonlyMap<string, number>;
  verify?(): void;
  stage?(stage: OutboxStage): void | Promise<void>;
}

export interface OutboxHost {
  /** Custom host scheduling (DO alarms or cluster activation) instead of starting at restore. */
  manualStart?: boolean;
  changed?(): void;
  admit?<T>(run: () => Promise<T>): Promise<T>;
  beforeAppend?(deadline: number): Promise<void>;
  workspaceCommand?(scopeKey: string, command: WorkspaceCommand): Promise<ServerBatch>;
  relay?(frame: StreamRelayFrameV2): void;
}

interface Source extends Pick<OutboxContext, "workspaceId" | "scopeKey" | "getRow" | "query"> {
  jobs: ReadonlyMap<string, StoredJob>;
  transact(tx: OutboxTransaction): Promise<ServerBatch>;
  snapshot<T>(fn: () => T | Promise<T>): Promise<T>;
  waitUntil?(task: Promise<unknown>): void;
}

function order(a: StoredJob, b: StoredJob) {
  return a.deliverAt - b.deliverAt || a.commitPosition - b.commitPosition || a.emitOrdinal - b.emitOrdinal;
}

function done(job: StoredJob, donePosition: number): StoredJob {
  return { ...job, status: "done", payload: null, lastError: undefined, donePosition, updatedAt: Date.now(),
    leaseToken: "", leaseExpiresAt: 0, interrupted: false };
}

function accepted(result: ServerBatch) {
  if (result.rejected.length) throw new Error(result.rejected[0]!.reason);
  return result;
}

export class OutboxRunner {
  private readonly active = new Map<string, { job: StoredJob; controller: AbortController }>();
  private timer?: ReturnType<typeof setTimeout>;
  private pumping?: Promise<void>;
  private stopped = false;
  private draining = false;
  private missingAt = 0;
  private readonly concurrency: number;

  constructor(private source: Source, private options?: OutboxOptions, private host?: OutboxHost) {
    this.concurrency = options?.concurrency ?? (source.scopeKey ? 16 : 4);
    if (!Number.isSafeInteger(this.concurrency) || this.concurrency < 1) throw new Error("invalid outbox concurrency");
    const registered = new Set<string>();
    for (const h of options?.handlers ?? []) {
      const key = encodeTuple([h.topic, String(h.version ?? 1)]);
      if (registered.has(key)) throw new Error(`duplicate outbox handler: ${key}`);
      registered.add(key);
      if (!h.topic || !Number.isSafeInteger(h.version ?? 1) || !Number.isSafeInteger(h.leaseMs ?? 60000) ||
          (h.leaseMs ?? 60000) <= 0) throw new Error("invalid outbox handler");
    }
  }

  private handler(job: StoredJob) {
    return this.options?.handlers.find(h => h.topic === job.topic && (h.version ?? 1) === job.version);
  }

  private report(error: unknown, id?: string) {
    try { this.options?.onReport?.(error, id); } catch { /* Diagnostics cannot change settlement. */ }
  }

  private schedule() {
    const now = Date.now();
    let next = Infinity, running = 0;
    const lanes = new Set<string>();
    const ready: StoredJob[] = [], expired: StoredJob[] = [];
    for (const job of this.source.jobs.values()) {
      if (job.status === "running") {
        if (job.leaseExpiresAt <= now) expired.push(job);
        else {
          running++;
          if (job.lane) lanes.add(job.lane);
        }
        next = Math.min(next, job.leaseExpiresAt);
      } else if (job.status === "pending") {
        if (job.deliverAt > now) next = Math.min(next, job.deliverAt);
        else if (!this.handler(job)) next = Math.min(next, this.missingAt || now);
        else ready.push(job);
      }
    }
    const candidate = running < this.concurrency && ready.sort(order).find(j => !j.lane || !lanes.has(j.lane));
    if (candidate) next = Math.min(next, candidate.deliverAt);
    return { next, candidate, expired };
  }

  nextWakeAt() {
    if (this.stopped && !this.draining) return undefined;
    const at = this.schedule().next;
    return Number.isFinite(at) ? at : undefined;
  }
  hasActiveOrDueWork() { return !this.stopped && (this.active.size > 0 || this.schedule().next <= Date.now()); }

  changed() {
    if (this.stopped || this.draining) return;
    if (this.host?.changed) return this.host.changed();
    clearTimeout(this.timer);
    const at = this.nextWakeAt();
    if (at === undefined) return;
    this.timer = setTimeout(() => void this.wake().catch(err => this.report(err)), Math.max(0, Math.min(2147483647, at - Date.now())));
    this.timer.unref?.();
  }

  capture(lanes: Set<string>) {
    const captured = [...this.active.values()].filter(({ job }) => job.lane && lanes.has(job.lane));
    return () => { for (const { controller } of captured) controller.abort(); };
  }

  wake(): Promise<void> {
    if (this.stopped || this.draining) return Promise.resolve();
    return this.pumping ??= this.pump().finally(() => { this.pumping = undefined; this.changed(); });
  }

  private recover(job: StoredJob, drain: boolean): StoredJob {
    const handler = this.handler(job);
    const unsafe = job.replay === "unsafe" || handler?.replay === "unsafe";
    const restarts = job.restarts + (drain ? 0 : 1);
    const dead = !drain && restarts >= (handler?.restartLimit ?? 5);
    return { ...job, status: dead ? "dead" : "pending", interrupted: job.interrupted || unsafe,
      replay: unsafe ? "unsafe" : "safe", restarts, leaseToken: "", leaseExpiresAt: 0,
      lastError: dead ? "restart_limit" : job.lastError, updatedAt: Date.now() };
  }

  private async pump() {
    if (this.missingAt <= Date.now()) this.missingAt = Date.now() + 300000;
    while (!this.stopped && !this.draining) {
      let claimed: StoredJob | undefined;
      const reclaimed: StoredJob[] = [];
      if (this.schedule().next > Date.now()) return;
      // Select again under the source commit lock. A heartbeat or settlement can win the race.
      await this.source.transact({ stage: stage => {
        if (this.draining || this.stopped) return;
        const { candidate, expired } = this.schedule();
        if (expired.length) {
          for (const job of expired) {
            stage.changes.set(job.id, this.recover(job, false));
            reclaimed.push(job);
          }
        } else if (candidate) {
          const h = this.handler(candidate)!;
          const now = Date.now();
          claimed = { ...candidate, status: "running", leaseToken: crypto.randomUUID(),
            leaseExpiresAt: now + (h.leaseMs ?? 60000), updatedAt: now,
            replay: candidate.replay === "unsafe" ? "unsafe" : h.replay ?? "safe" };
          stage.changes.set(candidate.id, claimed);
        }
      } });
      for (const job of reclaimed) {
        this.active.get(job.leaseToken)?.controller.abort();
        this.active.delete(job.leaseToken);
      }
      if (claimed && !this.stopped) {
        const job = claimed;
        if (this.source.jobs.get(job.id)?.leaseToken !== job.leaseToken || job.leaseExpiresAt <= Date.now()) continue;
        const controller = new AbortController();
        this.active.set(job.leaseToken, { job, controller });
        if (this.draining) return;
        const task = this.invoke(job, this.handler(job)!, controller.signal).catch(err => this.report(err, job.id))
          .finally(() => { this.active.delete(job.leaseToken); this.changed(); });
        this.source.waitUntil?.(task);
      } else if (!reclaimed.length) return;
    }
  }

  private async invoke(job: StoredJob, h: OutboxHandler, signal: AbortSignal) {
    const { workspaceId, scopeKey } = this.source;
    const lease = () => {
      const current = this.source.jobs.get(job.id);
      if (this.stopped || this.draining || current?.status !== "running" || current.leaseToken !== job.leaseToken ||
          current.leaseExpiresAt <= Date.now()) throw new LeaseLostError();
      return current;
    };
    let settled = false;
    const streams = new Map<string, number>();
    const watermarks = new Map<string, number>();
    const misuse = () => this.report(new Error("outbox_already_settled"), job.id);
    const finish = async (outcome: OutboxRunOutcome, ambiguous = false) => {
      if (settled) return misuse();
      await this.source.transact({ verify: lease, stage: stage => {
        const current = lease();
        const now = Date.now();
        if (outcome.kind === "ack") return void stage.changes.set(job.id, done(current, stage.position));
        const attempts = job.attempts + (outcome.kind === "nack" && outcome.countAttempt === false ? 0 : 1);
        const dead = outcome.kind === "dead" || (!ambiguous && attempts >= (h.maxAttempts ?? 5));
        const delay = Math.min(h.backoffMaxMs ?? 60000, (h.backoffBaseMs ?? 1000) * 2 ** Math.max(0, attempts - 1));
        const deliverAt = outcome.kind === "nack" ? outcome.deliverAt ?? now + delay : now;
        if (!Number.isSafeInteger(deliverAt)) throw new Error("invalid deliverAt");
        stage.changes.set(job.id, { ...current, status: dead ? "dead" : "pending", attempts,
          interrupted: job.interrupted || ambiguous, deliverAt, updatedAt: now, leaseExpiresAt: 0, leaseToken: "",
          lastError: outcome.error && truncateError(outcome.error, this.options?.maxLastErrorBytes) });
      } });
      settled = true;
    };
    const commit = async (write: OutboxWrite, terminal: boolean) => {
      const operationId = write.operationId ?? (terminal ? "terminal" : undefined);
      if (!operationId || typeof operationId !== "string") throw new Error("operationId required");
      if (settled) misuse();
      const key = encodeTuple(["outbox", job.id, operationId]);
      const copy = structuredClone(write);
      const hash = await fingerprint({ terminal, mutations: copy.mutations, command: copy.command });
      const result = accepted(await this.source.transact({ write: copy, terminal, streams, verify: lease,
        receipt: { key, fingerprint: hash, jobId: job.id },
        stage: stage => { if (terminal) stage.changes.set(job.id, done(lease(), stage.position)); } }));
      if (terminal) settled = true;
      else if (scopeKey && copy.mutations) {
        // A receipt replay returns the original head but no events. Each primitive has one sequence.
        let seq = result.headSeq - copy.mutations.length;
        for (const op of copy.mutations) {
          seq++;
          if (op.op !== "patch") continue;
          for (const [field, value] of Object.entries(op.fields)) {
            if (typeof value === "string") streams.set(encodeTuple([op.model, op.id, field]), seq);
          }
        }
      }
      return result;
    };
    const ctx: OutboxContext = {
      workspaceId, scopeKey, scopeId: scopeKey && parseScopeKey(scopeKey).id, signal, now: () => Date.now(),
      getRow: this.source.getRow, query: this.source.query,
      stream: async frame => this.source.snapshot(async () => {
        lease();
        if (!scopeKey || !this.host?.relay) throw new Error("stream requires a scoped room");
        const { model, id, field, streamId, streamSeq } = frame;
        const key = encodeTuple([model, id, field]);
        const fence = (await this.source.getRow(model, id))?.fieldStreamFence?.[field];
        lease();
        if (streams.get(key) !== streamId || fence?.streamId !== streamId || fence?.state !== "open") throw new Error("stream_closed");
        const incarnation = encodeTuple([key, String(streamId)]);
        if (!Number.isSafeInteger(streamSeq) || streamSeq <= (watermarks.get(incarnation) ?? -1)) throw new Error("invalid streamSeq");
        watermarks.set(incarnation, streamSeq);
        this.host.relay({ model, id, field, value: frame.value, streamId, streamSeq,
          scopeKey, userId: "_outbox", clientId: "_outbox", timestampMs: Date.now() });
      }),
      commit: write => commit(write, false), commitAndAck: write => commit(write, true),
      heartbeat: async () => {
        await this.source.transact({ verify: lease, stage: stage => {
          const now = Date.now();
          stage.changes.set(job.id, { ...lease(), updatedAt: now, leaseExpiresAt: now + (h.leaseMs ?? 60000) });
        } });
      },
      ack: () => finish({ kind: "ack" }), nack: opts => finish({ ...opts, kind: "nack" }),
      deadLetter: error => finish({ kind: "dead", error }),
      workspace: scopeKey && this.host?.workspaceCommand ? { commitCommand: async command => {
        const { request } = await this.source.snapshot(() => { lease(); return { request: this.host!.workspaceCommand!(scopeKey, command) }; });
        return accepted(await request);
      } } : undefined,
    };
    try {
      if (job.interrupted && !h.onInterrupted) return await ctx.deadLetter("interrupted_unhandled");
      const result = await (job.interrupted ? h.onInterrupted! : h.run)(structuredClone(job), ctx);
      if (settled) { if (result) misuse(); return; }
      if (result) await finish(result);
      else await ctx.nack({ error: "outbox_unsettled" });
    } catch (err) {
      if (settled) return misuse();
      if (err instanceof LeaseLostError || this.stopped || this.draining) return;
      const error = err instanceof Error ? err.message : String(err);
      const kind = h.classifyError?.(err) ?? (job.replay === "unsafe" ? "ambiguous" : "retry");
      if (kind === "permanent") await ctx.deadLetter(error);
      else if (kind === "ambiguous" && !job.interrupted) await finish({ kind: "nack", deliverAt: Date.now(), error, countAttempt: false }, true);
      else await ctx.nack({ error });
    }
  }

  async drain() {
    this.draining = true;
    clearTimeout(this.timer);
    // In-flight callbacks may leave `active` while the final claim finishes.
    const attempts = new Map(this.active);
    await this.pumping;
    for (const [token, attempt] of this.active) attempts.set(token, attempt);
    if (attempts.size && !this.stopped) await this.source.transact({ stage: stage => {
      for (const { job } of attempts.values()) {
        const current = this.source.jobs.get(job.id);
        if (current?.leaseToken === job.leaseToken) stage.changes.set(job.id, this.recover(current, true));
      }
    } });
    this.stop();
  }

  stop() {
    this.stopped = true;
    clearTimeout(this.timer);
    for (const { controller } of this.active.values()) controller.abort();
    this.active.clear();
  }

  private async authorize(principal: unknown) {
    const { workspaceId, scopeKey } = this.source;
    if (!await this.options?.authorizeAdmin?.(principal, { workspaceId, scopeKey })) throw new Error("forbidden: outbox admin required");
  }

  async listOutbox(filter: OutboxFilter = {}, principal?: unknown) {
    await this.authorize(principal);
    return this.source.snapshot(() => {
      const rows = [...this.source.jobs.values()].filter(j => (!filter.status || j.status === filter.status) &&
        (!filter.topic || j.topic === filter.topic) && (!filter.lane || j.lane === filter.lane) && (!filter.cursor || j.id > filter.cursor))
        .sort((a,b) => a.id < b.id ? -1 : 1);
      const jobs = rows.slice(0, Math.max(1, filter.limit ?? 100)).map(j => ({ ...structuredClone(j), missingHandler: !this.handler(j) }));
      return { jobs, cursor: rows.length > jobs.length ? jobs.at(-1)?.id : undefined };
    });
  }

  async replayDeadLetter(id: string, options: { mode: "reconcile" | "fresh" }, principal?: unknown) {
    await this.authorize(principal);
    const next = options.mode === "fresh" ? crypto.randomUUID() : id;
    await this.source.transact({ stage: async stage => {
      const job = this.source.jobs.get(id);
      if (job?.status !== "dead") throw new Error("not a dead letter");
      if (next !== id) {
        stage.changes.set(id, done(job, stage.position));
        await stage.emit([{ ...job, id: next, deliverAt: Date.now() }], [], job.domainSeq);
      } else {
        const unsafe = job.replay === "unsafe" || this.handler(job)?.replay === "unsafe";
        stage.changes.set(id, { ...job, status: "pending", updatedAt: Date.now(), deliverAt: Date.now(), interrupted: job.interrupted || unsafe });
      }
    } });
    return next;
  }

  async purgeDeadLetter(id: string, principal?: unknown) {
    await this.authorize(principal);
    await this.source.transact({ stage: stage => {
      const job = this.source.jobs.get(id);
      if (job?.status !== "dead") throw new Error("not a dead letter");
      stage.changes.set(id, done(job, stage.position));
    } });
  }
}
