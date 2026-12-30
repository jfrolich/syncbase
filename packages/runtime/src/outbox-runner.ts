import { isRowDeleted, parseScopeKey, type RemoteJobAnswer, type RemoteJobRequest, type ServerBatch, type StreamRelayFrame } from "@syncbase/client";
import { clientEvents } from "./pack.ts";
import type { CommandReceipt } from "./host-adapters.ts";
import { encodeTuple, fingerprint, LeaseLostError, truncateError, type OutboxContext, type OutboxFilter,
  type OutboxHandler, type OutboxOptions, type OutboxRunOutcome, type OutboxStage, type OutboxWrite,
  type JobPosition, type OutboxWorker, type StoredJob, type WorkspaceCommand } from "./outbox.ts";

export interface OutboxTransaction {
  write?: OutboxWrite;
  receipt?: Pick<CommandReceipt, "key" | "fingerprint" | "jobId" | "latest">;
  terminal?: boolean;
  verify?(): void;
  stage?(stage: OutboxStage): void | Promise<void>;
}

export interface OutboxHost {
  /** Custom host scheduling (DO alarms or cluster activation) instead of starting at restore. */
  manualStart?: boolean;
  changed?(): void;
  admit?<T>(run: () => Promise<T>): Promise<T>;
  beforeAppend?(deadline: number): Promise<void>;
  workspaceCommand?(scopeKey: string, command: WorkspaceCommand & { position?: JobPosition }): Promise<ServerBatch>;
  relay?(frame: StreamRelayFrame): void;
  /** Handlers get it as `ctx.scopeObject`. */
  scopeObject?: unknown;
}

interface Source extends Pick<OutboxContext, "workspaceId" | "scopeKey" | "getRow" | "query"> {
  jobs: ReadonlyMap<string, StoredJob>;
  readonly dataId?: string;
  transact(tx: OutboxTransaction): Promise<ServerBatch>;
  snapshot<T>(fn: () => T | Promise<T>): Promise<T>;
  waitUntil?(task: Promise<unknown>): void;
}

function order(a: StoredJob, b: StoredJob) {
  return a.deliverAt - b.deliverAt || a.commitPosition - b.commitPosition || a.emitOrdinal - b.emitOrdinal;
}

function done(job: StoredJob, donePosition: number): StoredJob {
  return { ...job, status: "done", payload: null, lastError: undefined, donePosition, updatedAt: Date.now(),
    leaseToken: "", leaseExpiresAt: 0, interrupted: false, aborted: undefined };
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
  private retryAt = 0;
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
          (h.leaseMs ?? 60000) <= 0 || !h.run === !h.remote || (h.remote && (h.onInterrupted || h.classifyError))) throw new Error("invalid outbox handler");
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
          if (!this.handler(job)?.remote) running++;
          if (job.lane) lanes.add(job.lane);
        }
        next = Math.min(next, job.leaseExpiresAt);
      } else if (job.status === "pending") {
        if (job.deliverAt > now) next = Math.min(next, job.deliverAt);
        else if (!this.handler(job)) next = Math.min(next, this.missingAt || now);
        else if (this.handler(job)!.remote) continue; // Waits for a worker to claim it.
        else ready.push(job);
      }
    }
    const candidate = running < this.concurrency && ready.sort(order).find(j => !j.lane || !lanes.has(j.lane));
    if (candidate) next = Math.min(next, candidate.deliverAt);
    return { next: Math.max(next, this.retryAt), candidate, expired };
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
    return this.pumping ??= this.pump().catch(error => {
      this.retryAt = Date.now() + 1000;
      throw error;
    }).finally(() => { this.pumping = undefined; this.changed(); });
  }

  private recover(job: StoredJob, drain: boolean): StoredJob {
    const handler = this.handler(job);
    const unsafe = job.replay === "unsafe" || handler?.replay === "unsafe";
    const restarts = job.restarts + (drain ? 0 : 1);
    const dead = !drain && restarts >= (handler?.restartLimit ?? 5);
    return { ...job, status: dead ? "dead" : "pending", interrupted: job.interrupted || unsafe,
      replay: unsafe ? "unsafe" : "safe", restarts, leaseToken: "", leaseExpiresAt: 0, aborted: undefined,
      lastError: dead ? "restart_limit" : job.lastError, updatedAt: Date.now() };
  }

  /** Commits a failed attempt. `next` checks the lease and runs again under the commit lock. */
  private async settle(handler: OutboxHandler | undefined, next: () => StoredJob, cause?: unknown) {
    const job = next();
    const tx: OutboxTransaction = { verify: next, stage: stage => void stage.changes.set(job.id, next()) };
    if (job.status !== "dead") return void await this.source.transact(tx);
    const { workspaceId, scopeKey } = this.source;
    let write: OutboxWrite | undefined;
    try {
      write = structuredClone(handler?.onDead?.(structuredClone(job),
        { workspaceId, scopeKey, scopeId: scopeKey && parseScopeKey(scopeKey).id }) || undefined);
      JSON.stringify(write); // Throws for a value that storage cannot save, such as a BigInt.
    } catch (err) {
      write = undefined;
      this.report(err, job.id);
    }
    const rejected = write && (await this.source.transact({ ...tx, write, terminal: true })).rejected[0];
    if (rejected) this.report(new Error(`onDead rejected: ${rejected.reason}`), job.id);
    if (!write || rejected) await this.source.transact(tx);
    this.report(new Error(`outbox_dead: ${job.topic}: ${job.lastError ?? "no error given"}`, { cause }), job.id);
  }

  private async pump() {
    if (this.missingAt <= Date.now()) this.missingAt = Date.now() + 300000;
    while (!this.stopped && !this.draining) {
      let claimed: StoredJob | undefined;
      const { next, expired } = this.schedule();
      if (next > Date.now()) return;
      for (const job of expired) {
        try {
          await this.settle(this.handler(job), () => {
            const current = this.source.jobs.get(job.id);
            if (this.draining || this.stopped || current?.leaseToken !== job.leaseToken ||
                current.leaseExpiresAt > Date.now()) throw new LeaseLostError();
            return this.recover(current, false);
          });
        } catch (err) {
          if (err instanceof LeaseLostError) continue;
          throw err;
        }
        this.active.get(job.leaseToken)?.controller.abort();
        this.active.delete(job.leaseToken);
      }
      // Select again under the source commit lock. A heartbeat or settlement can win the race.
      await this.source.transact({ stage: stage => {
        if (this.draining || this.stopped) return;
        const { candidate, expired } = this.schedule();
        if (candidate && !expired.length) {
          const h = this.handler(candidate)!;
          const now = Date.now();
          claimed = { ...candidate, status: "running", leaseEpoch: candidate.leaseEpoch + 1, leaseToken: crypto.randomUUID(),
            leaseExpiresAt: now + (h.leaseMs ?? 60000), updatedAt: now,
            replay: candidate.replay === "unsafe" ? "unsafe" : h.replay ?? "safe" };
          stage.changes.set(candidate.id, claimed);
        }
      } });
      if (claimed && !this.stopped) {
        const job = claimed;
        if (this.source.jobs.get(job.id)?.leaseToken !== job.leaseToken || job.leaseExpiresAt <= Date.now()) continue;
        const controller = new AbortController();
        this.active.set(job.leaseToken, { job, controller });
        if (this.draining) return;
        const task = this.invoke(job, this.handler(job)!, controller.signal).catch(err => this.report(err, job.id))
          .finally(() => { this.active.delete(job.leaseToken); this.changed(); });
        this.source.waitUntil?.(task);
      } else if (!expired.length) return;
    }
  }

  /** What an attempt may do while it holds the job's lease. */
  private attempt(job: StoredJob, h: OutboxHandler, signal: AbortSignal, streamed = 0) {
    const { workspaceId, scopeKey } = this.source;
    const lease = () => {
      const current = this.source.jobs.get(job.id);
      if (this.stopped || this.draining || current?.status !== "running" || current.leaseToken !== job.leaseToken ||
          current.leaseExpiresAt <= Date.now()) throw new LeaseLostError();
      return current;
    };
    const settle = (current: StoredJob, position: number) => ({ ...done(current, position), ...(h.remote && { settledWith: job.leaseToken }) });
    let settled = false;
    let streamSeq = streamed;
    const misuse = () => this.report(new Error("outbox_already_settled"), job.id);
    const finish = async (outcome: OutboxRunOutcome, ambiguous = false, cause?: unknown) => {
      if (settled) return misuse();
      if (outcome.kind === "ack") {
        await this.source.transact({ verify: lease, stage: stage => void stage.changes.set(job.id, settle(lease(), stage.position)) });
      } else await this.settle(h, () => {
        const current = lease();
        const now = Date.now();
        const counted = outcome.kind === "nack" && outcome.countAttempt !== false;
        const attempts = current.attempts + Number(counted);
        const dead = outcome.kind === "dead" || (counted && attempts >= (h.maxAttempts ?? 5));
        const delay = Math.min(h.backoffMaxMs ?? 60000, (h.backoffBaseMs ?? 1000) * 2 ** current.attempts);
        const deliverAt = outcome.kind === "nack" ? outcome.deliverAt ?? now + delay : now;
        if (!Number.isSafeInteger(deliverAt)) throw new Error("invalid deliverAt");
        return { ...current, attempts, status: dead ? "dead" : "pending",
          interrupted: job.interrupted || ambiguous, deliverAt, updatedAt: now, leaseExpiresAt: 0, leaseToken: "", aborted: undefined,
          lastError: outcome.error && truncateError(outcome.error, this.options?.maxLastErrorBytes) };
      }, cause);
      settled = true;
    };
    const commit = async (write: OutboxWrite, terminal: boolean) => {
      const operationId = write.operationId ?? (terminal ? "terminal" : undefined);
      if (!operationId || typeof operationId !== "string") throw new Error("operationId required");
      if (settled) misuse();
      const key = encodeTuple(["outbox", job.id, operationId]);
      const copy = structuredClone(write);
      const hash = await fingerprint({ terminal, mutations: copy.mutations, command: copy.command });
      const result = accepted(await this.source.transact({ write: copy, terminal, verify: lease,
        receipt: { key, fingerprint: hash, jobId: job.id },
        stage: stage => { if (terminal) stage.changes.set(job.id, settle(lease(), stage.position)); } }));
      if (terminal) settled = true;
      return result;
    };
    const ctx: OutboxContext = {
      workspaceId, scopeKey, scopeId: scopeKey && parseScopeKey(scopeKey).id, signal, now: () => Date.now(),
      getRow: this.source.getRow, query: this.source.query,
      stream: (model, id, field, value, expectedBaseSeq) => this.source.snapshot(async () => {
        lease();
        if (!scopeKey || !this.host?.relay) throw new Error("stream requires a scope");
        const row = await this.source.getRow(model, id);
        const attempt = lease().leaseEpoch;
        if (!row || isRowDeleted(row) || signal.aborted || (expectedBaseSeq !== undefined && row.updatedSeq !== expectedBaseSeq)) {
          throw new Error("stream_closed");
        }
        this.host.relay({ scopeKey, model, id, field, value, baseSeq: row.updatedSeq, attempt, streamSeq: ++streamSeq });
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
        const { commitPosition, emitOrdinal } = job;
        const sent = { ...command, position: { commitPosition, emitOrdinal, dataId: this.source.dataId } };
        const { request } = await this.source.snapshot(() => { lease(); return { request: this.host!.workspaceCommand!(scopeKey, sent) }; });
        return accepted(await request);
      } } : undefined,
      scopeObject: this.host?.scopeObject,
    };
    return { ctx, finish, misuse, settled: () => settled };
  }

  /** One call of a worker outside the server. The lease is checked by whatever it does. */
  async remote(worker: OutboxWorker, request: RemoteJobRequest): Promise<RemoteJobAnswer> {
    if (this.stopped || this.draining) throw new LeaseLostError();
    if (request.action === "claim") return { job: await this.claim(worker, request.topic, request.version ?? 1) };
    const job = this.source.jobs.get(request.id), h = job && this.handler(job);
    // A settled job has no payload to judge by. Whoever settled it may ask again: its commit finds the receipt.
    if (!h?.remote || !(job!.status === "done" ? job!.settledWith === request.leaseToken : h.remote.allow(worker, structuredClone(job!)))) throw new Error("forbidden");
    const held = { ...job!, leaseToken: request.leaseToken };
    const signal = new AbortController().signal;
    const { ctx } = this.attempt(held, h, signal, request.action === "stream" ? request.streamSeq - 1 : 0);
    let batch: ServerBatch | undefined;
    switch (request.action) {
      case "heartbeat": await ctx.heartbeat(); break;
      case "ack": await ctx.ack(); break;
      case "nack": await ctx.nack(request); break;
      case "deadLetter": await ctx.deadLetter(request.error); break;
      case "stream": await ctx.stream(request.model, request.row, request.field, request.value, request.expectedBaseSeq); break;
      case "commit": case "commitAndAck": {
        const { action, operationId, command } = request;
        if (!command || !h.remote.commands.includes(command.name)) throw new Error("forbidden");
        batch = action === "commit" ? await ctx.commit({ operationId, command }) : await ctx.commitAndAck({ operationId, command });
        break;
      }
      default: throw new Error("invalid job action");
    }
    return { aborted: !!this.source.jobs.get(request.id)?.aborted, ...(batch && { batch: { ...batch, events: clientEvents(batch.events) } }) };
  }

  /** Leases the first job of a topic that this worker may run. */
  private async claim(worker: OutboxWorker, topic: string, version: number) {
    await this.pumping?.catch(() => {}); // Leases that ran out go back first.
    let claimed: StoredJob | undefined;
    await this.source.transact({ stage: stage => {
      const now = Date.now();
      if (this.stopped || this.draining) return;
      const jobs = [...this.source.jobs.values()];
      const lanes = new Set(jobs.filter(j => j.status === "running" && j.lane).map(j => j.lane));
      const job = jobs.filter(j => j.status === "pending" && j.topic === topic && j.version === version && j.deliverAt <= now && !(j.lane && lanes.has(j.lane)))
        .sort(order).find(j => this.handler(j)?.remote?.allow(worker, structuredClone(j)));
      if (!job) return;
      const h = this.handler(job)!;
      claimed = { ...job, status: "running", leaseEpoch: job.leaseEpoch + 1, leaseToken: crypto.randomUUID(), aborted: undefined,
        leaseExpiresAt: now + (h.leaseMs ?? 60000), updatedAt: now, replay: job.replay === "unsafe" ? "unsafe" : h.replay ?? "safe" };
      stage.changes.set(job.id, claimed);
    } });
    return claimed ? structuredClone(claimed) : null;
  }

  private async invoke(job: StoredJob, h: OutboxHandler, signal: AbortSignal) {
    const { ctx, finish, misuse, settled } = this.attempt(job, h, signal);
    try {
      if (job.interrupted && !h.onInterrupted) return await ctx.deadLetter("interrupted_unhandled");
      const result = await (job.interrupted ? h.onInterrupted! : h.run!)(structuredClone(job), ctx);
      if (settled()) { if (result) misuse(); return; }
      if (result) await finish(result);
      else await ctx.nack({ error: "outbox_unsettled" });
    } catch (err) {
      if (settled()) return misuse();
      if (err instanceof LeaseLostError || this.stopped || this.draining) return;
      const error = err instanceof Error ? err.message : String(err);
      const kind = h.classifyError?.(err) ?? (job.replay === "unsafe" ? "ambiguous" : "retry");
      if (kind === "permanent") await finish({ kind: "dead", error }, false, err);
      else if (kind === "ambiguous" && !job.interrupted) await finish({ kind: "nack", deliverAt: Date.now(), error, countAttempt: false }, true);
      else await finish({ kind: "nack", error }, false, err);
    }
  }

  async drain() {
    this.draining = true;
    clearTimeout(this.timer);
    // In-flight callbacks may leave `active` while the final claim finishes.
    const attempts = new Map(this.active);
    try {
      await this.pumping?.catch(() => {}); // Its `wake()` caller reports the error.
      for (const [token, attempt] of this.active) attempts.set(token, attempt);
      if (attempts.size && !this.stopped) await this.source.transact({ stage: stage => {
        for (const { job } of attempts.values()) {
          const current = this.source.jobs.get(job.id);
          if (current?.leaseToken === job.leaseToken) stage.changes.set(job.id, this.recover(current, true));
        }
      } });
    } finally { this.stop(); }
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
