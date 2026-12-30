import type { ServerBatch } from "./types.ts";
import { TokenSource, httpAuthHeaders, type AuthToken } from "./transport.ts";

export interface RemoteJobCommand { name: string; id: string; payload: unknown; partition?: string }
/** A job as its worker sees it. `leaseEpoch` counts the claims, `interrupted` says an unsafe attempt was cut off. */
export interface RemoteJobRecord<Payload = unknown> {
  readonly id: string; readonly topic: string; readonly version: number; readonly lane?: string; readonly payload: Payload;
  readonly leaseToken: string; readonly leaseExpiresAt: number; readonly leaseEpoch: number; readonly updatedAt: number;
  readonly attempts: number; readonly restarts: number; readonly interrupted: boolean;
}
export type RemoteJobRequest =
  | { action: "claim"; topic: string; version?: number }
  | ({ id: string; leaseToken: string } & RemoteJobCall);
export type RemoteJobCall =
  | { action: "heartbeat" | "ack" }
  | { action: "commit"; operationId: string; command: RemoteJobCommand }
  | { action: "commitAndAck"; operationId?: string; command: RemoteJobCommand }
  | { action: "stream"; model: string; row: string; field: string; value: string; streamSeq: number; expectedBaseSeq?: number }
  | { action: "nack"; deliverAt?: number; error?: string; countAttempt?: boolean }
  | { action: "deadLetter"; error: string };
/** `aborted`: a command ended this job's lane, so the worker should stop and settle. */
export interface RemoteJobAnswer { job?: RemoteJobRecord | null; aborted?: boolean; batch?: ServerBatch }

/** The server refused a call about a job. With `lease_lost` another attempt has it, or it is over. */
export class RemoteJobError extends Error {
  constructor(readonly status: number, readonly reason: string) { super(`remote job: ${reason}`); this.name = "RemoteJobError"; }
}

export interface RemoteJobClientOptions { baseUrl: string; token?: AuthToken; userId?: string }

/** Claims jobs whose handler is `remote` on the server, to run them here. */
export class RemoteJobClient {
  private readonly url: string;
  private readonly token: TokenSource;
  constructor(private readonly options: RemoteJobClientOptions) {
    this.url = `${options.baseUrl.replace(/\/+$/, "")}/sync/scopes`;
    this.token = new TokenSource(options.token);
  }

  /** The first job of a topic in a scope that this user may run now, or null. */
  async claim<Payload = unknown>(scopeKey: string, topic: string, options: { version?: number } = {}): Promise<RemoteJob<Payload> | null> {
    const { job } = await this.call(scopeKey, { action: "claim", topic, ...options });
    return job ? new RemoteJob(job as RemoteJobRecord<Payload>, request => this.call(scopeKey, request)) : null;
  }

  private async call(scopeKey: string, request: RemoteJobRequest): Promise<RemoteJobAnswer> {
    const res = await this.token.request(token => fetch(`${this.url}/${encodeURIComponent(scopeKey)}/jobs`, { method: "POST",
      headers: { "content-type": "application/json", ...httpAuthHeaders(token, this.options.userId) }, body: JSON.stringify(request), signal: AbortSignal.timeout(15_000) }));
    const body = await res.json().catch(() => null) as (RemoteJobAnswer & { error?: string }) | null;
    if (!res.ok || !body) throw new RemoteJobError(res.status, body?.error ?? `HTTP ${res.status}`);
    return body;
  }
}

/** A claimed job. It keeps its lease until it is settled, lost or closed. */
export class RemoteJob<Payload = unknown> {
  private readonly controller = new AbortController();
  private timer?: ReturnType<typeof setTimeout>;
  private streamSeq = 0;
  private over = false;
  private heard = Date.now();
  private readonly leaseMs: number;

  constructor(readonly record: RemoteJobRecord<Payload>, private readonly send: (request: RemoteJobRequest) => Promise<RemoteJobAnswer>) {
    // By the server's own clock: this one may be off.
    this.leaseMs = record.leaseExpiresAt - record.updatedAt;
    this.beat();
  }

  /** Aborts when a command ended the job's lane, with the reason `"aborted"`, or with `"lost"` when the lease is gone. */
  get signal(): AbortSignal { return this.controller.signal; }

  /** Sends a full draft of a field, as `ctx.stream` does in a handler. */
  async stream(model: string, row: string, field: string, value: string, expectedBaseSeq?: number): Promise<void> {
    await this.call({ action: "stream", model, row, field, value, streamSeq: ++this.streamSeq, expectedBaseSeq });
  }
  /** Safe to repeat with the same `operationId`, also after a claim by someone else. */
  async commit(operationId: string, command: RemoteJobCommand): Promise<ServerBatch> {
    return (await this.retried({ action: "commit", operationId, command })).batch!;
  }
  async commitAndAck(command: RemoteJobCommand, operationId?: string): Promise<ServerBatch> {
    return (await this.settle({ action: "commitAndAck", command, operationId })).batch!;
  }
  async ack(): Promise<void> { await this.settle({ action: "ack" }); }
  async nack(options: { deliverAt?: number; error?: string; countAttempt?: boolean } = {}): Promise<void> { await this.settle({ action: "nack", ...options }); }
  async deadLetter(error: string): Promise<void> { await this.settle({ action: "deadLetter", error }); }
  /** Lets go without settling: the lease runs out, and the job is claimed again. */
  close(): void { this.over = true; clearTimeout(this.timer); }

  private async settle(call: RemoteJobCall) {
    const answer = await this.retried(call);
    this.close();
    return answer;
  }
  /** The network can fail while the lease still holds. */
  private async retried(call: RemoteJobCall): Promise<RemoteJobAnswer> {
    for (let wait = 250; ; wait = Math.min(wait * 2, 5000)) {
      try { return await this.call(call); } catch (err) {
        if (err instanceof RemoteJobError && err.status < 500 && err.status !== 429 || this.over || Date.now() - this.heard > this.leaseMs) throw err;
        await new Promise(resolve => setTimeout(resolve, wait));
      }
    }
  }
  private async call(call: RemoteJobCall) {
    const asked = Date.now();
    try {
      const answer = await this.send({ ...call, id: this.record.id, leaseToken: this.record.leaseToken });
      if (call.action === "heartbeat") this.heard = asked;
      if (answer.aborted) this.controller.abort("aborted");
      return answer;
    } catch (err) {
      if (err instanceof RemoteJobError && err.reason === "lease_lost") this.lose();
      throw err;
    }
  }
  private lose() { this.close(); this.controller.abort("lost"); }
  private beat() {
    this.timer = setTimeout(async () => {
      await this.call({ action: "heartbeat" }).catch(() => {});
      if (this.over) return;
      if (Date.now() - this.heard > this.leaseMs) this.lose(); else this.beat();
    }, this.leaseMs / 4);
  }
}
