/**
 * RFC 0002 Phase 4 (section 8.1, item 4): `FanoutBus` implementations that
 * carry committed batches from an owner to fan-out nodes in other processes.
 *
 * - `HttpFanoutBus`: the owner pushes each batch to every registered fan-out
 *   shard over HTTP. Good up to a few dozen shards per workspace.
 * - `PubSubFanoutBus`: one publish per batch to a broker (NATS, Redis), so
 *   owner egress stays O(1) however many shards subscribe.
 *
 * Delivery is at-most-once after retries. A shard that misses a batch repairs
 * itself through the existing `prevSeq` gap detection and `/sync/delta`.
 */

import type { FanoutBus, FanoutMessage } from "./host-adapters.ts";
import { walJsonParse, walJsonStringify } from "./epoch-wal.ts";

type FanoutHandler = (message: FanoutMessage) => void | Promise<void>;

export function encodeFanoutMessage(message: FanoutMessage): string {
  return walJsonStringify(message);
}

export function decodeFanoutMessage(payload: string | Uint8Array): FanoutMessage {
  const text = typeof payload === "string" ? payload : new TextDecoder().decode(payload);
  const parsed = walJsonParse<FanoutMessage>(text);
  if (!parsed || typeof parsed.workspaceKey !== "string" || !parsed.batch) throw new Error("not a fan-out message");
  return parsed;
}

class LocalHandlers {
  private readonly _handlers = new Map<string, Set<FanoutHandler>>();

  add(workspaceKey: string, handler: FanoutHandler): () => void {
    let set = this._handlers.get(workspaceKey);
    if (!set) {
      set = new Set();
      this._handlers.set(workspaceKey, set);
    }
    set.add(handler);
    return () => {
      set.delete(handler);
      if (set.size === 0) this._handlers.delete(workspaceKey);
    };
  }

  has(workspaceKey: string): boolean {
    return this._handlers.has(workspaceKey);
  }

  /** A failing handler must not keep the others from seeing the batch. */
  async dispatch(message: FanoutMessage): Promise<void> {
    const handlers = this._handlers.get(message.workspaceKey);
    if (!handlers) return;
    await Promise.allSettled(Array.from(handlers, async (h) => h(message)));
  }
}

// -----------------------------------------------------------------------------
// HTTP
// -----------------------------------------------------------------------------

export const FANOUT_PUSH_PATH = "/__syncbase/fanout/push";

export interface HttpFanoutBusOptions {
  fetch?: typeof fetch;
  /** Pushes in flight at once across every shard (default 8). */
  concurrency?: number;
  /** Retries per message after the first attempt (default 4). */
  maxRetries?: number;
  /** First retry delay; doubles per retry (default 50 ms). */
  retryBaseDelayMs?: number;
  /** Messages queued per shard before new ones are dropped (default 1,024). */
  maxQueuePerShard?: number;
  /** Path the push is posted to on a shard (default `/__syncbase/fanout/push`). */
  path?: string;
  headers?: Record<string, string>;
  sleep?: (ms: number) => Promise<void>;
  /** A message was given up on (retries exhausted or queue full). */
  onDrop?: (shardUrl: string, message: FanoutMessage, reason: "retries" | "overflow") => void;
}

interface ShardQueue {
  url: string;
  items: Array<{ message: FanoutMessage; body: string; done: () => void }>;
  running: boolean;
}

/**
 * `FanoutBus` over HTTP. Each shard has its own ordered queue: one push at a
 * time, retried in place, so a shard sees a workspace's batches in commit
 * order. A message that exhausts its retries is dropped and the queue moves on.
 *
 * On the receiving node, mount `handleRequest` and `subscribe` there.
 */
export class HttpFanoutBus implements FanoutBus {
  stats = { delivered: 0, retried: 0, dropped: 0 };
  private readonly _opts: HttpFanoutBusOptions;
  private readonly _fetch: typeof fetch;
  private readonly _local = new LocalHandlers();
  private readonly _shardsByWorkspace = new Map<string, Set<string>>();
  private readonly _queues = new Map<string, ShardQueue>();
  private _active = 0;
  private readonly _slotWaiters: Array<() => void> = [];

  constructor(options: HttpFanoutBusOptions = {}) {
    this._opts = options;
    this._fetch = options.fetch ?? fetch;
  }

  /** Register a fan-out shard for a workspace. Returns a function that removes it. */
  registerShard(workspaceKey: string, shardUrl: string): () => void {
    let set = this._shardsByWorkspace.get(workspaceKey);
    if (!set) {
      set = new Set();
      this._shardsByWorkspace.set(workspaceKey, set);
    }
    set.add(shardUrl);
    return () => {
      set.delete(shardUrl);
      if (set.size === 0) this._shardsByWorkspace.delete(workspaceKey);
    };
  }

  shards(workspaceKey: string): string[] {
    return Array.from(this._shardsByWorkspace.get(workspaceKey) ?? []);
  }

  /**
   * Hand the batch to in-process subscribers and queue it for every
   * registered shard. Resolves once each shard has it or it was dropped;
   * never rejects. An owner that must not wait for slow shards does not
   * await this.
   */
  async publish(message: FanoutMessage): Promise<void> {
    const shards = this._shardsByWorkspace.get(message.workspaceKey);
    const pending: Promise<void>[] = [this._local.dispatch(message)];
    if (shards && shards.size > 0) {
      const body = encodeFanoutMessage(message);
      for (const url of shards) pending.push(this.enqueue(url, message, body));
    }
    await Promise.all(pending);
  }

  subscribe(workspaceKey: string, handler: FanoutHandler): () => void {
    return this._local.add(workspaceKey, handler);
  }

  /** Receiving side: accept a pushed batch. `null` when the request is not a fan-out push. */
  async handleRequest(request: Request): Promise<Response | null> {
    if (new URL(request.url).pathname !== (this._opts.path ?? FANOUT_PUSH_PATH)) return null;
    if (request.method !== "POST") return new Response("method not allowed", { status: 405 });
    let message: FanoutMessage;
    try {
      message = decodeFanoutMessage(await request.text());
    } catch {
      return new Response("bad fan-out message", { status: 400 });
    }
    await this._local.dispatch(message);
    return new Response(null, { status: 204 });
  }

  /** Resolves once every shard queue is empty. */
  async idle(): Promise<void> {
    while (Array.from(this._queues.values()).some((q) => q.running || q.items.length > 0)) {
      await new Promise<void>((r) => setTimeout(r, 1));
    }
  }

  private enqueue(url: string, message: FanoutMessage, body: string): Promise<void> {
    let queue = this._queues.get(url);
    if (!queue) {
      queue = { url, items: [], running: false };
      this._queues.set(url, queue);
    }
    if (queue.items.length >= (this._opts.maxQueuePerShard ?? 1024)) {
      this.stats.dropped++;
      this._opts.onDrop?.(url, message, "overflow");
      return Promise.resolve();
    }
    const q = queue;
    return new Promise<void>((done) => {
      q.items.push({ message, body, done });
      if (!q.running) {
        q.running = true;
        void this.runQueue(q);
      }
    });
  }

  private async runQueue(queue: ShardQueue): Promise<void> {
    const sleep = this._opts.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
    const maxRetries = this._opts.maxRetries ?? 4;
    const base = this._opts.retryBaseDelayMs ?? 50;
    try {
      for (;;) {
        const item = queue.items[0];
        if (!item) return;
        let delivered = false;
        for (let attempt = 0; attempt <= maxRetries && !delivered; attempt++) {
          if (attempt > 0) {
            this.stats.retried++;
            await sleep(base * 2 ** (attempt - 1));
          }
          delivered = await this.push(queue.url, item.body);
        }
        if (delivered) this.stats.delivered++;
        else {
          this.stats.dropped++;
          this._opts.onDrop?.(queue.url, item.message, "retries");
        }
        queue.items.shift();
        item.done();
      }
    } finally {
      queue.running = false;
      if (queue.items.length === 0) this._queues.delete(queue.url);
    }
  }

  private async push(url: string, body: string): Promise<boolean> {
    if (this._active >= Math.max(1, this._opts.concurrency ?? 8)) {
      await new Promise<void>((resolve) => this._slotWaiters.push(resolve));
    } else {
      this._active++;
    }
    try {
      const res = await this._fetch(`${url.replace(/\/+$/, "")}${this._opts.path ?? FANOUT_PUSH_PATH}`, {
        method: "POST",
        headers: { "content-type": "application/json", ...this._opts.headers },
        body,
      });
      return res.ok;
    } catch {
      return false;
    } finally {
      const next = this._slotWaiters.shift();
      if (next) next();
      else this._active--;
    }
  }
}

// -----------------------------------------------------------------------------
// Pub/sub
// -----------------------------------------------------------------------------

type PubSubUnsubscribe = (() => void | Promise<void>) | { unsubscribe(): void | Promise<void> };

/**
 * The slice of a pub/sub client the bus needs. A NATS connection
 * (`publish(subject, data)`, `subscribe(subject, { callback })`) and a Redis
 * client pair (`publish`, `subscribe(channel, listener)`) each fit behind it
 * in a few lines.
 */
export interface PubSubClientLike {
  publish(subject: string, payload: string): void | Promise<void>;
  subscribe(
    subject: string,
    handler: (payload: string | Uint8Array) => void,
  ): PubSubUnsubscribe | Promise<PubSubUnsubscribe>;
}

/** Subject token for a workspace key: `[A-Za-z0-9_-]` kept, every other byte as `=XX`. Safe for NATS and Redis. */
export function fanoutSubjectToken(workspaceKey: string): string {
  let out = "";
  for (const byte of new TextEncoder().encode(workspaceKey)) {
    const ch = String.fromCharCode(byte);
    out += /[A-Za-z0-9_-]/.test(ch) ? ch : `=${byte.toString(16).toUpperCase().padStart(2, "0")}`;
  }
  return out;
}

export interface PubSubFanoutBusOptions {
  /** Subject prefix (default `syncbase.fanout`). */
  subjectPrefix?: string;
  onError?: (err: unknown) => void;
}

/**
 * `FanoutBus` over a pub/sub broker: one publish per batch, whatever the
 * number of shards. Each process holds one broker subscription per workspace
 * it has handlers for. A process that both publishes and subscribes gets its
 * own batches back through the broker, like every other subscriber.
 */
export class PubSubFanoutBus implements FanoutBus {
  private readonly _client: PubSubClientLike;
  private readonly _prefix: string;
  private readonly _onError?: (err: unknown) => void;
  private readonly _local = new LocalHandlers();
  private readonly _subscriptions = new Map<string, { count: number; stop: Promise<PubSubUnsubscribe> }>();

  constructor(client: PubSubClientLike, options: PubSubFanoutBusOptions = {}) {
    this._client = client;
    this._prefix = options.subjectPrefix ?? "syncbase.fanout";
    this._onError = options.onError;
  }

  subjectFor(workspaceKey: string): string {
    return `${this._prefix}.${fanoutSubjectToken(workspaceKey)}`;
  }

  async publish(message: FanoutMessage): Promise<void> {
    await this._client.publish(this.subjectFor(message.workspaceKey), encodeFanoutMessage(message));
  }

  subscribe(workspaceKey: string, handler: FanoutHandler): () => void {
    const remove = this._local.add(workspaceKey, handler);
    let sub = this._subscriptions.get(workspaceKey);
    if (!sub) {
      const stop = Promise.resolve(
        this._client.subscribe(this.subjectFor(workspaceKey), (payload) => {
          let message: FanoutMessage;
          try {
            message = decodeFanoutMessage(payload);
          } catch (err) {
            this._onError?.(err);
            return;
          }
          void this._local.dispatch(message);
        }),
      );
      stop.catch((err) => this._onError?.(err));
      sub = { count: 0, stop };
      this._subscriptions.set(workspaceKey, sub);
    }
    sub.count++;
    const held = sub;
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      remove();
      if (--held.count > 0) return;
      this._subscriptions.delete(workspaceKey);
      void held.stop
        .then((s) => (typeof s === "function" ? s() : s.unsubscribe()))
        .catch((err) => this._onError?.(err));
    };
  }
}

/** In-process `PubSubClientLike` for tests and single-process setups. Delivery is asynchronous, as on a broker. */
export class MemoryPubSub implements PubSubClientLike {
  published = 0;
  private readonly _subs = new Map<string, Set<(payload: string) => void>>();

  publish(subject: string, payload: string): void {
    this.published++;
    for (const h of Array.from(this._subs.get(subject) ?? [])) queueMicrotask(() => h(payload));
  }

  subscribe(subject: string, handler: (payload: string) => void): () => void {
    let set = this._subs.get(subject);
    if (!set) {
      set = new Set();
      this._subs.set(subject, set);
    }
    set.add(handler);
    return () => {
      set.delete(handler);
      if (set.size === 0) this._subs.delete(subject);
    };
  }

  subscriberCount(subject: string): number {
    return this._subs.get(subject)?.size ?? 0;
  }
}
