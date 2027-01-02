import type { Webhook, WebhookDelivery } from "../shared/types.ts";
import { id } from "./http.ts";
import type { Records, State } from "./platform.ts";
import { deliverWebhook, type QueuedChange } from "./webhooks.ts";

/** How long a change waits for a receiver that does not take it. */
export const RETENTION_MS = 3 * 24 * 60 * 60_000;
const MAX_CHANGES = 100;
const MAX_BYTES = 1 << 20;
const MAX_BACKOFF_MS = 5 * 60_000;

/** What the last attempts of a webhook came to. `gap`: changes expired since the receiver last took any. */
interface Progress { attempts: number; retryAt: number; gap?: boolean }

/**
 * The changes a partition still has to send, by webhook and in commit order. They are stored in the
 * transaction of their commit and removed once the receiver took them, so each one arrives at least
 * once, and none before an earlier one of its partition.
 */
export class WebhookQueue {
  private readonly running = new Map<string, Promise<void>>();

  constructor(private readonly state: State, private readonly db: Records) {
    this.sql("CREATE TABLE IF NOT EXISTS webhook_queue (n INTEGER PRIMARY KEY AUTOINCREMENT, hook TEXT NOT NULL, at INTEGER NOT NULL, body TEXT NOT NULL)");
    this.sql("CREATE INDEX IF NOT EXISTS webhook_queue_hook ON webhook_queue (hook, n)");
  }

  private sql<T = unknown>(query: string, ...args: (string | number)[]): T[] {
    return this.state.storage.sql.exec<T>(query, ...args).toArray();
  }
  private waiting() { return this.sql<{ hook: string }>("SELECT DISTINCT hook FROM webhook_queue").map(r => r.hook); }
  private progress(hook: string): Progress { return this.db.get<Progress>(`whstate:${hook}`) ?? { attempts: 0, retryAt: 0 }; }
  private forget(hook: string) {
    this.sql("DELETE FROM webhook_queue WHERE hook=?", hook);
    this.db.remove(`whstate:${hook}`);
  }

  /** Call it in the transaction of the commit. */
  push(changes: QueuedChange[]) {
    for (const { hook, payload } of changes) {
      this.sql("INSERT INTO webhook_queue (hook, at, body) VALUES (?,?,?)", hook, payload.timestamp, JSON.stringify(payload));
    }
  }

  /** When the next attempt is due, `undefined` with nothing to send. */
  next(): number | undefined {
    const at = this.waiting().map(hook => this.progress(hook).retryAt);
    return at.length ? Math.min(...at) : undefined;
  }

  /** Whether a webhook has changes that are due and that nothing is sending now. */
  idle(now = Date.now()) { return this.waiting().some(hook => !this.running.has(hook) && this.progress(hook).retryAt <= now); }

  /** Send what is due. A webhook that is gone or switched off loses what waited for it. */
  async run(webhooks: Webhook[], onDelivery: (delivery: WebhookDelivery) => Promise<void> | void) {
    await Promise.all(this.waiting().map(hook => {
      const webhook = webhooks.find(w => w.id === hook && w.enabled);
      if (!webhook) return this.forget(hook);
      let sending = this.running.get(hook);
      if (!sending) {
        sending = this.drain(webhook, onDelivery).finally(() => this.running.delete(hook));
        this.running.set(hook, sending);
      }
      return sending;
    }));
  }

  private async drain(webhook: Webhook, onDelivery: (delivery: WebhookDelivery) => Promise<void> | void) {
    for (;;) {
      const now = Date.now();
      const progress = this.progress(webhook.id);
      if (progress.retryAt > now) return;
      const expired = this.sql("DELETE FROM webhook_queue WHERE hook=? AND at<? RETURNING n", webhook.id, now - RETENTION_MS).length;
      const gap = progress.gap || expired > 0;
      if (expired) this.db.set(`whstate:${webhook.id}`, { ...progress, gap });
      const rows: { n: number; body: string }[] = [];
      let bytes = 0;
      for (const row of this.sql<{ n: number; body: string }>(
        "SELECT n, body FROM webhook_queue WHERE hook=? ORDER BY n LIMIT ?", webhook.id, webhook.batch ? MAX_CHANGES : 1)) {
        bytes += row.body.length;
        if (rows.length && bytes > MAX_BYTES) break;
        rows.push(row);
      }
      if (!rows.length) return;
      const changes = rows.map(r => JSON.parse(r.body) as QueuedChange["payload"]);
      const first = changes[0]!;
      const models = new Set(changes.map(c => c.model));
      const delivery = await deliverWebhook(webhook, webhook.batch
        ? { id: id(), type: "batch", projectId: first.projectId, workspaceId: first.workspaceId, model: models.size === 1 ? first.model : "",
          timestamp: now, ...(gap && { gap }), changes }
        : { ...first, ...(gap && { gap }) }, fetch, { attempt: progress.attempts + 1, sentAt: now });
      if (delivery.ok) {
        this.sql("DELETE FROM webhook_queue WHERE hook=? AND n<=?", webhook.id, rows.at(-1)!.n);
        this.db.remove(`whstate:${webhook.id}`);
      } else {
        const attempts = progress.attempts + 1;
        const wait = Math.min(MAX_BACKOFF_MS, 1000 * 2 ** (attempts - 1));
        this.db.set(`whstate:${webhook.id}`, { attempts, retryAt: Date.now() + wait * (0.75 + Math.random() / 4), ...(gap && { gap }) });
      }
      // The log of deliveries is for people: what it lacks was still delivered.
      await Promise.resolve(onDelivery(delivery)).catch(() => {});
    }
  }
}
