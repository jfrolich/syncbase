import { WalFencedError, type ObjectStoreLike, type WorkspaceSequencer } from "@syncbase/runtime";

export interface WorkRecord {
  workspaceId: string;
  scopeKey?: string;
  epoch: number;
  rev: number;
  nextWakeAt?: number;
  idle?: boolean;
  updatedAt: number;
}

export const workPrefix = "_sb_work/";

/** One ETag chain per ownership. A failed conditional write ends the chain permanently. */
export class WorkMarker {
  private tail = Promise.resolve();
  private etag?: string;
  private record?: WorkRecord;
  private fenced = false;
  private inFlightAdmissions = 0;
  private source?: WorkspaceSequencer;
  private readonly key: string;

  constructor(private store: ObjectStoreLike, prefix: string,
    private identity: Pick<WorkRecord, "workspaceId" | "scopeKey" | "epoch">, private lost: () => void) {
    this.key = workPrefix + prefix;
  }

  async open(source: WorkspaceSequencer) {
    this.source = source;
    const obj = await this.store.get(this.key);
    if (obj && obj !== "not-modified") {
      this.record = JSON.parse(await obj.text()) as WorkRecord;
      if (this.record.epoch > this.identity.epoch) throw new WalFencedError();
      this.etag = obj.etag;
    }
    await this.refresh();
  }

  private enqueue(deadline?: number) {
    const update = this.tail.then(async () => {
      if (this.fenced) throw new WalFencedError();
      if (deadline === undefined && this.inFlightAdmissions) return;
      const nextWakeAt = deadline ?? this.source?.outboxRunner.nextWakeAt();
      const old = this.record;
      if (old?.epoch === this.identity.epoch && (old.nextWakeAt === nextWakeAt ||
          (deadline !== undefined && old.nextWakeAt !== undefined && old.nextWakeAt <= deadline))) return;
      if (!old && nextWakeAt === undefined) return;
      const record: WorkRecord = { ...this.identity, rev: (old?.rev ?? 0) + 1, updatedAt: Date.now(),
        ...(nextWakeAt === undefined ? { idle: true } : { nextWakeAt }) };
      const saved = await this.store.put(this.key, JSON.stringify(record), {
        onlyIf: this.etag ? { etag: this.etag } : { absent: true },
      });
      if (saved === "conflict") {
        this.fenced = true;
        this.lost();
        throw new WalFencedError();
      }
      this.record = record;
      this.etag = saved.etag;
    });
    this.tail = update.catch(() => {});
    return update;
  }

  beforeAppend = (at: number) => this.enqueue(at);
  refresh() { return this.enqueue(); }
  admit = async <T>(run: () => Promise<T>) => {
    if (this.fenced) throw new WalFencedError();
    this.inFlightAdmissions++;
    let success = false;
    try {
      const result = await run();
      success = true;
      return result;
    } finally {
      this.inFlightAdmissions--;
      // An ambiguous append must leave the earlier marker in place for takeover.
      if (this.source?.walBroken && !this.fenced) {
        this.stop();
        this.lost();
      } else if (success && !this.inFlightAdmissions && !this.fenced) {
        // The transaction is durable, and a stale marker only wakes too early: the work scan retries it.
        await this.refresh().catch(() => {});
      }
    }
  };

  stop() { this.fenced = true; }
  canEvict(now: number) {
    const runner = this.source?.outboxRunner;
    const at = runner?.nextWakeAt();
    return !this.inFlightAdmissions && !runner?.hasActiveOrDueWork() &&
      (at === undefined || (at > now + 1000 && (this.record?.nextWakeAt ?? Infinity) <= at));
  }
}
