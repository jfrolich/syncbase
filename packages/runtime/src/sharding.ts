import type { ServerBatch } from "@syncbase/client";
import type { RowEviction } from "./commit-pipeline.ts";
import type { FanoutTarget } from "./sequencer.ts";

/**
 * Multi-shard Fan-out registry for horizontally scaling WebSocket connections
 * across multiple Cloudflare Fan-out Durable Objects per workspace.
 *
 * - Shards register themselves when accepting clients (or on wake)
 * - `broadcastDelta` fans out committed batches in parallel across all active shards
 * - Failed / stale shards past TTL are automatically pruned
 */
export interface ShardTarget extends FanoutTarget {
  readonly shardKey: string;
  revokeSyncGroups?(userId: string, removedGroups: string[]): Promise<void>;
}

export class FanoutShardRegistry implements FanoutTarget {
  private readonly _shards = new Map<string, { target: ShardTarget; lastSeenMs: number }>();
  private readonly _staleTtlMs: number;

  constructor(options?: { staleTtlMs?: number }) {
    this._staleTtlMs = options?.staleTtlMs ?? 30 * 60_000;
  }

  register(target: ShardTarget): void {
    this._shards.set(target.shardKey, { target, lastSeenMs: Date.now() });
  }

  unregister(shardKey: string): void {
    this._shards.delete(shardKey);
  }

  activeShardKeys(): string[] {
    this.pruneStale();
    return Array.from(this._shards.keys());
  }

  async broadcastDelta(
    batch: ServerBatch,
    eventSubHashes: Record<number, number[]>,
    evictionsBySeq?: Record<number, RowEviction[]>,
  ): Promise<void> {
    this.pruneStale();
    const entries = Array.from(this._shards.entries());
    await Promise.all(
      entries.map(async ([key, entry]) => {
        try {
          await entry.target.broadcastDelta(batch, eventSubHashes, evictionsBySeq);
          entry.lastSeenMs = Date.now();
        } catch {
          // Prune unreachable shard; it will re-register on next client connection.
          this._shards.delete(key);
        }
      }),
    );
  }

  async revokeSyncGroups(userId: string, removedGroups: string[]): Promise<void> {
    this.pruneStale();
    await Promise.all(
      Array.from(this._shards.values()).map(async ({ target }) => {
        try {
          await target.revokeSyncGroups?.(userId, removedGroups);
        } catch {
          // best-effort across shards
        }
      }),
    );
  }

  private pruneStale(): void {
    const cutoff = Date.now() - this._staleTtlMs;
    for (const [key, entry] of this._shards) {
      if (entry.lastSeenMs < cutoff) this._shards.delete(key);
    }
  }
}

/**
 * Deterministic shard selector mapping a user/group/client into `0 .. shardCount-1`.
 */
export function pickFanoutShard(
  workspaceId: string,
  hint: string,
  shardCount = 4,
): string {
  let hash = 2166136261;
  for (let i = 0; i < hint.length; i++) {
    hash ^= hint.charCodeAt(i);
    hash = Math.imul(hash, 16777619) >>> 0;
  }
  const idx = hash % Math.max(1, shardCount);
  return `${workspaceId}:shard-${idx}`;
}
