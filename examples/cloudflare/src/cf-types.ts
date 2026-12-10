import type { DurableObjectStateLike, HibernatableWebSocket, R2BucketLike } from "@syncbase/cf";

/** The slice of the Workers runtime types this example uses (no `@cloudflare/workers-types` dependency). */

export interface DurableObjectStubLike {
  fetch(input: Request | string, init?: RequestInit): Promise<Response>;
}

export interface DurableObjectNamespaceLike {
  idFromName(name: string): unknown;
  get(id: unknown, options?: { locationHint?: string }): DurableObjectStubLike;
}

export interface R2BucketWithList extends R2BucketLike {
  list(options: { prefix: string; cursor?: string; limit?: number }): Promise<{
    objects: Array<{ key: string }>;
    truncated: boolean;
    cursor?: string;
  }>;
}

export interface DurableObjectStateFull extends DurableObjectStateLike {
  storage: DurableObjectStateLike["storage"] & {
    getAlarm(): Promise<number | null>;
    setAlarm(scheduledTime: number): Promise<void>;
    deleteAlarm(): Promise<void>;
    deleteAll(): Promise<void>;
    transactionSync<T>(fn: () => T): T;
  };
  waitUntil(promise: Promise<unknown>): void;
  acceptWebSocket(ws: HibernatableWebSocket, tags?: string[]): void;
  getWebSockets(tag?: string): HibernatableWebSocket[];
}

export interface ExecutionContextLike {
  waitUntil(promise: Promise<unknown>): void;
}

export interface Env {
  SEQUENCER: DurableObjectNamespaceLike;
  FANOUT: DurableObjectNamespaceLike;
  /** The reader of a pinned workspace (`RoomReaderDO`). */
  READER: DurableObjectNamespaceLike;
  /** Objects that read byte ranges from the bucket for a reader (`RangeLoaderDO`). */
  LOADER: DurableObjectNamespaceLike;
  SEGMENTS: R2BucketWithList;
  ASSETS: { fetch(input: Request | string): Promise<Response> };
  /** Set to "1" only by the end-to-end test (`wrangler dev --var TEST_HOOKS:1`) to expire a room on demand. */
  TEST_HOOKS?: string;
}
