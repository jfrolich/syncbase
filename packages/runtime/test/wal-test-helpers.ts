/** Shared fixtures for the RFC 0002 multi-node WAL and ownership tests. */

import type { CommittedEvent } from "@syncbase/client";
import type { WalBatch } from "../src/host-adapters.ts";
import type {
  ObjectStoreBody,
  ObjectStoreBytes,
  ObjectStoreGetOptions,
  ObjectStoreLike,
  ObjectStoreListOptions,
  ObjectStoreListResult,
  ObjectStorePutOptions,
} from "../src/object-store.ts";
import { rid } from "../../client/test/rid.ts";

export function deferred<T = void>() {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

export const tick = (ms = 0) => new Promise<void>((r) => setTimeout(r, ms));

export function ev(seq: number, extra: Partial<CommittedEvent> = {}): CommittedEvent {
  return {
    seq,
    clientEventId: `c-${seq}`,
    op: { op: "patch", model: "Issue", id: rid(`i${seq}`), fields: { title: `t${seq}` } },
    ...extra,
  };
}

/** A batch covering `firstSeq..lastSeq`. `epoch` and `batchNum` are set by the store on append. */
export function mkBatch(batchId: string, firstSeq: number, lastSeq = firstSeq, tag = ""): WalBatch {
  const events: CommittedEvent[] = [];
  for (let s = firstSeq; s <= lastSeq; s++) {
    events.push(ev(s, tag ? { clientEventId: `${tag}:${s}` } : {}));
  }
  return { batchId, epoch: 0, batchNum: 0, firstSeq, lastSeq, events };
}

export function seqsOf(batches: readonly WalBatch[]): number[] {
  return batches.flatMap((b) => b.events.map((e) => e.seq));
}

/** Deterministic PRNG (mulberry32). */
export function prng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * Object store wrapper whose `put` on matching keys blocks until released,
 * and that can run a hook after a `list`. Models a paused owner and an old
 * owner that slips a write in between a new owner's list and its seal.
 */
export class PausableStore implements ObjectStoreLike {
  private readonly _pauses: Array<{ match: RegExp; gate: Promise<void> }> = [];
  private readonly _afterList: Array<{ match: RegExp; fn: () => Promise<void> | void }> = [];
  puts: string[] = [];

  constructor(readonly inner: ObjectStoreLike) {}

  /** Block every data `put` whose key matches until the returned function is called. */
  pausePuts(match: RegExp): () => void {
    const d = deferred();
    const entry = { match, gate: d.promise };
    this._pauses.push(entry);
    return () => {
      this._pauses.splice(this._pauses.indexOf(entry), 1);
      d.resolve();
    };
  }

  /** Run `fn` once, right after the next `list` whose prefix matches returns. */
  afterNextList(match: RegExp, fn: () => Promise<void> | void): void {
    this._afterList.push({ match, fn });
  }

  get(key: string, opts?: ObjectStoreGetOptions): Promise<ObjectStoreBody | "not-modified" | null> {
    return this.inner.get(key, opts);
  }

  async put(key: string, body: ObjectStoreBytes, opts?: ObjectStorePutOptions): Promise<{ etag: string } | "conflict"> {
    // A 0-byte body is a seal written by a new owner: only the paused owner's data writes block.
    const isSeal = typeof body !== "string" && body.byteLength === 0;
    for (const p of this._pauses.slice()) {
      if (!isSeal && p.match.test(key)) await p.gate;
    }
    this.puts.push(key);
    return this.inner.put(key, body, opts);
  }

  async list(opts: ObjectStoreListOptions): Promise<ObjectStoreListResult> {
    const res = await this.inner.list(opts);
    const i = this._afterList.findIndex((h) => h.match.test(opts.prefix));
    if (i >= 0) {
      const [hook] = this._afterList.splice(i, 1);
      await hook!.fn();
    }
    return res;
  }

  delete(keys: string | string[]): Promise<void> {
    return this.inner.delete(keys);
  }
}

/** Sizes of every object under `prefix`, keyed by the part of the key after it. */
export async function listing(store: ObjectStoreLike, prefix: string): Promise<Record<string, number>> {
  const res = await store.list({ prefix });
  return Object.fromEntries(res.objects.map((o) => [o.key.slice(prefix.length), o.size]));
}
