/**
 * RFC 0002 Phase 4: `NodeLeaseCoordinator`, single-owner assignment for
 * multi-node workers on nothing but an object store with conditional writes.
 *
 * - One lease per cluster node at `nodes/<nodeId>.json`, renewed with
 *   `If-Match`. O(nodes) writes, however many workspaces a node owns.
 * - One static record per workspace at `<workspace prefix>/own.json`, swapped
 *   (CAS) only on activation, takeover and release. Never renewed.
 *
 * The lease and its clock are only a liveness hint. Safety rests on the epoch
 * in `own.json`: every takeover writes `epoch + 1`, and the new owner fences
 * the old one through its `WalStore` and the manifest epoch.
 */

import {
  type NodeLeaseRecord,
  type OwnerCoordinator,
  type OwnerResolution,
  type OwnershipRecord,
  nodeLeaseKey,
  ownershipKey,
} from "./host-adapters.ts";
import { type ObjectStoreLike, ObjectStoreError } from "./object-store.ts";

export const FORWARDED_BY_HEADER = "x-syncbase-forwarded-by";

export interface ClusterNode {
  nodeId: string;
  ownerUrl: string;
}

export type NodeLeaseLostReason = "conflict" | "expired" | "error";

export interface NodeLeaseCoordinatorOptions {
  store: ObjectStoreLike;
  nodeId: string;
  /** Address other nodes forward requests to. */
  ownerUrl: string;
  /** Default 5,000 ms. */
  renewIntervalMs?: number;
  /** Default 15,000 ms. */
  leaseTtlMs?: number;
  now?: () => number;
  /**
   * Cluster health hook. `false` means the node is known dead and its
   * workspaces are taken over at once, without waiting for its lease to
   * expire. Anything else defers to the lease.
   */
  isNodeAlive?: (nodeId: string, ownerUrl: string) => boolean | undefined | Promise<boolean | undefined>;
  /**
   * Fail-stop: the node lease could not be renewed. Every local ownership
   * record is already dropped when this runs; the host must stop serving.
   */
  onLeaseLost?: (reason: NodeLeaseLostReason) => void;
  /** Storage prefix of a workspace key (default: the key is the prefix). */
  workspacePrefix?: (workspaceKey: string) => string;
  /** Renew on a timer after `start()` (default true). Tests call `renew()` themselves. */
  autoRenew?: boolean;
  /**
   * How long a "someone else owns it" answer may be reused (default 0: every
   * `resolve` of a remote workspace reads `own.json`). A positive value saves
   * reads but delays noticing a graceful handoff by up to that long. Also the
   * lifetime of a `hintRemote` entry, which falls back to the lease TTL when
   * this is unset and caches nothing when it is 0.
   */
  remoteCacheTtlMs?: number;
  setTimer?: (fn: () => void, ms: number) => unknown;
  clearTimer?: (handle: unknown) => void;
}

/** Thrown by `resolve` on a node without a valid lease. */
export class NodeLeaseLostError extends Error {
  constructor(message = "this node holds no valid node lease") {
    super(message);
    this.name = "NodeLeaseLostError";
  }
}

/** Where a locally owned workspace came from. A `WalStore` uses it to know whom to fence. */
export interface TakeoverInfo {
  epoch: number;
  /** `null` on first activation or after a clean release. */
  previousNodeId: string | null;
  previousOwnerUrl: string | null;
  previousEpoch: number;
}

interface Loaded<T> {
  record: T;
  etag: string;
}

function normalizeUrl(url: string): string {
  return url.replace(/\/+$/, "");
}

function isRetryable(err: unknown): boolean {
  return err instanceof ObjectStoreError && err.retryable;
}

export class NodeLeaseCoordinator implements OwnerCoordinator {
  readonly nodeId: string;
  readonly ownerUrl: string;
  readonly renewIntervalMs: number;
  readonly leaseTtlMs: number;
  private readonly _store: ObjectStoreLike;
  private readonly _opts: NodeLeaseCoordinatorOptions;
  private readonly _now: () => number;
  private readonly _owned = new Map<string, TakeoverInfo>();
  private readonly _resolving = new Map<string, Promise<OwnerResolution>>();
  private readonly _remote = new Map<string, { ownerUrl: string; nodeId: string; until: number }>();
  private _leaseEtag: string | null = null;
  private _leaseExpiresAt = 0;
  private _timer: unknown = null;
  private _renewing: Promise<boolean> | null = null;
  /** Bumped on every start and every loss, so work from an older lease term is discarded. */
  private _term = 0;

  constructor(options: NodeLeaseCoordinatorOptions) {
    this._opts = options;
    this._store = options.store;
    this.nodeId = options.nodeId;
    this.ownerUrl = options.ownerUrl;
    this.renewIntervalMs = options.renewIntervalMs ?? 5_000;
    this.leaseTtlMs = options.leaseTtlMs ?? 15_000;
    this._now = options.now ?? Date.now;
  }

  // ---------------------------------------------------------------------------
  // Node lease
  // ---------------------------------------------------------------------------

  /** True while this node's lease is acquired and has not run out locally. */
  get hasValidLease(): boolean {
    return this._leaseEtag !== null && this._now() < this._leaseExpiresAt;
  }

  get leaseExpiresAt(): number {
    return this._leaseExpiresAt;
  }

  /** Acquire the node lease (replacing a record left by an earlier run of this node id). */
  async start(): Promise<void> {
    if (this.hasValidLease) return;
    const key = nodeLeaseKey(this.nodeId);
    const existing = await this.load<NodeLeaseRecord>(key);
    const expiresAt = this._now() + this.leaseTtlMs;
    const res = await this._store.put(key, this.leaseBody(expiresAt), {
      onlyIf: existing ? { etag: existing.etag } : { absent: true },
    });
    if (res === "conflict") throw new NodeLeaseLostError(`node lease ${key} is contended`);
    this._term++;
    this._leaseEtag = res.etag;
    this._leaseExpiresAt = expiresAt;
    this.schedule();
  }

  /**
   * Renew the node lease now. Returns whether the node still holds it; on
   * `false` every local ownership record is gone and `onLeaseLost` has run.
   */
  renew(): Promise<boolean> {
    this._renewing ??= this.renewOnce().finally(() => {
      this._renewing = null;
    });
    return this._renewing;
  }

  /**
   * Stop renewing. With `release`, hand every owned workspace back and delete
   * the node lease, so peers take over without waiting for the TTL.
   */
  async stop(options: { release?: boolean } = {}): Promise<void> {
    this.clearSchedule();
    // A renewal in flight replaces the stored etag (so the delete below would be skipped
    // and peers would wait out the TTL) and re-arms the timer when it returns.
    if (this._renewing) {
      await this._renewing.catch(() => {});
      this.clearSchedule();
    }
    if (options.release && this.hasValidLease) {
      await this.releaseAll();
      const key = nodeLeaseKey(this.nodeId);
      const current = await this.load<NodeLeaseRecord>(key).catch(() => null);
      if (current && current.etag === this._leaseEtag) await this._store.delete(key);
    }
    this._term++;
    this._leaseEtag = null;
    this._leaseExpiresAt = 0;
    this._owned.clear();
    this._remote.clear();
  }

  private leaseBody(expiresAt: number): string {
    const record: NodeLeaseRecord = { nodeId: this.nodeId, ownerUrl: this.ownerUrl, expiresAt };
    return JSON.stringify(record);
  }

  private async renewOnce(): Promise<boolean> {
    if (this._leaseEtag === null) return false;
    if (this._now() >= this._leaseExpiresAt) return this.loseLease("expired");
    const key = nodeLeaseKey(this.nodeId);
    const term = this._term;
    const expiresAt = this._now() + this.leaseTtlMs;
    try {
      const res = await this._store.put(key, this.leaseBody(expiresAt), { onlyIf: { etag: this._leaseEtag } });
      if (term !== this._term) return false;
      if (res === "conflict") return this.loseLease("conflict");
      this._leaseEtag = res.etag;
      this._leaseExpiresAt = expiresAt;
      return true;
    } catch (err) {
      if (term !== this._term) return false;
      if (!isRetryable(err)) return this.loseLease("error");
      // The write may have landed. The stored record says which etag is current.
      try {
        const current = await this.load<NodeLeaseRecord>(key);
        if (term !== this._term) return false;
        if (!current || current.record.nodeId !== this.nodeId) return this.loseLease("conflict");
        if (current.record.expiresAt === expiresAt) {
          this._leaseEtag = current.etag;
          this._leaseExpiresAt = expiresAt;
          return true;
        }
        if (current.etag !== this._leaseEtag) return this.loseLease("conflict");
      } catch {
        // Store unreachable: the lease stands until it runs out locally.
      }
      if (this._now() >= this._leaseExpiresAt) return this.loseLease("expired");
      return true;
    }
  }

  private loseLease(reason: NodeLeaseLostReason): false {
    if (this._leaseEtag === null) return false;
    this.clearSchedule();
    this._term++;
    this._leaseEtag = null;
    this._leaseExpiresAt = 0;
    this._owned.clear();
    this._remote.clear();
    this._opts.onLeaseLost?.(reason);
    return false;
  }

  private schedule(): void {
    if (this._opts.autoRenew === false) return;
    this.clearSchedule();
    const set = this._opts.setTimer ?? ((fn: () => void, ms: number) => setTimeout(fn, ms));
    this._timer = set(() => {
      this._timer = null;
      void this.renew().then((held) => {
        if (held) this.schedule();
      });
    }, this.renewIntervalMs);
    (this._timer as { unref?: () => void } | null)?.unref?.();
  }

  private clearSchedule(): void {
    if (this._timer === null) return;
    (this._opts.clearTimer ?? ((h: unknown) => clearTimeout(h as ReturnType<typeof setTimeout>)))(this._timer);
    this._timer = null;
  }

  // ---------------------------------------------------------------------------
  // Workspace ownership
  // ---------------------------------------------------------------------------

  /** Workspace keys this node owns, with their epochs. */
  ownedWorkspaces(): Array<{ workspaceKey: string; epoch: number }> {
    if (!this.hasValidLease) return [];
    return Array.from(this._owned, ([workspaceKey, info]) => ({ workspaceKey, epoch: info.epoch }));
  }

  /** Whom this node took `workspaceKey` over from, while it owns it. */
  takeoverInfo(workspaceKey: string): TakeoverInfo | undefined {
    return this.hasValidLease ? this._owned.get(workspaceKey) : undefined;
  }

  /** Forget a cached remote owner, e.g. after a forward to it failed. */
  invalidate(workspaceKey: string): void {
    this._remote.delete(workspaceKey);
  }

  /**
   * The cached remote owner of `workspaceKey`, if there is one that has not
   * expired. Never reads the object store.
   */
  peekCachedRemote(workspaceKey: string): { ownerUrl: string; nodeId: string } | null {
    const cached = this._remote.get(workspaceKey);
    if (!cached) return null;
    if (this._now() >= cached.until || this._owned.has(workspaceKey)) {
      this._remote.delete(workspaceKey);
      return null;
    }
    return { ownerUrl: cached.ownerUrl, nodeId: cached.nodeId };
  }

  /**
   * Cache a remote owner learned without reading `own.json`: a forward that
   * `ownerUrl` answered as the owner, or the `ownerUrl` of a `409 not-owner`
   * answer. `nodeId` is `""` when unknown. The entry lives for `ttlMs`
   * (default `remoteCacheTtlMs`, else the lease TTL), never longer than the
   * lease TTL. A wrong hint is harmless: the node it names answers `409`, and
   * the caller invalidates and resolves.
   */
  hintRemote(workspaceKey: string, ownerUrl: string, nodeId = "", ttlMs?: number): void {
    if (!this.hasValidLease || !ownerUrl) return;
    const clean = normalizeUrl(ownerUrl);
    if (clean === "" || clean === normalizeUrl(this.ownerUrl) || this._owned.has(workspaceKey)) return;
    const ttl = Math.min(ttlMs ?? this._opts.remoteCacheTtlMs ?? this.leaseTtlMs, this.leaseTtlMs);
    if (!(ttl > 0)) return;
    this._remote.set(workspaceKey, { ownerUrl: clean, nodeId, until: this._now() + ttl });
  }

  /**
   * Peek at whether `workspaceKey` currently has an owner without claiming it.
   * Returns `"unowned"` only when `own.json` is absent or cleanly released
   * (`nodeId === ""`), `"local"` when this node currently owns it, and
   * `"remote"` otherwise (live remote owner, or a crashed node whose WAL still
   * needs recovery before reads see its tail).
   */
  async peekOwnership(workspaceKey: string): Promise<"unowned" | "local" | "remote"> {
    if (this._owned.has(workspaceKey)) return "local";
    if (this.peekCachedRemote(workspaceKey)) return "remote";
    const current = await this.load<OwnershipRecord>(ownershipKey(this.prefixOf(workspaceKey)));
    if (!current || current.record.nodeId === "") return "unowned";
    return current.record.nodeId === this.nodeId ? "local" : "remote";
  }

  async resolve(workspaceKey: string): Promise<OwnerResolution> {
    if (this._leaseEtag !== null && this._now() >= this._leaseExpiresAt) this.loseLease("expired");
    if (!this.hasValidLease) throw new NodeLeaseLostError();
    const owned = this._owned.get(workspaceKey);
    if (owned) return { local: true, epoch: owned.epoch };

    const cached = this._remote.get(workspaceKey);
    if (cached) {
      if (this._now() < cached.until && (await this.isAlive(cached.nodeId, cached.ownerUrl)) !== false) {
        return { local: false, ownerUrl: cached.ownerUrl };
      }
      this._remote.delete(workspaceKey);
    }

    let inFlight = this._resolving.get(workspaceKey);
    if (!inFlight) {
      inFlight = this.resolveFromStore(workspaceKey).finally(() => this._resolving.delete(workspaceKey));
      this._resolving.set(workspaceKey, inFlight);
    }
    return inFlight;
  }

  /**
   * Hand `workspaceKey` back. Without `target` the record is cleared (the
   * epoch stays, so the next owner still gets `epoch + 1`); with `target` it
   * names that node, which claims it on its first `resolve`. The caller has
   * already stopped writes and flushed its WAL.
   */
  async release(workspaceKey: string, epoch: number, target?: ClusterNode): Promise<void> {
    const owned = this._owned.get(workspaceKey);
    if (owned && owned.epoch === epoch) this._owned.delete(workspaceKey);
    const key = ownershipKey(this.prefixOf(workspaceKey));
    const current = await this.load<OwnershipRecord>(key);
    if (!current || current.record.nodeId !== this.nodeId || current.record.epoch !== epoch) return;
    const next: OwnershipRecord = { nodeId: target?.nodeId ?? "", ownerUrl: target?.ownerUrl ?? "", epoch };
    // A conflict means someone already took over: nothing left to release.
    await this._store.put(key, JSON.stringify(next), { onlyIf: { etag: current.etag } });
  }

  /**
   * Stop owning `workspaceKey` here without touching `own.json` (fail-stop: lost lease, fenced,
   * broken WAL). The record keeps naming this node, so the next owner takes over from it
   * (`previousNodeId`) and recovers the WAL tail this node never flushed, and no replica serves
   * the workspace as released (`peekOwnership` `"unowned"`: segments hold everything).
   */
  abandon(workspaceKey: string, epoch: number): void {
    const owned = this._owned.get(workspaceKey);
    if (owned && owned.epoch === epoch) this._owned.delete(workspaceKey);
  }

  /** Release every owned workspace (graceful shutdown). */
  async releaseAll(target?: ClusterNode): Promise<void> {
    const owned = Array.from(this._owned, ([workspaceKey, info]) => ({ workspaceKey, epoch: info.epoch }));
    await Promise.all(owned.map((o) => this.release(o.workspaceKey, o.epoch, target)));
  }

  /** Nodes with an unexpired lease, for `rendezvousPickOwner`. */
  async liveNodes(): Promise<ClusterNode[]> {
    const out: ClusterNode[] = [];
    let startAfter: string | undefined;
    for (;;) {
      const page = await this._store.list({ prefix: "nodes/", ...(startAfter !== undefined ? { startAfter } : {}) });
      const leaseKeys = page.objects.map((o) => o.key).filter((k) => /^nodes\/[^/]+\.json$/.test(k));
      const loaded = await Promise.all(leaseKeys.map((k) => this.load<NodeLeaseRecord>(k).catch(() => null)));
      for (const l of loaded) {
        if (!l || l.record.expiresAt <= this._now()) continue;
        if ((await this.isAlive(l.record.nodeId, l.record.ownerUrl)) === false) continue;
        out.push({ nodeId: l.record.nodeId, ownerUrl: l.record.ownerUrl });
      }
      if (!page.truncated || page.objects.length === 0) break;
      startAfter = page.nextCursor ?? page.objects[page.objects.length - 1]!.key;
    }
    return out.sort((a, b) => (a.nodeId < b.nodeId ? -1 : a.nodeId > b.nodeId ? 1 : 0));
  }

  private prefixOf(workspaceKey: string): string {
    return (this._opts.workspacePrefix?.(workspaceKey) ?? workspaceKey).replace(/\/+$/, "");
  }

  private async isAlive(nodeId: string, ownerUrl: string): Promise<boolean | undefined> {
    if (!this._opts.isNodeAlive) return undefined;
    try {
      return await this._opts.isNodeAlive(nodeId, ownerUrl);
    } catch {
      return undefined; // a broken health check proves nothing
    }
  }

  private async load<T>(key: string): Promise<Loaded<T> | null> {
    const obj = await this._store.get(key);
    if (!obj || obj === "not-modified") return null;
    return { record: JSON.parse(await obj.text()) as T, etag: obj.etag };
  }

  private async resolveFromStore(workspaceKey: string): Promise<OwnerResolution> {
    const key = ownershipKey(this.prefixOf(workspaceKey));
    const term = this._term;
    for (let attempt = 0; attempt < 8; attempt++) {
      const current = await this.load<OwnershipRecord>(key);
      const owner = current?.record;
      if (owner && owner.nodeId !== "" && owner.nodeId !== this.nodeId) {
        const lease = await this.load<NodeLeaseRecord>(nodeLeaseKey(owner.nodeId));
        const leaseValid = lease !== null && lease.record.expiresAt > this._now();
        // A node that restarted on a new address keeps its id: follow the lease.
        const url = leaseValid ? lease.record.ownerUrl : owner.ownerUrl;
        if (leaseValid && (await this.isAlive(owner.nodeId, url)) !== false) {
          const ttl = this._opts.remoteCacheTtlMs ?? 0;
          if (ttl > 0) {
            this._remote.set(workspaceKey, {
              ownerUrl: url,
              nodeId: owner.nodeId,
              until: Math.min(this._now() + ttl, lease.record.expiresAt),
            });
          }
          return { local: false, ownerUrl: url };
        }
      }
      // No owner, a released record, a dead owner, or a record left by an
      // earlier run of this node: claim it with the next epoch.
      const epoch = (owner?.epoch ?? 0) + 1;
      const next: OwnershipRecord = { nodeId: this.nodeId, ownerUrl: this.ownerUrl, epoch };
      let res: { etag: string } | "conflict";
      try {
        res = await this._store.put(key, JSON.stringify(next), {
          onlyIf: current ? { etag: current.etag } : { absent: true },
        });
      } catch (err) {
        if (!isRetryable(err)) throw err;
        // Unknown outcome: the next read of own.json settles it. If our write
        // landed, the loop claims again with one more epoch, which is safe.
        continue;
      }
      if (res === "conflict") continue; // lost the race: reload and forward to the winner
      if (term !== this._term || !this.hasValidLease) throw new NodeLeaseLostError();
      const cleanRelease = owner !== undefined && owner.nodeId === "";
      this._remote.delete(workspaceKey);
      this._owned.set(workspaceKey, {
        epoch,
        previousNodeId: owner && !cleanRelease ? owner.nodeId : null,
        previousOwnerUrl: owner && !cleanRelease ? owner.ownerUrl : null,
        previousEpoch: owner?.epoch ?? 0,
      });
      return { local: true, epoch };
    }
    throw new Error(`could not settle ownership of ${workspaceKey}`);
  }
}

// -----------------------------------------------------------------------------
// Rendezvous hashing
// -----------------------------------------------------------------------------

function fnv1a32(input: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < input.length; i++) {
    const c = input.charCodeAt(i);
    h ^= c & 0xff;
    h = Math.imul(h, 0x01000193);
    h ^= c >>> 8;
    h = Math.imul(h, 0x01000193);
  }
  // Final avalanche (murmur3 fmix32): plain FNV-1a clusters on similar suffixes.
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  h ^= h >>> 16;
  return h >>> 0;
}

export interface ExpiredNodeLeaseSweepOptions {
  /** How long a lease must have been expired before its record is deleted (default 1 hour). */
  graceMs?: number;
  now?: () => number;
  /**
   * Proof that a node with an expired lease is dead (e.g. a failed health
   * check): its record is deleted without waiting for `graceMs`. Never asked
   * about a node whose lease is still valid.
   */
  isNodeDead?: (nodeId: string, ownerUrl: string) => boolean | Promise<boolean>;
  /** Report the lease keys in `wouldDelete` and delete none. */
  dryRun?: boolean;
}

export interface ExpiredNodeLeaseSweepResult {
  /** Lease keys deleted. */
  deleted: string[];
  /** Lease keys a dry run found, left in the store. */
  wouldDelete: string[];
  /** Nodes whose lease has not expired. */
  skippedLive: number;
  /** Nodes whose lease expired less than `graceMs` ago. */
  skippedYoung: number;
}

/**
 * Delete the `nodes/<nodeId>.json` records of nodes whose lease expired more
 * than `graceMs` ago. A node that stops gracefully deletes its own record; a
 * crashed one leaves it behind for this sweep.
 *
 * For hosts whose WAL keeps nothing under `nodes/` (`ObjectEpochWalStore`,
 * external WAL stores). With `FollowerWalStore` use `sweepDeadNodeBundles`,
 * which removes a lease only together with the node's consolidated bundle log.
 *
 * Deleting the record of a node that is merely paused is safe: its next
 * renewal fails the `If-Match` and the node stops serving.
 */
export async function sweepExpiredNodeLeases(
  store: ObjectStoreLike,
  options: ExpiredNodeLeaseSweepOptions = {},
): Promise<ExpiredNodeLeaseSweepResult> {
  const graceMs = Math.max(0, options.graceMs ?? 60 * 60 * 1000);
  const now = (options.now ?? Date.now)();
  const result: ExpiredNodeLeaseSweepResult = { deleted: [], wouldDelete: [], skippedLive: 0, skippedYoung: 0 };
  const expired: string[] = [];
  let startAfter: string | undefined;
  for (;;) {
    const page = await store.list({ prefix: "nodes/", ...(startAfter !== undefined ? { startAfter } : {}) });
    for (const { key } of page.objects) {
      if (!/^nodes\/[^/]+\.json$/.test(key)) continue;
      const obj = await store.get(key);
      if (!obj || obj === "not-modified") continue; // deleted since the listing
      let lease: NodeLeaseRecord | null = null;
      try {
        lease = JSON.parse(await obj.text()) as NodeLeaseRecord;
      } catch {
        // Unreadable: no node can renew it, so it goes.
      }
      if (lease && typeof lease.expiresAt === "number") {
        if (lease.expiresAt > now) {
          result.skippedLive++;
          continue;
        }
        if (now - lease.expiresAt < graceMs && !(await options.isNodeDead?.(lease.nodeId, lease.ownerUrl))) {
          result.skippedYoung++;
          continue;
        }
      }
      expired.push(key);
    }
    if (!page.truncated || page.objects.length === 0) break;
    startAfter = page.nextCursor ?? page.objects[page.objects.length - 1]!.key;
  }
  if (options.dryRun) {
    result.wouldDelete = expired;
    return result;
  }
  for (let i = 0; i < expired.length; i += 500) await store.delete(expired.slice(i, i + 500));
  result.deleted = expired;
  return result;
}

/**
 * Highest-random-weight pick of the node that should own `workspaceKey`.
 * Deterministic for a node set in any order; removing a node only moves the
 * workspaces that node owned.
 */
export function rendezvousPickOwner(
  workspaceKey: string,
  nodes: ReadonlyArray<{ nodeId: string; ownerUrl: string }>,
): { nodeId: string; ownerUrl: string } | null {
  let best: { nodeId: string; ownerUrl: string } | null = null;
  let bestWeight = -1;
  for (const node of nodes) {
    const weight = fnv1a32(`${node.nodeId}\u0000${workspaceKey}`);
    if (weight > bestWeight || (weight === bestWeight && best !== null && node.nodeId < best.nodeId)) {
      best = node;
      bestWeight = weight;
    }
  }
  return best;
}

// -----------------------------------------------------------------------------
// HTTP forwarding
// -----------------------------------------------------------------------------

/**
 * Forward `request` to the owner at `ownerUrl`, keeping method, path, query,
 * headers and body. A request that was already forwarded once is answered
 * with `508` instead of being forwarded again: two nodes that each believe
 * the other owns the workspace must not bounce a request forever. The caller
 * should `invalidate` its cached owner and let the client retry.
 *
 * WebSocket upgrades cannot go through `fetch`; hosts proxy those themselves.
 */
export async function forwardHttpRequest(
  ownerUrl: string,
  request: Request,
  fetchImpl: typeof fetch = fetch,
  options: { forwardedBy?: string } = {},
): Promise<Response> {
  const already = request.headers.get(FORWARDED_BY_HEADER);
  if (already !== null) {
    return new Response(JSON.stringify({ error: "forward-loop", forwardedBy: already }), {
      status: 508,
      headers: { "content-type": "application/json" },
    });
  }
  const source = new URL(request.url);
  const target = new URL(ownerUrl);
  const basePath = target.pathname.replace(/\/+$/, "");
  target.pathname = `${basePath}${source.pathname}`;
  target.search = source.search;

  const headers = new Headers(request.headers);
  headers.delete("host");
  headers.set(FORWARDED_BY_HEADER, options.forwardedBy ?? "syncbase-node");
  const hasBody = request.method !== "GET" && request.method !== "HEAD";
  try {
    return await fetchImpl(target.toString(), {
      method: request.method,
      headers,
      ...(hasBody ? { body: await request.arrayBuffer() } : {}),
      redirect: "manual",
    });
  } catch (err) {
    return new Response(
      JSON.stringify({ error: "owner-unreachable", ownerUrl, message: err instanceof Error ? err.message : String(err) }),
      { status: 502, headers: { "content-type": "application/json" } },
    );
  }
}
