/**
 * RFC 0002 Phase 4: `FollowerWalStore`, the fast multi-node hot WAL with no
 * external database (adopted from `denoland/celld`).
 *
 * - `append` hands the batch to follower nodes and resolves once a quorum of
 *   them has fsynced it, so the caller's `OutputGate` releases without waiting
 *   for the object store.
 * - A per-node `NodeWalBundler` packs the frames of every active workspace on
 *   the node into one object `nodes/<nodeId>/bundles/<seq, 10d>.sbwal`
 *   (`If-None-Match: *`), then tells the followers they may drop those frames.
 * - On failover the new owner seals the dead node's bundle log with a 0-byte
 *   object at its first gap, fences the dead node on its followers, collects
 *   the frames that never reached a bundle, and stores them once at
 *   `nodes/<nodeId>/recovered/<seal seq, 10d>.sbwal`. Later recoveries read
 *   that object and need no follower.
 *
 * Requirements this module cannot check:
 * - A node id is never reused after its bundle log was sealed. Give every
 *   process start its own node id when using this store.
 * - A frame is safe after one node failure only: the owner plus `quorum`
 *   followers hold it until its bundle is uploaded.
 */

import {
  type WalBatch,
  type WalBundle,
  type WalBundleTarget,
  type WalStore,
  type WorkspaceWalFrame,
  nodeBundleKeyPrefix,
  nodeLeaseKey,
  walBundleKey,
  walPosition,
} from "./host-adapters.ts";
import type { NodeLeaseRecord } from "./host-adapters.ts";
import {
  WalFencedError,
  type WalRetryOptions,
  type WalSealSweepOptions,
  type WalSealSweepResult,
  createIfAbsent,
  listAllObjects,
  mapWithConcurrency,
  recoverTransactions,
  retryIdempotent,
  validateWalBatch,
  walJsonParse,
  walJsonStringify,
  walSealOldEnough,
} from "./epoch-wal.ts";
import { ObjectManifestStore } from "./manifest-v2.ts";
import type { ObjectStoreLike } from "./object-store.ts";

// -----------------------------------------------------------------------------
// Frames and bundles
// -----------------------------------------------------------------------------

/**
 * A `WorkspaceWalFrame` as it travels to followers. `bundleSeq` is the bundle
 * the owner will upload the frame in, which is what lets a follower trim by
 * bundle and answer "everything after bundle N".
 */
export interface NodeWalFrame extends WorkspaceWalFrame {
  nodeId: string;
  bundleSeq: number;
  /** Position in the node's frame stream, starting at 1. */
  frameSeq: number;
}

interface StoredBundle extends WalBundle {
  v: 1 | 4;
  bundleId: string;
  frames: NodeWalFrame[];
  /** True for the follower tail stored by a recovery. */
  recovered?: boolean;
}

const pad10 = (n: number) => String(n).padStart(10, "0");

/** Key of the follower tail a recovery stored for a node sealed at `sealSeq`. */
export function recoveredTailKey(nodeId: string, sealSeq: number): string {
  return `nodes/${encodeURIComponent(nodeId)}/recovered/${pad10(sealSeq)}.sbwal`;
}

function parseBundleSeq(prefix: string, key: string): number | null {
  if (!key.startsWith(prefix)) return null;
  const m = /^(\d{10})\.sbwal$/.exec(key.slice(prefix.length));
  return m ? Number(m[1]) : null;
}

function decodeBundle(text: string): StoredBundle {
  const parsed = walJsonParse<StoredBundle>(text);
  if (!parsed || !Array.isArray(parsed.frames) || parsed.v !== bundleVersion(parsed.frames)) throw new Error("not a syncbase WAL bundle");
  for (const frame of parsed.frames) validateWalBatch(frame.batch);
  return parsed;
}

function bundleVersion(frames: NodeWalFrame[]): 1 | 4 {
  return frames.some(f => f.batch.formatVersion === 4) ? 4 : 1;
}

/** Retries may duplicate a frame, but must not overwrite an earlier transaction. */
export function includeWalFrame(frames: Map<string, NodeWalFrame>, frame: NodeWalFrame): void {
  const key = `${frame.bundleSeq}:${frame.frameSeq}`;
  const prior = frames.get(key);
  if (prior && walJsonStringify(prior) !== walJsonStringify(frame)) throw new Error(`conflicting WAL frame ${key}`);
  frames.set(key, frame);
}

function randomId(): string {
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}

function deferred<T = void>() {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

// -----------------------------------------------------------------------------
// Transport
// -----------------------------------------------------------------------------

export type ReplicateResult = { ok: true; fsyncedAtMs: number } | { ok: false; reason: string };

/** How an owner reaches follower nodes. A `reason` of `"fenced"` tells the sender to step down. */
export interface FollowerTransport {
  replicateFrame(followerUrl: string, frame: NodeWalFrame): Promise<ReplicateResult>;
  /**
   * Frames of `deadNodeId` in bundles after `afterBundleSeq`. Asking for a
   * node's tail fences it on that follower: no later frame from it is accepted.
   */
  fetchTail(followerUrl: string, deadNodeId: string, afterBundleSeq: number): Promise<NodeWalFrame[]>;
  /** Bundles `<= bundleSeq` of `nodeId` are in the object store; the follower may drop their frames. */
  ackBundleUploaded(followerUrl: string, nodeId: string, bundleSeq: number): Promise<void>;
}

// -----------------------------------------------------------------------------
// Follower storage
// -----------------------------------------------------------------------------

/** Where a follower (or an owner, for its own copy) keeps frames. */
export interface FollowerFrameStorage {
  /** Resolves once the frame is durable (fsynced). */
  append(frame: NodeWalFrame): Promise<void>;
  tail(nodeId: string, afterBundleSeq: number): Promise<NodeWalFrame[]>;
  trim(nodeId: string, throughBundleSeq: number): Promise<void>;
  fence(nodeId: string): Promise<void>;
  isFenced(nodeId: string): Promise<boolean>;
}

function frameOrder(a: NodeWalFrame, b: NodeWalFrame): number {
  return a.bundleSeq - b.bundleSeq || a.frameSeq - b.frameSeq;
}

/** `FollowerFrameStorage` in memory: for tests and for hosts that accept RAM-only followers. */
export class MemoryFollowerStorage implements FollowerFrameStorage {
  private readonly _frames = new Map<string, NodeWalFrame[]>();
  private readonly _fenced = new Set<string>();
  /** Artificial fsync latency, in ms. */
  fsyncDelayMs = 0;

  async append(frame: NodeWalFrame): Promise<void> {
    if (this.fsyncDelayMs > 0) await new Promise<void>((r) => setTimeout(r, this.fsyncDelayMs));
    let list = this._frames.get(frame.nodeId);
    if (!list) {
      list = [];
      this._frames.set(frame.nodeId, list);
    }
    const prior = list.find(f => f.bundleSeq === frame.bundleSeq && f.frameSeq === frame.frameSeq);
    if (!prior) list.push(frame);
    else if (walJsonStringify(prior) !== walJsonStringify(frame)) throw new Error("conflicting WAL frame");
  }

  async tail(nodeId: string, afterBundleSeq: number): Promise<NodeWalFrame[]> {
    return (this._frames.get(nodeId) ?? []).filter((f) => f.bundleSeq > afterBundleSeq).sort(frameOrder);
  }

  async trim(nodeId: string, throughBundleSeq: number): Promise<void> {
    const kept = (this._frames.get(nodeId) ?? []).filter((f) => f.bundleSeq > throughBundleSeq);
    if (kept.length > 0) this._frames.set(nodeId, kept);
    else this._frames.delete(nodeId);
  }

  async fence(nodeId: string): Promise<void> {
    this._fenced.add(nodeId);
  }

  async isFenced(nodeId: string): Promise<boolean> {
    return this._fenced.has(nodeId);
  }

  /** Frames currently held for `nodeId` (or for every node). */
  frameCount(nodeId?: string): number {
    if (nodeId !== undefined) return this._frames.get(nodeId)?.length ?? 0;
    let n = 0;
    for (const list of this._frames.values()) n += list.length;
    return n;
  }
}

/**
 * The file operations `FileFollowerStorage` needs. `@syncbase/node` supplies
 * them over `node:fs`; this package stays free of Node imports.
 */
export interface FollowerFileSystem {
  /** Append to a file, creating it and its directory, and fsync before resolving. */
  append(path: string, data: string): Promise<void>;
  read(path: string): Promise<string | null>;
  /** File names directly under `dir` (empty when it does not exist). */
  list(dir: string): Promise<string[]>;
  remove(path: string): Promise<void>;
}

/**
 * `FollowerFrameStorage` on local disk: one append-only JSON-lines file per
 * `(node, bundle)`, so trimming a bundle is one unlink.
 */
export class FileFollowerStorage implements FollowerFrameStorage {
  constructor(
    private readonly _fs: FollowerFileSystem,
    private readonly _dir: string,
  ) {}

  private nodeDir(nodeId: string): string {
    return `${this._dir.replace(/\/+$/, "")}/${encodeURIComponent(nodeId)}`;
  }

  async append(frame: NodeWalFrame): Promise<void> {
    await this._fs.append(`${this.nodeDir(frame.nodeId)}/${pad10(frame.bundleSeq)}.log`, `${walJsonStringify(frame)}\n`);
  }

  private async bundleFiles(nodeId: string): Promise<Array<{ name: string; bundleSeq: number }>> {
    const names = await this._fs.list(this.nodeDir(nodeId));
    const out: Array<{ name: string; bundleSeq: number }> = [];
    for (const name of names) {
      const m = /^(\d{10})\.log$/.exec(name);
      if (m) out.push({ name, bundleSeq: Number(m[1]) });
    }
    return out.sort((a, b) => a.bundleSeq - b.bundleSeq);
  }

  async tail(nodeId: string, afterBundleSeq: number): Promise<NodeWalFrame[]> {
    const frames = new Map<string, NodeWalFrame>();
    for (const file of await this.bundleFiles(nodeId)) {
      if (file.bundleSeq <= afterBundleSeq) continue;
      const text = (await this._fs.read(`${this.nodeDir(nodeId)}/${file.name}`)) ?? "";
      // A torn last line was never acknowledged. A corrupt complete record is fatal.
      for (const line of text.split("\n").slice(0, -1)) {
        if (!line) continue;
        includeWalFrame(frames, walJsonParse<NodeWalFrame>(line));
      }
    }
    return Array.from(frames.values()).sort(frameOrder);
  }

  async trim(nodeId: string, throughBundleSeq: number): Promise<void> {
    for (const file of await this.bundleFiles(nodeId)) {
      if (file.bundleSeq <= throughBundleSeq) await this._fs.remove(`${this.nodeDir(nodeId)}/${file.name}`);
    }
  }

  async fence(nodeId: string): Promise<void> {
    if (!(await this.isFenced(nodeId))) await this._fs.append(`${this.nodeDir(nodeId)}/fenced`, "1\n");
  }

  async isFenced(nodeId: string): Promise<boolean> {
    return (await this._fs.read(`${this.nodeDir(nodeId)}/fenced`)) !== null;
  }
}

// -----------------------------------------------------------------------------
// Follower replica
// -----------------------------------------------------------------------------

export const FOLLOWER_PATH_PREFIX = "/__syncbase/follower";

function json(body: unknown, status = 200): Response {
  return new Response(walJsonStringify(body), { status, headers: { "content-type": "application/json" } });
}

/**
 * The follower side: keeps the frames other nodes replicate to this node
 * until their bundle is uploaded, and serves them to whoever recovers a dead
 * node. Call it in process or mount `handleRequest` on the node's HTTP server.
 */
export class FollowerReplica {
  readonly storage: FollowerFrameStorage;
  private readonly _now: () => number;
  private readonly _fenced = new Set<string>();
  /** Highest owner epoch seen per workspace: a frame from an older epoch comes from a zombie. */
  private readonly _epochs = new Map<string, number>();

  constructor(options: { storage?: FollowerFrameStorage; now?: () => number } = {}) {
    this.storage = options.storage ?? new MemoryFollowerStorage();
    this._now = options.now ?? Date.now;
  }

  private async fenced(nodeId: string): Promise<boolean> {
    if (this._fenced.has(nodeId)) return true;
    if (await this.storage.isFenced(nodeId)) {
      this._fenced.add(nodeId);
      return true;
    }
    return false;
  }

  async replicate(frame: NodeWalFrame): Promise<ReplicateResult> {
    if (await this.fenced(frame.nodeId)) return { ok: false, reason: "fenced" };
    const seen = this._epochs.get(frame.workspaceKey) ?? 0;
    if (frame.batch.epoch < seen) return { ok: false, reason: "fenced" };
    this._epochs.set(frame.workspaceKey, frame.batch.epoch);
    await this.storage.append(frame);
    // A fence that arrived during the fsync may have read the tail without
    // this frame, so the sender must not treat it as acknowledged.
    if (this._fenced.has(frame.nodeId)) return { ok: false, reason: "fenced" };
    return { ok: true, fsyncedAtMs: this._now() };
  }

  /** Fence `nodeId` here, then return its frames in bundles after `afterBundleSeq`. */
  async fetchTail(nodeId: string, afterBundleSeq: number): Promise<NodeWalFrame[]> {
    this._fenced.add(nodeId);
    await this.storage.fence(nodeId);
    return this.storage.tail(nodeId, afterBundleSeq);
  }

  async ackBundle(nodeId: string, bundleSeq: number): Promise<void> {
    await this.storage.trim(nodeId, bundleSeq);
  }

  async handleReplicate(request: Request): Promise<Response> {
    const frame = walJsonParse<NodeWalFrame>(await request.text());
    return json(await this.replicate(frame));
  }

  async handleFetchTail(request: Request): Promise<Response> {
    const body = walJsonParse<{ nodeId: string; afterBundleSeq: number }>(await request.text());
    return json({ frames: await this.fetchTail(body.nodeId, body.afterBundleSeq) });
  }

  async handleAckBundle(request: Request): Promise<Response> {
    const body = walJsonParse<{ nodeId: string; bundleSeq: number }>(await request.text());
    await this.ackBundle(body.nodeId, body.bundleSeq);
    return json({ ok: true });
  }

  /** Routes `POST /__syncbase/follower/{replicate,tail,ack}`; `null` for any other request. */
  async handleRequest(request: Request): Promise<Response | null> {
    const path = new URL(request.url).pathname;
    if (!path.startsWith(`${FOLLOWER_PATH_PREFIX}/`)) return null;
    if (request.method !== "POST") return json({ error: "method-not-allowed" }, 405);
    try {
      switch (path.slice(FOLLOWER_PATH_PREFIX.length + 1)) {
        case "replicate":
          return await this.handleReplicate(request);
        case "tail":
          return await this.handleFetchTail(request);
        case "ack":
          return await this.handleAckBundle(request);
        default:
          return json({ error: "not-found" }, 404);
      }
    } catch (err) {
      return json({ error: err instanceof Error ? err.message : String(err) }, 500);
    }
  }
}

/** `FollowerTransport` that calls `FollowerReplica`s in the same process. */
export class InMemoryFollowerTransport implements FollowerTransport {
  private readonly _replicas = new Map<string, FollowerReplica>();
  private readonly _down = new Set<string>();
  /** Artificial network latency per call, in ms. */
  delayMs = 0;
  calls = { replicate: 0, fetchTail: 0, ack: 0 };

  register(followerUrl: string, replica: FollowerReplica): this {
    this._replicas.set(followerUrl, replica);
    return this;
  }

  /** Make every call to `followerUrl` fail, or work again. */
  setDown(followerUrl: string, down = true): void {
    if (down) this._down.add(followerUrl);
    else this._down.delete(followerUrl);
  }

  private async reach(followerUrl: string): Promise<FollowerReplica> {
    if (this.delayMs > 0) await new Promise<void>((r) => setTimeout(r, this.delayMs));
    const replica = this._replicas.get(followerUrl);
    if (!replica || this._down.has(followerUrl)) throw new Error(`follower ${followerUrl} unreachable`);
    return replica;
  }

  async replicateFrame(followerUrl: string, frame: NodeWalFrame): Promise<ReplicateResult> {
    this.calls.replicate++;
    try {
      // Copy through the wire encoding so both sides never share objects.
      return await (await this.reach(followerUrl)).replicate(walJsonParse(walJsonStringify(frame)));
    } catch (err) {
      return { ok: false, reason: err instanceof Error ? err.message : String(err) };
    }
  }

  async fetchTail(followerUrl: string, deadNodeId: string, afterBundleSeq: number): Promise<NodeWalFrame[]> {
    this.calls.fetchTail++;
    return (await this.reach(followerUrl)).fetchTail(deadNodeId, afterBundleSeq);
  }

  async ackBundleUploaded(followerUrl: string, nodeId: string, bundleSeq: number): Promise<void> {
    this.calls.ack++;
    await (await this.reach(followerUrl)).ackBundle(nodeId, bundleSeq);
  }
}

/** `FollowerTransport` over HTTP, against nodes that mount `FollowerReplica.handleRequest`. */
export class HttpFollowerTransport implements FollowerTransport {
  private readonly _fetch: typeof fetch;
  private readonly _headers: Record<string, string>;

  constructor(options: { fetch?: typeof fetch; headers?: Record<string, string> } = {}) {
    this._fetch = options.fetch ?? fetch;
    this._headers = options.headers ?? {};
  }

  private async post<T>(followerUrl: string, path: string, body: unknown): Promise<T> {
    const res = await this._fetch(`${followerUrl.replace(/\/+$/, "")}${FOLLOWER_PATH_PREFIX}/${path}`, {
      method: "POST",
      headers: { "content-type": "application/json", ...this._headers },
      body: walJsonStringify(body),
    });
    if (!res.ok) throw new Error(`follower ${followerUrl} answered ${res.status} on ${path}`);
    return walJsonParse<T>(await res.text());
  }

  async replicateFrame(followerUrl: string, frame: NodeWalFrame): Promise<ReplicateResult> {
    try {
      return await this.post<ReplicateResult>(followerUrl, "replicate", frame);
    } catch (err) {
      return { ok: false, reason: err instanceof Error ? err.message : String(err) };
    }
  }

  async fetchTail(followerUrl: string, deadNodeId: string, afterBundleSeq: number): Promise<NodeWalFrame[]> {
    const res = await this.post<{ frames: NodeWalFrame[] }>(followerUrl, "tail", { nodeId: deadNodeId, afterBundleSeq });
    return res.frames;
  }

  async ackBundleUploaded(followerUrl: string, nodeId: string, bundleSeq: number): Promise<void> {
    await this.post(followerUrl, "ack", { nodeId, bundleSeq });
  }
}

// -----------------------------------------------------------------------------
// Bundle log
// -----------------------------------------------------------------------------

export interface SealedBundleLog {
  /** Position of the 0-byte seal. Bundles before it are committed; nothing after it counts. */
  sealSeq: number;
  /** Keys of the committed bundles, in order. */
  bundleKeys: string[];
}

async function listBundleLog(
  store: ObjectStoreLike,
  nodeId: string,
  opts: WalRetryOptions,
): Promise<Array<{ seq: number; key: string; size: number }>> {
  const prefix = nodeBundleKeyPrefix(nodeId);
  const out: Array<{ seq: number; key: string; size: number }> = [];
  for (const o of await listAllObjects(store, prefix, opts)) {
    const seq = parseBundleSeq(prefix, o.key);
    if (seq !== null) out.push({ seq, key: o.key, size: o.size });
  }
  return out.sort((a, b) => a.seq - b.seq);
}

/**
 * Seal a node's bundle log at its first gap with a 0-byte object
 * (`If-None-Match: *`). If the node fills that slot first, list again and
 * move on. Idempotent: a log that is already sealed is returned as it is.
 */
export async function sealNodeBundleLog(
  store: ObjectStoreLike,
  nodeId: string,
  opts: WalRetryOptions = {},
): Promise<SealedBundleLog> {
  const prefix = nodeBundleKeyPrefix(nodeId);
  for (let round = 0; round < 10_000; round++) {
    const entries = await listBundleLog(store, nodeId, opts);
    // Uploads are strictly sequential, so the log ends right after its last
    // data bundle. A 0-byte object below that is a seal that landed in a slot
    // the node had already used and deleted again; it fences nothing.
    let lastData = 0;
    for (const e of entries) if (e.size > 0) lastData = Math.max(lastData, e.seq);
    const gap = lastData + 1;
    if (entries.some((e) => e.seq === gap)) {
      return { sealSeq: gap, bundleKeys: entries.filter((e) => e.size > 0).map((e) => e.key) };
    }
    // Whatever the outcome, list again: only a seal seen at the end of a fresh listing counts.
    await createIfAbsent(store, walBundleKey(prefix, gap), new Uint8Array(0), (e) => e.size === 0, opts);
  }
  throw new Error(`could not seal the bundle log of node ${nodeId}`);
}

async function readBundleFrames(
  store: ObjectStoreLike,
  keys: readonly string[],
  opts: WalRetryOptions,
): Promise<NodeWalFrame[]> {
  const bundles = await mapWithConcurrency(keys, 8, async (key) => {
    const obj = await retryIdempotent(() => store.get(key), opts);
    if (!obj || obj === "not-modified" || obj.size === 0) return [];
    return decodeBundle(await obj.text()).frames;
  });
  return bundles.flat();
}

// -----------------------------------------------------------------------------
// Node bundler
// -----------------------------------------------------------------------------

export interface NodeWalBundlerOptions extends WalRetryOptions {
  store: ObjectStoreLike;
  nodeId: string;
  /** Upload at most this long after the first frame of a bundle (default 100 ms). `null`: only on `flush()` or size. */
  flushIntervalMs?: number | null;
  /** Close a bundle at this many encoded bytes (default 1 MiB). */
  maxBundleBytes?: number;
  /** Close a bundle at this many frames (default 2,048). */
  maxBundleFrames?: number;
  /** Followers to notify after each upload, with the transport to reach them. */
  transport?: FollowerTransport;
  followerUrls?: readonly string[];
  /** The owner's own copy of its frames, trimmed after each upload. */
  localStorage?: FollowerFrameStorage;
  /** The node's bundle log was sealed by another node: stop serving every workspace. */
  onFenced?: () => void;
  now?: () => number;
  setTimer?: (fn: () => void, ms: number) => unknown;
  clearTimer?: (handle: unknown) => void;
}

interface PendingBundle {
  seq: number;
  bundleId: string;
  frames: NodeWalFrame[];
  encoded: string[];
  bytes: number;
  done: ReturnType<typeof deferred<void>>;
}

export interface EnqueuedFrame {
  frame: NodeWalFrame;
  /** Resolves when the frame's bundle is in the object store; rejects with `WalFencedError` if the log was sealed. */
  uploaded: Promise<void>;
}

/**
 * Packs the WAL frames of every workspace on one node into one object per
 * flush window. Uploads are strictly sequential, so the bundle log never has
 * a hole and "the first gap" is always its end.
 */
export class NodeWalBundler implements WalBundleTarget {
  readonly nodeId: string;
  readonly bundleKeyPrefix: string;
  stats = { bundlesUploaded: 0, framesUploaded: 0, bundlesDeleted: 0 };
  private readonly _opts: NodeWalBundlerOptions;
  private readonly _store: ObjectStoreLike;
  private readonly _now: () => number;
  private _ready: Promise<void> | null = null;
  private _started = false;
  private _fenced = false;
  private _open: PendingBundle | null = null;
  private _nextSeq = 1;
  private _frameSeq = 0;
  private readonly _queue: PendingBundle[] = [];
  private _pump: Promise<void> = Promise.resolve();
  private _timer: unknown = null;
  private _lastError: unknown = null;
  private readonly _uploaded: Array<{ seq: number; key: string; need: Map<string, number> }> = [];
  private readonly _flushed = new Map<string, number>();

  constructor(options: NodeWalBundlerOptions) {
    this._opts = options;
    this._store = options.store;
    this.nodeId = options.nodeId;
    this.bundleKeyPrefix = nodeBundleKeyPrefix(options.nodeId);
    this._now = options.now ?? Date.now;
  }

  get fenced(): boolean {
    return this._fenced;
  }

  /** Bundle the next enqueued frame goes into. */
  get openBundleSeq(): number {
    return this._open?.seq ?? this._nextSeq;
  }

  /** Bundles closed or open that are not in the object store yet. */
  get pendingBundles(): number {
    return this._queue.length + (this._open ? 1 : 0);
  }

  /** Find the end of this node's bundle log. Idempotent; must resolve before `enqueue`. */
  ready(): Promise<void> {
    this._ready ??= (async () => {
      const entries = await listBundleLog(this._store, this.nodeId, this._opts);
      let lastData = 0;
      for (const e of entries) if (e.size > 0) lastData = Math.max(lastData, e.seq);
      this._nextSeq = lastData + 1;
      // A seal only counts at the end of the log (see `sealNodeBundleLog`).
      if (entries.some((e) => e.seq === lastData + 1)) this.markFenced();
      this._started = true;
    })();
    return this._ready;
  }

  enqueue(frame: WorkspaceWalFrame): EnqueuedFrame {
    if (!this._started) throw new Error("NodeWalBundler.ready() must resolve before enqueue()");
    if (this._fenced) {
      const uploaded = Promise.reject(new WalFencedError(`bundle log of node ${this.nodeId} is sealed`));
      uploaded.catch(() => {});
      return { frame: { ...frame, nodeId: this.nodeId, bundleSeq: this._nextSeq, frameSeq: ++this._frameSeq }, uploaded };
    }
    if (!this._open) {
      this._open = { seq: this._nextSeq++, bundleId: randomId(), frames: [], encoded: [], bytes: 0, done: deferred() };
      this._open.done.promise.catch(() => {});
    }
    const open = this._open;
    const full: NodeWalFrame = { ...frame, nodeId: this.nodeId, bundleSeq: open.seq, frameSeq: ++this._frameSeq };
    const encoded = walJsonStringify(full);
    open.frames.push(full);
    open.encoded.push(encoded);
    open.bytes += encoded.length;
    if (
      open.bytes >= (this._opts.maxBundleBytes ?? 1024 * 1024) ||
      open.frames.length >= (this._opts.maxBundleFrames ?? 2048)
    ) {
      this.closeOpen();
      void this.pump();
    } else {
      this.armTimer();
    }
    return { frame: full, uploaded: open.done.promise };
  }

  /** Upload everything enqueued so far. Rejects if the log is sealed or the store keeps failing. */
  async flush(): Promise<void> {
    await this.ready();
    this.closeOpen();
    await this.pump();
    if (this._fenced) throw new WalFencedError(`bundle log of node ${this.nodeId} is sealed`);
    if (this._queue.length > 0) throw this._lastError ?? new Error("bundle upload failed");
  }

  /**
   * `workspaceKey` is consolidated through `upToSeq`. Bundles whose every
   * frame is covered are deleted, oldest first, always keeping the newest
   * uploaded bundle so the end of the log stays visible.
   */
  markFlushed(workspaceKey: string, upToSeq: number): void {
    if (upToSeq <= (this._flushed.get(workspaceKey) ?? 0)) return;
    this._flushed.set(workspaceKey, upToSeq);
    const doomed: string[] = [];
    while (this._uploaded.length > 1) {
      const first = this._uploaded[0]!;
      let covered = true;
      for (const [ws, lastSeq] of first.need) {
        if ((this._flushed.get(ws) ?? 0) < lastSeq) {
          covered = false;
          break;
        }
      }
      if (!covered) break;
      doomed.push(first.key);
      this._uploaded.shift();
    }
    if (doomed.length === 0) return;
    this.stats.bundlesDeleted += doomed.length;
    void retryIdempotent(() => this._store.delete(doomed), this._opts).catch(() => {});
  }

  /**
   * Graceful shutdown: flush what is pending, stop the timer, and seal the
   * bundle log with a 0-byte object at its end (`If-None-Match: *`). A node id
   * is never reused, so the seal is what lets `sweepDeadNodeBundles` delete
   * the node's bundles once every workspace in them has consolidated.
   *
   * The bundler takes no frame afterwards. A log that never held a bundle
   * gets no seal (there is nothing to prune). Finding the log sealed by
   * another node is not an error here; a failing store is.
   */
  async close(): Promise<void> {
    this.disarmTimer();
    if (!this._started || this._fenced) return;
    try {
      await this.flush();
    } catch (err) {
      if (!(err instanceof WalFencedError)) throw err;
      return;
    }
    const sealSeq = this._nextSeq;
    // Closed for good, without `onFenced`: nobody took this node's workspaces away.
    this._fenced = true;
    if (sealSeq === 1) return;
    await createIfAbsent(
      this._store,
      walBundleKey(this.bundleKeyPrefix, sealSeq),
      new Uint8Array(0),
      (existing) => existing.size === 0,
      this._opts,
    );
  }

  private closeOpen(): void {
    this.disarmTimer();
    if (!this._open) return;
    this._queue.push(this._open);
    this._open = null;
  }

  private pump(): Promise<void> {
    this._pump = this._pump.then(() => this.drain());
    return this._pump;
  }

  private async drain(): Promise<void> {
    while (this._queue.length > 0 && !this._fenced) {
      const bundle = this._queue[0]!;
      const key = walBundleKey(this.bundleKeyPrefix, bundle.seq);
      const header = walJsonStringify({
        v: bundleVersion(bundle.frames),
        nodeId: this.nodeId,
        bundleSeq: bundle.seq,
        bundleId: bundle.bundleId,
        createdAtMs: this._now(),
      });
      const body = `${header.slice(0, -1)},"frames":[${bundle.encoded.join(",")}]}`;
      let outcome: "created" | "exists";
      try {
        outcome = await createIfAbsent(
          this._store,
          key,
          new TextEncoder().encode(body),
          (existing) => {
            if (existing.size === 0) return false;
            try {
              return decodeBundle(existing.text).bundleId === bundle.bundleId;
            } catch {
              return false;
            }
          },
          this._opts,
        );
      } catch (err) {
        // The store is failing: keep the bundle and try again on the next flush.
        this._lastError = err;
        this.armTimer();
        return;
      }
      if (outcome === "exists") {
        this.markFenced();
        return;
      }
      this._queue.shift();
      this._lastError = null;
      this.stats.bundlesUploaded++;
      this.stats.framesUploaded += bundle.frames.length;
      const need = new Map<string, number>();
      for (const f of bundle.frames) need.set(f.workspaceKey, Math.max(need.get(f.workspaceKey) ?? 0, walPosition(f.batch)));
      this._uploaded.push({ seq: bundle.seq, key, need });
      bundle.done.resolve();
      await this.afterUpload(bundle.seq);
    }
  }

  /** The bundle is durable: followers and the local copy may drop its frames. */
  private async afterUpload(bundleSeq: number): Promise<void> {
    const work: Promise<unknown>[] = [];
    if (this._opts.localStorage) work.push(this._opts.localStorage.trim(this.nodeId, bundleSeq));
    if (this._opts.transport) {
      for (const url of this._opts.followerUrls ?? []) {
        work.push(this._opts.transport.ackBundleUploaded(url, this.nodeId, bundleSeq));
      }
    }
    // Best effort: a follower that misses this trims on the next acknowledgement.
    await Promise.allSettled(work);
  }

  private markFenced(): void {
    if (this._fenced) return;
    this._fenced = true;
    this.disarmTimer();
    const err = new WalFencedError(`bundle log of node ${this.nodeId} is sealed`);
    for (const b of this._queue) b.done.reject(err);
    if (this._open) this._open.done.reject(err);
    this._queue.length = 0;
    this._open = null;
    this._opts.onFenced?.();
  }

  private armTimer(): void {
    const ms = this._opts.flushIntervalMs === undefined ? 100 : this._opts.flushIntervalMs;
    if (ms === null || this._timer !== null) return;
    const set = this._opts.setTimer ?? ((fn: () => void, delay: number) => setTimeout(fn, delay));
    this._timer = set(() => {
      this._timer = null;
      this.closeOpen();
      void this.pump();
    }, ms);
    (this._timer as { unref?: () => void } | null)?.unref?.();
  }

  private disarmTimer(): void {
    if (this._timer === null) return;
    (this._opts.clearTimer ?? ((h: unknown) => clearTimeout(h as ReturnType<typeof setTimeout>)))(this._timer);
    this._timer = null;
  }
}

// -----------------------------------------------------------------------------
// FollowerWalStore
// -----------------------------------------------------------------------------

/** Not enough followers of a dead node answered to prove its tail is complete. */
export class FollowerTailUnavailableError extends Error {
  constructor(nodeId: string, got: number, needed: number) {
    super(`tail of node ${nodeId}: ${got} follower(s) answered, ${needed} needed`);
    this.name = "FollowerTailUnavailableError";
  }
}

export interface FollowerWalStoreOptions extends WalRetryOptions {
  store: ObjectStoreLike;
  /** This node. Shared by every `FollowerWalStore` on the node. */
  bundler: NodeWalBundler;
  /** Storage prefix of the workspace partition this store serves. */
  workspaceKey: string;
  transport: FollowerTransport;
  /** Followers this node replicates to. */
  followerUrls: readonly string[];
  /** Follower fsyncs needed before `append` resolves (default 1). */
  quorum?: number;
  /** Local copy of every frame, written alongside replication. */
  localStorage?: FollowerFrameStorage;
  /**
   * A durable log of this node's frames that every node able to recover this
   * one reads too (a disk they share, such as the directory of a filesystem
   * object store). With no follower configured, `append` resolves once the
   * frame is in it instead of forcing a bundle upload per commit; the bundle
   * follows on the bundler's timer. Recovering a dead node fences it here and
   * adds the frames this log still holds to the followers' tail. Give the
   * bundler the same storage as `localStorage` so uploads trim it.
   */
  localWal?: FollowerFrameStorage;
  /**
   * Followers that may hold frames of `nodeId` (default: `followerUrls`, i.e.
   * every node replicates to the same peers). List this node's own replica
   * address here when it follows other nodes.
   */
  followersOf?: (nodeId: string) => readonly string[] | Promise<readonly string[]>;
  /**
   * Followers of a dead node that must answer before its tail is trusted
   * (default: `followers - quorum + 1`, the smallest set that overlaps every
   * quorum the dead node could have used).
   */
  tailQuorum?: number;
  /**
   * Whether another node is dead, so its bundle log is sealed and its tail
   * recovered (default: its node lease is missing or expired). Pass the
   * previous owner as dead when it was taken over through `isNodeAlive`.
   */
  isNodeDead?: (nodeId: string) => boolean | Promise<boolean>;
  /**
   * Nodes that may hold this workspace's frames (default: every node with a
   * lease record or a bundle log under `nodes/`). Include the previous owner
   * from `NodeLeaseCoordinator.takeoverInfo` when lease records are cleaned up.
   */
  recoverySources?: () => readonly string[] | Promise<readonly string[]>;
  now?: () => number;
}

export class FollowerWalStore implements WalStore {
  readonly workspaceKey: string;
  readonly quorum: number;
  private readonly _opts: FollowerWalStoreOptions;
  private readonly _store: ObjectStoreLike;
  private readonly _bundler: NodeWalBundler;
  private readonly _now: () => number;
  private _fenced = false;
  private _hot: WalBatch[] = [];

  constructor(options: FollowerWalStoreOptions) {
    this._opts = options;
    this._store = options.store;
    this._bundler = options.bundler;
    this.workspaceKey = options.workspaceKey;
    this.quorum = Math.max(1, options.quorum ?? 1);
    this._now = options.now ?? Date.now;
  }

  get fenced(): boolean {
    return this._fenced || this._bundler.fenced;
  }

  async append(epoch: number, batchNum: number, batch: WalBatch): Promise<"ok" | "fenced"> {
    if (this.fenced) return "fenced";
    await this._bundler.ready();
    if (this.fenced) return "fenced";
    const stored: WalBatch = { ...batch, epoch, batchNum, createdAtMs: batch.createdAtMs ?? this._now() };
    const { frame, uploaded } = this._bundler.enqueue({ workspaceKey: this.workspaceKey, batch: stored });
    uploaded.catch(() => {});

    const localWal = this._opts.localWal;
    if (localWal && this._opts.followerUrls.length === 0) {
      await localWal.append(frame);
      // A recovery that fenced this node may have read the log before this frame landed.
      if ((await localWal.isFenced(frame.nodeId)) || this._bundler.fenced) {
        this._fenced = true;
        return "fenced";
      }
      this._hot.push(stored);
      return "ok";
    }

    const local = this._opts.localStorage?.append(frame);
    const [replicated] = await Promise.all([this.replicate(frame), local]);
    let result: "ok" | "fenced" = replicated === "fenced" ? "fenced" : "ok";
    if (replicated === "no-quorum") {
      // Too few followers answered: fall back to the object store for durability.
      void this._bundler.flush().catch(() => {});
      try {
        await uploaded;
      } catch (err) {
        if (!(err instanceof WalFencedError)) throw err;
        result = "fenced";
      }
    }
    if (result === "fenced" || this._bundler.fenced) {
      this._fenced = true;
      return "fenced";
    }
    this._hot.push(stored);
    return "ok";
  }

  async recover(epoch: number, _manifestEpoch: number, flushedSeq: number, cut?: number): Promise<WalBatch[]> {
    await this._bundler.ready();
    const self = this._bundler.nodeId;
    const sources = new Set(await (this._opts.recoverySources?.() ?? this.discoverSources()));
    sources.add(self);

    const perNode = await mapWithConcurrency(Array.from(sources), 4, async (nodeId): Promise<NodeWalFrame[]> => {
      if (nodeId === self) {
        // Frames this node wrote earlier (an older stint as owner) must be in the store before they are read.
        if (this._bundler.fenced) throw new WalFencedError(`bundle log of node ${self} is sealed`);
        await this._bundler.flush();
        const entries = await listBundleLog(this._store, nodeId, this._opts);
        return readBundleFrames(this._store, entries.filter((e) => e.size > 0).map((e) => e.key), this._opts);
      }
      if (await this.isDead(nodeId)) return this.recoverDeadNode(nodeId);
      // A live node handed the workspace over after flushing its bundler.
      const entries = await listBundleLog(this._store, nodeId, this._opts);
      return readBundleFrames(this._store, entries.filter((e) => e.size > 0).map((e) => e.key), this._opts);
    });

    const candidates = perNode
      .flat()
      .filter((f) => f.workspaceKey === this.workspaceKey && f.batch.epoch <= epoch)
      .map((f) => f.batch)
      .sort((a, b) => a.firstSeq - b.firstSeq || a.epoch - b.epoch || a.batchNum - b.batchNum);
    if (cut !== undefined || candidates.some(b => b.formatVersion === 4)) {
      this._hot = recoverTransactions(candidates, flushedSeq, cut ?? flushedSeq);
      return this._hot.slice();
    }
    const out: WalBatch[] = [];
    let last = flushedSeq;
    for (const b of candidates) {
      if (b.lastSeq <= last) continue; // the same batch seen in a bundle and in a tail
      // A hole means the batch before it was never acknowledged, nor anything after.
      if (b.firstSeq > last + 1) break;
      out.push(b);
      last = b.lastSeq;
    }
    this._hot = out.slice();
    return out;
  }

  async trim(upToSeq: number): Promise<void> {
    this._hot = this._hot.filter((b) => walPosition(b) > upToSeq);
    this._bundler.markFlushed(this.workspaceKey, upToSeq);
  }

  async readFrom(afterSeq: number): Promise<WalBatch[]> {
    return this._hot.filter((b) => b.lastSeq > afterSeq).sort((a, b) => a.firstSeq - b.firstSeq);
  }

  // ---------------------------------------------------------------------------

  private replicate(frame: NodeWalFrame): Promise<"ok" | "fenced" | "no-quorum"> {
    // The host edits its list as nodes come and go; this append waits for the followers it asked.
    const urls = [...this._opts.followerUrls];
    if (urls.length < this.quorum) return Promise.resolve("no-quorum");
    return new Promise((resolve) => {
      let ok = 0;
      let done = 0;
      let settled = false;
      const settle = (v: "ok" | "fenced" | "no-quorum") => {
        if (settled) return;
        settled = true;
        resolve(v);
      };
      for (const url of urls) {
        this._opts.transport
          .replicateFrame(url, frame)
          .catch((err): ReplicateResult => ({ ok: false, reason: err instanceof Error ? err.message : String(err) }))
          .then((res) => {
            done++;
            if (res.ok) {
              if (++ok >= this.quorum) settle("ok");
            } else if (res.reason === "fenced") {
              this._fenced = true;
              settle("fenced");
            }
            if (done === urls.length && ok < this.quorum) settle("no-quorum");
          });
      }
    });
  }

  private async discoverSources(): Promise<string[]> {
    const ids = new Set<string>();
    // Node leases count too: a node that died before its first upload has no
    // bundle log yet, only frames on its followers.
    for (const o of await listAllObjects(this._store, "nodes/", this._opts)) {
      const m = /^nodes\/([^/]+)(?:\/bundles\/|\/recovered\/|\.json$)/.exec(o.key);
      if (m) ids.add(decodeURIComponent(m[1]!));
    }
    return Array.from(ids);
  }

  private async isDead(nodeId: string): Promise<boolean> {
    if (this._opts.isNodeDead) return this._opts.isNodeDead(nodeId);
    const obj = await retryIdempotent(() => this._store.get(nodeLeaseKey(nodeId)), this._opts);
    if (!obj || obj === "not-modified") return true;
    try {
      return (JSON.parse(await obj.text()) as NodeLeaseRecord).expiresAt <= this._now();
    } catch {
      return true;
    }
  }

  /** Seal the dead node's log, read its committed bundles, and add the tail its followers still hold. */
  private async recoverDeadNode(nodeId: string): Promise<NodeWalFrame[]> {
    const sealed = await sealNodeBundleLog(this._store, nodeId, this._opts);
    const [bundled, tail] = await Promise.all([
      readBundleFrames(this._store, sealed.bundleKeys, this._opts),
      this.recoverTail(nodeId, sealed.sealSeq),
    ]);
    return bundled.concat(tail);
  }

  /**
   * The frames of a sealed node that never reached a bundle. The first
   * recovery to store them decides: everyone after reads the same object, so
   * two owners can never build on different tails.
   */
  private async recoverTail(nodeId: string, sealSeq: number): Promise<NodeWalFrame[]> {
    const key = recoveredTailKey(nodeId, sealSeq);
    const readStored = async (): Promise<NodeWalFrame[] | null> => {
      const obj = await retryIdempotent(() => this._store.get(key), this._opts);
      if (!obj || obj === "not-modified") return null;
      return decodeBundle(await obj.text()).frames;
    };
    const stored = await readStored();
    if (stored) return stored;

    const urls = await (this._opts.followersOf?.(nodeId) ?? this._opts.followerUrls);
    const needed = urls.length === 0 ? 0 : (this._opts.tailQuorum ?? Math.max(1, urls.length - this.quorum + 1));
    const answers = await Promise.allSettled(
      urls.map((url) => this._opts.transport.fetchTail(url, nodeId, sealSeq - 1)),
    );
    const frames = new Map<string, NodeWalFrame>();
    const include = (frame: NodeWalFrame) => includeWalFrame(frames, frame);
    let answered = 0;
    for (const a of answers) {
      if (a.status !== "fulfilled") continue;
      answered++;
      for (const f of a.value) include(f);
    }
    if (answered < needed) throw new FollowerTailUnavailableError(nodeId, answered, needed);
    const localWal = this._opts.localWal;
    if (localWal) {
      // Fenced first: the dead node checks the fence after each sync, so it acknowledges nothing this read misses.
      await localWal.fence(nodeId);
      for (const f of await localWal.tail(nodeId, sealSeq - 1)) include(f);
    }

    const bundle: StoredBundle = {
      v: bundleVersion([...frames.values()]),
      nodeId,
      bundleSeq: sealSeq,
      bundleId: randomId(),
      recovered: true,
      createdAtMs: this._now(),
      frames: Array.from(frames.values()).sort(frameOrder),
    };
    const outcome = await createIfAbsent(
      this._store,
      key,
      new TextEncoder().encode(walJsonStringify(bundle)),
      (existing) => {
        try {
          return decodeBundle(existing.text).bundleId === bundle.bundleId;
        } catch {
          return false;
        }
      },
      this._opts,
    );
    const decided = outcome === "created" ? bundle.frames : ((await readStored()) ?? bundle.frames);
    // The tail is in the object store now: followers may drop everything of that node.
    await Promise.allSettled([
      ...urls.map((url) => this._opts.transport.ackBundleUploaded(url, nodeId, Number.MAX_SAFE_INTEGER)),
      ...(localWal ? [localWal.trim(nodeId, Number.MAX_SAFE_INTEGER)] : []),
    ]);
    return decided;
  }
}

// -----------------------------------------------------------------------------
// Dead-node bundle pruning
// -----------------------------------------------------------------------------

export interface DeadNodeBundleSweepOptions extends WalRetryOptions {
  /** Minimum age (ms) after lease expiry and bundle creation before pruning (default 1 hour). */
  graceMs?: number;
  /** Override clock (tests). */
  now?: () => number;
  /** Override dead-node check; defaults to `nodes/<nodeId>.json` lease expiry + `graceMs`. */
  isNodeDead?: (nodeId: string) => Promise<boolean> | boolean;
  /**
   * Keep 0-byte seal objects instead of removing the dead node completely
   * (default `false`). A paused node that wakes up after its seal is gone is
   * no longer fenced, so pass `true`, or `seals` to delete only old ones.
   */
  keepSeals?: boolean;
  /** Report what would be pruned in `wouldDelete` and `wouldPruneNodes`, and delete nothing. */
  dryRun?: boolean;
  /** `false`: leave bundle logs, recovered tails and leases alone (a sweep of leftover seals only). */
  logs?: boolean;
  /**
   * Sweep the 0-byte seals of dead nodes by age instead of by `keepSeals`:
   * the seals of a node go together, once each is older than
   * `seals.minAgeMs` and nothing else of the node is left (an earlier sweep
   * pruned its log, or this one does). See `WalSealSweepOptions` for what
   * deleting a seal gives up.
   */
  seals?: WalSealSweepOptions;
}

export interface DeadNodeBundleSweepResult {
  /** Dead node ids whose logs were pruned. */
  prunedNodes: string[];
  /** Object keys deleted: bundles, recovered tails, expired leases, and seals unless `keepSeals` or `seals` is set. */
  deleted: string[];
  /** Dry run: the dead node ids whose logs would have been pruned. */
  wouldPruneNodes: string[];
  /** Dry run: the keys that would have been deleted. */
  wouldDelete: string[];
  /** Seals swept through the `seals` option. */
  seals: WalSealSweepResult;
  /** Live nodes left untouched. */
  skippedLive: number;
  /** Dead nodes whose bundle log was not sealed yet (recovery has not finished). */
  skippedUnsealed: number;
  /** Dead nodes with objects or lease expiry younger than `graceMs`. */
  skippedYoung: number;
  /** Dead nodes with at least one workspace whose manifest `flushedSeq` is still behind a bundle frame. */
  skippedUnconsolidated: number;
}

/**
 * Prune bundle logs, recovered tails, and expired leases of dead nodes once
 * every workspace they touched has consolidated past their highest frame and
 * `graceMs` has elapsed. With `keepSeals` the 0-byte seals of a pruned log
 * stay; with `seals` they stay until they are old enough.
 *
 * Until its seals are gone a pruned node is still found by every recovery
 * (`FollowerWalStore.recover` lists `nodes/`), which asks the followers for
 * its tail and stores it again.
 */
export async function sweepDeadNodeBundles(
  store: ObjectStoreLike,
  options: DeadNodeBundleSweepOptions = {},
): Promise<DeadNodeBundleSweepResult> {
  const graceMs = Math.max(0, options.graceMs ?? 60 * 60 * 1000);
  const now = (options.now ?? Date.now)();
  const keepSeals = options.keepSeals === true;

  type NodeObjects = {
    leaseKey?: string;
    bundles: Array<{ seq: number; key: string; size: number; lastModifiedMs?: number }>;
    recovered: string[];
  };
  const byNode = new Map<string, NodeObjects>();
  const ensure = (nodeId: string): NodeObjects => {
    let entry = byNode.get(nodeId);
    if (!entry) {
      entry = { bundles: [], recovered: [] };
      byNode.set(nodeId, entry);
    }
    return entry;
  };

  for (const o of await listAllObjects(store, "nodes/", options)) {
    const leaseMatch = /^nodes\/([^/]+)\.json$/.exec(o.key);
    if (leaseMatch) {
      ensure(decodeURIComponent(leaseMatch[1]!)).leaseKey = o.key;
      continue;
    }
    const bundleMatch = /^nodes\/([^/]+)\/bundles\/(\d{10})\.sbwal$/.exec(o.key);
    if (bundleMatch) {
      ensure(decodeURIComponent(bundleMatch[1]!)).bundles.push({
        seq: Number(bundleMatch[2]),
        key: o.key,
        size: o.size,
        ...(o.lastModifiedMs !== undefined ? { lastModifiedMs: o.lastModifiedMs } : {}),
      });
      continue;
    }
    const recMatch = /^nodes\/([^/]+)\/recovered\/(\d{10})\.sbwal$/.exec(o.key);
    if (recMatch) {
      ensure(decodeURIComponent(recMatch[1]!)).recovered.push(o.key);
    }
  }

  const result: DeadNodeBundleSweepResult = {
    prunedNodes: [],
    deleted: [],
    wouldPruneNodes: [],
    wouldDelete: [],
    seals: { deleted: [], wouldDelete: [] },
    skippedLive: 0,
    skippedUnsealed: 0,
    skippedYoung: 0,
    skippedUnconsolidated: 0,
  };
  const manifestFlushedCache = new Map<string, number>();
  const loadFlushedSeq = async (workspaceKey: string): Promise<number> => {
    const cached = manifestFlushedCache.get(workspaceKey);
    if (cached !== undefined) return cached;
    const loaded = await new ObjectManifestStore(store, workspaceKey).load();
    const flushed = loaded ? loaded.manifest.flushedCommitPosition ?? loaded.manifest.flushedSeq : 0;
    manifestFlushedCache.set(workspaceKey, flushed);
    return flushed;
  };

  const { seals } = options;
  const toDelete: string[] = [];
  const prunedNodes: string[] = [];
  const doomedSeals: string[] = [];
  /** The node's seals, when `seals` asks for them and every one is old enough. */
  const oldSeals = (objs: NodeObjects): string[] => {
    const all = objs.bundles.filter((b) => b.size === 0);
    return seals && all.every((b) => walSealOldEnough(b.lastModifiedMs, seals.minAgeMs, now)) ? all.map((b) => b.key) : [];
  };
  for (const [nodeId, objs] of byNode) {
    // 0. A node an earlier sweep pruned: no lease, no data, only seals. A node that runs has a lease.
    const sealsOnly =
      !objs.leaseKey && objs.recovered.length === 0 && objs.bundles.length > 0 && objs.bundles.every((b) => b.size === 0);
    if (seals && sealsOnly) {
      if (options.isNodeDead && !(await options.isNodeDead(nodeId))) result.skippedLive++;
      else doomedSeals.push(...oldSeals(objs));
      continue;
    }
    if (options.logs === false) continue;

    // 1. Verify the node is dead (and past graceMs since lease expiry).
    let dead = false;
    let leaseYoung = false;
    if (options.isNodeDead) {
      dead = await options.isNodeDead(nodeId);
    } else if (objs.leaseKey) {
      const leaseObj = await retryIdempotent(() => store.get(objs.leaseKey!), options);
      if (!leaseObj || leaseObj === "not-modified") {
        dead = true;
      } else {
        try {
          const lease = JSON.parse(await leaseObj.text()) as NodeLeaseRecord;
          if (lease.expiresAt > now) {
            dead = false;
          } else {
            dead = true;
            if (graceMs > 0 && now - lease.expiresAt < graceMs) leaseYoung = true;
          }
        } catch {
          dead = true;
        }
      }
    } else {
      dead = true;
    }
    if (!dead) {
      result.skippedLive++;
      continue;
    }
    if (leaseYoung) {
      result.skippedYoung++;
      continue;
    }

    // 2. If the node ever uploaded data bundles, require a valid seal at `lastData + 1`
    //    so we never prune a log whose failover recovery has not sealed it yet.
    let lastData = 0;
    for (const b of objs.bundles) if (b.size > 0) lastData = Math.max(lastData, b.seq);
    const hasValidSeal =
      objs.bundles.length === 0 || objs.bundles.some((b) => b.size === 0 && b.seq === lastData + 1);
    if (!hasValidSeal) {
      result.skippedUnsealed++;
      continue;
    }

    // 3. Inspect data bundles and recovered tails: check grace age and workspace consolidation.
    const dataKeys = [
      ...objs.bundles.filter((b) => b.size > 0).map((b) => b.key),
      ...objs.recovered,
    ];
    let young = false;
    const maxSeqByWorkspace = new Map<string, number>();
    const parsedBundles = await mapWithConcurrency(dataKeys, 8, async (key) => {
      const obj = await retryIdempotent(() => store.get(key), options);
      if (!obj || obj === "not-modified" || obj.size === 0) return null;
      try {
        return decodeBundle(await obj.text());
      } catch {
        return null;
      }
    });
    for (const bundle of parsedBundles) {
      if (!bundle) continue;
      if (graceMs > 0 && now - (bundle.createdAtMs ?? 0) < graceMs) {
        young = true;
        break;
      }
      for (const frame of bundle.frames) {
        const prev = maxSeqByWorkspace.get(frame.workspaceKey) ?? 0;
        if (walPosition(frame.batch) > prev) maxSeqByWorkspace.set(frame.workspaceKey, walPosition(frame.batch));
      }
    }
    if (young) {
      result.skippedYoung++;
      continue;
    }

    let unconsolidated = false;
    for (const [wsKey, maxSeq] of maxSeqByWorkspace) {
      if ((await loadFlushedSeq(wsKey)) < maxSeq) {
        unconsolidated = true;
        break;
      }
    }
    if (unconsolidated) {
      result.skippedUnconsolidated++;
      continue;
    }

    // 4. Everything from this dead node is consolidated and past grace: safe to prune.
    const nodeDeletes: string[] = [];
    if (objs.leaseKey) nodeDeletes.push(objs.leaseKey);
    for (const b of objs.bundles) {
      if ((keepSeals || seals) && b.size === 0) continue;
      nodeDeletes.push(b.key);
    }
    for (const k of objs.recovered) nodeDeletes.push(k);
    if (nodeDeletes.length > 0) {
      prunedNodes.push(nodeId);
      toDelete.push(...nodeDeletes);
    }
    // Old seals go with the log. A dry run of the log leaves them, unless they are only reported too.
    if (seals?.dryRun || !options.dryRun) doomedSeals.push(...oldSeals(objs));
  }

  const deleteKeys = async (keys: string[]) => {
    for (let i = 0; i < keys.length; i += 500) {
      const chunk = keys.slice(i, i + 500);
      await retryIdempotent(() => store.delete(chunk), options);
    }
  };
  if (options.dryRun) {
    result.wouldPruneNodes = prunedNodes;
    result.wouldDelete = toDelete;
  } else {
    await deleteKeys(toDelete);
    result.prunedNodes = prunedNodes;
    result.deleted = toDelete;
  }
  // Seals last: a sweep that fails half way never leaves bundles behind an unsealed log.
  if (seals?.dryRun) {
    result.seals.wouldDelete = doomedSeals;
  } else {
    await deleteKeys(doomedSeals);
    result.seals.deleted = doomedSeals;
  }
  return result;
}
