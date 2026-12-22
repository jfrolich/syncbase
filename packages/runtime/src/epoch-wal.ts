/**
 * RFC 0002 Phase 4: `ObjectEpochWalStore`, the diskless multi-node hot WAL.
 *
 * Every committed batch is one immutable object
 * `<workspace prefix>/wal/e<epoch, 10d>/<batchNum, 10d>.sbwal`, created with
 * `If-None-Match: *`. A new owner fences the previous one without clocks: it
 * writes a 0-byte seal at the first gap of every prior epoch, so the old
 * owner's next write to that slot fails its precondition.
 *
 * One addition to the RFC layout: `trim` records how far an epoch directory
 * has been trimmed in a `<batchNum, 10d>.floor` marker before it deletes data
 * files. Without it, a trimmed prefix is indistinguishable from "batch 1 never
 * landed", and the next takeover would seal slot 1 and drop the batches that
 * are still unflushed.
 *
 * Deleting data files also reopens their slots, so a seal written from a
 * stale listing can land in a slot the owner already used and trimmed. A seal
 * therefore only counts once a fresh listing shows it at the first gap above
 * the floor marker; `recover` always lists again after writing one.
 */

import type { WalBatch, WalStore } from "./host-adapters.ts";
import { OutputGate, walPosition } from "./host-adapters.ts";
import { type ObjectStoreLike, ObjectStoreError } from "./object-store.ts";

// -----------------------------------------------------------------------------
// Encoding
// -----------------------------------------------------------------------------

const BYTES_TAG = "__sbU8";

function toBase64(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i += 0x8000) {
    bin += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  }
  return btoa(bin);
}

function fromBase64(b64: string): Uint8Array {
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

/** `JSON.stringify` that keeps `Uint8Array` values (CRDT updates) as base64. */
export function walJsonStringify(value: unknown): string {
  return JSON.stringify(value, function (this: Record<string, unknown>, key: string, v: unknown) {
    const raw = this[key];
    if (raw instanceof Uint8Array) return { [BYTES_TAG]: toBase64(raw) };
    return v;
  });
}

/** Inverse of `walJsonStringify`. */
export function walJsonParse<T = unknown>(text: string): T {
  return JSON.parse(text, (_key, v: unknown) => {
    if (v && typeof v === "object" && !Array.isArray(v)) {
      const tagged = (v as Record<string, unknown>)[BYTES_TAG];
      if (typeof tagged === "string" && Object.keys(v).length === 1) return fromBase64(tagged);
    }
    return v;
  }) as T;
}

/** Encode one WAL batch. Never empty, so a 0-byte object is always a seal. */
export function encodeWalBatch(batch: WalBatch): Uint8Array {
  return new TextEncoder().encode(walJsonStringify({ v: batch.formatVersion ?? 1, batch }));
}

export function decodeWalBatch(bytes: Uint8Array | string): WalBatch {
  const text = typeof bytes === "string" ? bytes : new TextDecoder().decode(bytes);
  const parsed = walJsonParse<{ v: number; batch: WalBatch }>(text);
  if (!parsed?.batch || (parsed.v !== 1 && parsed.v !== 4) || parsed.v !== (parsed.batch.formatVersion ?? 1)) throw new Error("not a syncbase WAL batch");
  validateWalBatch(parsed.batch);
  return parsed.batch;
}

export function validateWalBatch(b: WalBatch): void {
  if (b.formatVersion === undefined && b.commitPosition === undefined && !b.receipts && !b.outboxOps) return;
  if (b.formatVersion !== 4 || !Number.isSafeInteger(b.commitPosition) || b.commitPosition! < 1 ||
      !Array.isArray(b.events) || (b.events[0]?.seq ?? 0) !== b.firstSeq || (b.events.at(-1)?.seq ?? 0) !== b.lastSeq ||
      b.events.some((e, i) => e.seq !== b.firstSeq + i || e.seq < 1) ||
      b.outboxOps?.some(op => "job" in op ? !op.job.id || op.job.commitPosition > b.commitPosition! : op.prune === "" || !Array.isArray(op.receiptKeys)) ||
      b.receipts?.some(r => r.commitPosition !== b.commitPosition)) throw new Error("invalid v4 WAL batch");
}

/** A quorum tail can duplicate a durable bundle. Only identical copies count as one commit. */
export function recoverTransactions(batches: WalBatch[], flushedSeq: number, cut: number): WalBatch[] {
  const out: WalBatch[] = [];
  let position = cut;
  let head = flushedSeq;
  for (const batch of batches.sort((a, b) => walPosition(a) - walPosition(b))) {
    validateWalBatch(batch);
    if (walPosition(batch) <= cut) continue;
    if (batch.formatVersion !== 4) throw new Error("legacy WAL beyond v4 cut");
    if (batch.commitPosition === position) {
      if (walJsonStringify(out.at(-1)) !== walJsonStringify(batch)) throw new Error(`conflicting WAL commitPosition ${position}`);
      continue;
    }
    if (batch.commitPosition !== ++position) throw new Error(`WAL commitPosition gap at ${position}`);
    if (batch.events.length) {
      if (batch.firstSeq !== head + 1) throw new Error("noncontiguous WAL domain sequences");
      head = batch.lastSeq;
    }
    out.push(batch);
  }
  return out;
}

// -----------------------------------------------------------------------------
// Keys
// -----------------------------------------------------------------------------

const pad10 = (n: number) => String(n).padStart(10, "0");

/** `<workspace prefix>/wal/`. */
export function epochWalRoot(workspacePrefix: string): string {
  return `${workspacePrefix}/wal/`;
}

/** `<workspace prefix>/wal/e<epoch, 10d>/`. */
export function epochWalDir(workspacePrefix: string, epoch: number): string {
  return `${workspacePrefix}/wal/e${pad10(epoch)}/`;
}

export function epochWalKey(workspacePrefix: string, epoch: number, batchNum: number): string {
  return `${workspacePrefix}/wal/e${String(epoch).padStart(10, "0")}/${String(batchNum).padStart(10, "0")}.sbwal`;
}

/** Marker saying batches `1..batchNum` of the epoch were consolidated and deleted. */
export function epochWalFloorKey(workspacePrefix: string, epoch: number, batchNum: number): string {
  return `${epochWalDir(workspacePrefix, epoch)}${pad10(batchNum)}.floor`;
}

export interface ParsedEpochWalKey {
  workspacePrefix: string;
  epoch: number;
  batchNum: number;
  kind: "batch" | "floor";
}

/** Parses a batch (or seal) key, and a floor marker key. `null` for anything else. */
export function parseEpochWalKey(key: string): ParsedEpochWalKey | null {
  const m = /^(.*)\/wal\/e(\d{10})\/(\d{10})\.(sbwal|floor)$/.exec(key);
  if (!m) return null;
  return {
    workspacePrefix: m[1]!,
    epoch: Number(m[2]),
    batchNum: Number(m[3]),
    kind: m[4] === "sbwal" ? "batch" : "floor",
  };
}

/** Thrown where a result type has no room for `"fenced"`: a newer owner took over. */
export class WalFencedError extends Error {
  constructor(message = "WAL fenced: a newer owner took over") {
    super(message);
    this.name = "WalFencedError";
  }
}

// -----------------------------------------------------------------------------
// Object store helpers (shared with follower-wal.ts)
// -----------------------------------------------------------------------------

export interface WalRetryOptions {
  retryAttempts?: number;
  retryBaseDelayMs?: number;
  sleep?: (ms: number) => Promise<void>;
}

const defaultSleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

/**
 * Retry an idempotent object-store call (get, list, delete, unconditional put)
 * on every retryable error, ambiguous ones included.
 */
export async function retryIdempotent<T>(fn: () => Promise<T>, opts: WalRetryOptions = {}): Promise<T> {
  const attempts = opts.retryAttempts ?? 6;
  const base = opts.retryBaseDelayMs ?? 20;
  const sleep = opts.sleep ?? defaultSleep;
  for (let attempt = 1; ; attempt++) {
    try {
      return await fn();
    } catch (err) {
      if (!(err instanceof ObjectStoreError) || !err.retryable || attempt >= attempts) throw err;
      await sleep(base * 2 ** (attempt - 1));
    }
  }
}

/** Every object under `prefix`, following pagination. */
export async function listAllObjects(
  store: ObjectStoreLike,
  prefix: string,
  opts: WalRetryOptions = {},
): Promise<Array<{ key: string; size: number; lastModifiedMs?: number }>> {
  const out: Array<{ key: string; size: number; lastModifiedMs?: number }> = [];
  let startAfter: string | undefined;
  for (;;) {
    const page = await retryIdempotent(
      () => store.list({ prefix, ...(startAfter !== undefined ? { startAfter } : {}) }),
      opts,
    );
    for (const o of page.objects) {
      out.push({
        key: o.key,
        size: o.size,
        ...(o.lastModifiedMs !== undefined ? { lastModifiedMs: o.lastModifiedMs } : {}),
      });
    }
    if (!page.truncated || page.objects.length === 0) return out;
    startAfter = page.nextCursor ?? page.objects[page.objects.length - 1]!.key;
  }
}

export type CreateOutcome = "created" | "exists";

/**
 * Create `key` only if it is absent, resolving ambiguous failures by reading
 * the key back. `isOurs` says whether an existing object is the one this call
 * wrote (a retry or a dropped response), which also counts as `"created"`.
 */
export async function createIfAbsent(
  store: ObjectStoreLike,
  key: string,
  body: Uint8Array,
  isOurs: (existing: { size: number; text: string }) => boolean,
  opts: WalRetryOptions = {},
): Promise<CreateOutcome> {
  const attempts = opts.retryAttempts ?? 6;
  const base = opts.retryBaseDelayMs ?? 20;
  const sleep = opts.sleep ?? defaultSleep;
  let lastError: unknown;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    let conflict = false;
    try {
      const res = await store.put(key, body, { onlyIf: { absent: true } });
      if (res !== "conflict") return "created";
      conflict = true;
    } catch (err) {
      if (!(err instanceof ObjectStoreError) || !err.retryable) throw err;
      lastError = err;
      if (!err.ambiguous) {
        await sleep(base * 2 ** (attempt - 1));
        continue;
      }
    }
    // Conflict, or the write may or may not have landed: the stored object decides.
    const existing = await retryIdempotent(() => store.get(key), opts);
    if (existing && existing !== "not-modified") {
      const text = existing.size === 0 ? "" : await existing.text();
      return isOurs({ size: existing.size, text }) ? "created" : "exists";
    }
    // A conflict on a key that is gone again: someone deleted it; treat it as taken.
    if (conflict) return "exists";
    await sleep(base * 2 ** (attempt - 1));
  }
  throw lastError ?? new ObjectStoreError(`could not create ${key}`);
}

async function mapLimit<T, R>(items: readonly T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out = new Array<R>(items.length);
  let next = 0;
  const workers = Array.from({ length: Math.max(1, Math.min(limit, items.length)) }, async () => {
    for (;;) {
      const i = next++;
      if (i >= items.length) return;
      out[i] = await fn(items[i]!);
    }
  });
  await Promise.all(workers);
  return out;
}

export { mapLimit as mapWithConcurrency };

// -----------------------------------------------------------------------------
// ObjectEpochWalStore
// -----------------------------------------------------------------------------

export interface ObjectEpochWalStoreOptions extends WalRetryOptions {
  now?: () => number;
  /** Parallel reads while recovering an epoch (default 16). */
  readConcurrency?: number;
}

interface IndexEntry {
  key: string;
  firstSeq: number;
  position?: number;
  /** Exact, or an upper bound for batches recovery did not need to read. */
  lastSeq: number;
}

interface EpochIndex {
  /** Batches `1..floor` were consolidated and deleted. */
  floor: number;
  floorKey: string | null;
  entries: Map<number, IndexEntry>;
}

interface EpochListing {
  floor: number;
  floorKeys: string[];
  files: Map<number, { key: string; size: number }>;
}

const SEAL_BODY = new Uint8Array(0);

/**
 * `WalStore` over an object store with conditional writes.
 *
 * The caller must make what `recover` returns durable under its own authority
 * (consolidate it, or append it again under the new epoch) before it raises
 * `manifest.epoch`: later recoveries only look at epochs `>= manifest.epoch`.
 */
export class ObjectEpochWalStore implements WalStore {
  readonly store: ObjectStoreLike;
  readonly workspacePrefix: string;
  private readonly _opts: ObjectEpochWalStoreOptions;
  private readonly _now: () => number;
  private readonly _index = new Map<number, EpochIndex>();
  private readonly _fencedEpochs = new Set<number>();
  private _indexed = false;

  constructor(store: ObjectStoreLike, workspacePrefix: string, options: ObjectEpochWalStoreOptions = {}) {
    this.store = store;
    this.workspacePrefix = workspacePrefix.replace(/\/+$/, "");
    this._opts = options;
    this._now = options.now ?? Date.now;
  }

  /** True once an append under `epoch` hit a seal or another owner's batch. */
  isFenced(epoch: number): boolean {
    return this._fencedEpochs.has(epoch);
  }

  async append(epoch: number, batchNum: number, batch: WalBatch): Promise<"ok" | "fenced"> {
    if (this._fencedEpochs.has(epoch)) return "fenced";
    const stored: WalBatch = { ...batch, epoch, batchNum, createdAtMs: batch.createdAtMs ?? this._now() };
    const key = epochWalKey(this.workspacePrefix, epoch, batchNum);
    const outcome = await createIfAbsent(
      this.store,
      key,
      encodeWalBatch(stored),
      (existing) => {
        if (existing.size === 0) return false; // a seal
        try {
          return decodeWalBatch(existing.text).batchId === batch.batchId;
        } catch {
          return false;
        }
      },
      this._opts,
    );
    if (outcome === "exists") {
      this._fencedEpochs.add(epoch);
      return "fenced";
    }
    this.epochIndex(epoch).entries.set(batchNum, { key, firstSeq: batch.firstSeq, lastSeq: batch.lastSeq, position: batch.commitPosition });
    return "ok";
  }

  nextSlot(epoch: number): number {
    const idx = this.epochIndex(epoch);
    let n = idx.floor + 1;
    while (idx.entries.has(n)) n++;
    return n;
  }

  async recover(epoch: number, manifestEpoch: number, flushedSeq: number, cut?: number): Promise<WalBatch[]> {
    const out: WalBatch[] = [];
    let lastSeq = flushedSeq;
    for (let e = Math.max(1, manifestEpoch); e <= epoch; e++) {
      // Prior epochs are sealed first; the caller's own epoch is only read.
      const batches = await this.recoverEpoch(e, cut ?? flushedSeq, e < epoch, cut !== undefined);
      for (const b of batches) {
        if (cut !== undefined || b.formatVersion === 4) { out.push(b); continue; }
        if (b.lastSeq <= lastSeq) continue;
        out.push(b);
        lastSeq = b.lastSeq;
      }
    }
    this._indexed = true;
    if (cut !== undefined || out.some(b => b.formatVersion === 4)) return recoverTransactions(out, flushedSeq, cut ?? flushedSeq);
    return out;
  }

  async trim(upToSeq: number): Promise<void> {
    if (!this._indexed && this._index.size === 0) await this.rebuildIndex();
    for (const [epoch, idx] of this._index) {
      const doomed: string[] = [];
      let floor = idx.floor;
      // Only a contiguous prefix: a pipelined batch past a gap is not ours to judge yet.
      for (let n = idx.floor + 1; ; n++) {
        const entry = idx.entries.get(n);
        if (!entry || (entry.position ?? entry.lastSeq) > upToSeq) break;
        doomed.push(entry.key);
        floor = n;
      }
      if (floor === idx.floor) continue;
      const floorKey = epochWalFloorKey(this.workspacePrefix, epoch, floor);
      // The marker lands before any delete, so a listing never shows an unexplained hole.
      await retryIdempotent(
        () => this.store.put(floorKey, JSON.stringify({ batchNum: floor, upToSeq })),
        this._opts,
      );
      await this.deleteKeys(doomed);
      if (idx.floorKey && idx.floorKey !== floorKey) await this.deleteKeys([idx.floorKey]);
      for (let n = idx.floor + 1; n <= floor; n++) idx.entries.delete(n);
      idx.floor = floor;
      idx.floorKey = floorKey;
    }
  }

  async readFrom(afterSeq: number): Promise<WalBatch[]> {
    const wanted: IndexEntry[] = [];
    for (const epoch of Array.from(this._index.keys()).sort((a, b) => a - b)) {
      const idx = this._index.get(epoch)!;
      for (const n of Array.from(idx.entries.keys()).sort((a, b) => a - b)) {
        const entry = idx.entries.get(n)!;
        if (entry.lastSeq > afterSeq) wanted.push(entry);
      }
    }
    const read = await mapLimit(wanted, this._opts.readConcurrency ?? 16, (e) => this.readBatch(e.key));
    const out: WalBatch[] = [];
    let lastSeq = afterSeq;
    for (const b of read) {
      if (!b || b.lastSeq <= lastSeq) continue;
      out.push(b);
      lastSeq = b.lastSeq;
    }
    return out;
  }

  // ---------------------------------------------------------------------------

  private epochIndex(epoch: number): EpochIndex {
    let idx = this._index.get(epoch);
    if (!idx) {
      idx = { floor: 0, floorKey: null, entries: new Map() };
      this._index.set(epoch, idx);
    }
    return idx;
  }

  private async listEpoch(epoch: number): Promise<EpochListing> {
    const objects = await listAllObjects(this.store, epochWalDir(this.workspacePrefix, epoch), this._opts);
    const listing: EpochListing = { floor: 0, floorKeys: [], files: new Map() };
    for (const o of objects) {
      const parsed = parseEpochWalKey(o.key);
      if (!parsed || parsed.epoch !== epoch) continue;
      if (parsed.kind === "floor") {
        listing.floorKeys.push(o.key);
        listing.floor = Math.max(listing.floor, parsed.batchNum);
      } else {
        listing.files.set(parsed.batchNum, o);
      }
    }
    return listing;
  }

  private async readBatch(key: string): Promise<WalBatch | null> {
    const obj = await retryIdempotent(() => this.store.get(key), this._opts);
    if (!obj || obj === "not-modified" || obj.size === 0) return null;
    return decodeWalBatch(await obj.text());
  }

  /**
   * Seal `epoch` at its first gap (when `seal`), then read the contiguous
   * batches before it. Returns the ones with `lastSeq > flushedSeq`.
   */
  private async recoverEpoch(epoch: number, flushedSeq: number, seal: boolean, strict: boolean): Promise<WalBatch[]> {
    let listing: EpochListing;
    let gap: number;
    for (let round = 0; ; round++) {
      listing = await this.listEpoch(epoch);
      gap = listing.floor + 1;
      while ((listing.files.get(gap)?.size ?? 0) > 0) gap++;
      if (!seal || listing.files.has(gap)) break; // unsealed read, or already sealed at `gap`
      if (round >= 10_000) throw new Error(`could not seal WAL epoch ${epoch} of ${this.workspacePrefix}`);
      try {
        await this.store.put(epochWalKey(this.workspacePrefix, epoch, gap), SEAL_BODY, { onlyIf: { absent: true } });
      } catch (err) {
        if (!(err instanceof ObjectStoreError) || !err.retryable) throw err;
      }
      // Always list again, also after a seal that landed. The slot may have
      // been filled by the old owner (conflict), or filled, consolidated and
      // deleted since the listing above, in which case the seal sits below
      // the floor marker and fences nothing. Only a seal seen at the first
      // gap of a fresh listing counts.
    }

    for (const [n, file] of listing.files) {
      if (n > gap && file.size && (strict || (await this.readBatch(file.key))?.formatVersion === 4)) {
        throw new Error(`WAL gap in epoch ${epoch} at ${gap}`);
      }
    }
    const idx = this.epochIndex(epoch);
    idx.floor = Math.max(idx.floor, listing.floor);
    idx.floorKey = listing.floor > 0 ? epochWalFloorKey(this.workspacePrefix, epoch, listing.floor) : idx.floorKey;

    const nums: number[] = [];
    for (let n = listing.floor + 1; n < gap; n++) nums.push(n);
    const chunkSize = this._opts.readConcurrency ?? 16;
    const read: WalBatch[] = [];
    // Newest first: batches are in seq order, so reading stops at the first covered one.
    let end = nums.length;
    while (end > 0) {
      const start = Math.max(0, end - chunkSize);
      const chunk = nums.slice(start, end);
      const got = await Promise.all(chunk.map((n) => this.readBatch(listing.files.get(n)!.key)));
      let covered = false;
      for (let i = got.length - 1; i >= 0; i--) {
        const b = got[i];
        const n = chunk[i]!;
        if (!b) {
          // Deleted under us: fine only if a trim by the old owner explains it.
          const now = await this.listEpoch(epoch);
          if (n > now.floor) throw new Error(`WAL batch ${listing.files.get(n)!.key} disappeared without a floor marker`);
          covered = true;
          continue;
        }
        idx.entries.set(n, { key: listing.files.get(n)!.key, firstSeq: b.firstSeq, lastSeq: b.lastSeq, position: b.commitPosition });
        if (walPosition(b) <= flushedSeq && !strict && !b.formatVersion) covered = true;
        else read.push(b);
      }
      end = start;
      if (covered) break;
    }
    // Everything older is covered by the manifest; remember it so `trim` can delete it unread.
    for (let i = 0; i < end; i++) {
      const n = nums[i]!;
      if (!idx.entries.has(n)) idx.entries.set(n, { key: listing.files.get(n)!.key, firstSeq: 0, lastSeq: flushedSeq });
    }
    return read.sort((a, b) => a.batchNum - b.batchNum);
  }

  /** `trim` on an instance that never recovered or appended: learn the layout from the store. */
  private async rebuildIndex(): Promise<void> {
    const objects = await listAllObjects(this.store, epochWalRoot(this.workspacePrefix), this._opts);
    const data: Array<{ epoch: number; batchNum: number; key: string }> = [];
    for (const o of objects) {
      const parsed = parseEpochWalKey(o.key);
      if (!parsed) continue;
      const idx = this.epochIndex(parsed.epoch);
      if (parsed.kind === "floor") {
        if (parsed.batchNum >= idx.floor) {
          idx.floor = parsed.batchNum;
          idx.floorKey = o.key;
        }
      } else if (o.size > 0) {
        data.push({ epoch: parsed.epoch, batchNum: parsed.batchNum, key: o.key });
      }
    }
    await mapLimit(data, this._opts.readConcurrency ?? 16, async (d) => {
      const b = await this.readBatch(d.key);
      if (b) this.epochIndex(d.epoch).entries.set(d.batchNum, { key: d.key, firstSeq: b.firstSeq, lastSeq: b.lastSeq, position: b.commitPosition });
    });
    this._indexed = true;
  }

  private async deleteKeys(keys: string[]): Promise<void> {
    for (let i = 0; i < keys.length; i += 500) {
      const chunk = keys.slice(i, i + 500);
      await retryIdempotent(() => this.store.delete(chunk), this._opts);
    }
  }
}

// -----------------------------------------------------------------------------
// Pipelined writer
// -----------------------------------------------------------------------------

export interface PipelinedEpochWalWriterOptions {
  /** Gate the outputs go through (default: a new non-speculative `OutputGate`). */
  gate?: OutputGate;
  /** Batch number of the first submitted batch (default 1). */
  nextBatchNum?: number;
  /** Uploads in flight at once (default 8). */
  maxInFlight?: number;
  /** Called once, when an append is fenced: the owner must step down. */
  onFenced?: (batchNum: number) => void;
}

/**
 * Pipelines WAL appends of one owner epoch and releases their outputs in
 * order: the output of batch `k` is released only once `1..k` all succeeded.
 * A fenced (or failed) append breaks the gate and stops the writer; later
 * batches are neither uploaded nor acknowledged.
 */
export class PipelinedEpochWalWriter {
  readonly wal: WalStore;
  readonly epoch: number;
  readonly gate: OutputGate;
  private readonly _maxInFlight: number;
  private readonly _onFenced?: (batchNum: number) => void;
  private _next: number;
  private _inFlight = 0;
  private _fenced = false;
  private _stopped = false;
  private readonly _waiters: Array<() => void> = [];

  constructor(wal: WalStore, epoch: number, options: PipelinedEpochWalWriterOptions = {}) {
    this.wal = wal;
    this.epoch = epoch;
    this.gate = options.gate ?? new OutputGate();
    this._next = options.nextBatchNum ?? 1;
    this._maxInFlight = Math.max(1, options.maxInFlight ?? 8);
    this._onFenced = options.onFenced;
  }

  get fenced(): boolean {
    return this._fenced;
  }

  /** True once fenced or after a failed append: nothing more is accepted. */
  get stopped(): boolean {
    return this._stopped;
  }

  get nextBatchNum(): number {
    return this._next;
  }

  get inFlight(): number {
    return this._inFlight;
  }

  /**
   * Start uploading `batch` as the next batch of the epoch and gate `release`
   * behind its durability and that of every earlier batch.
   */
  submit<T>(
    batch: Omit<WalBatch, "epoch" | "batchNum"> & Partial<Pick<WalBatch, "epoch" | "batchNum">>,
    release: (batch: WalBatch) => T | Promise<T>,
    onDurable?: () => void,
  ): Promise<T> {
    if (this._stopped) {
      return Promise.reject(this._fenced ? new WalFencedError() : new Error("WAL writer stopped after a failed append"));
    }
    const batchNum = this._next++;
    const full: WalBatch = { ...batch, epoch: this.epoch, batchNum };
    const durability = this.upload(full);
    return this.gate.gate(durability, () => release(full), onDurable);
  }

  /** Resolves once every submitted output has been released or has failed. */
  idle(): Promise<void> {
    return this.gate.idle();
  }

  private async upload(batch: WalBatch): Promise<void> {
    if (this._inFlight >= this._maxInFlight) {
      await new Promise<void>((resolve) => this._waiters.push(resolve));
    } else {
      this._inFlight++;
    }
    try {
      if (this._stopped) throw this._fenced ? new WalFencedError() : new Error("WAL writer stopped");
      const res = await this.wal.append(this.epoch, batch.batchNum, batch);
      if (res === "fenced") {
        const first = !this._fenced;
        this._fenced = true;
        this._stopped = true;
        if (first) this._onFenced?.(batch.batchNum);
        throw new WalFencedError();
      }
    } catch (err) {
      this._stopped = true;
      throw err;
    } finally {
      // Hand the slot to the next waiter, or free it.
      const next = this._waiters.shift();
      if (next) next();
      else this._inFlight--;
    }
  }
}

// -----------------------------------------------------------------------------
// Orphan sweeper
// -----------------------------------------------------------------------------

/**
 * Opt-in deletion of 0-byte WAL seals (`sweepEpochWalOrphans`, `sweepDeadNodeBundles`).
 *
 * A seal is the only thing that stops a process that was paused, not
 * crashed, from writing into the slot it was fenced at and acknowledging
 * that write, which nothing would ever read. Deleting a seal is safe only
 * once no process it fences can still be running: `minAgeMs` should be far
 * above the longest pause a process can come back from.
 */
export interface WalSealSweepOptions {
  /**
   * Minimum age of a seal, by the store's `lastModified`. A seal whose age
   * the store does not report is kept unless this is 0.
   */
  minAgeMs: number;
  /** Report the seals in `wouldDelete` and delete none. */
  dryRun?: boolean;
}

export interface WalSealSweepResult {
  deleted: string[];
  /** Seals a dry run found old enough and no longer needed, left in the store. */
  wouldDelete: string[];
}

/** Whether a seal listed with `lastModifiedMs` is at least `minAgeMs` old at `now`. */
export function walSealOldEnough(lastModifiedMs: number | undefined, minAgeMs: number, now: number): boolean {
  return minAgeMs <= 0 || (lastModifiedMs !== undefined && now - lastModifiedMs >= minAgeMs);
}

export interface EpochWalSweepOptions extends WalRetryOptions {
  now?: () => number;
  /** Report data files and floor markers in `wouldDelete` and delete none. */
  dryRun?: boolean;
  /** `false`: leave data files and floor markers alone (a sweep of seals only). */
  files?: boolean;
  /** Also sweep the seals of epochs `< minLiveEpoch`. Left out, every seal is kept. */
  seals?: WalSealSweepOptions;
}

export interface EpochWalSweepResult {
  /** Data files and floor markers deleted. */
  deleted: string[];
  /** Data files and floor markers a dry run found, left in the store. */
  wouldDelete: string[];
  /** Seals left in the store. */
  keptSeals: number;
  /** Data files younger than `graceMs`, left for a later sweep. */
  skippedYoung: number;
  seals: WalSealSweepResult;
}

/**
 * Delete WAL objects nothing will read again, under `<prefix>/wal/` only:
 *
 * - in epochs `< minLiveEpoch` (the manifest epoch): every data file and floor marker;
 * - in later epochs: data files past the epoch's seal (pipelined orphans).
 *
 * 0-byte seals are kept: a seal is what stops a zombie owner of that epoch
 * from ever writing the slot again. Only with `seals` do the seals of epochs
 * `< minLiveEpoch` that are older than `seals.minAgeMs` go too: recovery
 * starts at the manifest epoch, so they no longer mark where a log ends, but
 * see `WalSealSweepOptions` for what deleting them gives up.
 * `packs/` is never listed or touched.
 *
 * `graceMs` is measured against each batch's `createdAtMs`, so a file is read
 * before it is deleted; pass `0` to skip the reads. `dryRun` reports the keys
 * in `wouldDelete` and deletes nothing.
 */
export async function sweepEpochWalOrphans(
  store: ObjectStoreLike,
  prefix: string,
  minLiveEpoch: number,
  graceMs: number,
  options: EpochWalSweepOptions = {},
): Promise<EpochWalSweepResult> {
  const root = epochWalRoot(prefix.replace(/\/+$/, ""));
  const now = (options.now ?? Date.now)();
  const objects = await listAllObjects(store, root, options);
  const floorOf = new Map<number, number>();
  for (const o of objects) {
    const p = parseEpochWalKey(o.key);
    if (p?.kind === "floor") floorOf.set(p.epoch, Math.max(floorOf.get(p.epoch) ?? 0, p.batchNum));
  }
  // A 0-byte object at or below the floor is a seal that lost a race with a trim; it fences nothing.
  const sealOf = new Map<number, number>();
  for (const o of objects) {
    const p = parseEpochWalKey(o.key);
    if (!p || p.kind !== "batch" || o.size !== 0 || p.batchNum <= (floorOf.get(p.epoch) ?? 0)) continue;
    sealOf.set(p.epoch, Math.min(sealOf.get(p.epoch) ?? Infinity, p.batchNum));
  }

  const result: EpochWalSweepResult = {
    deleted: [],
    wouldDelete: [],
    keptSeals: 0,
    skippedYoung: 0,
    seals: { deleted: [], wouldDelete: [] },
  };
  const { seals } = options;
  const candidates: Array<{ key: string; data: boolean }> = [];
  const doomedSeals: string[] = [];
  for (const o of objects) {
    const p = parseEpochWalKey(o.key);
    if (!p || !o.key.startsWith(root)) continue;
    if (p.kind === "batch" && o.size === 0) {
      const doomed = seals !== undefined && p.epoch < minLiveEpoch && walSealOldEnough(o.lastModifiedMs, seals.minAgeMs, now);
      if (doomed) doomedSeals.push(o.key);
      if (!doomed || seals?.dryRun) result.keptSeals++;
      continue;
    }
    if (options.files === false) continue;
    if (p.epoch < minLiveEpoch) {
      candidates.push({ key: o.key, data: p.kind === "batch" });
    } else if (p.kind === "batch" && p.batchNum > (sealOf.get(p.epoch) ?? Infinity)) {
      candidates.push({ key: o.key, data: true });
    }
  }

  const doomed = await mapLimit(candidates, 16, async (c) => {
    if (graceMs <= 0 || !c.data) return c.key;
    const obj = await retryIdempotent(() => store.get(c.key), options);
    if (!obj || obj === "not-modified") return null;
    let createdAtMs = 0;
    try {
      createdAtMs = decodeWalBatch(await obj.text()).createdAtMs ?? 0;
    } catch {
      // Unreadable: no age to respect.
    }
    if (now - createdAtMs < graceMs) {
      result.skippedYoung++;
      return null;
    }
    return c.key;
  });
  const deleteKeys = async (keys: string[]) => {
    for (let i = 0; i < keys.length; i += 500) {
      const chunk = keys.slice(i, i + 500);
      await retryIdempotent(() => store.delete(chunk), options);
    }
  };
  const keys = doomed.filter((k): k is string => k !== null);
  if (options.dryRun) {
    result.wouldDelete = keys;
  } else {
    await deleteKeys(keys);
    result.deleted = keys;
  }
  if (seals?.dryRun) {
    result.seals.wouldDelete = doomedSeals;
  } else {
    await deleteKeys(doomedSeals);
    result.seals.deleted = doomedSeals;
  }
  return result;
}
