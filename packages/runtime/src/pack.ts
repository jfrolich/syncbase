/**
 * RFC 0002 Phase 3: forever delta packs. Consolidation writes the WAL events
 * it covers into one immutable `packs/<lastSeq>-<firstSeq>.sbpack` object
 * before the WAL is trimmed, so a client that fell behind the hot WAL can
 * still catch up from deltas when that is cheaper than a fresh bootstrap.
 *
 * `SBPK001` layout:
 *
 *   [block 0][block 1]...[footer][trailer, 16 bytes]
 *
 * - a block is the `SBW1` wire encoding of a `CommittedEvent[]` in seq order;
 * - the footer is the wire encoding of a `PackFooter` (one index entry per block);
 * - the trailer is the magic `"SBPK001\0"`, then `footerOffset` and `footerLen`
 *   as little-endian u32.
 *
 * A reader range-reads the tail (trailer + footer), then only the blocks that
 * hold a seq after its cursor and a sync group it may see.
 *
 * The seq range in a pack key is the range the pack COVERS (everything after
 * the previous consolidation up to this one), so packs of successive
 * consolidations are contiguous even when seq numbers have gaps. Packs are not
 * listed in `manifest.json`: they are found by listing `packs/`, and packs
 * that overlap (a merged pack next to its not yet deleted inputs) are harmless
 * because readers skip seqs they have already seen.
 */

import { type CommittedEvent, type RowKey, decodeWire, encodeWire } from "@syncbase/client";
import type { SegmentMeta } from "./bindings.ts";
import { extractOpSyncGroups } from "./commit-pipeline.ts";
import { type ObjectStoreLike, type SegmentBlockCache, segmentBlockCacheKey } from "./object-store.ts";
import { isDedupOnlySegment } from "./row-source.ts";

export const PACK_MAGIC = "SBPK001\0";
export const PACK_TRAILER_BYTES = 16;
export const DEFAULT_PACK_BLOCK_TARGET_BYTES = 24 * 1024;
export const DEFAULT_MAX_BLOCK_SYNC_GROUPS = 64;
/** Bytes read from the end of a pack in the hope of getting trailer and footer in one request. */
const TAIL_READ_BYTES = 8 * 1024;

const CRC32_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) {
      c = (c & 1) !== 0 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    }
    table[i] = c >>> 0;
  }
  return table;
})();

function packCrc32(bytes: Uint8Array): number {
  let c = 0xffffffff;
  for (let i = 0; i < bytes.byteLength; i++) {
    c = CRC32_TABLE[(c ^ bytes[i]!) & 0xff]! ^ (c >>> 8);
  }
  return (c ^ 0xffffffff) >>> 0;
}

export interface PackBlockIndexEntry {
  routed?: boolean;
  firstSeq: number;
  lastSeq: number;
  offset: number;
  len: number;
  /** IEEE CRC32 checksum of the raw SBW1 block bytes (detects bit-rot / silent corruption). */
  crc32?: number;
  /**
   * Every sync group an event of the block is visible to or was removed from.
   * `[]`: the block holds a public event (or too many groups) and is never skipped.
   */
  syncGroups: string[];
}

export interface PackFooter {
  version: 1;
  /** Seq of the first and last event in the pack (0 when it is empty). */
  firstSeq: number;
  lastSeq: number;
  eventCount: number;
  blocks: PackBlockIndexEntry[];
}

/** Thrown when a pack object is gone (merged into a larger pack since it was listed). */
export class PackObjectMissingError extends Error {
  readonly objectKey: string;
  constructor(objectKey: string) {
    super(`pack object not found: ${objectKey}`);
    this.name = "PackObjectMissingError";
    this.objectKey = objectKey;
  }
}

// -----------------------------------------------------------------------------
// Keys
// -----------------------------------------------------------------------------

function pad20(n: number): string {
  return String(Math.max(0, Math.trunc(n))).padStart(20, "0");
}

export function packKeyPrefix(prefix: string): string {
  return `${prefix}/packs/`;
}

/** `<prefix>/packs/<lastSeq, 20 digits>-<firstSeq, 20 digits>.sbpack`: keys list in `lastSeq` order. */
export function packObjectKey(prefix: string, firstSeq: number, lastSeq: number): string {
  return `${prefix}/packs/${pad20(lastSeq)}-${pad20(firstSeq)}.sbpack`;
}

export function parsePackKey(key: string): { firstSeq: number; lastSeq: number } | null {
  const m = /(?:^|\/)packs\/(\d{20})-(\d{20})\.sbpack$/.exec(key);
  if (!m) return null;
  return { lastSeq: Number(m[1]), firstSeq: Number(m[2]) };
}

// -----------------------------------------------------------------------------
// Encoding
// -----------------------------------------------------------------------------

/** Sync groups an event is visible to, as `readDelta` computes them (`[]`: public). */
export function eventSyncGroups(ev: CommittedEvent): string[] {
  return ev.syncGroups && ev.syncGroups.length > 0 ? ev.syncGroups : extractOpSyncGroups(ev.op);
}

/**
 * The event as a connection allowed `allowed` sees it (`null`: not at all). An expanded command's
 * ops on other rows than its own carry those rows' groups (the commit pipeline stamps them), and
 * each goes only where its row is visible: a connection that sees the command's row gets the
 * event without the ops on rows it may not see, and one that sees only some other row gets those
 * ops alone (RFC 0004 section 10.9). An op without groups is on a public row.
 */
export function eventForGroups(ev: CommittedEvent, allowed: ReadonlySet<string>): CommittedEvent | null {
  const sees = (groups: string[]) => groups.length === 0 || groups.some((g) => allowed.has(g));
  const own = sees(eventSyncGroups(ev));
  if (ev.op.op !== "batch") return own ? ev : null;
  const primary = ev.op;
  const ops = primary.ops.filter((o) => (o.model === primary.model && o.id === primary.id ? own : sees(extractOpSyncGroups(o))));
  if (ops.length === primary.ops.length && own) return ev;
  if (!own && ops.length === 0) return null;
  if (own) return { ...ev, op: { ...primary, ops } };
  // The command's own row is not visible here: neither are its groups.
  const { syncGroups: _own, removedSyncGroups: _removed, ...rest } = ev;
  const { syncGroups: _ownOp, ...batch } = primary;
  return { ...rest, op: { ...batch, ops } };
}

/** Rough serialized size of a value, cheap enough to run per committed event. */
export function approxBytes(value: unknown): number {
  if (value === null || value === undefined) return 4;
  switch (typeof value) {
    case "string":
      return value.length + 2;
    case "number":
      return 8;
    case "boolean":
      return 4;
    case "object": {
      if (value instanceof Uint8Array) return value.byteLength + 4;
      if (Array.isArray(value)) {
        let n = 2;
        for (const v of value) n += approxBytes(v) + 1;
        return n;
      }
      let n = 2;
      for (const k in value as Record<string, unknown>) {
        n += k.length + 3 + approxBytes((value as Record<string, unknown>)[k]);
      }
      return n;
    }
    default:
      return 8;
  }
}

export function estimateEventBytes(ev: CommittedEvent): number {
  return 16 + approxBytes(ev);
}

function concatBytes(chunks: Uint8Array[], total: number): Uint8Array {
  const out = new Uint8Array(total);
  let at = 0;
  for (const c of chunks) {
    out.set(c, at);
    at += c.byteLength;
  }
  return out;
}

/**
 * Encode events (sorted by seq here) as an `SBPK001` pack. Blocks close once
 * they reach about `blockTargetBytes` (default 24 KB). A block's `syncGroups`
 * index is dropped to `[]` when it holds a public event or more than
 * `maxBlockSyncGroups` groups.
 */
export function encodeDeltaPack(
  events: CommittedEvent[],
  options: { blockTargetBytes?: number; maxBlockSyncGroups?: number } = {},
): Uint8Array {
  const target = Math.max(1, options.blockTargetBytes ?? DEFAULT_PACK_BLOCK_TARGET_BYTES);
  const maxGroups = options.maxBlockSyncGroups ?? DEFAULT_MAX_BLOCK_SYNC_GROUPS;
  const sorted = [...events].sort((a, b) => a.seq - b.seq);

  const chunks: Uint8Array[] = [];
  const blocks: PackBlockIndexEntry[] = [];
  let offset = 0;
  let current: CommittedEvent[] = [];
  let currentBytes = 0;

  const closeBlock = () => {
    if (current.length === 0) return;
    const bytes = encodeWire(current);
    const groups = new Set<string>();
    let unskippable = false;
    for (const ev of current) {
      for (const { before, after } of ev.routes ?? []) {
        if (before?.groups.length === 0 || !after.groups.length) unskippable = true;
        for (const g of before?.groups ?? []) groups.add(g);
        for (const g of after.groups) groups.add(g);
      }
      // A command's ops on other rows are visible by those rows' groups (`eventForGroups`).
      const op = ev.op;
      const others = op.op === "batch" ? op.ops.filter((o) => o.model !== op.model || o.id !== op.id).map(extractOpSyncGroups) : [];
      for (const visible of [eventSyncGroups(ev), ...others]) {
        if (visible.length === 0) unskippable = true;
        for (const g of visible) groups.add(g);
      }
      // A client that lost access must still see the event to evict the row.
      if (ev.removedSyncGroups?.length === 0) unskippable = true;
      for (const g of ev.removedSyncGroups ?? []) groups.add(g);
    }
    blocks.push({
      routed: current.every(e => e.routes !== undefined),
      firstSeq: current[0]!.seq,
      lastSeq: current[current.length - 1]!.seq,
      offset,
      len: bytes.byteLength,
      crc32: packCrc32(bytes),
      syncGroups: unskippable || groups.size > maxGroups ? [] : Array.from(groups),
    });
    chunks.push(bytes);
    offset += bytes.byteLength;
    current = [];
    currentBytes = 0;
  };

  for (const ev of sorted) {
    current.push(ev);
    currentBytes += estimateEventBytes(ev);
    if (currentBytes >= target) closeBlock();
  }
  closeBlock();

  const footer: PackFooter = {
    version: 1,
    firstSeq: sorted[0]?.seq ?? 0,
    lastSeq: sorted[sorted.length - 1]?.seq ?? 0,
    eventCount: sorted.length,
    blocks,
  };
  const footerBytes = encodeWire(footer);
  const trailer = new Uint8Array(PACK_TRAILER_BYTES);
  for (let i = 0; i < 8; i++) trailer[i] = PACK_MAGIC.charCodeAt(i);
  const view = new DataView(trailer.buffer);
  view.setUint32(8, offset, true);
  view.setUint32(12, footerBytes.byteLength, true);
  chunks.push(footerBytes, trailer);
  return concatBytes(chunks, offset + footerBytes.byteLength + PACK_TRAILER_BYTES);
}

function parseTrailer(tail: Uint8Array, key: string): { footerOffset: number; footerLen: number } {
  if (tail.byteLength < PACK_TRAILER_BYTES) throw new Error(`pack too short: ${key}`);
  const trailer = tail.subarray(tail.byteLength - PACK_TRAILER_BYTES);
  for (let i = 0; i < 8; i++) {
    if (trailer[i] !== PACK_MAGIC.charCodeAt(i)) throw new Error(`bad pack magic: ${key}`);
  }
  const view = new DataView(trailer.buffer, trailer.byteOffset, PACK_TRAILER_BYTES);
  return { footerOffset: view.getUint32(8, true), footerLen: view.getUint32(12, true) };
}

function decodeBlock(bytes: Uint8Array, expectedCrc32?: number): CommittedEvent[] {
  if (expectedCrc32 !== undefined) {
    const actual = packCrc32(bytes);
    if (actual !== expectedCrc32) {
      throw new Error(
        `pack block CRC32 mismatch (expected 0x${expectedCrc32.toString(16)}, got 0x${actual.toString(16)})`,
      );
    }
  }
  return decodeWire<CommittedEvent[]>(bytes);
}

/** Decode a whole pack held in memory. */
export function decodeDeltaPack(bytes: Uint8Array): { footer: PackFooter; events: CommittedEvent[] } {
  const { footerOffset, footerLen } = parseTrailer(bytes, "(memory)");
  const footer = decodeWire<PackFooter>(bytes.subarray(footerOffset, footerOffset + footerLen));
  const events: CommittedEvent[] = [];
  for (const block of footer.blocks) {
    events.push(...decodeBlock(bytes.subarray(block.offset, block.offset + block.len), block.crc32));
  }
  return { footer, events };
}

// -----------------------------------------------------------------------------
// Delta folding (shared with the hot WAL)
// -----------------------------------------------------------------------------

/**
 * Folds committed events, in seq order, into what one client may see: the
 * events visible to its sync groups, plus the keys of rows that left them
 * (`removedSyncGroups`) and were not made visible again by a later event.
 * This is the filter `WorkspaceSequencer.readDelta` applies to the hot WAL.
 * Seqs at or below the last one pushed are skipped, which dedups overlapping packs.
 */
export class DeltaFold {
  unrouted = false;
  private readonly subscriptions: Set<number>;
  private readonly limit: number;
  readonly events: CommittedEvent[] = [];
  private readonly _allowed: Set<string>;
  private readonly _evicted = new Map<string, RowKey & { seq: number }>();
  private _lastSeq: number;

  private readonly _unfiltered: boolean;

  constructor(syncGroups: Iterable<string> | undefined, afterSeq = 0, options?: { limit?: number; subscriptions?: number[] }) {
    this.subscriptions = new Set(options?.subscriptions);
    this.limit = options?.limit ?? 0;
    this._unfiltered = syncGroups === undefined;
    this._allowed = new Set(syncGroups);
    this._lastSeq = afterSeq;
  }

  /** Highest seq pushed so far (the starting cursor when none was). */
  get lastSeq(): number {
    return this._lastSeq;
  }

  get evictedKeys(): RowKey[] {
    return Array.from(this._evicted.values(), ({ model, id }) => ({ model, id }));
  }

  evictions(partitionId?: string) {
    return partitionId ? Array.from(this._evicted.values(), key => ({ ...key, partitionId })) : this.evictedKeys;
  }

  get full(): boolean {
    return this.limit > 0 && this.events.length >= this.limit;
  }

  private sees(route: { groups: string[]; hashes: number[] }): boolean {
    return (this._unfiltered || !route.groups.length || route.groups.some(g => this._allowed.has(g))) &&
      (!this.subscriptions.size || route.hashes.some(h => this.subscriptions.has(h)));
  }

  /** Returns false when the event was skipped as already seen. */
  push(ev: CommittedEvent): boolean {
    if (ev.seq <= this._lastSeq || this.full) return false;
    this._lastSeq = ev.seq;
    if (ev.routes) {
      const { routes, removedSyncGroups: _, syncGroups, op, ...rest } = ev;
      const visible = new Set<string>();
      const gains = new Map<string, CommittedEvent["op"]>();
      const primaryVisibleKey = JSON.stringify([op.model, op.id]);
      for (const { model, id, before, after, full } of routes) {
        const key = JSON.stringify([model, id]);
        if (this.sees(after)) {
          visible.add(key);
          if (full && (!before || !this.sees(before))) gains.set(key, full);
          this._evicted.delete(key);
        } else if (before && this.sees(before)) this._evicted.set(key, { model, id, seq: ev.seq });
      }
      const primaryVisible = visible.has(primaryVisibleKey);
      const shown = (k: RowKey) => visible.has(JSON.stringify([k.model, k.id]));
      const ops = (op.op === "batch" ? op.ops : [op]).flatMap(inner => {
        if (!shown(inner)) return [];
        const key = JSON.stringify([inner.model, inner.id]);
        const full = gains.get(key);
        if (!full) return [inner];
        visible.delete(key);
        return full.op === "batch" ? full.ops : [full];
      });
      if (ops.length) {
        const groups = primaryVisible && syncGroups ? { syncGroups } : {};
        const filtered = op.op !== "batch" && ops.length === 1 ? ops[0]! :
          { op: "batch" as const, model: op.model, id: op.id, ops, ...groups };
        this.events.push({ ...rest, ...groups, op: filtered });
      }
      return true;
    }
    this.unrouted = true;
    if (this._unfiltered) {
      this.events.push(ev);
      return true;
    }
    const groups = eventSyncGroups(ev);
    const k = `${ev.op.model}\x1f${ev.op.id}`;
    const shown = eventForGroups(ev, this._allowed);
    if (shown) this.events.push(shown);
    if (groups.length === 0 || groups.some((g) => this._allowed.has(g))) {
      this._evicted.delete(k);
    } else if (ev.removedSyncGroups?.length === 0 || ev.removedSyncGroups?.some((g) => this._allowed.has(g))) {
      this._evicted.set(k, { model: ev.op.model, id: ev.op.id, seq: ev.seq });
    }
    return true;
  }
}

// -----------------------------------------------------------------------------
// Range reads
// -----------------------------------------------------------------------------

async function getBytes(
  store: ObjectStoreLike,
  key: string,
  range?: { offset?: number; length?: number; suffix?: number },
): Promise<Uint8Array> {
  const obj = await store.get(key, range ? { range } : undefined);
  if (!obj || obj === "not-modified") throw new PackObjectMissingError(key);
  return new Uint8Array(await obj.arrayBuffer());
}

/** Footer index of a pack: one tail range read (two when the footer is larger than 8 KB), cached. */
export async function readPackFooter(
  store: ObjectStoreLike,
  key: string,
  cache?: SegmentBlockCache,
): Promise<PackFooter> {
  const cacheKey = segmentBlockCacheKey(key, "footer");
  const cached = cache ? await cache.get(cacheKey) : undefined;
  if (cached) return decodeWire<PackFooter>(cached);

  const tail = await getBytes(store, key, { suffix: TAIL_READ_BYTES });
  const { footerOffset, footerLen } = parseTrailer(tail, key);
  let footerBytes: Uint8Array;
  if (footerLen + PACK_TRAILER_BYTES <= tail.byteLength) {
    const end = tail.byteLength - PACK_TRAILER_BYTES;
    footerBytes = tail.slice(end - footerLen, end);
  } else {
    footerBytes = await getBytes(store, key, { offset: footerOffset, length: footerLen });
  }
  if (cache) await cache.set(cacheKey, footerBytes);
  return decodeWire<PackFooter>(footerBytes);
}

async function readPackBlocks(
  store: ObjectStoreLike,
  key: string,
  blocks: PackBlockIndexEntry[],
  cache?: SegmentBlockCache,
): Promise<CommittedEvent[][]> {
  const bytesByBlock = new Map<PackBlockIndexEntry, Uint8Array>();
  const missing: PackBlockIndexEntry[] = [];
  for (const block of blocks) {
    const hit = cache
      ? await cache.get(segmentBlockCacheKey(key, "block", block.offset, block.len))
      : undefined;
    if (hit) bytesByBlock.set(block, hit);
    else missing.push(block);
  }
  // Adjacent blocks are fetched with one range read.
  const runs: PackBlockIndexEntry[][] = [];
  for (const block of missing) {
    const run = runs[runs.length - 1];
    const prev = run?.[run.length - 1];
    if (run && prev && prev.offset + prev.len === block.offset) run.push(block);
    else runs.push([block]);
  }
  await Promise.all(
    runs.map(async (run) => {
      const start = run[0]!.offset;
      const last = run[run.length - 1]!;
      const bytes = await getBytes(store, key, { offset: start, length: last.offset + last.len - start });
      for (const block of run) {
        const slice = bytes.slice(block.offset - start, block.offset - start + block.len);
        bytesByBlock.set(block, slice);
        if (cache) await cache.set(segmentBlockCacheKey(key, "block", block.offset, block.len), slice);
      }
    }),
  );
  return blocks.map((block) => decodeBlock(bytesByBlock.get(block)!, block.crc32));
}

/** Push the events of one pack after `fold.lastSeq` (and `<= upToSeq`) into `fold`, reading only the blocks needed. */
export async function foldPackEvents(
  store: ObjectStoreLike,
  key: string,
  fold: DeltaFold,
  syncGroups: readonly string[] | undefined,
  options: { cache?: SegmentBlockCache; upToSeq?: number } = {},
): Promise<void> {
  const footer = await readPackFooter(store, key, options.cache);
  const allowed = new Set(syncGroups);
  const afterSeq = fold.lastSeq;
  // Without routes, the block index may omit a secondary row's removed groups, even if we skip the block.
  if (footer.blocks.some(b => b.lastSeq > afterSeq && !b.routed)) fold.unrouted = true;
  const upToSeq = options.upToSeq ?? Number.MAX_SAFE_INTEGER;
  const wanted = footer.blocks.filter(
    (b) =>
      b.lastSeq > afterSeq &&
      b.firstSeq <= upToSeq &&
      (!syncGroups || b.syncGroups.length === 0 || b.syncGroups.some((g) => allowed.has(g))),
  );
  if (wanted.length === 0) return;
  for (const events of await readPackBlocks(store, key, wanted, options.cache)) {
    for (const ev of events) {
      if (ev.seq <= upToSeq) fold.push(ev);
    }
  }
}

/**
 * Events of one pack with `seq > afterSeq` that are visible to `syncGroups`,
 * the keys of rows that left those groups (as `readDelta` reports them), and
 * the last seq of the pack. Range-reads the footer and only the blocks whose
 * seq range and sync groups can match.
 */
export async function readPackEventsRange(
  store: ObjectStoreLike,
  key: string,
  afterSeq: number,
  syncGroups: string[],
  cache?: SegmentBlockCache,
): Promise<{ events: CommittedEvent[]; evictedKeys: RowKey[]; lastSeq: number }> {
  const fold = new DeltaFold(syncGroups, afterSeq);
  await foldPackEvents(store, key, fold, syncGroups, { cache });
  const footer = await readPackFooter(store, key, cache);
  const covered = parsePackKey(key)?.lastSeq ?? 0;
  return {
    events: fold.events,
    evictedKeys: fold.evictedKeys,
    lastSeq: Math.max(footer.lastSeq, covered),
  };
}

// -----------------------------------------------------------------------------
// Listing and the catch-up cutoff
// -----------------------------------------------------------------------------

export interface PackListEntry {
  key: string;
  firstSeq: number;
  lastSeq: number;
  size: number;
}

/**
 * Packs that cover a seq after `afterSeq`, in key (`lastSeq`) order. One
 * `list` call with `startAfter`, so it never walks the packs a client has
 * already seen.
 */
export async function listPacksAfter(
  store: ObjectStoreLike,
  prefix: string,
  afterSeq: number,
): Promise<PackListEntry[]> {
  const listPrefix = packKeyPrefix(prefix);
  const out: PackListEntry[] = [];
  let startAfter = `${listPrefix}${pad20(afterSeq)}-`;
  for (;;) {
    const page = await store.list({ prefix: listPrefix, startAfter });
    for (const obj of page.objects) {
      const parsed = parsePackKey(obj.key);
      if (!parsed || parsed.lastSeq <= afterSeq) continue;
      out.push({ key: obj.key, firstSeq: parsed.firstSeq, lastSeq: parsed.lastSeq, size: obj.size });
    }
    const next = page.nextCursor ?? page.objects[page.objects.length - 1]?.key;
    if (!page.truncated || !next) break;
    startAfter = next;
  }
  return out;
}

/** Drop packs whose range lies inside another listed pack (inputs of a merge not deleted yet). */
export function dropContainedPacks(packs: PackListEntry[]): PackListEntry[] {
  return packs.filter(
    (p) =>
      !packs.some(
        (o) =>
          o !== p &&
          o.firstSeq <= p.firstSeq &&
          o.lastSeq >= p.lastSeq &&
          (o.firstSeq < p.firstSeq || o.lastSeq > p.lastSeq),
      ),
  );
}

/** True when `packs` cover every seq in `afterSeq + 1 ..= upToSeq` without a gap. */
export function packsCoverRange(packs: PackListEntry[], afterSeq: number, upToSeq: number): boolean {
  let cursor = afterSeq;
  const sorted = [...packs].sort((a, b) => a.firstSeq - b.firstSeq || b.lastSeq - a.lastSeq);
  for (const p of sorted) {
    if (cursor >= upToSeq) break;
    if (p.firstSeq > cursor + 1) return false;
    if (p.lastSeq > cursor) cursor = p.lastSeq;
  }
  return cursor >= upToSeq;
}

/**
 * The delta catch-up cutoff: catch up from packs when the bytes to read
 * (packs after the cursor plus the hot WAL) are at most `factor` times the
 * bytes of a bootstrap (segments visible to the client). Otherwise the client
 * should re-bootstrap.
 */
export function shouldCatchUpFromPacks(params: {
  packBytes: number;
  walBytes: number;
  visibleSegmentBytes: number;
  factor?: number;
}): boolean {
  const factor = params.factor ?? 1.0;
  if (!Number.isFinite(factor)) return factor > 0;
  return params.packBytes + params.walBytes <= params.visibleSegmentBytes * factor;
}

/** Bytes of the segments a client with `syncGroups` reads at bootstrap. */
export function visibleSegmentBytes(
  segments: readonly SegmentMeta[],
  syncGroups: readonly string[],
): number {
  const allowed = new Set(syncGroups);
  let bytes = 0;
  for (const seg of segments) {
    if (isDedupOnlySegment(seg)) continue;
    if (seg.syncGroups.length === 0 || seg.syncGroups.some((g) => allowed.has(g))) bytes += seg.byteSize;
  }
  return bytes;
}

export type PackCatchUpResult =
  | {
      status: "ok";
      /** Holds the pack events; push the hot WAL tail into it to finish the delta. */
      fold: DeltaFold;
      packBytes: number;
      packCount: number;
    }
  | {
      status: "rebootstrap";
      /** `"gap"`: packs do not reach back to the cursor. `"cutoff"`: a bootstrap is cheaper. */
      reason: "gap" | "cutoff" | "missing";
      packBytes: number;
    };

/**
 * Catch a client at `afterSeq` up to `flushedSeq` from packs, or say why it
 * should re-bootstrap. Lists `packs/` once, applies the byte cutoff, and reads
 * only the blocks after the cursor that the client's sync groups can see.
 */
export async function catchUpFromPacks(
  store: ObjectStoreLike,
  prefix: string,
  params: {
    afterSeq: number;
    flushedSeq: number;
    syncGroups: readonly string[] | undefined;
    subscriptions?: number[];
    limit?: number;
    walBytes?: number;
    visibleSegmentBytes: number;
    factor?: number;
    cache?: SegmentBlockCache;
  },
): Promise<PackCatchUpResult> {
  for (let attempt = 0; ; attempt++) {
    const packs = (await listPacksAfter(store, prefix, params.afterSeq)).filter(
      (p) => p.firstSeq <= params.flushedSeq,
    );
    const packBytes = packs.reduce((n, p) => n + p.size, 0);
    if (!packsCoverRange(packs, params.afterSeq, params.flushedSeq)) {
      return { status: "rebootstrap", reason: "gap", packBytes };
    }
    // Leftover merge inputs would be counted twice: the cutoff uses the packs actually read.
    const selected = dropContainedPacks(packs).sort(
      (a, b) => a.firstSeq - b.firstSeq || a.lastSeq - b.lastSeq,
    );
    const selectedBytes = selected.reduce((n, p) => n + p.size, 0);
    if (
      !shouldCatchUpFromPacks({
        packBytes: selectedBytes,
        walBytes: params.walBytes ?? 0,
        visibleSegmentBytes: params.visibleSegmentBytes,
        factor: params.factor,
      })
    ) {
      return { status: "rebootstrap", reason: "cutoff", packBytes: selectedBytes };
    }
    const fold = new DeltaFold(params.syncGroups, params.afterSeq, params);
    try {
      for (const pack of selected) {
        if (fold.full) break;
        if (pack.lastSeq <= fold.lastSeq) continue;
        await foldPackEvents(store, pack.key, fold, params.syncGroups, {
          cache: params.cache,
          upToSeq: params.flushedSeq,
        });
      }
    } catch (err) {
      if (!(err instanceof PackObjectMissingError)) throw err;
      // A pack merge deleted an input between the list and the read: list again once.
      if (attempt >= 1) return { status: "rebootstrap", reason: "missing", packBytes: selectedBytes };
      continue;
    }
    return { status: "ok", fold, packBytes: selectedBytes, packCount: selected.length };
  }
}

// -----------------------------------------------------------------------------
// Pack merging
// -----------------------------------------------------------------------------

/**
 * Merge one run of small adjacent packs into a larger pack and return its key
 * (`null` when there is nothing to merge). The merged pack is created with
 * `If-None-Match: *` before any input is deleted, so a crash at any point
 * leaves every seq readable; overlapping packs are harmless to readers. Never
 * touches `manifest.json`.
 *
 * - `minSmallPackBytes` (default 64 KB): packs below this size are merge candidates.
 * - `targetMergedBytes` (default 4 MB): a run stops growing at this many input bytes.
 * - `minRunLength` (default 2): shortest run worth merging.
 */
export async function mergeAdjacentPacks(
  store: ObjectStoreLike,
  prefix: string,
  options: { minSmallPackBytes?: number; targetMergedBytes?: number; minRunLength?: number } = {},
): Promise<string | null> {
  const minSmall = options.minSmallPackBytes ?? 64 * 1024;
  const targetBytes = options.targetMergedBytes ?? 4 * 1024 * 1024;
  const minRun = Math.max(2, options.minRunLength ?? 2);

  const listed = await listPacksAfter(store, prefix, -1);
  const live = dropContainedPacks(listed);
  // Inputs of an earlier merge that crashed before deleting them.
  const liveKeys = new Set(live.map((p) => p.key));
  const leftovers = listed.filter((p) => !liveKeys.has(p.key)).map((p) => p.key);
  if (leftovers.length > 0) await store.delete(leftovers);

  const sorted = live.sort((a, b) => a.firstSeq - b.firstSeq || a.lastSeq - b.lastSeq);
  let run: PackListEntry[] = [];
  let runBytes = 0;
  let chosen: PackListEntry[] | null = null;
  const closeRun = () => {
    if (!chosen && run.length >= minRun) chosen = run;
    run = [];
    runBytes = 0;
  };
  for (const pack of sorted) {
    const prev = run[run.length - 1];
    const adjacent = !prev || pack.firstSeq === prev.lastSeq + 1;
    if (pack.size >= minSmall) {
      closeRun();
      continue;
    }
    if (!adjacent || runBytes + pack.size > targetBytes) closeRun();
    run.push(pack);
    runBytes += pack.size;
    if (chosen) break;
  }
  closeRun();
  const inputs = chosen as PackListEntry[] | null;
  if (!inputs) return null;

  const bySeq = new Map<number, CommittedEvent>();
  for (const pack of inputs) {
    const { events } = decodeDeltaPack(await getBytes(store, pack.key));
    for (const ev of events) if (!bySeq.has(ev.seq)) bySeq.set(ev.seq, ev);
  }
  const mergedKey = packObjectKey(prefix, inputs[0]!.firstSeq, inputs[inputs.length - 1]!.lastSeq);
  // "conflict": another merger already wrote this exact range, which is as good as ours.
  await store.put(mergedKey, encodeDeltaPack(Array.from(bySeq.values())), {
    httpMetadata: {
      contentType: "application/octet-stream",
      cacheControl: "public, max-age=31536000, immutable",
    },
    onlyIf: { absent: true },
  });
  await store.delete(inputs.map((p) => p.key));
  return mergedKey;
}
