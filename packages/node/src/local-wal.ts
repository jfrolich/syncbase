/**
 * `LocalAppendWal`: the frames of a node in append-only log files on local
 * disk, for a replica with no follower to replicate to.
 *
 * - One open file per node, appended to with `writeSync` and made durable
 *   with one `fdatasync` per group: appends that arrive while a sync is in
 *   flight wait for the next one, so concurrent commits share a sync and an
 *   idle commit syncs at once.
 * - A file rolls over at `segmentBytes`. `trim` deletes the closed files whose
 *   every frame is in an uploaded bundle.
 * - Files start with an 8-byte header (`SBLW`, version, 3 reserved bytes);
 *   each record is a little-endian `u32` payload length, the `u32` CRC32 of
 *   the payload, and the payload (the frame as WAL JSON). Reading stops at
 *   the first record that is cut short or fails its checksum: a crash can
 *   only tear records that were never acknowledged.
 * - `fence(nodeId)` writes a marker another process on the same disk checks
 *   after every sync, so a node whose tail was recovered stops acknowledging.
 *
 * A node id is never reused, so each node only ever appends to its own
 * directory; a directory left by an earlier run with the same id is resumed
 * after its torn tail is cut off.
 */

import {
  closeSync,
  existsSync,
  fdatasync,
  fsyncSync,
  ftruncateSync,
  mkdirSync,
  openSync,
  readFileSync,
  readdirSync,
  rmdirSync,
  unlinkSync,
  writeSync,
} from "node:fs";
import path from "node:path";
import { type FollowerFrameStorage, type NodeWalFrame, includeWalFrame, walJsonParse, walJsonStringify } from "@syncbase/runtime";

const MAGIC = [0x53, 0x42, 0x4c, 0x57]; // "SBLW"
const VERSION = 1;
const FILE_HEADER_BYTES = 8;
const RECORD_HEADER_BYTES = 8;
const FENCE_FILE = "fenced";
const SEGMENT_RE = /^(\d{10})\.sblog$/;

/** Default `LocalAppendWalOptions.segmentBytes`: 16 MiB. */
export const DEFAULT_LOCAL_WAL_SEGMENT_BYTES = 16 * 1024 * 1024;

export interface LocalAppendWalOptions {
  /** Directory holding one subdirectory per node. */
  dir: string;
  /** Roll over to a new file once the current one holds this many bytes (default 16 MiB). */
  segmentBytes?: number;
  /** `false`: acknowledge after `write` without `fdatasync` (survives a process crash, not a power loss). Default `true`. */
  fsync?: boolean;
}

interface Segment {
  version: number;
  seq: number;
  path: string;
  fd: number | null;
  bytes: number;
  /** Highest `bundleSeq` of a frame in the file (0 when empty). */
  maxBundleSeq: number;
}

interface NodeLog {
  dir: string;
  segments: Segment[];
  /** Bundles `<=` this are uploaded: their frames are no longer needed. */
  trimmedThrough: number;
}

interface Waiter {
  resolve: () => void;
  reject: (err: unknown) => void;
}

const pad10 = (n: number) => String(n).padStart(10, "0");

function fileHeader(version: number): Uint8Array {
  const header = new Uint8Array(FILE_HEADER_BYTES);
  header.set(MAGIC, 0);
  header[4] = version;
  return header;
}

/** The records of one log file, and the byte offset where its valid prefix ends. */
function readLocalWalFile(bytes: Uint8Array): { frames: NodeWalFrame[]; validBytes: number } {
  const frames: NodeWalFrame[] = [];
  if (bytes.length < FILE_HEADER_BYTES) return { frames, validBytes: 0 };
  for (let i = 0; i < MAGIC.length; i++) {
    if (bytes[i] !== MAGIC[i]) throw new Error("not a syncbase local WAL file");
  }
  if (bytes[4] !== VERSION && bytes[4] !== 4) throw new Error(`unsupported local WAL version ${bytes[4]}`);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const decoder = new TextDecoder();
  let offset = FILE_HEADER_BYTES;
  while (offset + RECORD_HEADER_BYTES <= bytes.length) {
    const length = view.getUint32(offset, true);
    const crc = view.getUint32(offset + 4, true);
    const start = offset + RECORD_HEADER_BYTES;
    if (start + length > bytes.length) break;
    const payload = bytes.subarray(start, start + length);
    if (Bun.hash.crc32(payload) !== crc) break;
    const frame = walJsonParse<NodeWalFrame>(decoder.decode(payload));
    if ((frame.batch.formatVersion ?? VERSION) !== bytes[4]) throw new Error("local WAL frame version mismatch");
    frames.push(frame);
    offset = start + length;
  }
  return { frames, validBytes: offset };
}

function encodeRecord(frame: NodeWalFrame): Uint8Array {
  const payload = Buffer.from(walJsonStringify(frame), "utf8");
  const record = Buffer.allocUnsafe(RECORD_HEADER_BYTES + payload.length);
  record.writeUInt32LE(payload.length, 0);
  record.writeUInt32LE(Bun.hash.crc32(payload), 4);
  payload.copy(record, RECORD_HEADER_BYTES);
  return record;
}

function writeFully(fd: number, data: Uint8Array): void {
  let off = 0;
  while (off < data.length) off += writeSync(fd, data, off, data.length - off);
}

function syncDir(dir: string): void {
  try {
    const fd = openSync(dir, "r");
    try {
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
  } catch {
    // Not every platform lets a directory be fsynced.
  }
}

function fdatasyncAsync(fd: number): Promise<void> {
  return new Promise((resolve, reject) => fdatasync(fd, (err) => (err ? reject(err) : resolve())));
}

export class LocalAppendWal implements FollowerFrameStorage {
  readonly dir: string;
  readonly segmentBytes: number;
  readonly fsync: boolean;
  stats = { appends: 0, syncs: 0, bytesWritten: 0, segmentsCreated: 0, segmentsDeleted: 0 };
  private readonly _logs = new Map<string, NodeLog>();
  private readonly _fenced = new Set<string>();
  /** Appends written but not yet synced, and the files they went to. */
  private _waiting: Waiter[] = [];
  private readonly _dirty = new Set<Segment>();
  /** Files the sync in flight is syncing. */
  private _inSync = new Set<Segment>();
  /** Rolled-over files to close once their last writes are synced. */
  private readonly _closing = new Set<Segment>();
  private _syncing: Promise<void> | null = null;
  private _failed: unknown = null;
  private _closed = false;

  constructor(options: LocalAppendWalOptions) {
    this.dir = path.resolve(options.dir);
    this.segmentBytes = Math.max(FILE_HEADER_BYTES + 1, options.segmentBytes ?? DEFAULT_LOCAL_WAL_SEGMENT_BYTES);
    this.fsync = options.fsync !== false;
  }

  private nodeDir(nodeId: string): string {
    return path.join(this.dir, encodeURIComponent(nodeId));
  }

  /** Resolves once the frame is on disk (after its group's `fdatasync`). */
  append(frame: NodeWalFrame): Promise<void> {
    if (this._failed) return Promise.reject(this._failed);
    if (this._closed) return Promise.reject(new Error("local WAL is closed"));
    try {
      const log = this.openLog(frame.nodeId);
      let seg = log.segments[log.segments.length - 1];
      const version = frame.batch.formatVersion ?? VERSION;
      if (!seg || seg.fd === null || seg.bytes >= this.segmentBytes || seg.version !== version) seg = this.roll(log, seg, version);
      const record = encodeRecord(frame);
      writeFully(seg.fd!, record);
      seg.bytes += record.length;
      seg.maxBundleSeq = Math.max(seg.maxBundleSeq, frame.bundleSeq);
      this._dirty.add(seg);
      this.stats.appends++;
      this.stats.bytesWritten += record.length;
    } catch (err) {
      // A failed write may have left a partial record: nothing after it is trustworthy.
      this._failed = err;
      return Promise.reject(err);
    }
    if (!this.fsync) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      this._waiting.push({ resolve, reject });
      this.kick();
    });
  }

  /** Start a sync of everything written so far, unless one is in flight (it starts the next one). */
  private kick(): void {
    if (this._syncing || this._waiting.length === 0) return;
    const waiters = this._waiting;
    this._waiting = [];
    this._inSync = new Set(this._dirty);
    this._dirty.clear();
    this._syncing = Promise.all(Array.from(this._inSync, (s) => fdatasyncAsync(s.fd!)))
      .then(
        () => {
          this.stats.syncs++;
          for (const w of waiters) w.resolve();
        },
        (err: unknown) => {
          // After a failed fsync the page cache may have dropped the data: never retry.
          this._failed = err;
          for (const w of waiters) w.reject(err);
          for (const w of this._waiting.splice(0)) w.reject(err);
        },
      )
      .finally(() => {
        this._inSync.clear();
        for (const seg of this._closing) {
          if (this._dirty.has(seg)) continue;
          this._closing.delete(seg);
          this.closeFd(seg);
        }
        this._syncing = null;
        this.kick();
      });
  }

  private openLog(nodeId: string): NodeLog {
    let log = this._logs.get(nodeId);
    if (log) return log;
    const dir = this.nodeDir(nodeId);
    mkdirSync(dir, { recursive: true });
    log = { dir, segments: [], trimmedThrough: 0 };
    // A directory from an earlier run of this node id: keep its files, cut off a torn tail.
    for (const seg of this.listSegments(dir)) {
      const bytes = readFileSync(seg.path);
      const { frames, validBytes } = bytes.length === 0 ? { frames: [], validBytes: 0 } : readLocalWalFile(bytes);
      if (validBytes < bytes.length) {
        const fd = openSync(seg.path, "r+");
        try {
          ftruncateSync(fd, validBytes);
          fsyncSync(fd);
        } finally {
          closeSync(fd);
        }
      }
      let maxBundleSeq = 0;
      for (const f of frames) maxBundleSeq = Math.max(maxBundleSeq, f.bundleSeq);
      log.segments.push({ seq: seg.seq, path: seg.path, fd: null, bytes: validBytes, maxBundleSeq, version: bytes[4] ?? VERSION });
    }
    this._logs.set(nodeId, log);
    return log;
  }

  private listSegments(dir: string): Array<{ seq: number; path: string }> {
    let names: string[];
    try {
      names = readdirSync(dir);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") return [];
      throw err;
    }
    const out: Array<{ seq: number; path: string }> = [];
    for (const name of names) {
      const m = SEGMENT_RE.exec(name);
      if (m) out.push({ seq: Number(m[1]), path: path.join(dir, name) });
    }
    return out.sort((a, b) => a.seq - b.seq);
  }

  /** Close `current` (once its writes are synced) and start the next file. */
  private roll(log: NodeLog, current: Segment | undefined, version: number): Segment {
    if (current && current.fd !== null) {
      if (this._dirty.has(current) || this._inSync.has(current)) this._closing.add(current);
      else this.closeFd(current);
    }
    const seq = (current?.seq ?? 0) + 1;
    const filePath = path.join(log.dir, `${pad10(seq)}.sblog`);
    const fd = openSync(filePath, "wx");
    const seg: Segment = { seq, path: filePath, fd, bytes: 0, maxBundleSeq: 0, version };
    try {
      writeFully(fd, fileHeader(version));
      seg.bytes = FILE_HEADER_BYTES;
      if (this.fsync) {
        fsyncSync(fd);
        syncDir(log.dir);
      }
    } catch (err) {
      closeSync(fd);
      throw err;
    }
    log.segments.push(seg);
    this.stats.segmentsCreated++;
    this.trimClosed(log);
    return seg;
  }

  private closeFd(seg: Segment): void {
    if (seg.fd === null) return;
    try {
      closeSync(seg.fd);
    } catch {}
    seg.fd = null;
  }

  /** Delete the closed files whose every frame is uploaded. */
  private trimClosed(log: NodeLog): void {
    const kept: Segment[] = [];
    for (const seg of log.segments) {
      const closed = seg.fd === null && !this._closing.has(seg);
      if (closed && seg.maxBundleSeq <= log.trimmedThrough) {
        try {
          unlinkSync(seg.path);
          this.stats.segmentsDeleted++;
        } catch (err) {
          if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
        }
      } else {
        kept.push(seg);
      }
    }
    log.segments = kept;
  }

  async tail(nodeId: string, afterBundleSeq: number): Promise<NodeWalFrame[]> {
    const frames = new Map<string, NodeWalFrame>();
    for (const seg of this.listSegments(this.nodeDir(nodeId))) {
      let bytes: Uint8Array;
      try {
        bytes = readFileSync(seg.path);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === "ENOENT") continue;
        throw err;
      }
      for (const f of readLocalWalFile(bytes).frames) {
        if (f.bundleSeq > afterBundleSeq) includeWalFrame(frames, f);
      }
    }
    return Array.from(frames.values()).sort((a, b) => a.bundleSeq - b.bundleSeq || a.frameSeq - b.frameSeq);
  }

  async trim(nodeId: string, throughBundleSeq: number): Promise<void> {
    const log = this._logs.get(nodeId);
    if (log) {
      log.trimmedThrough = Math.max(log.trimmedThrough, throughBundleSeq);
      this.trimClosed(log);
      return;
    }
    // Another node's files (a dead node whose tail was recovered): read them to see what they hold.
    for (const seg of this.listSegments(this.nodeDir(nodeId))) {
      let maxBundleSeq = 0;
      try {
        for (const f of readLocalWalFile(readFileSync(seg.path)).frames) maxBundleSeq = Math.max(maxBundleSeq, f.bundleSeq);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === "ENOENT") continue;
        // An unreadable file holds nothing that could be recovered.
      }
      if (maxBundleSeq <= throughBundleSeq) {
        try {
          unlinkSync(seg.path);
          this.stats.segmentsDeleted++;
        } catch {}
      }
    }
  }

  async fence(nodeId: string): Promise<void> {
    if (await this.isFenced(nodeId)) return;
    const dir = this.nodeDir(nodeId);
    mkdirSync(dir, { recursive: true });
    const fd = openSync(path.join(dir, FENCE_FILE), "a");
    try {
      writeSync(fd, "1\n");
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    syncDir(dir);
    this._fenced.add(nodeId);
  }

  async isFenced(nodeId: string): Promise<boolean> {
    if (this._fenced.has(nodeId)) return true;
    if (!existsSync(path.join(this.nodeDir(nodeId), FENCE_FILE))) return false;
    this._fenced.add(nodeId);
    return true;
  }

  /**
   * Wait for the syncs in flight and close every file. Files whose frames are
   * all uploaded are deleted, and so is a node directory left empty.
   */
  async close(): Promise<void> {
    if (this._closed) return;
    this._closed = true;
    while (this._syncing) await this._syncing;
    for (const [nodeId, log] of this._logs) {
      for (const seg of log.segments) this.closeFd(seg);
      this._closing.clear();
      this.trimClosed(log);
      if (log.segments.length === 0 && !(await this.isFenced(nodeId))) {
        try {
          rmdirSync(log.dir);
        } catch {}
      }
    }
    this._logs.clear();
  }
}
