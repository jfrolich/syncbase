import { mkdirSync, readdirSync, renameSync, statSync, unlinkSync } from "node:fs";
import path from "node:path";
import type { SegmentBlockCache } from "@syncbase/runtime";

/**
 * `SegmentBlockCache` on local disk (NVMe on multi-node owners): one file per
 * cached footer or data block under `cacheDir`, named by the SHA-256 of the
 * cache key. Byte-bounded; the least recently used files are deleted first.
 * Segment bytes are immutable, so entries survive restarts and never go stale.
 */
export class DiskSegmentBlockCache implements SegmentBlockCache {
  readonly cacheDir: string;
  readonly maxBytes: number;
  public hits = 0;
  public misses = 0;
  /** `peek` calls that found an entry, and that did not. */
  public peekHits = 0;
  public peekMisses = 0;
  /** Entries `set` stored. */
  public inserts = 0;
  /** Entries dropped to stay within `maxBytes`. */
  public evictions = 0;
  /** File name -> size, in least-recently-used order. */
  private readonly _index = new Map<string, number>();
  private _bytes = 0;

  constructor(cacheDir: string, options: { maxBytes?: number } = {}) {
    this.cacheDir = path.resolve(cacheDir);
    this.maxBytes = options.maxBytes ?? 1024 * 1024 * 1024;
    mkdirSync(this.cacheDir, { recursive: true });
    // Adopt what an earlier process left behind, oldest first.
    const existing: Array<{ name: string; size: number; mtimeMs: number }> = [];
    for (const name of readdirSync(this.cacheDir)) {
      if (!name.endsWith(".blk")) {
        // Temp file of a write that never finished.
        try {
          unlinkSync(path.join(this.cacheDir, name));
        } catch {}
        continue;
      }
      try {
        const st = statSync(path.join(this.cacheDir, name));
        existing.push({ name, size: st.size, mtimeMs: st.mtimeMs });
      } catch {}
    }
    existing.sort((a, b) => a.mtimeMs - b.mtimeMs);
    for (const e of existing) {
      this._index.set(e.name, e.size);
      this._bytes += e.size;
    }
    this.evict();
  }

  get byteSize(): number {
    return this._bytes;
  }

  get size(): number {
    return this._index.size;
  }

  private fileName(key: string): string {
    return `${new Bun.CryptoHasher("sha256").update(key).digest("hex")}.blk`;
  }

  async get(key: string): Promise<Uint8Array | undefined> {
    const bytes = await this.read(key, true);
    if (bytes) this.hits++;
    else this.misses++;
    return bytes;
  }

  /** `get` that leaves the entry where it is in the eviction order. */
  async peek(key: string): Promise<Uint8Array | undefined> {
    const bytes = await this.read(key, false);
    if (bytes) this.peekHits++;
    else this.peekMisses++;
    return bytes;
  }

  private async read(key: string, promote: boolean): Promise<Uint8Array | undefined> {
    const name = this.fileName(key);
    const size = this._index.get(name);
    if (size === undefined) return undefined;
    try {
      const bytes = new Uint8Array(await Bun.file(path.join(this.cacheDir, name)).arrayBuffer());
      if (promote) {
        this._index.delete(name);
        this._index.set(name, size);
      }
      return bytes;
    } catch {
      // The file was removed behind our back.
      this._index.delete(name);
      this._bytes -= size;
      return undefined;
    }
  }

  async set(key: string, bytes: Uint8Array): Promise<void> {
    if (bytes.byteLength > this.maxBytes) return;
    const name = this.fileName(key);
    const tmp = path.join(
      this.cacheDir,
      `${name}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`,
    );
    await Bun.write(tmp, bytes);
    renameSync(tmp, path.join(this.cacheDir, name));
    const prev = this._index.get(name);
    if (prev !== undefined) {
      this._bytes -= prev;
      this._index.delete(name);
    }
    this._index.set(name, bytes.byteLength);
    this._bytes += bytes.byteLength;
    this.inserts++;
    this.evict();
  }

  async delete(key: string): Promise<void> {
    this.remove(this.fileName(key));
  }

  private remove(name: string): void {
    const size = this._index.get(name);
    if (size === undefined) return;
    this._index.delete(name);
    this._bytes -= size;
    try {
      unlinkSync(path.join(this.cacheDir, name));
    } catch {}
  }

  private evict(): void {
    for (const name of this._index.keys()) {
      if (this._bytes <= this.maxBytes) break;
      this.remove(name);
      this.evictions++;
    }
  }
}
