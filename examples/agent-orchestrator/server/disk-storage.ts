import { Database } from "bun:sqlite";
import { existsSync, mkdirSync, unlinkSync } from "node:fs";
import path from "node:path";
import type {
  R2BucketLike,
  R2GetOptionsLike,
  R2ObjectBodyLike,
  SqlStorageLike,
} from "@syncbase/cf";

/**
 * Disk-backed SQLite adapter implementing Cloudflare DO `SqlStorageLike`
 * in WAL mode so the Sequencer manifest, dedup cache, and hot WAL survive restarts.
 */
export function openDiskSqlite(dbPath: string): { sql: SqlStorageLike; close(): void } {
  mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new Database(dbPath);
  db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;");

  const sql: SqlStorageLike = {
    transactionSync: fn => db.transaction(fn).immediate(),
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
  };

  return {
    sql,
    close: () => db.close(),
  };
}

/**
 * Local filesystem R2 bucket implementing `R2BucketLike` with true byte-range
 * slicing (`offset`/`length` and `suffix`) for `SBSEG001` immutable segments
 * and `manifest.json`.
 */
export class FileSystemR2Bucket implements R2BucketLike {
  readonly rootDir: string;
  public rangeReadCount = 0;

  constructor(rootDir: string) {
    this.rootDir = path.resolve(rootDir);
    mkdirSync(this.rootDir, { recursive: true });
  }

  private resolveKey(key: string): string {
    const clean = key.replace(/^\/+/, "");
    const abs = path.resolve(this.rootDir, clean);
    if (!abs.startsWith(this.rootDir)) {
      throw new Error(`Invalid R2 key path: ${key}`);
    }
    return abs;
  }

  async get(key: string, options?: R2GetOptionsLike): Promise<R2ObjectBodyLike | null> {
    const filePath = this.resolveKey(key);
    if (!existsSync(filePath)) return null;
    const file = Bun.file(filePath);
    const totalSize = file.size;

    let blob: Blob = file;
    if (options?.range) {
      this.rangeReadCount++;
      if (options.range.suffix !== undefined) {
        const start = Math.max(0, totalSize - options.range.suffix);
        blob = file.slice(start, totalSize);
      } else {
        const start = options.range.offset ?? 0;
        const end =
          options.range.length !== undefined
            ? Math.min(totalSize, start + options.range.length)
            : totalSize;
        blob = file.slice(start, end);
      }
    }

    return {
      key,
      size: blob.size,
      arrayBuffer: () => blob.arrayBuffer(),
      text: () => blob.text(),
    };
  }

  async put(
    key: string,
    value: ArrayBuffer | ArrayBufferView | string,
  ): Promise<void> {
    const filePath = this.resolveKey(key);
    mkdirSync(path.dirname(filePath), { recursive: true });
    if (typeof value === "string") {
      await Bun.write(filePath, value);
    } else if (value instanceof ArrayBuffer) {
      await Bun.write(filePath, new Uint8Array(value));
    } else {
      await Bun.write(
        filePath,
        new Uint8Array(value.buffer, value.byteOffset, value.byteLength),
      );
    }
  }

  async delete(key: string | string[]): Promise<void> {
    const keys = Array.isArray(key) ? key : [key];
    for (const k of keys) {
      const filePath = this.resolveKey(k);
      if (existsSync(filePath)) {
        try {
          unlinkSync(filePath);
        } catch {}
      }
    }
  }
}
