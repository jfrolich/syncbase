/**
 * Streams the documents of a `mongodump --gzip --archive` file without a MongoDB server.
 *
 * The archive is one gzip stream: a magic number, a prelude (one BSON document per collection,
 * ended by a 0xFFFFFFFF terminator), then interleaved blocks. Each block is a namespace header
 * (BSON `{ db, collection, EOF, CRC }`) followed by that collection's BSON documents and a
 * terminator. See mongo-tools `common/archive`.
 */

import { createReadStream } from "node:fs";
import { createGunzip } from "node:zlib";
import { type Document, deserialize } from "bson";

const MAGIC = 0x8199e26d;
const TERMINATOR = 0xffffffff;

export interface ArchiveDocument {
  collection: string;
  doc: Document;
}

/** Every document of the archive at `path`, in archive order. */
export async function* readMongoArchive(path: string): AsyncGenerator<ArchiveDocument> {
  let buf: Buffer = Buffer.alloc(0);
  let state: "magic" | "prelude" | "header" | "body" = "magic";
  let collection = "";
  for await (const chunk of createReadStream(path, { highWaterMark: 1 << 22 }).pipe(createGunzip({ chunkSize: 1 << 20 }))) {
    buf = buf.length === 0 ? (chunk as Buffer) : Buffer.concat([buf, chunk as Buffer]);
    let at = 0;
    for (;;) {
      if (state === "magic") {
        if (buf.length - at < 4) break;
        if (buf.readUInt32LE(at) !== MAGIC) throw new Error("not a mongodump archive");
        at += 4;
        state = "prelude";
        continue;
      }
      if (buf.length - at < 4) break;
      const size = buf.readUInt32LE(at);
      if (size === TERMINATOR) {
        at += 4;
        state = state === "prelude" ? "header" : state === "body" ? "header" : state;
        continue;
      }
      if (buf.length - at < size) break;
      const bytes = buf.subarray(at, at + size);
      at += size;
      if (state === "prelude") continue;
      if (state === "header") {
        const header = deserialize(bytes);
        collection = String(header.collection);
        // An EOF header has no body; the next block starts with another header.
        state = header.EOF ? "header" : "body";
        continue;
      }
      yield { collection, doc: deserialize(bytes) };
    }
    buf = buf.subarray(at);
  }
}
