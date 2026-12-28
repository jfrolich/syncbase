/**
 * Storage Integrity Scrubber Tests (`syncbase verify` / `verifyStorage`, Wave 2C)
 *
 * Verifies detection of:
 * - Bit-rot inside segment data blocks and footers
 * - Missing R2 segments or search index files
 * - Corrupted `.sbidx` files / row-vs-index parity violations
 * - Corrupted delta packs (CRC32 flip / filename-vs-footer seq mismatch)
 * - Cross-key AEAD ciphertext swaps under key-bound AES-256-GCM encryption
 * - CLI `syncbase verify --object-dir` exit codes (0 clean, 1 corrupt)
 */

import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  MemoryObjectStore,
  ObjectManifestStore,
  WorkspaceSequencer,
  encodeDeltaPack,
  indexFilesOf,
  indexObjectKey,
  packObjectKey,
  resolveAllSegments,
  resolveIndexLevels,
  segmentObjectKey,
  verifyStorage,
  verifyWorkspace,
  workspaceStoragePrefix,
  type ObjectStoreLike,
} from "../src/index.ts";
import { FileSystemObjectStore } from "@syncbase/node";
import { runVerifyCommand } from "../../cli/src/verify.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { issueSchema, loadIndexWasm } from "./search-index-helpers.ts";
import { rid } from "../../client/test/rid.ts";

/** Minimal AES-256-GCM key-bound wrapper (object key as AAD) to test ciphertext-swap detection. */
async function createKeyBoundEncryptedStore(inner: MemoryObjectStore): Promise<ObjectStoreLike> {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, [
    "encrypt",
    "decrypt",
  ]);
  const enc = new TextEncoder();

  const encryptValue = async (objKey: string, plain: Uint8Array): Promise<Uint8Array> => {
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const plainBuf = plain.slice();
    const ct = new Uint8Array(
      await crypto.subtle.encrypt(
        { name: "AES-GCM", iv, additionalData: enc.encode(objKey) },
        key,
        plainBuf,
      ),
    );
    const out = new Uint8Array(12 + ct.byteLength);
    out.set(iv, 0);
    out.set(ct, 12);
    return out;
  };

  const decryptValue = async (objKey: string, cipher: Uint8Array): Promise<Uint8Array> => {
    const iv = cipher.slice(0, 12);
    const ct = cipher.slice(12);
    return new Uint8Array(
      await crypto.subtle.decrypt(
        { name: "AES-GCM", iv, additionalData: enc.encode(objKey) },
        key,
        ct,
      ),
    );
  };

  return {
    async get(objKey, options) {
      // Read full ciphertext from backing store (AES-GCM authenticates whole object)
      const res = await inner.get(objKey);
      if (!res) return null;
      const raw = new Uint8Array(await res.arrayBuffer());
      const fullPlain = await decryptValue(objKey, raw);
      let slice = fullPlain;
      if (options?.range) {
        if ("suffix" in options.range && typeof options.range.suffix === "number") {
          slice = fullPlain.subarray(Math.max(0, fullPlain.byteLength - options.range.suffix));
        } else if ("offset" in options.range) {
          const start = options.range.offset ?? 0;
          const end =
            options.range.length !== undefined ? start + options.range.length : fullPlain.byteLength;
          slice = fullPlain.subarray(start, end);
        }
      }
      const ownedSlice = slice.slice();
      return {
        key: res.key,
        size: fullPlain.byteLength,
        etag: res.etag,
        async arrayBuffer() {
          return ownedSlice.buffer;
        },
        async text() {
          return new TextDecoder().decode(ownedSlice);
        },
      };
    },
    async put(objKey, value, options) {
      if (value instanceof ReadableStream) value = await new Response(value).arrayBuffer();
      const plain =
        typeof value === "string"
          ? enc.encode(value)
          : value instanceof ArrayBuffer
            ? new Uint8Array(value)
            : new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
      const cipher = await encryptValue(objKey, plain);
      return inner.put(objKey, cipher, options);
    },
    head: (objKey) => inner.head(objKey),
    delete: (keys) => inner.delete(keys),
    list: (opts) => inner.list(opts),
  };
}

async function seedCleanWorkspace(store: ObjectStoreLike, workspaceId = "ws-verify") {
  const { codec } = await loadIndexWasm();
  const schema = issueSchema();
  const seq = new WorkspaceSequencer({
    workspaceId,
    schema,
    sql: bunSqlite(),
    objectStore: store,
    segmentCodec: codec,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
  });

  await seq.commitBatch(
    entry(uniqueTag("v1"), [
      {
        op: "put",
        model: "Issue",
        id: rid("i-1"),
        fields: { title: "alpha rust", votes: 1, teamId: "a" },
        syncGroups: ["team:a"],
      },
      {
        op: "put",
        model: "Issue",
        id: rid("i-2"),
        fields: { title: "beta index", votes: 2, teamId: "a" },
        syncGroups: ["team:a"],
      },
    ]),
  );
  await seq.flushL0ToR2();

  await seq.commitBatch(
    entry(uniqueTag("v2"), [
      {
        op: "patch",
        model: "Issue",
        id: rid("i-1"),
        fields: { title: "alpha updated" },
      },
    ]),
  );
  await seq.flushL0ToR2();
  await seq.compactLeveled({ force: true });

  const prefix = workspaceStoragePrefix(workspaceId);
  // Also persist a valid delta pack covering seq 1..3
  const pack = encodeDeltaPack([
    {
      seq: 1,
      clientEventId: "e1",
      syncGroups: ["team:a"],
      routes: [{ model: "Issue", id: rid("i-1"), before: null, after: { groups: ["team:a"], hashes: [] } }],
      op: {
        op: "put",
        model: "Issue",
        id: rid("i-1"),
        fields: { title: "alpha rust", votes: 1, teamId: "a" },
        syncGroups: ["team:a"],
      },
    },
  ]);
  await store.put(packObjectKey(prefix, 1, 1), pack);

  return { schema, prefix };
}

describe("syncbase verify integrity scrubber", () => {
  test("passes cleanly on a valid flushed, compacted workspace with packs and search index", async () => {
    const store = new MemoryObjectStore();
    const { schema, prefix } = await seedCleanWorkspace(store);

    const report = await verifyStorage(store, { schema, schemaVersion: 1 });
    expect(report.ok).toBe(true);
    expect(report.issues).toEqual([]);
    expect(report.workspaces).toHaveLength(1);
    const ws = report.workspaces[0]!;
    expect(ws.workspaceKey).toBe(prefix);
    expect(ws.segmentsChecked).toBeGreaterThanOrEqual(1);
    expect(ws.rowsChecked).toBeGreaterThanOrEqual(2);
    expect(ws.packsChecked).toBeGreaterThanOrEqual(1);
    expect(ws.indexFilesChecked).toBeGreaterThanOrEqual(1);
    expect(ws.indexParityChecked).toBe(true);
  });

  test("detects single-bit flip (bit-rot) inside a segment data block", async () => {
    const store = new MemoryObjectStore();
    const { schema, prefix } = await seedCleanWorkspace(store);
    const loaded = (await new ObjectManifestStore(store, prefix).load())!;
    const { all } = await resolveAllSegments(store, prefix, loaded.manifest);
    const segKey = segmentObjectKey(prefix, all[0]!.id);
    const orig = new Uint8Array(await (await store.get(segKey))!.arrayBuffer());
    const corrupted = new Uint8Array(orig);
    corrupted[Math.floor(corrupted.length / 2)]! ^= 0x01;
    await store.put(segKey, corrupted);

    const report = await verifyWorkspace(store, prefix, { schema, schemaVersion: 1 });
    expect(report.ok).toBe(false);
    expect(report.issues.some((i) => i.code === "segment_corrupt" && i.key === segKey)).toBe(true);
    expect(loaded.manifest.flushedSeq).toBeGreaterThan(0);
  });

  test("detects missing R2 segment and corrupted search index file", async () => {
    const store = new MemoryObjectStore();
    const { schema, prefix } = await seedCleanWorkspace(store);
    const loaded = (await new ObjectManifestStore(store, prefix).load())!;
    const idxLevels = await resolveIndexLevels(store, loaded.manifest.index);
    const idxFiles = indexFilesOf(loaded.manifest.index, idxLevels);
    const idxKey = indexObjectKey(prefix, idxFiles[0]!.id);
    const idxOrig = new Uint8Array(await (await store.get(idxKey))!.arrayBuffer());
    const idxBad = new Uint8Array(idxOrig);
    idxBad[idxBad.length - 10]! ^= 0xff;
    await store.put(idxKey, idxBad);

    const idxReport = await verifyWorkspace(store, prefix, { schema, schemaVersion: 1 });
    expect(idxReport.ok).toBe(false);
    expect(idxReport.issues.some((i) => i.code === "index_invariant_failed")).toBe(true);

    // Restore index and delete an active segment
    await store.put(idxKey, idxOrig);
    const { all } = await resolveAllSegments(store, prefix, loaded.manifest);
    const segKey = segmentObjectKey(prefix, all[0]!.id);
    await store.delete(segKey);

    const missingReport = await verifyWorkspace(store, prefix, { schema, schemaVersion: 1 });
    expect(missingReport.ok).toBe(false);
    expect(missingReport.issues.some((i) => i.code === "segment_missing")).toBe(true);
  });

  test("detects corrupted delta pack and filename-vs-footer seq range mismatch", async () => {
    const store = new MemoryObjectStore();
    const { schema, prefix } = await seedCleanWorkspace(store);

    // Corrupt existing pack byte inside block payload (caught by new block CRC32!)
    const packKey = packObjectKey(prefix, 1, 1);
    const orig = new Uint8Array(await (await store.get(packKey))!.arrayBuffer());
    const flipped = new Uint8Array(orig);
    flipped[10]! ^= 0x80;
    await store.put(packKey, flipped);

    const corruptReport = await verifyWorkspace(store, prefix, { schema, schemaVersion: 1 });
    expect(corruptReport.ok).toBe(false);
    expect(corruptReport.issues.some((i) => i.code === "pack_corrupt")).toBe(true);

    // Restore valid pack bytes under WRONG sequence range filename
    await store.delete(packKey);
    await store.put(packObjectKey(prefix, 5, 9), orig);

    const mismatchReport = await verifyWorkspace(store, prefix, { schema, schemaVersion: 1 });
    expect(mismatchReport.ok).toBe(false);
    expect(mismatchReport.issues.some((i) => i.code === "pack_range_mismatch")).toBe(true);
  });

  test("detects cross-key AEAD ciphertext swap on encrypted object storage", async () => {
    const rawBacking = new MemoryObjectStore();
    const encStore = await createKeyBoundEncryptedStore(rawBacking);
    const { schema, prefix } = await seedCleanWorkspace(encStore, "ws-aead");

    // Clean encrypted store verifies ok
    const clean = await verifyWorkspace(encStore, prefix, { schema, schemaVersion: 1 });
    expect(clean.ok).toBe(true);

    // Attacker swaps ciphertext bytes between an active segment and an active index file in raw R2!
    const loaded = (await new ObjectManifestStore(encStore, prefix).load())!;
    const { all } = await resolveAllSegments(encStore, prefix, loaded.manifest);
    const idxLevels = await resolveIndexLevels(encStore, loaded.manifest.index);
    const idxFiles = indexFilesOf(loaded.manifest.index, idxLevels);
    const segKey = segmentObjectKey(prefix, all[0]!.id);
    const idxKey = indexObjectKey(prefix, idxFiles[0]!.id);
    const segCipher = new Uint8Array(await (await rawBacking.get(segKey))!.arrayBuffer());
    const idxCipher = new Uint8Array(await (await rawBacking.get(idxKey))!.arrayBuffer());
    await rawBacking.put(segKey, idxCipher);
    await rawBacking.put(idxKey, segCipher);

    const swapped = await verifyWorkspace(encStore, prefix, { schema, schemaVersion: 1 });
    expect(swapped.ok).toBe(false);
    expect(swapped.issues.some((i) => i.code === "object_read_failed")).toBe(true);
  });

  test("CLI `syncbase verify --object-dir` exits 0 when clean and 1 when corrupted", async () => {
    const dir = mkdtempSync(join(tmpdir(), "syncbase-cli-verify-"));
    try {
      const fsStore = new FileSystemObjectStore(dir);
      const { prefix } = await seedCleanWorkspace(fsStore, "ws-cli");

      const outClean: string[] = [];
      const codeClean = await runVerifyCommand(["--object-dir", dir], {
        log: (l) => outClean.push(l),
        logError: () => {},
      });
      expect(codeClean).toBe(0);
      expect(JSON.parse(outClean.join("\n")).ok).toBe(true);

      // Corrupt an active manifest-referenced segment on disk
      const loaded = (await new ObjectManifestStore(fsStore, prefix).load())!;
      const { all } = await resolveAllSegments(fsStore, prefix, loaded.manifest);
      const segKey = segmentObjectKey(prefix, all[0]!.id);
      await fsStore.put(segKey, new Uint8Array([1, 2, 3, 4]));

      const outBad: string[] = [];
      const codeBad = await runVerifyCommand(["--object-dir", dir], {
        log: (l) => outBad.push(l),
        logError: () => {},
      });
      expect(codeBad).toBe(1);
      expect(JSON.parse(outBad.join("\n")).ok).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
