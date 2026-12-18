import { afterEach, describe, expect, test } from "bun:test";
import { appendFileSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  FollowerWalStore,
  InMemoryFollowerTransport,
  MemoryObjectStore,
  type NodeWalFrame,
  NodeWalBundler,
  type ObjectStoreLike,
  nodeBundleKeyPrefix,
  nodeLeaseKey,
  recoveredTailKey,
} from "@syncbase/runtime";
import { mkBatch, seqsOf } from "../../runtime/test/wal-test-helpers.ts";
import { LocalAppendWal } from "../src/local-wal.ts";

const dirs: string[] = [];
afterEach(() => {
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});
function tmp(): string {
  const d = mkdtempSync(path.join(os.tmpdir(), "syncbase-local-wal-"));
  dirs.push(d);
  return d;
}

function frame(nodeId: string, bundleSeq: number, frameSeq: number, extra: Partial<NodeWalFrame> = {}): NodeWalFrame {
  const batch = mkBatch(`b${frameSeq}`, frameSeq);
  return { nodeId, bundleSeq, frameSeq, workspaceKey: "workspaces/ws1", batch, ...extra };
}

const ids = (frames: NodeWalFrame[]) => frames.map((f) => `${f.bundleSeq}:${f.frameSeq}`);
const segmentFiles = (dir: string, nodeId: string) =>
  readdirSync(path.join(dir, encodeURIComponent(nodeId)))
    .filter((f) => f.endsWith(".sblog"))
    .sort();

describe("LocalAppendWal", () => {
  test("a v4 frame starts a new segment with an incompatible header", async () => {
    const dir = tmp();
    const wal = new LocalAppendWal({ dir });
    const legacy = frame("n1", 1, 1);
    const next = frame("n1", 2, 2, { batch: { ...mkBatch("next", 2), formatVersion: 4, commitPosition: 2 } });
    await wal.append(legacy);
    await wal.append(next);
    await wal.close();
    expect(segmentFiles(dir, "n1").map(name => readFileSync(path.join(dir, "n1", name))[4])).toEqual([1, 4]);
    expect(await new LocalAppendWal({ dir }).tail("n1", 0)).toEqual([legacy, next]);
  });

  test("concurrent appends share fdatasyncs, and every frame reads back exactly, binary fields included", async () => {
    const dir = tmp();
    const wal = new LocalAppendWal({ dir });
    const bytes = new Uint8Array([0, 1, 254, 255]);
    const frames = Array.from({ length: 64 }, (_, i) =>
      frame("n/1", 1 + Math.floor(i / 10), i + 1, i === 5 ? { batch: { ...mkBatch("bin", 6), subHashesBySeq: { 6: [bytes] } } as never } : {}),
    );
    await Promise.all(frames.map((f) => wal.append(f)));
    expect(wal.stats.appends).toBe(64);
    // The first append syncs alone; the rest arrived while it was in flight.
    expect(wal.stats.syncs).toBeGreaterThanOrEqual(1);
    expect(wal.stats.syncs).toBeLessThan(10);

    const other = new LocalAppendWal({ dir });
    const back = await other.tail("n/1", 0);
    expect(back).toEqual(frames);
    expect(ids(await other.tail("n/1", 5))).toEqual(ids(frames.filter((f) => f.bundleSeq > 5)));
    expect(await other.tail("someone-else", 0)).toEqual([]);
    await wal.close();
  });

  test("rolls over at segmentBytes and trim deletes only closed files whose frames are all uploaded", async () => {
    const dir = tmp();
    const wal = new LocalAppendWal({ dir, segmentBytes: 1024 });
    for (let i = 1; i <= 40; i++) await wal.append(frame("n1", Math.ceil(i / 4), i));
    const files = segmentFiles(dir, "n1");
    expect(files.length).toBeGreaterThan(4);
    for (const f of files.slice(0, -1)) expect(statSync(path.join(dir, "n1", f)).size).toBeGreaterThanOrEqual(1024);

    // Bundles 1..5 are uploaded: files holding only those go, the one holding bundle 6 stays.
    await wal.trim("n1", 5);
    const kept = await new LocalAppendWal({ dir }).tail("n1", 0);
    expect(kept.length).toBeLessThan(40);
    expect(Math.min(...kept.map((f) => f.bundleSeq))).toBeLessThanOrEqual(6);
    expect(ids(kept.filter((f) => f.bundleSeq > 5))).toEqual(ids(Array.from({ length: 20 }, (_, i) => frame("n1", Math.ceil((i + 21) / 4), i + 21))));

    // Everything uploaded: a clean close leaves nothing behind.
    await wal.trim("n1", 10);
    await wal.close();
    expect(readdirSync(dir)).toEqual([]);
  });

  test("rolls over under concurrent appends without closing a file a sync still uses", async () => {
    const dir = tmp();
    const wal = new LocalAppendWal({ dir, segmentBytes: 600 });
    const frames = Array.from({ length: 200 }, (_, i) => frame("n1", 1 + Math.floor(i / 20), i + 1));
    for (let i = 0; i < frames.length; i += 25) {
      await Promise.all(frames.slice(i, i + 25).map(async (f, j) => {
        await Bun.sleep(j % 3);
        await wal.append(f);
      }));
    }
    expect(segmentFiles(dir, "n1").length).toBeGreaterThan(20);
    expect(ids(await wal.tail("n1", 0))).toEqual(ids(frames));
    await wal.close();
  });

  test("a torn last record is ignored on read and cut off when the node's log is opened again", async () => {
    const dir = tmp();
    const wal = new LocalAppendWal({ dir });
    for (let i = 1; i <= 3; i++) await wal.append(frame("n1", 1, i));
    await wal.close();
    const [file] = segmentFiles(dir, "n1");
    const filePath = path.join(dir, "n1", file!);
    const goodSize = statSync(filePath).size;
    // A crash during the write of record 4: its header and half its payload made it to disk.
    const torn = Buffer.alloc(30);
    torn.writeUInt32LE(500, 0);
    appendFileSync(filePath, torn);

    expect(ids(await new LocalAppendWal({ dir }).tail("n1", 0))).toEqual(["1:1", "1:2", "1:3"]);

    const reopened = new LocalAppendWal({ dir });
    await reopened.append(frame("n1", 2, 4));
    expect(statSync(filePath).size).toBe(goodSize);
    expect(ids(await reopened.tail("n1", 0))).toEqual(["1:1", "1:2", "1:3", "2:4"]);
    await reopened.close();
  });

  test("a record failing its CRC ends the file's valid prefix", async () => {
    const dir = tmp();
    const wal = new LocalAppendWal({ dir });
    for (let i = 1; i <= 4; i++) await wal.append(frame("n1", 1, i));
    await wal.close();
    const filePath = path.join(dir, "n1", segmentFiles(dir, "n1")[0]!);
    const bytes = readFileSync(filePath);
    // Find record 3 and flip one byte of its payload, keeping its length intact.
    let offset = 8;
    for (let r = 0; r < 2; r++) offset += 8 + bytes.readUInt32LE(offset);
    bytes[offset + 8 + 5]! ^= 0x01;
    writeFileSync(filePath, bytes);
    expect(ids(await new LocalAppendWal({ dir }).tail("n1", 0))).toEqual(["1:1", "1:2"]);
  });

  test("fsync: false acknowledges without syncing", async () => {
    const wal = new LocalAppendWal({ dir: tmp(), fsync: false });
    await wal.append(frame("n1", 1, 1));
    expect(wal.stats.syncs).toBe(0);
    expect(ids(await wal.tail("n1", 0))).toEqual(["1:1"]);
  });

  test("a fence written by one process is seen by another, and trimming a dead node's log keeps the fence", async () => {
    const dir = tmp();
    const writer = new LocalAppendWal({ dir });
    await writer.append(frame("dead", 1, 1));
    expect(await writer.isFenced("dead")).toBe(false);
    const recoverer = new LocalAppendWal({ dir });
    await recoverer.fence("dead");
    expect(await writer.isFenced("dead")).toBe(true);
    await recoverer.trim("dead", Number.MAX_SAFE_INTEGER);
    expect(readdirSync(path.join(dir, "dead"))).toEqual(["fenced"]);
  });
});

describe("FollowerWalStore on a LocalAppendWal (no followers)", () => {
  function node(store: ObjectStoreLike, nodeId: string, localWal: LocalAppendWal) {
    // A replica's lease is how recovery finds a node that died before its first upload.
    void store.put(nodeLeaseKey(nodeId), JSON.stringify({ nodeId, ownerUrl: `http://${nodeId}`, expiresAt: 0 }));
    const transport = new InMemoryFollowerTransport();
    const bundler = new NodeWalBundler({ store, nodeId, flushIntervalMs: null, localStorage: localWal, retryBaseDelayMs: 1 });
    const wal = (dead: string[] = []) =>
      new FollowerWalStore({
        store,
        bundler,
        workspaceKey: "workspaces/ws1",
        transport,
        followerUrls: [],
        localWal,
        followersOf: () => [],
        isNodeDead: (id) => dead.includes(id),
        retryBaseDelayMs: 1,
      });
    return { bundler, wal };
  }

  test("commits upload nothing, a crashed node's tail is recovered from the local WAL, and its zombie is fenced", async () => {
    const store = new MemoryObjectStore();
    const dir = tmp();
    const a = node(store, "a", new LocalAppendWal({ dir }));
    const walA = a.wal();
    await walA.recover(1, 0, 0);
    for (let s = 1; s <= 5; s++) expect(await walA.append(1, s, mkBatch(`a${s}`, s))).toBe("ok");
    expect(a.bundler.stats.bundlesUploaded).toBe(0);
    expect((await store.list({ prefix: nodeBundleKeyPrefix("a") })).objects).toEqual([]);

    // "a" crashes; "b" (another process on the same disk) takes over.
    const b = node(store, "b", new LocalAppendWal({ dir }));
    const recovered = await b.wal(["a"]).recover(2, 0, 0);
    expect(seqsOf(recovered)).toEqual([1, 2, 3, 4, 5]);
    expect(await store.get(recoveredTailKey("a", 1))).not.toBeNull();
    expect(readdirSync(path.join(dir, "a"))).toEqual(["fenced"]);

    // "a" was only paused: its next commit is refused instead of acknowledged where nobody reads it.
    expect(await walA.append(1, 6, mkBatch("a6", 6))).toBe("fenced");
    expect(seqsOf(await b.wal(["a"]).recover(2, 0, 0))).toEqual([1, 2, 3, 4, 5]);
  });

  test("an upload trims the local WAL, and recovery reads frames from both bundles and the log", async () => {
    const store = new MemoryObjectStore();
    const dir = tmp();
    const localWal = new LocalAppendWal({ dir, segmentBytes: 256 });
    const a = node(store, "a", localWal);
    const walA = a.wal();
    await walA.recover(1, 0, 0);
    for (let s = 1; s <= 6; s++) await walA.append(1, s, mkBatch(`a${s}`, s));
    await a.bundler.flush();
    const afterUpload = await localWal.tail("a", 0);
    // Closed files of the uploaded bundle are gone; at most the open file keeps a copy.
    expect(afterUpload.length).toBeLessThan(6);
    for (let s = 7; s <= 9; s++) await walA.append(1, s, mkBatch(`a${s}`, s));

    const b = node(store, "b", new LocalAppendWal({ dir }));
    expect(seqsOf(await b.wal(["a"]).recover(2, 0, 0))).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9]);
  });
});
