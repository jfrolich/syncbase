import { describe, expect, test } from "bun:test";
import {
  ObjectEpochWalStore,
  PipelinedEpochWalWriter,
  WalFencedError,
  decodeWalBatch,
  encodeWalBatch,
  epochWalFloorKey,
  epochWalKey,
  parseEpochWalKey,
  sweepEpochWalOrphans,
} from "../src/epoch-wal.ts";
import { OutputGate, OutputGateBrokenError, type WalBatch } from "../src/host-adapters.ts";
import { FaultInjectingObjectStore, MemoryObjectStore, type ObjectStoreLike } from "../src/object-store.ts";
import { PausableStore, ev, listing, mkBatch, prng, seqsOf, tick } from "./wal-test-helpers.ts";

const WS = "workspaces/ws1";
const fast = { retryBaseDelayMs: 1 };
const dir = (epoch: number) => `${WS}/wal/e${String(epoch).padStart(10, "0")}/`;

describe("epoch WAL keys and encoding", () => {
  test("key layout matches RFC 0002 section 4 and lists in batch order", () => {
    expect(epochWalKey(WS, 7, 12)).toBe("workspaces/ws1/wal/e0000000007/0000000012.sbwal");
    expect(parseEpochWalKey(epochWalKey(WS, 7, 12))).toEqual({ workspacePrefix: WS, epoch: 7, batchNum: 12, kind: "batch" });
    expect(parseEpochWalKey(epochWalFloorKey(WS, 7, 3))).toEqual({ workspacePrefix: WS, epoch: 7, batchNum: 3, kind: "floor" });
    expect(parseEpochWalKey(`${WS}/packs/00000000000000000010-00000000000000000001.sbpack`)).toBeNull();
    expect(parseEpochWalKey(`${WS}/wal/e7/12.sbwal`)).toBeNull();
    const keys = [100, 9, 10].map((n) => epochWalKey(WS, 2, n)).concat(epochWalKey(WS, 10, 1));
    expect(keys.slice().sort()).toEqual([epochWalKey(WS, 2, 9), epochWalKey(WS, 2, 10), epochWalKey(WS, 2, 100), epochWalKey(WS, 10, 1)]);
  });

  test("a batch round-trips with binary CRDT payloads, sub hashes and evictions, and is never empty", () => {
    const batch: WalBatch = {
      batchId: "b1",
      epoch: 3,
      batchNum: 2,
      firstSeq: 5,
      lastSeq: 6,
      events: [
        ev(5, { syncGroups: ["team:a"], removedSyncGroups: ["team:b"] }),
        ev(6, { op: { op: "crdtUpdate", model: "Issue", id: "i6", field: "notes", update: new Uint8Array([0, 1, 255, 128]) } }),
      ],
      subHashesBySeq: { 5: [11, 22] },
      evictionsBySeq: { 5: [{ key: { model: "Issue", id: "i5" }, removedFromGroups: ["team:b"], keptGroups: ["team:a"] }] },
      createdAtMs: 123,
    };
    const bytes = encodeWalBatch(batch);
    expect(bytes.byteLength).toBeGreaterThan(0);
    const back = decodeWalBatch(bytes);
    expect(back).toEqual(batch);
    expect((back.events[1]!.op as { update: Uint8Array }).update).toBeInstanceOf(Uint8Array);
  });
});

describe("ObjectEpochWalStore", () => {
  test("append creates one object per batch with If-None-Match and recover returns them in order", async () => {
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
    const wal = new ObjectEpochWalStore(fi, WS);
    expect(await wal.recover(1, 0, 0)).toEqual([]);
    expect(await wal.append(1, 1, mkBatch("a", 1, 2))).toBe("ok");
    expect(await wal.append(1, 2, mkBatch("b", 3, 3))).toBe("ok");
    expect(fi.counters.put).toBe(2);
    expect(fi.counters.conditionalPuts).toBe(2);
    expect(Object.keys(await listing(fi, dir(1)))).toEqual(["0000000001.sbwal", "0000000002.sbwal"]);

    // The same owner epoch restarting its read: nothing is sealed.
    const again = await new ObjectEpochWalStore(fi, WS).recover(1, 1, 0);
    expect(again.map((b) => [b.batchId, b.epoch, b.batchNum])).toEqual([["a", 1, 1], ["b", 1, 2]]);
    expect(Object.keys(await listing(fi, dir(1)))).toHaveLength(2);
    expect((await wal.readFrom(2)).map((b) => b.batchId)).toEqual(["b"]);
  });

  test("pipelined uploads: the output of batch k is released only once 1..k all succeeded", async () => {
    // Batch 1 is the slowest upload, batch 3 the fastest.
    const delays: Record<string, number> = { "0000000001": 40, "0000000002": 15, "0000000003": 1 };
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore(), {
      delayMs: (op, key) => (op === "put" ? (delays[key.slice(-16, -6)] ?? 0) : 0),
    });
    const wal = new ObjectEpochWalStore(fi, WS);
    const gate = new OutputGate();
    const writer = new PipelinedEpochWalWriter(wal, 1, { gate });
    const released: number[] = [];
    const durable: number[] = [];
    const outputs = [1, 2, 3].map((n) =>
      writer.submit(mkBatch(`b${n}`, n), (b) => {
        released.push(b.batchNum);
        return b.batchNum;
      }, () => durable.push(n)),
    );
    expect(writer.nextBatchNum).toBe(4);
    expect(writer.inFlight).toBe(3); // all three PUTs are in flight at once

    await tick(25);
    // Batches 2 and 3 are in the store, but nothing may be acknowledged before batch 1.
    expect(Object.keys(await listing(fi, dir(1)))).toEqual(["0000000002.sbwal", "0000000003.sbwal"]);
    expect(released).toEqual([]);
    expect(gate.pending).toBe(3);

    expect(await Promise.all(outputs)).toEqual([1, 2, 3]);
    expect(released).toEqual([1, 2, 3]);
    expect(durable).toEqual([1, 2, 3]);
    await writer.idle();
    expect(writer.fenced).toBe(false);
  });

  test("maxInFlight bounds the pipeline without changing the release order", async () => {
    let inFlight = 0;
    let peak = 0;
    const inner = new MemoryObjectStore();
    const store: ObjectStoreLike = {
      get: (k, o) => inner.get(k, o),
      list: (o) => inner.list(o),
      delete: (k) => inner.delete(k),
      async put(k, b, o) {
        peak = Math.max(peak, ++inFlight);
        await tick(2);
        inFlight--;
        return inner.put(k, b, o);
      },
    };
    const writer = new PipelinedEpochWalWriter(new ObjectEpochWalStore(store, WS), 1, { maxInFlight: 2 });
    const released: number[] = [];
    await Promise.all(Array.from({ length: 7 }, (_, i) => writer.submit(mkBatch(`b${i}`, i + 1), (b) => released.push(b.batchNum))));
    expect(peak).toBe(2);
    expect(released).toEqual([1, 2, 3, 4, 5, 6, 7]);
  });

  test("a paused zombie owner is fenced at the first gap, even with a pipelined orphan past it", async () => {
    const store = new PausableStore(new MemoryObjectStore());
    const oldWal = new ObjectEpochWalStore(store, WS);
    const fencedAt: number[] = [];
    const old = new PipelinedEpochWalWriter(oldWal, 1, { onFenced: (n) => fencedAt.push(n) });
    const acked: number[] = [];
    const ack = (b: WalBatch) => void acked.push(b.batchNum);

    await old.submit(mkBatch("o1", 1), ack);
    await old.submit(mkBatch("o2", 2), ack);
    // The owner stalls on batch 3 (GC pause, slow link) while batch 4 goes straight through.
    const resume = store.pausePuts(/0000000003\.sbwal$/);
    const out3 = old.submit(mkBatch("o3", 3), ack);
    const out4 = old.submit(mkBatch("o4", 4), ack);
    const settled = Promise.allSettled([out3, out4]);
    await tick(5);
    expect(Object.keys(await listing(store, dir(1)))).toEqual(["0000000001.sbwal", "0000000002.sbwal", "0000000004.sbwal"]);
    expect(acked).toEqual([1, 2]); // 4 landed but is held behind 3

    // A new owner takes over with epoch 2 and seals epoch 1 at its first gap.
    const next = new ObjectEpochWalStore(store, WS);
    const recovered = await next.recover(2, 1, 0);
    expect(recovered.map((b) => b.batchId)).toEqual(["o1", "o2"]);
    expect(await listing(store, dir(1))).toMatchObject({ "0000000003.sbwal": 0 });

    // The zombie wakes up: its write to slot 3 fails the precondition.
    resume();
    const [r3, r4] = await settled;
    expect(r3).toMatchObject({ status: "rejected" });
    expect((r3 as PromiseRejectedResult).reason).toBeInstanceOf(WalFencedError);
    expect((r4 as PromiseRejectedResult).reason).toBeInstanceOf(OutputGateBrokenError);
    expect(acked).toEqual([1, 2]); // neither 3 nor the orphan 4 was ever acknowledged
    expect(old.fenced).toBe(true);
    expect(fencedAt).toEqual([3]);
    expect(oldWal.isFenced(1)).toBe(true);

    // It stops: nothing more is uploaded or acknowledged.
    const putsBefore = store.puts.length;
    await expect(old.submit(mkBatch("o5", 5), ack)).rejects.toBeInstanceOf(WalFencedError);
    expect(await oldWal.append(1, 6, mkBatch("o6", 6))).toBe("fenced");
    expect(store.puts.length).toBe(putsBefore);

    // The new owner continues from seq 3; a later recovery still ignores the orphan.
    expect(await next.append(2, 1, mkBatch("n1", 3))).toBe("ok");
    const third = await new ObjectEpochWalStore(store, WS).recover(3, 1, 0);
    expect(third.map((b) => b.batchId)).toEqual(["o1", "o2", "n1"]);
    expect(seqsOf(third)).toEqual([1, 2, 3]);
  });

  test("a seal that loses its slot to the old owner lists again and seals the next gap", async () => {
    const store = new PausableStore(new MemoryObjectStore());
    const oldWal = new ObjectEpochWalStore(store, WS);
    await oldWal.append(1, 1, mkBatch("o1", 1));
    await oldWal.append(1, 2, mkBatch("o2", 2));
    // Between the new owner's list and its seal, the old owner fills slots 3 and 4.
    store.afterNextList(/wal\/e0000000001\//, async () => {
      expect(await oldWal.append(1, 3, mkBatch("o3", 3))).toBe("ok");
    });
    store.afterNextList(/wal\/e0000000001\//, async () => {
      expect(await oldWal.append(1, 4, mkBatch("o4", 4))).toBe("ok");
    });
    const recovered = await new ObjectEpochWalStore(store, WS).recover(2, 1, 0);
    // Both batches were acknowledged by the old owner, so both must be recovered.
    expect(recovered.map((b) => b.batchId)).toEqual(["o1", "o2", "o3", "o4"]);
    expect(await listing(store, dir(1))).toMatchObject({ "0000000005.sbwal": 0 });
    expect(await oldWal.append(1, 5, mkBatch("o5", 5))).toBe("fenced");
  });

  test("a seal written from a stale listing into a slot the old owner used and trimmed does not count", async () => {
    const inner = new MemoryObjectStore();
    const store = new PausableStore(inner);
    const oldWal = new ObjectEpochWalStore(inner, WS);
    // Pipelined: batch 2 is in the store, batch 1 is still in flight.
    await oldWal.append(1, 2, mkBatch("o2", 2));
    // The new owner lists now and decides to seal slot 1. Before its seal
    // lands, the old owner finishes batch 1, consolidates 1..2, trims them
    // (which empties slot 1 again) and commits batch 3.
    store.afterNextList(/wal\/e0000000001\//, async () => {
      expect(await oldWal.append(1, 1, mkBatch("o1", 1))).toBe("ok");
      await oldWal.trim(2);
      expect(await oldWal.append(1, 3, mkBatch("o3", 3))).toBe("ok");
    });
    const recovered = await new ObjectEpochWalStore(store, WS).recover(2, 1, 0);
    // The stray seal in slot 1 fenced nobody, so recovery must go on to the real first gap.
    expect(await listing(inner, dir(1))).toEqual({
      "0000000001.sbwal": 0,
      "0000000002.floor": expect.any(Number),
      "0000000003.sbwal": expect.any(Number),
      "0000000004.sbwal": 0,
    });
    expect(recovered.map((b) => b.batchId)).toEqual(["o3"]);
    expect(await oldWal.append(1, 4, mkBatch("o4", 4))).toBe("fenced");
    // The sweeper does not mistake the stray seal for the real one.
    const swept = await sweepEpochWalOrphans(inner, WS, 1, 0);
    expect(swept.deleted).toEqual([]);
    expect(seqsOf(await new ObjectEpochWalStore(inner, WS).recover(3, 1, 2))).toEqual([3]);
  });

  test("crash mid-takeover: epoch 3 seals and recovers epochs 1 and 2 while the manifest is still at epoch 1", async () => {
    const store = new MemoryObjectStore();
    const o1 = new ObjectEpochWalStore(store, WS);
    await o1.append(1, 1, mkBatch("e1-1", 1, 2));
    await o1.append(1, 2, mkBatch("e1-2", 3, 4));

    // Owner 2 takes over, recovers, commits two more batches, and dies before it bumps manifest.epoch.
    const o2 = new ObjectEpochWalStore(store, WS);
    expect(seqsOf(await o2.recover(2, 1, 0))).toEqual([1, 2, 3, 4]);
    await o2.append(2, 1, mkBatch("e2-1", 5, 5));
    await o2.append(2, 2, mkBatch("e2-2", 6, 7));

    const o3 = new ObjectEpochWalStore(store, WS);
    const recovered = await o3.recover(3, 1, 0);
    expect(recovered.map((b) => [b.batchId, b.epoch])).toEqual([["e1-1", 1], ["e1-2", 1], ["e2-1", 2], ["e2-2", 2]]);
    expect(seqsOf(recovered)).toEqual([1, 2, 3, 4, 5, 6, 7]);
    // Both prior epochs are sealed, so both zombies are fenced.
    expect(await listing(store, dir(1))).toMatchObject({ "0000000003.sbwal": 0 });
    expect(await listing(store, dir(2))).toMatchObject({ "0000000003.sbwal": 0 });
    expect(await o1.append(1, 3, mkBatch("z1", 5))).toBe("fenced");
    expect(await o2.append(2, 3, mkBatch("z2", 8))).toBe("fenced");
    expect(Object.keys(await listing(store, dir(3)))).toEqual([]);

    // Only what the manifest does not cover.
    expect(seqsOf(await new ObjectEpochWalStore(store, WS).recover(4, 1, 4))).toEqual([5, 6, 7]);
  });

  test("manifestEpoch 0 (no manifest yet): every epoch from 1 is sealed, including ones that never wrote", async () => {
    const store = new MemoryObjectStore();
    await new ObjectEpochWalStore(store, WS).append(1, 1, mkBatch("e1", 1));
    // Epoch 2 was claimed and lost without a single write; epoch 3 wrote one batch.
    await new ObjectEpochWalStore(store, WS).append(3, 1, mkBatch("e3", 2));
    const recovered = await new ObjectEpochWalStore(store, WS).recover(4, 0, 0);
    expect(recovered.map((b) => b.batchId)).toEqual(["e1", "e3"]);
    expect(await listing(store, `${WS}/wal/`)).toEqual({
      "e0000000001/0000000001.sbwal": expect.any(Number),
      "e0000000001/0000000002.sbwal": 0,
      "e0000000002/0000000001.sbwal": 0,
      "e0000000003/0000000001.sbwal": expect.any(Number),
      "e0000000003/0000000002.sbwal": 0,
    });
    // A late first write of the silent epoch 2 owner is fenced too.
    expect(await new ObjectEpochWalStore(store, WS).append(2, 1, mkBatch("late", 2))).toBe("fenced");
  });

  describe("ambiguous PUT (timeout or dropped response)", () => {
    test("the batch landed: reading the key back finds our batchId, so the append is ok and not duplicated", async () => {
      const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
      const wal = new ObjectEpochWalStore(fi, WS, fast);
      fi.inject({ op: "put", kind: "dropped-after-write", key: epochWalKey(WS, 1, 1) });
      expect(await wal.append(1, 1, mkBatch("mine", 1))).toBe("ok");
      expect(fi.counters.put).toBe(1);
      expect(fi.counters.get).toBe(1); // the read-back
      expect((await wal.recover(1, 1, 0)).map((b) => b.batchId)).toEqual(["mine"]);
    });

    test("a seal landed instead: the read-back finds a 0-byte object, so the owner is fenced", async () => {
      const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
      const wal = new ObjectEpochWalStore(fi, WS, fast);
      expect(await wal.append(1, 1, mkBatch("o1", 1))).toBe("ok");
      // A new owner seals slot 2 while the old owner's write to it is in the air.
      await new ObjectEpochWalStore(fi.inner, WS).recover(2, 1, 0);
      fi.inject({ op: "put", kind: "dropped-after-write", key: epochWalKey(WS, 1, 2) });
      expect(await wal.append(1, 2, mkBatch("o2", 2))).toBe("fenced");
      expect(wal.isFenced(1)).toBe(true);
      expect(await listing(fi, dir(1))).toMatchObject({ "0000000002.sbwal": 0 });
    });

    test("another owner's batch landed in the slot: fenced", async () => {
      const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
      await new ObjectEpochWalStore(fi.inner, WS).append(1, 1, mkBatch("theirs", 1));
      fi.inject({ op: "put", kind: "dropped-after-write", key: epochWalKey(WS, 1, 1) });
      expect(await new ObjectEpochWalStore(fi, WS, fast).append(1, 1, mkBatch("mine", 1))).toBe("fenced");
    });

    test("nothing landed (timeout, 429, 409): the write is retried until it is in", async () => {
      const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
      const wal = new ObjectEpochWalStore(fi, WS, fast);
      fi.inject({ op: "put", kind: "timeout" });
      fi.inject({ op: "put", kind: "throttle-429" });
      fi.inject({ op: "put", kind: "conflict-409" });
      expect(await wal.append(1, 1, mkBatch("mine", 1))).toBe("ok");
      expect(fi.counters.put).toBe(4);
      expect((await wal.recover(1, 1, 0)).map((b) => b.batchId)).toEqual(["mine"]);
    });

    test("recovery survives failed lists, reads and seal writes", async () => {
      const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
      const o1 = new ObjectEpochWalStore(fi.inner, WS);
      await o1.append(1, 1, mkBatch("a", 1));
      await o1.append(1, 2, mkBatch("b", 2));
      fi.inject({ op: "list", kind: "throttle-429" });
      fi.inject({ op: "put", kind: "dropped-after-write" }); // the seal lands, the response is lost
      fi.inject({ op: "get", kind: "timeout" });
      const recovered = await new ObjectEpochWalStore(fi, WS, fast).recover(2, 1, 0);
      expect(recovered.map((b) => b.batchId)).toEqual(["a", "b"]);
      // Exactly one seal, at the first gap.
      expect(Object.entries(await listing(fi, dir(1))).filter(([, size]) => size === 0)).toEqual([["0000000003.sbwal", 0]]);
    });
  });

  describe("trim", () => {
    test("deletes consolidated data files and never a 0-byte seal", async () => {
      const store = new MemoryObjectStore();
      const o1 = new ObjectEpochWalStore(store, WS);
      await o1.append(1, 1, mkBatch("a", 1, 2));
      await o1.append(1, 2, mkBatch("b", 3, 4));
      const o2 = new ObjectEpochWalStore(store, WS);
      await o2.recover(2, 1, 0);
      await o2.append(2, 1, mkBatch("c", 5, 6));
      await o2.append(2, 2, mkBatch("d", 7, 8));

      // Consolidation covered seq 1..6.
      await o2.trim(6);
      expect(await listing(store, `${WS}/wal/`)).toEqual({
        "e0000000001/0000000002.floor": expect.any(Number),
        "e0000000001/0000000003.sbwal": 0, // the seal of epoch 1 stays
        "e0000000002/0000000001.floor": expect.any(Number),
        "e0000000002/0000000002.sbwal": expect.any(Number),
      });
      expect((await o2.readFrom(0)).map((b) => b.batchId)).toEqual(["d"]);

      // Nothing new to trim: no writes, no deletes.
      const before = await listing(store, `${WS}/wal/`);
      await o2.trim(6);
      expect(await listing(store, `${WS}/wal/`)).toEqual(before);

      await o2.trim(8);
      expect(await listing(store, `${WS}/wal/`)).toEqual({
        "e0000000001/0000000002.floor": expect.any(Number),
        "e0000000001/0000000003.sbwal": 0,
        "e0000000002/0000000002.floor": expect.any(Number),
      });
      // The zombie of epoch 1 is still fenced after its data files are gone.
      expect(await o1.append(1, 3, mkBatch("z", 9))).toBe("fenced");
    });

    test("a takeover after a trim recovers the untrimmed tail and still fences the old owner", async () => {
      const store = new MemoryObjectStore();
      const o1 = new ObjectEpochWalStore(store, WS);
      for (let n = 1; n <= 5; n++) await o1.append(1, n, mkBatch(`b${n}`, n));
      await o1.trim(3); // consolidated through seq 3, then the owner dies
      expect(Object.keys(await listing(store, dir(1)))).toEqual(["0000000003.floor", "0000000004.sbwal", "0000000005.sbwal"]);

      // The manifest says flushedSeq 3; a stale reader may still pass 0.
      for (const flushedSeq of [3, 0]) {
        const s = new MemoryObjectStore();
        for (const [k, _] of Object.entries(await listing(store, ""))) {
          const obj = await store.get(k);
          await s.put(k, await (obj as { arrayBuffer(): Promise<ArrayBuffer> }).arrayBuffer());
        }
        const recovered = await new ObjectEpochWalStore(s, WS).recover(2, 1, flushedSeq);
        expect(recovered.map((b) => b.batchId)).toEqual(["b4", "b5"]);
        expect(await listing(s, dir(1))).toMatchObject({ "0000000006.sbwal": 0 });
        expect(await new ObjectEpochWalStore(s, WS).append(1, 6, mkBatch("z", 6))).toBe("fenced");
      }
    });

    test("with pipelining, only the contiguous successful prefix is trimmed", async () => {
      const store = new PausableStore(new MemoryObjectStore());
      const wal = new ObjectEpochWalStore(store, WS);
      await wal.append(1, 1, mkBatch("b1", 1));
      const resume = store.pausePuts(/0000000002\.sbwal$/);
      const slow = wal.append(1, 2, mkBatch("b2", 2));
      await wal.append(1, 3, mkBatch("b3", 3));
      await wal.trim(3);
      // Batch 3 is past the in-flight batch 2: not trimmed, and the floor stays at 1.
      expect(Object.keys(await listing(store, dir(1)))).toEqual(["0000000001.floor", "0000000003.sbwal"]);
      resume();
      expect(await slow).toBe("ok");
      await wal.trim(3);
      expect(Object.keys(await listing(store, dir(1)))).toEqual(["0000000003.floor"]);
    });

    test("an instance that never recovered learns the layout from the store", async () => {
      const store = new MemoryObjectStore();
      const o1 = new ObjectEpochWalStore(store, WS);
      await o1.append(1, 1, mkBatch("a", 1, 3));
      await o1.append(1, 2, mkBatch("b", 4, 6));
      await new ObjectEpochWalStore(store, WS).recover(2, 1, 0);
      await new ObjectEpochWalStore(store, WS).trim(3);
      expect(await listing(store, dir(1))).toEqual({
        "0000000001.floor": expect.any(Number),
        "0000000002.sbwal": expect.any(Number),
        "0000000003.sbwal": 0,
      });
    });

    test("recovery reads newest first and stops at the first covered batch", async () => {
      const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
      const o1 = new ObjectEpochWalStore(fi.inner, WS);
      for (let n = 1; n <= 40; n++) await o1.append(1, n, mkBatch(`b${n}`, n));
      const o2 = new ObjectEpochWalStore(fi, WS, { readConcurrency: 4 });
      const recovered = await o2.recover(2, 1, 37);
      expect(seqsOf(recovered)).toEqual([38, 39, 40]);
      expect(fi.counters.get).toBe(4); // one chunk of four, not forty reads
      // The unread, covered batches are still trimmed.
      await o2.trim(40);
      expect(await listing(fi, dir(1))).toEqual({ "0000000040.floor": expect.any(Number), "0000000041.sbwal": 0 });
    });
  });

  describe("sweepEpochWalOrphans", () => {
    async function scenario() {
      const store = new PausableStore(new MemoryObjectStore());
      const o1 = new ObjectEpochWalStore(store, WS, { now: () => 1_000 });
      await o1.append(1, 1, mkBatch("a", 1));
      await o1.append(1, 2, mkBatch("b", 2));
      await o1.append(1, 4, mkBatch("orphan1", 4)); // pipelined past the gap at 3
      const o2 = new ObjectEpochWalStore(store, WS, { now: () => 5_000 });
      await o2.recover(2, 1, 0);
      await o2.append(2, 1, mkBatch("c", 3));
      await o2.append(2, 3, mkBatch("orphan2", 5)); // gap at 2
      const o3 = new ObjectEpochWalStore(store, WS, { now: () => 9_000 });
      await o3.recover(3, 1, 0);
      await o3.append(3, 1, mkBatch("d", 4));
      await store.put(`${WS}/packs/00000000000000000003-00000000000000000001.sbpack`, "pack");
      await store.put(`${WS}/segments/s1.sbseg`, "seg");
      await store.put(`${WS}/wal/notes.txt`, "unrelated");
      return store;
    }

    test("removes consolidated epochs and orphans past seals, keeps every seal, and never touches packs/", async () => {
      const store = await scenario();
      // The manifest is at epoch 3: epochs 1 and 2 are fully consolidated.
      const res = await sweepEpochWalOrphans(store, WS, 3, 0);
      expect(res.keptSeals).toBe(2);
      expect(res.deleted.slice().sort()).toEqual([
        epochWalKey(WS, 1, 1),
        epochWalKey(WS, 1, 2),
        epochWalKey(WS, 1, 4),
        epochWalKey(WS, 2, 1),
        epochWalKey(WS, 2, 3),
      ]);
      expect(await listing(store, `${WS}/`)).toEqual({
        "packs/00000000000000000003-00000000000000000001.sbpack": 4,
        "segments/s1.sbseg": 3,
        "wal/e0000000001/0000000003.sbwal": 0,
        "wal/e0000000002/0000000002.sbwal": 0,
        "wal/e0000000003/0000000001.sbwal": expect.any(Number),
        "wal/notes.txt": 9,
      });
      // Seals still fence the zombies of the swept epochs.
      expect(await new ObjectEpochWalStore(store, WS).append(1, 3, mkBatch("z", 9))).toBe("fenced");
      expect(await new ObjectEpochWalStore(store, WS).append(2, 2, mkBatch("z", 9))).toBe("fenced");
    });

    test("in live epochs only files past the seal go; unsealed data is left alone", async () => {
      const store = await scenario();
      // The manifest is still at epoch 1: nothing is consolidated yet.
      const res = await sweepEpochWalOrphans(store, WS, 1, 0);
      expect(res.deleted.slice().sort()).toEqual([epochWalKey(WS, 1, 4), epochWalKey(WS, 2, 3)]);
      expect(seqsOf(await new ObjectEpochWalStore(store, WS).recover(4, 1, 0))).toEqual([1, 2, 3, 4]);
    });

    test("graceMs spares files younger than the margin", async () => {
      const store = await scenario();
      // Epoch 1 files were written at t=1,000, epoch 2 files at t=5,000.
      const res = await sweepEpochWalOrphans(store, WS, 3, 3_000, { now: () => 6_000 });
      expect(res.deleted.slice().sort()).toEqual([epochWalKey(WS, 1, 1), epochWalKey(WS, 1, 2), epochWalKey(WS, 1, 4)]);
      expect(res.skippedYoung).toBe(2);
      expect(res.keptSeals).toBe(2);
    });

    test("dryRun names the same files and deletes none", async () => {
      const store = await scenario();
      const before = await listing(store, `${WS}/`);
      const dry = await sweepEpochWalOrphans(store, WS, 3, 3_000, { now: () => 6_000, dryRun: true });
      expect(dry).toEqual({
        deleted: [],
        wouldDelete: [epochWalKey(WS, 1, 1), epochWalKey(WS, 1, 2), epochWalKey(WS, 1, 4)],
        keptSeals: 2,
        skippedYoung: 2,
        seals: { deleted: [], wouldDelete: [] },
      });
      expect(await listing(store, `${WS}/`)).toEqual(before);
      const real = await sweepEpochWalOrphans(store, WS, 3, 3_000, { now: () => 6_000 });
      expect(real.deleted).toEqual(dry.wouldDelete);
      expect(real.wouldDelete).toEqual([]);
    });

    test("seals go only when asked for: below the manifest epoch, past their own age, and after a dry run first", async () => {
      const store = await scenario();
      // The manifest is at epoch 2: epoch 1 is consolidated, epoch 2 (sealed by epoch 3's owner) is still read.
      const seal1 = epochWalKey(WS, 1, 3);
      const seal2 = epochWalKey(WS, 2, 2);
      const sealedAt = Date.now();
      const week = 7 * 24 * 3_600_000;
      const sweep = (now: number, seals: { minAgeMs: number; dryRun?: boolean }, files = true) =>
        sweepEpochWalOrphans(store, WS, 2, 0, { now: () => now, seals, files });

      // Too young for a week's margin: kept, and not reported.
      const young = await sweep(sealedAt + week - 60_000, { minAgeMs: week });
      expect(young.seals).toEqual({ deleted: [], wouldDelete: [] });
      expect(young.keptSeals).toBe(2);
      expect(young.deleted.slice().sort()).toEqual([epochWalKey(WS, 1, 1), epochWalKey(WS, 1, 2), epochWalKey(WS, 1, 4), epochWalKey(WS, 2, 3)]);

      // Old enough: a dry run names the seal of the consolidated epoch only, and it still fences.
      const dry = await sweep(sealedAt + week + 60_000, { minAgeMs: week, dryRun: true });
      expect(dry.seals).toEqual({ deleted: [], wouldDelete: [seal1] });
      expect(dry.keptSeals).toBe(2);
      expect(await new ObjectEpochWalStore(store, WS).append(1, 3, mkBatch("z", 9))).toBe("fenced");

      // `files: false` sweeps seals only.
      await store.put(epochWalKey(WS, 1, 7), "debris past the seal");
      const real = await sweep(sealedAt + week + 60_000, { minAgeMs: week }, false);
      expect(real).toEqual({ deleted: [], wouldDelete: [], keptSeals: 1, skippedYoung: 0, seals: { deleted: [seal1], wouldDelete: [] } });
      expect(await store.get(seal1)).toBeNull();
      expect(await store.get(epochWalKey(WS, 1, 7))).not.toBeNull();
      // The seal of an epoch recovery still reads is never a candidate, whatever its age.
      expect((await sweep(sealedAt + 10 * week, { minAgeMs: 0 })).seals.deleted).toEqual([]);
      expect(await store.get(seal2)).not.toBeNull();
      expect(seqsOf(await new ObjectEpochWalStore(store, WS).recover(4, 2, 0))).toEqual([3, 4]);
    });

    test("a seal whose age the store does not report is kept unless the age asked for is 0", async () => {
      const inner = await scenario();
      const noAges: ObjectStoreLike = {
        get: (key, opts) => inner.get(key, opts),
        put: (key, body, opts) => inner.put(key, body, opts),
        delete: (keys) => inner.delete(keys),
        list: async (opts) => {
          const page = await inner.list(opts);
          return { ...page, objects: page.objects.map(({ key, size }) => ({ key, size })) };
        },
      };
      const unknown = await sweepEpochWalOrphans(noAges, WS, 3, 0, { now: () => Date.now() + 1e12, seals: { minAgeMs: 1 } });
      expect(unknown.seals.deleted).toEqual([]);
      expect(unknown.keptSeals).toBe(2);
      const zero = await sweepEpochWalOrphans(noAges, WS, 3, 0, { seals: { minAgeMs: 0 } });
      expect(zero.seals.deleted).toEqual([epochWalKey(WS, 1, 3), epochWalKey(WS, 2, 2)]);
    });
  });
});

// -----------------------------------------------------------------------------
// Randomized multi-node fault simulation
// -----------------------------------------------------------------------------

/**
 * Several owners fight over one workspace with no coordination beyond what
 * the RFC prescribes: an epoch from a CAS, the epoch WAL, and a manifest
 * swapped with a version check. Takeovers start while the previous owner is
 * still writing (a false-positive failure detector), owners pipeline their
 * uploads, consolidate and trim at random, and the store injects delays,
 * timeouts, dropped responses and throttling.
 *
 * Invariants: no sequence number is acknowledged twice (no split brain), the
 * consolidated log is contiguous, and every acknowledged event is in the
 * final log (no lost ack).
 */
async function simulate(seed: number) {
  const rnd = prng(seed);
  const int = (n: number) => Math.floor(rnd() * n);
  const shared = new MemoryObjectStore();

  // Stand-ins for own.json (epoch CAS) and manifest.json (If-Match swap) plus packs.
  let ownEpoch = 0;
  const manifest = { version: 0, epoch: 0, flushedSeq: 0 };
  const consolidated: Array<{ seq: number; payload: string }> = [];
  const acked = new Map<number, string>();
  const problems: string[] = [];

  const payloadOf = (b: WalBatch) => b.events.map((e) => ({ seq: e.seq, payload: e.clientEventId! }));

  async function owner(id: number, batches: number, crashAfter: number) {
    const fi = new FaultInjectingObjectStore(shared, {
      delayMs: () => (rnd() < 0.5 ? 0 : int(3)),
      sleep: (ms) => (ms <= 0 ? Promise.resolve() : new Promise<void>((r) => setTimeout(r, ms))),
    });
    const kinds = ["timeout", "dropped-after-write", "throttle-429", "conflict-409"] as const;
    for (let i = 0; i < 6; i++) fi.inject({ op: "put", kind: kinds[int(kinds.length)]!, skip: int(40) });
    for (let i = 0; i < 3; i++) fi.inject({ op: "get", kind: "timeout", skip: int(30) });
    fi.inject({ op: "list", kind: "throttle-429", skip: int(6) });

    const epoch = ++ownEpoch; // the own.json CAS: exactly one owner per epoch
    const wal = new ObjectEpochWalStore(fi, WS, { retryBaseDelayMs: 1, retryAttempts: 12 });
    const seen = { ...manifest };
    const recovered = await wal.recover(epoch, seen.epoch, seen.flushedSeq);

    // Step 3: fence the manifest, consolidating what was recovered in the same swap.
    if (manifest.epoch > epoch) return;
    const fresh = recovered.flatMap(payloadOf).filter((e) => e.seq > manifest.flushedSeq);
    if (fresh.length > 0 && fresh[0]!.seq !== manifest.flushedSeq + 1) {
      problems.push(`owner ${id}: recovered ${fresh[0]!.seq} but the manifest is at ${manifest.flushedSeq}`);
    }
    consolidated.push(...fresh);
    manifest.flushedSeq = Math.max(manifest.flushedSeq, fresh.at(-1)?.seq ?? 0);
    manifest.epoch = epoch;
    manifest.version++;
    let head = manifest.flushedSeq;
    let durable = head;
    const hot: Array<{ seq: number; payload: string }> = [];

    const writer = new PipelinedEpochWalWriter(wal, epoch, { maxInFlight: 1 + int(4) });
    const outputs: Promise<unknown>[] = [];
    for (let n = 0; n < batches && !writer.stopped; n++) {
      if (n === crashAfter) break; // crash: in-flight uploads still land, nothing more is acknowledged
      const first = head + 1;
      const last = head + 1 + int(3);
      head = last;
      const batch = mkBatch(`o${id}-${first}`, first, last, `o${id}`);
      outputs.push(
        writer
          .submit(batch, (b) => {
            for (const e of payloadOf(b)) {
              if (acked.has(e.seq)) problems.push(`seq ${e.seq} acknowledged twice: ${acked.get(e.seq)} and ${e.payload}`);
              acked.set(e.seq, e.payload);
              hot.push(e);
            }
            durable = b.lastSeq;
          })
          .catch(() => {}),
      );
      if (rnd() < 0.6) await tick(int(3));
      // Consolidate what is durable so far, then trim.
      if (rnd() < 0.2 && durable > manifest.flushedSeq) {
        if (manifest.epoch !== epoch) break; // the manifest swap fails If-Match: step down
        const upTo = durable;
        consolidated.push(...hot.filter((e) => e.seq > manifest.flushedSeq && e.seq <= upTo));
        manifest.flushedSeq = upTo;
        manifest.version++;
        await wal.trim(upTo).catch(() => {}); // a failed trim only leaves files behind
      }
    }
    await Promise.all(outputs);
  }

  // Each owner starts while earlier ones may still be running.
  const running: Promise<void>[] = [];
  const owners = 4 + int(4);
  for (let id = 1; id <= owners; id++) {
    running.push(owner(id, 6 + int(20), rnd() < 0.4 ? int(12) : -1));
    await tick(int(12));
  }
  await Promise.all(running);

  // A last, undisturbed owner recovers what is left.
  const finalEpoch = ++ownEpoch;
  const tail = await new ObjectEpochWalStore(shared, WS).recover(finalEpoch, manifest.epoch, manifest.flushedSeq);
  const log = consolidated.concat(tail.flatMap(payloadOf).filter((e) => e.seq > manifest.flushedSeq));

  for (let i = 0; i < log.length; i++) {
    if (log[i]!.seq !== i + 1) {
      problems.push(`log position ${i} holds seq ${log[i]!.seq}`);
      break;
    }
  }
  for (const [seq, payload] of acked) {
    if (log[seq - 1]?.payload !== payload) problems.push(`lost ack: seq ${seq} ${payload}, log has ${log[seq - 1]?.payload}`);
  }
  return { problems, acked: acked.size, logLength: log.length, owners };
}

describe("randomized multi-node fault simulation (ObjectEpochWalStore)", () => {
  test(
    "zero lost acknowledgements and zero split-brain across racing owners",
    async () => {
      let totalAcked = 0;
      const seeds = Number(process.env.SB_SIM_SEEDS ?? 40);
      for (let seed = 1; seed <= seeds; seed++) {
        const res = await simulate(seed);
        expect({ seed, problems: res.problems }).toEqual({ seed, problems: [] });
        totalAcked += res.acked;
      }
      // The runs must actually commit work, or the invariants prove nothing.
      expect(totalAcked).toBeGreaterThan(400);
    },
    120_000,
  );
});
