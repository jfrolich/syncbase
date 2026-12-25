import { describe, expect, test } from "bun:test";
import { WalFencedError } from "../src/epoch-wal.ts";
import {
  FOLLOWER_PATH_PREFIX,
  FileFollowerStorage,
  type FollowerFileSystem,
  FollowerReplica,
  FollowerTailUnavailableError,
  FollowerWalStore,
  type FollowerWalStoreOptions,
  HttpFollowerTransport,
  InMemoryFollowerTransport,
  MemoryFollowerStorage,
  type NodeWalFrame,
  NodeWalBundler,
  recoveredTailKey,
  sealNodeBundleLog,
  sweepDeadNodeBundles,
} from "../src/follower-wal.ts";
import { OutputGate, type WalBatch, nodeBundleKeyPrefix, nodeLeaseKey, walBundleKey } from "../src/host-adapters.ts";
import { ObjectManifestStore } from "../src/manifest-v2.ts";
import { emptyManifestIndex } from "../src/search-index.ts";
import { FaultInjectingObjectStore, MemoryObjectStore, type ObjectStoreLike } from "../src/object-store.ts";
import { PausableStore, ev, listing, mkBatch, seqsOf, tick } from "./wal-test-helpers.ts";

const WS1 = "workspaces/ws1";
const urlOf = (nodeId: string) => `http://${nodeId}:8787`;

/** A cluster of nodes that all follow each other, over one object store and an in-process transport. */
function cluster(store: ObjectStoreLike = new MemoryObjectStore(), nodeIds = ["a", "b", "c"]) {
  const transport = new InMemoryFollowerTransport();
  for (const nodeId of nodeIds) {
    void store.put(nodeLeaseKey(nodeId), JSON.stringify({ nodeId, ownerUrl: urlOf(nodeId), expiresAt: 0 }));
  }
  const dead = new Set<string>();
  const nodes = new Map(
    nodeIds.map((nodeId) => {
      const storage = new MemoryFollowerStorage();
      const replica = new FollowerReplica({ storage });
      transport.register(urlOf(nodeId), replica);
      const followerUrls = nodeIds.filter((id) => id !== nodeId).map(urlOf);
      const fenced: string[] = [];
      const bundler = new NodeWalBundler({
        store,
        nodeId,
        flushIntervalMs: null, // tests flush by hand
        transport,
        followerUrls,
        retryBaseDelayMs: 1,
        onFenced: () => fenced.push(nodeId),
      });
      const wal = (workspaceKey: string, extra: Partial<FollowerWalStoreOptions> = {}) =>
        new FollowerWalStore({
          store,
          bundler,
          workspaceKey,
          transport,
          followerUrls,
          // Every node follows every other one, the recovering node included.
          followersOf: (deadId) => nodeIds.filter((id) => id !== deadId).map(urlOf),
          isNodeDead: (id) => dead.has(id),
          retryBaseDelayMs: 1,
          ...extra,
        });
      return [nodeId, { nodeId, storage, replica, bundler, wal, followerUrls, fenced }] as const;
    }),
  );
  return { store, transport, dead, node: (id: string) => nodes.get(id)! };
}

const bundlesOf = (store: ObjectStoreLike, nodeId: string) => listing(store, nodeBundleKeyPrefix(nodeId));

describe("FollowerWalStore: durability through follower fsync", () => {
  test("append resolves, and the output gate releases, before the slow bucket PUT finishes", async () => {
    const store = new PausableStore(new MemoryObjectStore());
    const c = cluster(store);
    const a = c.node("a");
    const wal = a.wal(WS1);
    expect(await wal.recover(1, 0, 0)).toEqual([]);

    // The object store accepts no bundle until we say so.
    const letBucketFinish = store.pausePuts(/^nodes\/a\/bundles\//);
    const gate = new OutputGate();
    const released: string[] = [];
    const out = gate.gate(
      wal.append(1, 1, mkBatch("b1", 1, 2)).then((r) => {
        if (r !== "ok") throw new WalFencedError();
      }),
      () => released.push("ack b1"),
    );
    const upload = a.bundler.flush(); // the bundler starts its PUT, which hangs
    await out;

    expect(released).toEqual(["ack b1"]);
    // Durable on both followers, nothing in the bucket yet.
    expect(c.node("b").storage.frameCount("a")).toBe(1);
    expect(c.node("c").storage.frameCount("a")).toBe(1);
    expect(await bundlesOf(store, "a")).toEqual({});
    expect(a.bundler.pendingBundles).toBe(1);

    letBucketFinish();
    await upload;
    expect(Object.keys(await bundlesOf(store, "a"))).toEqual(["0000000001.sbwal"]);
    // The followers were told and dropped the frame.
    expect(c.node("b").storage.frameCount("a")).toBe(0);
    expect(c.node("c").storage.frameCount("a")).toBe(0);
    expect(c.transport.calls.ack).toBe(2);
  });

  test("resolves after the first follower fsync when quorum is 1, without waiting for a slow follower", async () => {
    const c = cluster();
    const a = c.node("a");
    c.node("c").storage.fsyncDelayMs = 60;
    const wal = a.wal(WS1);
    const started = performance.now();
    expect(await wal.append(1, 1, mkBatch("b1", 1))).toBe("ok");
    expect(performance.now() - started).toBeLessThan(40);
    expect(c.node("b").storage.frameCount("a")).toBe(1);
    expect(c.node("c").storage.frameCount("a")).toBe(0); // still fsyncing

    // With quorum 2 the same append waits for both.
    const strict = a.wal("workspaces/ws2", { quorum: 2 });
    const t2 = performance.now();
    expect(await strict.append(1, 1, mkBatch("b2", 1))).toBe("ok");
    expect(performance.now() - t2).toBeGreaterThanOrEqual(55);
    expect(c.node("c").storage.frameCount("a")).toBe(2);
  });

  test("an append settles when the list of followers changes while they answer", async () => {
    for (const change of [(urls: string[]) => urls.splice(0), (urls: string[]) => urls.push(urlOf("d"))]) {
      const c = cluster(undefined, ["a", "b"]);
      const a = c.node("a");
      const asked = Promise.withResolvers<void>();
      const answer = Promise.withResolvers<{ ok: false; reason: string }>();
      c.transport.replicateFrame = () => { asked.resolve(); return answer.promise; };
      const append = a.wal(WS1).append(1, 1, mkBatch("b1", 1));
      await asked.promise;
      change(a.followerUrls);
      answer.resolve({ ok: false, reason: "unreachable" });
      // No follower has the frame, so the append goes to the bucket.
      expect(await Promise.race([append, Bun.sleep(500).then(() => "still waiting")])).toBe("ok");
      expect(Object.keys(await bundlesOf(c.store, "a"))).toEqual(["0000000001.sbwal"]);
    }
  });

  test("with too few followers reachable, append falls back to waiting for the bucket", async () => {
    const store = new PausableStore(new MemoryObjectStore());
    const c = cluster(store);
    const a = c.node("a");
    c.transport.setDown(urlOf("b"));
    c.transport.setDown(urlOf("c"));
    const release = store.pausePuts(/^nodes\/a\/bundles\//);
    let done = false;
    const appended = a.wal(WS1).append(1, 1, mkBatch("b1", 1)).then((r) => {
      done = true;
      return r;
    });
    await tick(10);
    expect(done).toBe(false); // no follower has it, and the bucket has not confirmed
    release();
    expect(await appended).toBe("ok");
    expect(Object.keys(await bundlesOf(store, "a"))).toEqual(["0000000001.sbwal"]);
  });

  test("the owner's local copy is written with every frame and trimmed after the upload", async () => {
    const store = new MemoryObjectStore();
    const c = cluster(store);
    const a = c.node("a");
    const local = new MemoryFollowerStorage();
    const bundler = new NodeWalBundler({ store, nodeId: "a2", flushIntervalMs: null, localStorage: local });
    const wal = a.wal(WS1, { bundler, localStorage: local });
    await wal.append(1, 1, mkBatch("b1", 1));
    await wal.append(1, 2, mkBatch("b2", 2));
    expect(local.frameCount("a2")).toBe(2);
    await bundler.flush();
    expect(local.frameCount("a2")).toBe(0);
  });
});

describe("NodeWalBundler: cross-workspace bundles", () => {
  test("frames of several workspaces go to the bucket in one PUT", async () => {
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
    const c = cluster(fi);
    const a = c.node("a");
    const workspaces = ["workspaces/ws1", "workspaces/ws2", "workspaces/ws3"];
    const wals = workspaces.map((ws) => a.wal(ws));
    await a.bundler.ready();
    fi.resetCounters();

    // Two batches per workspace, interleaved, each acknowledged by follower fsync.
    for (let n = 1; n <= 2; n++) {
      for (const [i, wal] of wals.entries()) expect(await wal.append(1, n, mkBatch(`w${i}-b${n}`, n))).toBe("ok");
    }
    expect(fi.counters.put).toBe(0); // six durable commits, zero object-store writes so far
    await a.bundler.flush();
    expect(fi.counters.put).toBe(1);
    expect(fi.counters.conditionalPuts).toBe(1); // If-None-Match: *
    expect(a.bundler.stats).toMatchObject({ bundlesUploaded: 1, framesUploaded: 6 });

    const key = walBundleKey(nodeBundleKeyPrefix("a"), 1);
    expect(key).toBe("nodes/a/bundles/0000000001.sbwal");
    const bundle = JSON.parse(await (await fi.inner.get(key) as { text(): Promise<string> }).text());
    expect(bundle).toMatchObject({ nodeId: "a", bundleSeq: 1 });
    expect(bundle.frames.map((f: NodeWalFrame) => [f.workspaceKey, f.batch.batchId, f.frameSeq])).toEqual([
      ["workspaces/ws1", "w0-b1", 1],
      ["workspaces/ws2", "w1-b1", 2],
      ["workspaces/ws3", "w2-b1", 3],
      ["workspaces/ws1", "w0-b2", 4],
      ["workspaces/ws2", "w1-b2", 5],
      ["workspaces/ws3", "w2-b2", 6],
    ]);

    // The next window is the next object; nothing to upload means no PUT.
    await a.bundler.flush();
    expect(fi.counters.put).toBe(1);
    await wals[0]!.append(1, 3, mkBatch("w0-b3", 3));
    await a.bundler.flush();
    expect(Object.keys(await bundlesOf(fi, "a"))).toEqual(["0000000001.sbwal", "0000000002.sbwal"]);
  });

  test("flushes on its timer and when a bundle reaches its size or frame cap", async () => {
    const store = new MemoryObjectStore();
    const timers: Array<() => void> = [];
    const bundler = new NodeWalBundler({
      store,
      nodeId: "n",
      flushIntervalMs: 100,
      maxBundleFrames: 3,
      setTimer: (fn) => timers.push(fn),
      clearTimer: () => {},
    });
    await bundler.ready();
    const frame = (seq: number) => ({ workspaceKey: WS1, batch: { ...mkBatch(`b${seq}`, seq), epoch: 1, batchNum: seq } });
    const first = bundler.enqueue(frame(1));
    expect(timers).toHaveLength(1);
    expect(bundler.openBundleSeq).toBe(1);
    timers[0]!(); // the flush window elapses
    await first.uploaded;
    expect(Object.keys(await bundlesOf(store, "n"))).toEqual(["0000000001.sbwal"]);

    // Three frames hit the cap: uploaded without waiting for the timer.
    const more = [2, 3, 4].map((s) => bundler.enqueue(frame(s)));
    expect(more.map((m) => m.frame.bundleSeq)).toEqual([2, 2, 2]);
    await Promise.all(more.map((m) => m.uploaded));
    expect(Object.keys(await bundlesOf(store, "n"))).toEqual(["0000000001.sbwal", "0000000002.sbwal"]);
    expect(bundler.openBundleSeq).toBe(3);

    const small = new NodeWalBundler({ store, nodeId: "m", flushIntervalMs: null, maxBundleBytes: 10 });
    await small.ready();
    await small.enqueue(frame(1)).uploaded; // one frame is already over 10 bytes
    expect(Object.keys(await bundlesOf(store, "m"))).toEqual(["0000000001.sbwal"]);
  });

  test("an upload whose response was dropped is recognized on read-back, not uploaded twice", async () => {
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
    const bundler = new NodeWalBundler({ store: fi, nodeId: "n", flushIntervalMs: null, retryBaseDelayMs: 1 });
    await bundler.ready();
    fi.inject({ op: "put", kind: "timeout" });
    fi.inject({ op: "put", kind: "dropped-after-write" });
    const e = bundler.enqueue({ workspaceKey: WS1, batch: { ...mkBatch("b1", 1), epoch: 1, batchNum: 1 } });
    await bundler.flush();
    await e.uploaded;
    expect(bundler.fenced).toBe(false);
    expect(Object.keys(await bundlesOf(fi, "n"))).toEqual(["0000000001.sbwal"]);
  });

  test("a restarted bundler continues after the last bundle of its log", async () => {
    const store = new MemoryObjectStore();
    const c = cluster(store);
    await c.node("a").wal(WS1).append(1, 1, mkBatch("b1", 1));
    await c.node("a").bundler.flush();
    const again = new NodeWalBundler({ store, nodeId: "a", flushIntervalMs: null });
    await again.ready();
    expect(again.openBundleSeq).toBe(2);
    expect(() => new NodeWalBundler({ store, nodeId: "x" }).enqueue({ workspaceKey: WS1, batch: mkBatch("b", 1) })).toThrow(
      /ready\(\)/,
    );
  });

  test("trim deletes bundles whose every workspace is consolidated, keeping the newest", async () => {
    const store = new MemoryObjectStore();
    const c = cluster(store);
    const a = c.node("a");
    const [w1, w2] = [a.wal("workspaces/ws1"), a.wal("workspaces/ws2")];
    await w1.append(1, 1, mkBatch("w1-1", 1));
    await w2.append(1, 1, mkBatch("w2-1", 1));
    await a.bundler.flush(); // bundle 1: ws1 seq 1, ws2 seq 1
    await w1.append(1, 2, mkBatch("w1-2", 2));
    await a.bundler.flush(); // bundle 2: ws1 seq 2
    await w2.append(1, 2, mkBatch("w2-2", 2));
    await a.bundler.flush(); // bundle 3: ws2 seq 2

    await w1.trim(2);
    await tick();
    // Bundle 1 still holds an unconsolidated ws2 frame.
    expect(Object.keys(await bundlesOf(store, "a"))).toHaveLength(3);
    await w2.trim(1);
    await tick();
    expect(Object.keys(await bundlesOf(store, "a"))).toEqual(["0000000003.sbwal"]);
    await w2.trim(2);
    await tick();
    // The newest bundle marks the end of the log and stays.
    expect(Object.keys(await bundlesOf(store, "a"))).toEqual(["0000000003.sbwal"]);
    expect(a.bundler.stats.bundlesDeleted).toBe(2);
    expect(await w1.readFrom(0)).toEqual([]);

    // A seal after such a trim still lands at the end of the log.
    expect((await sealNodeBundleLog(store, "a")).sealSeq).toBe(4);
  });
});

describe("FollowerWalStore: dead-node failover", () => {
  async function ownerDiesWithUnuploadedTail() {
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
    const c = cluster(fi);
    const a = c.node("a");
    const ws1 = a.wal(WS1);
    const ws2 = a.wal("workspaces/ws2");
    await ws1.recover(1, 0, 0);
    // Batch 1 of each workspace reaches the bucket in bundle 1.
    await ws1.append(1, 1, mkBatch("a-1", 1, 2));
    await ws2.append(1, 1, mkBatch("x-1", 1));
    await a.bundler.flush();
    // The next batches are acknowledged through follower fsync only. Then node a dies.
    await ws1.append(1, 2, mkBatch("a-2", 3));
    const crdt = mkBatch("a-3", 4);
    crdt.events = [ev(4, { op: { op: "crdtUpdate", model: "Issue", id: "i4", field: "notes", update: new Uint8Array([9, 255, 0]) } })];
    await ws1.append(1, 3, crdt);
    await ws2.append(1, 2, mkBatch("x-2", 2));
    c.dead.add("a");
    return { c, fi, a, ws1, ws2 };
  }

  test("seals the dead node's bundle log, recovers the fsynced tail from followers, and loses nothing", async () => {
    const { c, fi, a, ws1 } = await ownerDiesWithUnuploadedTail();
    expect(Object.keys(await bundlesOf(fi, "a"))).toEqual(["0000000001.sbwal"]);
    expect(c.node("b").storage.frameCount("a")).toBe(3);

    const b = c.node("b");
    const recovered = await b.wal(WS1).recover(2, 1, 0);
    expect(recovered.map((x) => [x.batchId, x.epoch, x.batchNum])).toEqual([["a-1", 1, 1], ["a-2", 1, 2], ["a-3", 1, 3]]);
    expect(seqsOf(recovered)).toEqual([1, 2, 3, 4]);
    expect((recovered[2]!.events[0]!.op as { update: Uint8Array }).update).toEqual(new Uint8Array([9, 255, 0]));

    // 1. The dead node's log is sealed with a 0-byte object at its first gap.
    expect(await bundlesOf(fi, "a")).toEqual({ "0000000001.sbwal": expect.any(Number), "0000000002.sbwal": 0 });
    // 3. The tail the followers held is in the bucket now, for every workspace of the dead node.
    const tail = JSON.parse(await (await fi.inner.get(recoveredTailKey("a", 2)) as { text(): Promise<string> }).text());
    expect(tail.frames.map((f: NodeWalFrame) => f.batch.batchId)).toEqual(["a-2", "a-3", "x-2"]);
    // ... so the followers no longer need to keep it.
    expect(c.node("b").storage.frameCount("a")).toBe(0);
    expect(c.node("c").storage.frameCount("a")).toBe(0);

    // The zombie cannot acknowledge anything any more: followers refuse it and its log is sealed.
    expect(await ws1.append(1, 4, mkBatch("zombie", 5))).toBe("fenced");
    expect(ws1.fenced).toBe(true);
    await expect(a.bundler.flush()).rejects.toBeInstanceOf(WalFencedError);
    expect(a.fenced).toEqual(["a"]);
    expect(await a.wal("workspaces/ws2").append(1, 3, mkBatch("zombie2", 3))).toBe("fenced");
    // Nothing of the zombie's tail was uploaded past the seal.
    expect(Object.keys(await bundlesOf(fi, "a"))).toEqual(["0000000001.sbwal", "0000000002.sbwal"]);

    // The new owner carries on in its own bundle log.
    const wb = b.wal(WS1);
    await wb.recover(2, 1, 0);
    expect(await wb.append(2, 1, mkBatch("b-1", 5))).toBe("ok");
    await b.bundler.flush();
    expect(seqsOf(await c.node("c").wal(WS1).recover(3, 2, 0))).toEqual([1, 2, 3, 4, 5]);
    expect(seqsOf(await c.node("c").wal(WS1).recover(3, 2, 4))).toEqual([5]);
  });

  test("a second recovery reads the stored tail and needs no follower", async () => {
    const { c } = await ownerDiesWithUnuploadedTail();
    const first = await c.node("b").wal(WS1).recover(2, 1, 0);
    // Another node takes over the dead node's other workspace while every follower is unreachable.
    c.transport.setDown(urlOf("a"));
    c.transport.setDown(urlOf("b"));
    c.transport.setDown(urlOf("c"));
    const fetches = c.transport.calls.fetchTail;
    const other = await c.node("c").wal("workspaces/ws2").recover(2, 1, 0);
    expect(other.map((x) => x.batchId)).toEqual(["x-1", "x-2"]);
    expect(await c.node("c").wal(WS1).recover(3, 1, 0)).toEqual(first);
    expect(c.transport.calls.fetchTail).toBe(fetches);
  });

  test("recovery refuses to guess when too few followers answer", async () => {
    const { c, fi } = await ownerDiesWithUnuploadedTail();
    // Quorum 1 of two followers: both must answer, or an acknowledged frame could be missed.
    c.transport.setDown(urlOf("c"));
    await expect(c.node("b").wal(WS1).recover(2, 1, 0)).rejects.toBeInstanceOf(FollowerTailUnavailableError);
    expect(await fi.inner.get(recoveredTailKey("a", 2))).toBeNull();
    c.transport.setDown(urlOf("c"), false);
    expect(seqsOf(await c.node("b").wal(WS1).recover(2, 1, 0))).toEqual([1, 2, 3, 4]);
  });

  test("a pipelined frame past a lost one is not recovered: it was never acknowledged", async () => {
    const c = cluster();
    await c.node("a").wal(WS1).append(1, 1, mkBatch("a-1", 1));
    // The owner dies while sending frames 2 and 3: frame 2 reaches no follower, frame 3 reaches one.
    await c.transport.replicateFrame(urlOf("b"), {
      workspaceKey: WS1,
      nodeId: "a",
      bundleSeq: 1,
      frameSeq: 3,
      batch: { ...mkBatch("a-3", 3), epoch: 1, batchNum: 3 },
    });
    c.dead.add("a");
    // Node a never uploaded a bundle: it is found through its lease record.
    expect(await bundlesOf(c.store, "a")).toEqual({});
    const recovered = await c.node("b").wal(WS1).recover(2, 1, 0);
    expect(recovered.map((x) => x.batchId)).toEqual(["a-1"]);
  });

  test("a seal that races the dying node's last upload moves to the next slot", async () => {
    const store = new PausableStore(new MemoryObjectStore());
    const c = cluster(store);
    const a = c.node("a");
    const wal = a.wal(WS1);
    await wal.append(1, 1, mkBatch("a-1", 1));
    // Between the recoverer's list and its seal, node a still manages to upload bundle 1.
    store.afterNextList(/^nodes\/a\/bundles\//, async () => {
      await a.bundler.flush();
    });
    c.dead.add("a");
    const recovered = await c.node("b").wal(WS1).recover(2, 1, 0);
    expect(recovered.map((x) => x.batchId)).toEqual(["a-1"]);
    expect(await bundlesOf(store, "a")).toEqual({ "0000000001.sbwal": expect.any(Number), "0000000002.sbwal": 0 });
  });

  test("the default liveness check reads the node lease", async () => {
    const store = new MemoryObjectStore();
    const c = cluster(store);
    const clock = { now: 10_000 };
    await store.put(nodeLeaseKey("a"), JSON.stringify({ nodeId: "a", ownerUrl: urlOf("a"), expiresAt: 20_000 }));
    await c.node("a").wal(WS1).append(1, 1, mkBatch("a-1", 1));
    await c.node("a").bundler.flush();
    await c.node("a").wal(WS1).append(1, 2, mkBatch("a-2", 2));
    const viaLease = () => c.node("b").wal(WS1, { isNodeDead: undefined, now: () => clock.now });

    // Lease still valid: a live node handed the workspace over, so only its uploaded bundles are read.
    expect((await viaLease().recover(2, 1, 0)).map((x) => x.batchId)).toEqual(["a-1"]);
    expect(Object.keys(await bundlesOf(store, "a"))).toEqual(["0000000001.sbwal"]);
    // Lease expired: the node is dead, its log is sealed and its tail recovered.
    clock.now = 20_001;
    expect((await viaLease().recover(2, 1, 0)).map((x) => x.batchId)).toEqual(["a-1", "a-2"]);
    expect(await bundlesOf(store, "a")).toMatchObject({ "0000000002.sbwal": 0 });
  });
});

describe("FollowerReplica", () => {
  const frame = (bundleSeq: number, frameSeq: number, epoch = 1, nodeId = "a"): NodeWalFrame => ({
    workspaceKey: WS1,
    nodeId,
    bundleSeq,
    frameSeq,
    batch: { ...mkBatch(`f${frameSeq}`, frameSeq), epoch, batchNum: frameSeq },
  });

  test("trims by bundle on ackBundleUploaded and serves the rest as the tail", async () => {
    const replica = new FollowerReplica({ now: () => 42 });
    expect(await replica.replicate(frame(1, 1))).toEqual({ ok: true, fsyncedAtMs: 42 });
    await replica.replicate(frame(1, 2));
    await replica.replicate(frame(2, 3));
    await replica.replicate(frame(3, 4));
    await replica.replicate(frame(1, 1, 1, "z"));
    const storage = replica.storage as MemoryFollowerStorage;
    expect(storage.frameCount("a")).toBe(4);

    await replica.ackBundle("a", 1);
    expect(storage.frameCount("a")).toBe(2);
    expect(storage.frameCount("z")).toBe(1); // another node's frames are untouched
    await replica.ackBundle("a", 2);
    expect((await replica.storage.tail("a", 0)).map((f) => f.frameSeq)).toEqual([4]);
    // A frame of an already acknowledged bundle that arrives late goes with the next acknowledgement.
    await replica.replicate(frame(2, 3));
    await replica.ackBundle("a", 3);
    expect(storage.frameCount("a")).toBe(0);
  });

  test("fetchTail fences the node: later frames from it are refused, also one that was mid-fsync", async () => {
    const storage = new MemoryFollowerStorage();
    const replica = new FollowerReplica({ storage });
    await replica.replicate(frame(1, 1));
    storage.fsyncDelayMs = 20;
    const midFlight = replica.replicate(frame(1, 2));
    const tail = await replica.fetchTail("a", 0);
    // The tail was read while frame 2 was still being written, so its sender must not count it.
    expect(tail.map((f) => f.frameSeq)).toEqual([1]);
    expect(await midFlight).toEqual({ ok: false, reason: "fenced" });
    expect(await replica.replicate(frame(1, 3))).toEqual({ ok: false, reason: "fenced" });
    // The fence survives a restart of the follower process.
    expect(await new FollowerReplica({ storage }).replicate(frame(1, 4))).toEqual({ ok: false, reason: "fenced" });
  });

  test("refuses a frame from an older owner epoch of the same workspace", async () => {
    const replica = new FollowerReplica();
    expect((await replica.replicate(frame(1, 1, 5, "b"))).ok).toBe(true);
    expect(await replica.replicate(frame(1, 1, 4, "a"))).toEqual({ ok: false, reason: "fenced" });
    expect((await replica.replicate(frame(1, 2, 5, "b"))).ok).toBe(true);
  });

  test("HttpFollowerTransport and handleRequest carry frames, tails and acknowledgements over HTTP", async () => {
    const replica = new FollowerReplica();
    const seen: string[] = [];
    const fetchImpl = (async (input: string | URL | Request, init?: RequestInit) => {
      const request = new Request(String(input), init);
      seen.push(`${request.method} ${new URL(request.url).pathname} ${request.headers.get("authorization")}`);
      return (await replica.handleRequest(request)) ?? new Response("not found", { status: 404 });
    }) as typeof fetch;
    const transport = new HttpFollowerTransport({ fetch: fetchImpl, headers: { authorization: "Bearer cluster" } });
    const url = "http://b:8787/";

    const binary = frame(1, 1);
    binary.batch.events = [ev(1, { op: { op: "crdtUpdate", model: "Issue", id: "i1", field: "notes", update: new Uint8Array([1, 2, 250]) } })];
    expect((await transport.replicateFrame(url, binary)).ok).toBe(true);
    expect((await transport.replicateFrame(url, frame(2, 2))).ok).toBe(true);
    await transport.ackBundleUploaded(url, "a", 1);
    const tail = await transport.fetchTail(url, "a", 0);
    expect(tail.map((f) => f.frameSeq)).toEqual([2]);
    expect(await transport.replicateFrame(url, frame(2, 3))).toEqual({ ok: false, reason: "fenced" });
    expect(seen).toEqual([
      `POST ${FOLLOWER_PATH_PREFIX}/replicate Bearer cluster`,
      `POST ${FOLLOWER_PATH_PREFIX}/replicate Bearer cluster`,
      `POST ${FOLLOWER_PATH_PREFIX}/ack Bearer cluster`,
      `POST ${FOLLOWER_PATH_PREFIX}/tail Bearer cluster`,
      `POST ${FOLLOWER_PATH_PREFIX}/replicate Bearer cluster`,
    ]);

    // Binary payloads survive the wire.
    const replica2 = new FollowerReplica();
    const t2 = new HttpFollowerTransport({ fetch: (async (i: string | URL | Request, init?: RequestInit) => (await replica2.handleRequest(new Request(String(i), init)))!) as typeof fetch });
    await t2.replicateFrame("http://c", binary);
    const back = await t2.fetchTail("http://c", "a", 0);
    expect((back[0]!.batch.events[0]!.op as { update: Uint8Array }).update).toEqual(new Uint8Array([1, 2, 250]));

    // Other routes are not ours; a failing follower is a refusal, not an exception.
    expect(await replica.handleRequest(new Request("http://b:8787/sync/mutate", { method: "POST" }))).toBeNull();
    expect((await replica.handleRequest(new Request(`http://b:8787${FOLLOWER_PATH_PREFIX}/replicate`)))!.status).toBe(405);
    const broken = new HttpFollowerTransport({ fetch: (async () => new Response("boom", { status: 500 })) as unknown as typeof fetch });
    expect(await broken.replicateFrame(url, frame(1, 9))).toMatchObject({ ok: false });
    await expect(broken.fetchTail(url, "a", 0)).rejects.toThrow(/500/);
  });

  test("FileFollowerStorage keeps one append-only file per bundle and ignores a torn last line", async () => {
    const files = new Map<string, string>();
    const appends: string[] = [];
    const fs: FollowerFileSystem = {
      async append(path, data) {
        appends.push(path);
        files.set(path, (files.get(path) ?? "") + data);
      },
      async read(path) {
        return files.get(path) ?? null;
      },
      async list(dir) {
        const prefix = `${dir}/`;
        return Array.from(files.keys()).filter((p) => p.startsWith(prefix) && !p.slice(prefix.length).includes("/")).map((p) => p.slice(prefix.length));
      },
      async remove(path) {
        files.delete(path);
      },
    };
    const storage = new FileFollowerStorage(fs, "/var/lib/syncbase/follower/");
    const replica = new FollowerReplica({ storage });
    const binary = frame(1, 1);
    binary.batch.events = [ev(1, { op: { op: "crdtUpdate", model: "Issue", id: "i1", field: "notes", update: new Uint8Array([7, 8]) } })];
    await replica.replicate(binary);
    await replica.replicate(frame(1, 2));
    await replica.replicate(frame(2, 3));
    expect(Array.from(files.keys())).toEqual([
      "/var/lib/syncbase/follower/a/0000000001.log",
      "/var/lib/syncbase/follower/a/0000000002.log",
    ]);
    // The process died halfway through a line: that frame was never acknowledged.
    files.set("/var/lib/syncbase/follower/a/0000000002.log", `${files.get("/var/lib/syncbase/follower/a/0000000002.log")}{"workspaceKey":"work`);

    const tail = await storage.tail("a", 0);
    expect(tail.map((f) => f.frameSeq)).toEqual([1, 2, 3]);
    expect((tail[0]!.batch.events[0]!.op as { update: Uint8Array }).update).toEqual(new Uint8Array([7, 8]));
    await replica.ackBundle("a", 1);
    expect(Array.from(files.keys())).toEqual(["/var/lib/syncbase/follower/a/0000000002.log"]);
    expect((await replica.fetchTail("a", 1)).map((f) => f.frameSeq)).toEqual([3]);
    expect(await storage.isFenced("a")).toBe(true);
    expect(await storage.isFenced("b")).toBe(false);
    expect(await new FollowerReplica({ storage }).replicate(frame(2, 4))).toEqual({ ok: false, reason: "fenced" });
  });
});

describe("sealNodeBundleLog", () => {
  test("is idempotent and seals an empty log at slot 1", async () => {
    const store = new MemoryObjectStore();
    expect(await sealNodeBundleLog(store, "ghost")).toEqual({ sealSeq: 1, bundleKeys: [] });
    expect(await sealNodeBundleLog(store, "ghost")).toEqual({ sealSeq: 1, bundleKeys: [] });
    expect(await bundlesOf(store, "ghost")).toEqual({ "0000000001.sbwal": 0 });
    // A node that starts on a sealed log is fenced from its first frame.
    const fenced: string[] = [];
    const bundler = new NodeWalBundler({ store, nodeId: "ghost", flushIntervalMs: null, onFenced: () => fenced.push("ghost") });
    await bundler.ready();
    expect(bundler.fenced).toBe(true);
    expect(fenced).toEqual(["ghost"]);
    const batch: WalBatch = { ...mkBatch("b", 1), epoch: 1, batchNum: 1 };
    await expect(bundler.enqueue({ workspaceKey: WS1, batch }).uploaded).rejects.toBeInstanceOf(WalFencedError);
  });

  test("a seal that landed in a slot the node had used and deleted does not count", async () => {
    const store = new PausableStore(new MemoryObjectStore());
    const c = cluster(store);
    const a = c.node("a");
    const wal = a.wal(WS1);
    await wal.append(1, 1, mkBatch("a-1", 1));
    await a.bundler.flush(); // bundle 1
    // The sealer lists (end of log: slot 2). Before its seal lands, the node
    // uploads bundles 2 and 3 and deletes 1 and 2 after consolidation.
    store.afterNextList(/^nodes\/a\/bundles\//, async () => {
      await wal.append(1, 2, mkBatch("a-2", 2));
      await a.bundler.flush();
      await wal.append(1, 3, mkBatch("a-3", 3));
      await a.bundler.flush();
      await wal.trim(2);
      await tick();
    });
    const sealed = await sealNodeBundleLog(store, "a");
    expect(sealed.sealSeq).toBe(4);
    expect(await bundlesOf(store, "a")).toEqual({
      "0000000002.sbwal": 0, // the stray seal
      "0000000003.sbwal": expect.any(Number),
      "0000000004.sbwal": 0,
    });
    expect(sealed.bundleKeys).toEqual(["nodes/a/bundles/0000000003.sbwal"]);
  });
});

describe("sweepDeadNodeBundles", () => {
  test("a bundle with v3 and v4 sources stays live until the private transaction cut publishes", async () => {
    const store = new MemoryObjectStore();
    const a = cluster(store, ["a", "b"]).node("a");
    const ws2 = "workspaces/ws2";
    await a.wal(WS1).append(1, 1, mkBatch("old", 1));
    await a.wal(ws2).append(1, 1, { ...mkBatch("private", 0, -1), firstSeq: 0, lastSeq: 0, formatVersion: 4,
      commitPosition: 2, outboxOps: [{ prune: "old-job", receiptKeys: [] }] });
    await a.bundler.flush();
    await a.wal(WS1).append(1, 2, mkBatch("later", 2));
    await a.bundler.flush();
    a.bundler.markFlushed(WS1, 2);
    a.bundler.markFlushed(ws2, 1);
    expect(a.bundler.stats.bundlesDeleted).toBe(0);
    await a.bundler.close();
    const root = { formatVersion: 3 as const, epoch: 1, index: emptyManifestIndex(), compactorEpoch: 0, flushedSeq: 2,
      l0: [], levels: null, tombstoneWatermark: 0, schemaVersion: 1 };
    await new ObjectManifestStore(store, WS1).swap(null, root);
    const manifests = new ObjectManifestStore(store, ws2);
    await manifests.swap(null, { ...root, formatVersion: 4, flushedSeq: 0, flushedCommitPosition: 1, receiptsFrom: 0, txStateSnapshotKey: `${ws2}/txstate/1/1/a.json` });
    const sweep = () => sweepDeadNodeBundles(store, { now: () => Date.now() + 60000, graceMs: 0 });
    expect((await sweep()).skippedUnconsolidated).toBe(1);
    const current = (await manifests.load())!;
    await manifests.swap(current.etag, { ...current.manifest, flushedCommitPosition: 2, txStateSnapshotKey: `${ws2}/txstate/1/2/b.json` });
    expect((await sweep()).prunedNodes).toContain("a");
  });

  test("prunes sealed dead-node bundles, recovered tails, and expired leases once consolidated and past grace", async () => {
    const store = new MemoryObjectStore();
    let clock = 10_000;
    const now = () => clock;
    const c = cluster(store);
    const a = c.node("a");
    const b = c.node("b");

    // Live node `b` lease stays valid; `a` expires at t=10_500.
    await store.put(nodeLeaseKey("a"), JSON.stringify({ nodeId: "a", ownerUrl: urlOf("a"), expiresAt: 10_500 }));
    await store.put(nodeLeaseKey("b"), JSON.stringify({ nodeId: "b", ownerUrl: urlOf("b"), expiresAt: 9e15 }));
    await store.put(nodeLeaseKey("c"), JSON.stringify({ nodeId: "c", ownerUrl: urlOf("c"), expiresAt: 9e15 }));

    const walA = a.wal(WS1, { now });
    await walA.append(1, 1, mkBatch("a-1", 1, 2));
    await a.bundler.flush(); // bundle 1 uploaded
    await walA.append(1, 2, mkBatch("a-2", 3)); // unuploaded tail on followers

    // Node `a` is still live at t=10_000 -> untouched.
    let res = await sweepDeadNodeBundles(store, { now, graceMs: 1_000 });
    expect(res.prunedNodes).toEqual([]);
    expect(res.skippedLive).toBe(3);

    // Node `a` dies, but has not been sealed yet -> skippedUnsealed.
    clock = 20_000;
    res = await sweepDeadNodeBundles(store, { now, graceMs: 1_000 });
    expect(res.prunedNodes).toEqual([]);
    expect(res.skippedUnsealed).toBe(1);

    // Node `b` recovers `a`, sealing its bundle log and storing its recovered tail.
    const walB = b.wal(WS1, { now, isNodeDead: (id) => id === "a" });
    const recovered = await walB.recover(2, 0, 0);
    expect(seqsOf(recovered)).toEqual([1, 2, 3]);

    // Still within graceMs of the recovered tail creation (created at t=20_000).
    res = await sweepDeadNodeBundles(store, { now, graceMs: 5_000 });
    expect(res.prunedNodes).toEqual([]);
    expect(res.skippedYoung).toBe(1);

    // Past graceMs, but WS1 manifest has not consolidated up to seq 3 yet -> skippedUnconsolidated.
    clock = Date.now() + 60_000;
    const manifests = new ObjectManifestStore(store, WS1);
    await manifests.swap(null, {
      formatVersion: 3,
      index: emptyManifestIndex(),
      epoch: 2,
      compactorEpoch: 0,
      flushedSeq: 2,
      l0: [],
      levels: null,
      tombstoneWatermark: 0,
      schemaVersion: 1,
    });
    res = await sweepDeadNodeBundles(store, { now, graceMs: 5_000 });
    expect(res.prunedNodes).toEqual([]);
    expect(res.skippedUnconsolidated).toBe(1);

    // Consolidate WS1 through seq 3 -> dead node `a` is now completely pruned.
    const cur = (await manifests.load())!;
    await manifests.swap(cur.etag, { ...cur.manifest, flushedSeq: 3 });
    res = await sweepDeadNodeBundles(store, { now, graceMs: 5_000 });
    expect(res.prunedNodes).toEqual(["a"]);
    expect(res.deleted.some((k) => k === nodeLeaseKey("a"))).toBe(true);
    expect(res.deleted.some((k) => k.startsWith("nodes/a/bundles/"))).toBe(true);
    expect(res.deleted.some((k) => k.startsWith("nodes/a/recovered/"))).toBe(true);
    // Live nodes `b` and `c` remain intact; nothing remains for `a`.
    expect(store.keys().filter((k) => k.startsWith("nodes/a"))).toEqual([]);
    expect(await store.head(nodeLeaseKey("b"))).not.toBeNull();
  });

  test("keepSeals preserves 0-byte seal objects while removing data bundles and recovered tails", async () => {
    const store = new MemoryObjectStore();
    const c = cluster(store);
    const a = c.node("a");
    const b = c.node("b");
    await store.put(nodeLeaseKey("a"), JSON.stringify({ nodeId: "a", ownerUrl: urlOf("a"), expiresAt: 1 }));
    await store.put(nodeLeaseKey("b"), JSON.stringify({ nodeId: "b", ownerUrl: urlOf("b"), expiresAt: 9e15 }));
    await store.put(nodeLeaseKey("c"), JSON.stringify({ nodeId: "c", ownerUrl: urlOf("c"), expiresAt: 9e15 }));
    await a.wal(WS1).append(1, 1, mkBatch("k-1", 1));
    await a.bundler.flush();
    await b.wal(WS1, { isNodeDead: (id) => id === "a" }).recover(2, 0, 0);
    await new ObjectManifestStore(store, WS1).swap(null, {
      formatVersion: 3,
      index: emptyManifestIndex(),
      epoch: 2,
      compactorEpoch: 0,
      flushedSeq: 1,
      l0: [],
      levels: null,
      tombstoneWatermark: 0,
      schemaVersion: 1,
    });

    const res = await sweepDeadNodeBundles(store, {
      graceMs: 0,
      now: () => Date.now() + 60_000,
      keepSeals: true,
    });
    expect(res.prunedNodes).toEqual(["a"]);
    expect(store.keys().filter((k) => k.startsWith("nodes/a"))).toEqual([
      "nodes/a/bundles/0000000002.sbwal",
    ]);
  });
  test("a gracefully closed bundler seals its own log, so its bundles are pruned once workspaces consolidate", async () => {
    const store = new MemoryObjectStore();
    const c = cluster(store);
    const a = c.node("a");
    const b = c.node("b");
    await store.put(nodeLeaseKey("b"), JSON.stringify({ nodeId: "b", ownerUrl: urlOf("b"), expiresAt: 9e15 }));
    await store.put(nodeLeaseKey("c"), JSON.stringify({ nodeId: "c", ownerUrl: urlOf("c"), expiresAt: 9e15 }));

    const walA = a.wal(WS1);
    await walA.append(1, 1, mkBatch("g-1", 1, 2));
    await a.bundler.flush();
    await walA.append(1, 2, mkBatch("g-2", 3)); // still buffered when the node stops

    // Graceful stop: the pending frame is uploaded, then the log is sealed at its end.
    await a.bundler.close();
    expect(a.fenced).toEqual([]); // its own seal is not a fencing by someone else
    expect(a.bundler.fenced).toBe(true);
    expect(await walA.append(1, 3, mkBatch("g-3", 4))).toBe("fenced");
    expect(Object.entries(await bundlesOf(store, "a")).map(([key, size]) => [key, size > 0])).toEqual([
      ["0000000001.sbwal", true],
      ["0000000002.sbwal", true],
      ["0000000003.sbwal", false],
    ]);
    await a.bundler.close(); // idempotent
    // The node deletes its lease on a graceful stop.
    await store.delete(nodeLeaseKey("a"));

    const opts = { graceMs: 0, now: () => Date.now() + 60_000, keepSeals: true };
    // Nothing consolidated yet: the bundles are still the only copy of seqs 1..3.
    let res = await sweepDeadNodeBundles(store, opts);
    expect(res).toMatchObject({ prunedNodes: [], skippedUnsealed: 0, skippedUnconsolidated: 1 });

    // The next owner reads the sealed log (same seal, no second one) and consolidates.
    const recovered = await b.wal(WS1, { isNodeDead: (id) => id === "a" }).recover(2, 0, 0);
    expect(seqsOf(recovered)).toEqual([1, 2, 3]);
    await new ObjectManifestStore(store, WS1).swap(null, {
      formatVersion: 3,
      index: emptyManifestIndex(),
      epoch: 2,
      compactorEpoch: 0,
      flushedSeq: 3,
      l0: [],
      levels: null,
      tombstoneWatermark: 0,
      schemaVersion: 1,
    });
    res = await sweepDeadNodeBundles(store, opts);
    expect(res.prunedNodes).toEqual(["a"]);
    expect(store.keys().filter((k) => k.startsWith("nodes/a"))).toEqual(["nodes/a/bundles/0000000003.sbwal"]);
  });

  test("closing a bundler that never uploaded writes no seal, and one sealed by another node closes quietly", async () => {
    const store = new MemoryObjectStore();
    const c = cluster(store);
    const a = c.node("a");
    await a.bundler.ready();
    await a.bundler.close();
    expect(await bundlesOf(store, "a")).toEqual({});

    const b = c.node("b");
    await b.wal(WS1).append(1, 1, mkBatch("s-1", 1));
    await b.bundler.flush();
    await b.wal(WS1).append(1, 2, mkBatch("s-2", 2));
    await sealNodeBundleLog(store, "b"); // another node judged `b` dead
    await b.bundler.close();
    expect(b.fenced).toEqual(["b"]);
    expect(Object.values(await bundlesOf(store, "b")).map((size) => size > 0)).toEqual([true, false]);
  });

  /** Node `a` died with one consolidated bundle; `b` recovered it, so its log is sealed and a tail is stored. */
  async function consolidatedDeadNode() {
    const store = new MemoryObjectStore();
    const c = cluster(store);
    const a = c.node("a");
    const b = c.node("b");
    await store.put(nodeLeaseKey("a"), JSON.stringify({ nodeId: "a", ownerUrl: urlOf("a"), expiresAt: 1 }));
    await store.put(nodeLeaseKey("b"), JSON.stringify({ nodeId: "b", ownerUrl: urlOf("b"), expiresAt: 9e15 }));
    await store.put(nodeLeaseKey("c"), JSON.stringify({ nodeId: "c", ownerUrl: urlOf("c"), expiresAt: 9e15 }));
    await a.wal(WS1).append(1, 1, mkBatch("k-1", 1));
    await a.bundler.flush();
    await b.wal(WS1, { isNodeDead: (id) => id === "a" }).recover(2, 0, 0);
    await new ObjectManifestStore(store, WS1).swap(null, {
      formatVersion: 3,
      index: emptyManifestIndex(),
      epoch: 2,
      compactorEpoch: 0,
      flushedSeq: 1,
      l0: [],
      levels: null,
      tombstoneWatermark: 0,
      schemaVersion: 1,
    });
    const ofA = () => store.keys().filter((k) => k.startsWith("nodes/a")).sort();
    return { store, c, ofA, seal: "nodes/a/bundles/0000000002.sbwal" };
  }

  test("dryRun names the node and its keys, and leaves every object", async () => {
    const { store, ofA, seal } = await consolidatedDeadNode();
    const before = ofA();
    const opts = { graceMs: 0, now: () => Date.now() + 60_000, keepSeals: true };
    const dry = await sweepDeadNodeBundles(store, { ...opts, dryRun: true });
    expect(dry.prunedNodes).toEqual([]);
    expect(dry.deleted).toEqual([]);
    expect(dry.wouldPruneNodes).toEqual(["a"]);
    expect(dry.wouldDelete.slice().sort()).toEqual(before.filter((k) => k !== seal));
    expect(ofA()).toEqual(before);

    const real = await sweepDeadNodeBundles(store, opts);
    expect(real.prunedNodes).toEqual(["a"]);
    expect(real.deleted).toEqual(dry.wouldDelete);
    expect(real.wouldDelete).toEqual([]);
    expect(ofA()).toEqual([seal]);
  });

  test("seals of a pruned node go only when asked for, once old enough, and all at once", async () => {
    const { store, c, ofA, seal } = await consolidatedDeadNode();
    const week = 7 * 24 * 3_600_000;
    const t0 = Date.now();
    const sweep = (now: number, extra: Parameters<typeof sweepDeadNodeBundles>[1] = {}) =>
      sweepDeadNodeBundles(store, { graceMs: 0, now: () => now, keepSeals: true, ...extra });

    // The log is pruned in the sweep that also looks at seals: the seal is an hour old, so it stays.
    const first = await sweep(t0 + 3_600_000, { seals: { minAgeMs: week } });
    expect(first.prunedNodes).toEqual(["a"]);
    expect(first.seals).toEqual({ deleted: [], wouldDelete: [] });
    expect(ofA()).toEqual([seal]);

    // The next recovery still finds the node by its seal, seals its (now empty) log again and stores an empty tail.
    await c.node("c").wal(WS1, { isNodeDead: (id) => id === "a" }).recover(3, 2, 1);
    const reSeal = "nodes/a/bundles/0000000001.sbwal";
    expect(ofA()).toEqual([reSeal, seal, "nodes/a/recovered/0000000001.sbwal"]);

    // A week later, without `seals` nothing but the tail goes, as before.
    const later = t0 + week + 3_600_000;
    expect((await sweep(later)).deleted).toEqual(["nodes/a/recovered/0000000001.sbwal"]);
    expect(ofA()).toEqual([reSeal, seal]);

    // Only seals are left. While one of them is too young neither goes: the newest may be the one that fences.
    const oneYoung: ObjectStoreLike = {
      get: (key, o) => store.get(key, o),
      put: (key, body, o) => store.put(key, body, o),
      delete: (keys) => store.delete(keys),
      list: async (o) => {
        const page = await store.list(o);
        return { ...page, objects: page.objects.map((e) => (e.key === reSeal ? { ...e, lastModifiedMs: later - 1_000 } : e)) };
      },
    };
    const mixed = await sweepDeadNodeBundles(oneYoung, { graceMs: 0, now: () => later, keepSeals: true, seals: { minAgeMs: week } });
    expect(mixed.seals).toEqual({ deleted: [], wouldDelete: [] });
    expect(ofA()).toEqual([reSeal, seal]);
    // A dry run names both and keeps them.
    const dry = await sweep(later, { seals: { minAgeMs: week, dryRun: true } });
    expect(dry.seals).toEqual({ deleted: [], wouldDelete: [reSeal, seal] });
    expect(ofA()).toEqual([reSeal, seal]);
    // A node the caller does not consider dead keeps its seals.
    const alive = await sweep(later, { seals: { minAgeMs: 0 }, isNodeDead: () => false });
    expect(alive.seals.deleted).toEqual([]);
    expect(alive.skippedLive).toBe(3);
    // `logs: false` sweeps seals only: the live nodes' leases are not even read.
    const real = await sweep(later, { seals: { minAgeMs: week }, logs: false });
    expect(real).toMatchObject({ prunedNodes: [], deleted: [], skippedLive: 0, seals: { deleted: [reSeal, seal], wouldDelete: [] } });
    expect(ofA()).toEqual([]);
    expect(await store.head(nodeLeaseKey("b"))).not.toBeNull();

    // Nothing of the node is left to find: the next recovery does not touch `nodes/a`.
    await c.node("c").wal(WS1, { isNodeDead: (id) => id === "a" }).recover(4, 2, 1);
    expect(ofA()).toEqual([]);
  });

  test("a seal is never swept while its node has a lease, a bundle or a tail left", async () => {
    const { store, ofA } = await consolidatedDeadNode();
    const before = ofA();
    const far = Date.now() + 365 * 24 * 3_600_000;
    // The lease has run out, but not for as long as the sweep of the log asks: nothing is pruned, so the seal stays.
    const res = await sweepDeadNodeBundles(store, { graceMs: 2 * far, now: () => far, keepSeals: true, seals: { minAgeMs: 0 } });
    expect(res).toMatchObject({ prunedNodes: [], skippedYoung: 1, seals: { deleted: [], wouldDelete: [] } });
    expect(ofA()).toEqual(before);
    // The same for a node proven dead whose bundles are younger than that.
    const proven = await sweepDeadNodeBundles(store, {
      graceMs: 2 * far,
      now: () => far,
      keepSeals: true,
      isNodeDead: (id) => id === "a",
      seals: { minAgeMs: 0 },
    });
    expect(proven).toMatchObject({ prunedNodes: [], skippedYoung: 1, seals: { deleted: [], wouldDelete: [] } });
    expect(ofA()).toEqual(before);
    // A dry run of the log leaves the seal too, although it is old enough on its own.
    const dry = await sweepDeadNodeBundles(store, { graceMs: 0, now: () => far, keepSeals: true, dryRun: true, seals: { minAgeMs: 0 } });
    expect(dry.wouldPruneNodes).toEqual(["a"]);
    expect(dry.seals).toEqual({ deleted: [], wouldDelete: [] });
    expect(ofA()).toEqual(before);
    // Pruned and old enough in one sweep: the seal goes with the log.
    const real = await sweepDeadNodeBundles(store, { graceMs: 0, now: () => far, keepSeals: true, seals: { minAgeMs: 0 } });
    expect(real.prunedNodes).toEqual(["a"]);
    expect(real.seals.deleted).toEqual(["nodes/a/bundles/0000000002.sbwal"]);
    expect(ofA()).toEqual([]);
  });
});
