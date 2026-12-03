import { describe, expect, test } from "bun:test";
import type { NodeLeaseRecord, OwnershipRecord } from "../src/host-adapters.ts";
import { nodeLeaseKey, ownershipKey } from "../src/host-adapters.ts";
import {
  FORWARDED_BY_HEADER,
  NodeLeaseCoordinator,
  NodeLeaseLostError,
  type NodeLeaseCoordinatorOptions,
  forwardHttpRequest,
  rendezvousPickOwner,
  sweepExpiredNodeLeases,
} from "../src/node-lease-coordinator.ts";
import { FaultInjectingObjectStore, MemoryObjectStore, type ObjectStoreLike } from "../src/object-store.ts";

const WS = "workspaces/ws1";

function cluster(store: ObjectStoreLike = new MemoryObjectStore()) {
  const clock = { now: 1_000_000 };
  const lost: Array<{ nodeId: string; reason: string }> = [];
  const node = (nodeId: string, extra: Partial<NodeLeaseCoordinatorOptions> = {}) =>
    new NodeLeaseCoordinator({
      store,
      nodeId,
      ownerUrl: `http://${nodeId}:8787`,
      now: () => clock.now,
      autoRenew: false,
      onLeaseLost: (reason) => lost.push({ nodeId, reason }),
      ...extra,
    });
  const read = async <T>(key: string): Promise<T | null> => {
    const obj = await store.get(key);
    return obj && obj !== "not-modified" ? (JSON.parse(await obj.text()) as T) : null;
  };
  return { store, clock, lost, node, read };
}

describe("node lease", () => {
  test("is created with the TTL, renewed by CAS, and costs one object per node", async () => {
    const c = cluster();
    const a = c.node("a");
    expect(a.hasValidLease).toBe(false);
    await a.start();
    expect(a.hasValidLease).toBe(true);
    expect(await c.read<NodeLeaseRecord>(nodeLeaseKey("a"))).toEqual({
      nodeId: "a",
      ownerUrl: "http://a:8787",
      expiresAt: 1_000_000 + 15_000,
    });
    expect(a.renewIntervalMs).toBe(5_000);
    expect(a.leaseTtlMs).toBe(15_000);

    c.clock.now += 5_000;
    expect(await a.renew()).toBe(true);
    expect((await c.read<NodeLeaseRecord>(nodeLeaseKey("a")))!.expiresAt).toBe(1_005_000 + 15_000);
    expect(a.leaseExpiresAt).toBe(1_020_000);
    expect(c.lost).toEqual([]);
  });

  test("fail-stop: a lost CAS drops every owned workspace and calls onLeaseLost at once", async () => {
    const c = cluster();
    const a = c.node("a");
    await a.start();
    expect(await a.resolve(WS)).toEqual({ local: true, epoch: 1 });
    expect(await a.resolve("workspaces/ws2")).toEqual({ local: true, epoch: 1 });
    expect(a.ownedWorkspaces()).toHaveLength(2);

    // Something else rewrote the lease (a second process with the same node id).
    await c.store.put(nodeLeaseKey("a"), JSON.stringify({ nodeId: "a", ownerUrl: "http://other", expiresAt: 0 }));
    expect(await a.renew()).toBe(false);
    expect(c.lost).toEqual([{ nodeId: "a", reason: "conflict" }]);
    expect(a.hasValidLease).toBe(false);
    expect(a.ownedWorkspaces()).toEqual([]);
    await expect(a.resolve(WS)).rejects.toBeInstanceOf(NodeLeaseLostError);
    // Only once.
    expect(await a.renew()).toBe(false);
    expect(c.lost).toHaveLength(1);
  });

  test("fail-stop: a lease that ran out locally (GC pause) is lost before the next resolve answers", async () => {
    const c = cluster();
    const a = c.node("a");
    await a.start();
    await a.resolve(WS);
    c.clock.now += 15_000;
    await expect(a.resolve(WS)).rejects.toBeInstanceOf(NodeLeaseLostError);
    expect(c.lost).toEqual([{ nodeId: "a", reason: "expired" }]);
    expect(a.ownedWorkspaces()).toEqual([]);
  });

  test("a renewal whose response was dropped keeps the lease and the next renewal still wins its CAS", async () => {
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
    const c = cluster(fi);
    const a = c.node("a");
    await a.start();
    await a.resolve(WS);
    fi.inject({ op: "put", kind: "dropped-after-write", key: nodeLeaseKey("a") });
    c.clock.now += 5_000;
    expect(await a.renew()).toBe(true);
    expect(a.leaseExpiresAt).toBe(1_020_000);
    // A timeout that did not land leaves the old term standing.
    fi.inject({ op: "put", kind: "timeout", key: nodeLeaseKey("a") });
    c.clock.now += 5_000;
    expect(await a.renew()).toBe(true);
    expect(a.leaseExpiresAt).toBe(1_020_000);
    c.clock.now += 1_000;
    expect(await a.renew()).toBe(true);
    expect(a.leaseExpiresAt).toBe(1_026_000);
    expect(c.lost).toEqual([]);
    expect(await a.resolve(WS)).toEqual({ local: true, epoch: 1 });
  });

  test("renews on a timer and stops the timer once the lease is lost", async () => {
    const c = cluster();
    const timers: Array<{ fn: () => void; ms: number }> = [];
    const a = c.node("a", { autoRenew: true, setTimer: (fn, ms) => timers.push({ fn, ms }), clearTimer: () => {} });
    await a.start();
    expect(timers.map((t) => t.ms)).toEqual([5_000]);
    c.clock.now += 5_000;
    timers[0]!.fn();
    await new Promise((r) => setTimeout(r, 0));
    expect(a.leaseExpiresAt).toBe(1_020_000);
    expect(timers).toHaveLength(2);

    await c.store.delete(nodeLeaseKey("a"));
    timers[1]!.fn();
    await new Promise((r) => setTimeout(r, 0));
    expect(c.lost).toEqual([{ nodeId: "a", reason: "conflict" }]);
    expect(timers).toHaveLength(2);
  });
});

describe("workspace ownership (own.json)", () => {
  test("concurrent activation has exactly one winner; the losers forward to it", async () => {
    // Random delays reorder the racing conditional writes.
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore(), { delayMs: () => Math.random() * 3 });
    const c = cluster(fi);
    const nodes = ["a", "b", "c", "d", "e"].map((id) => c.node(id));
    await Promise.all(nodes.map((n) => n.start()));
    const results = await Promise.all(nodes.map((n) => n.resolve(WS)));
    const winners = results.filter((r) => r.local);
    expect(winners).toEqual([{ local: true, epoch: 1 }]);
    const winner = nodes[results.findIndex((r) => r.local)]!;
    for (const r of results) {
      if (!r.local) expect(r.ownerUrl).toBe(winner.ownerUrl);
    }
    expect(await c.read<OwnershipRecord>(ownershipKey(WS))).toEqual({
      nodeId: winner.nodeId,
      ownerUrl: winner.ownerUrl,
      epoch: 1,
    });
  });

  test("own.json is written once per activation and never renewed", async () => {
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
    const c = cluster(fi);
    const a = c.node("a");
    await a.start();
    const ownPuts: string[] = [];
    const put = fi.inner.put.bind(fi.inner);
    fi.inner.put = (key, body, opts) => {
      ownPuts.push(key);
      return put(key, body, opts);
    };
    for (let i = 0; i < 50; i++) await a.resolve(`workspaces/w${i}`);
    for (let round = 0; round < 10; round++) {
      c.clock.now += 5_000;
      expect(await a.renew()).toBe(true);
      for (let i = 0; i < 50; i++) expect(await a.resolve(`workspaces/w${i}`)).toEqual({ local: true, epoch: 1 });
    }
    // 50 activations plus 10 renewals of the single node lease: O(nodes), not O(workspaces).
    expect(ownPuts.filter((k) => k.endsWith("/own.json"))).toHaveLength(50);
    expect(ownPuts.filter((k) => k === nodeLeaseKey("a"))).toHaveLength(10);
  });

  test("a workspace whose owner's node lease expired is taken over with epoch + 1", async () => {
    const c = cluster();
    const [a, b, d] = [c.node("a"), c.node("b"), c.node("d")];
    await Promise.all([a.start(), b.start(), d.start()]);
    expect(await a.resolve(WS)).toEqual({ local: true, epoch: 1 });
    expect(await b.resolve(WS)).toEqual({ local: false, ownerUrl: "http://a:8787" });

    // `a` stops renewing; the others keep going.
    c.clock.now += 10_000;
    await Promise.all([b.renew(), d.renew()]);
    expect(await b.resolve(WS)).toEqual({ local: false, ownerUrl: "http://a:8787" });
    c.clock.now += 6_000;

    const [rb, rd] = await Promise.all([b.resolve(WS), d.resolve(WS)]);
    const locals = [rb, rd].filter((r) => r.local);
    expect(locals).toEqual([{ local: true, epoch: 2 }]);
    const winner = rb.local ? b : d;
    const loser = rb.local ? rd : rb;
    expect(loser).toEqual({ local: false, ownerUrl: winner.ownerUrl });
    expect(winner.takeoverInfo(WS)).toEqual({
      epoch: 2,
      previousNodeId: "a",
      previousOwnerUrl: "http://a:8787",
      previousEpoch: 1,
    });
    expect((await c.read<OwnershipRecord>(ownershipKey(WS)))!.epoch).toBe(2);
  });

  test("isNodeAlive === false takes over at once; anything else defers to the lease", async () => {
    const c = cluster();
    const health = new Map<string, boolean | undefined>();
    const a = c.node("a");
    const b = c.node("b", { isNodeAlive: (nodeId) => health.get(nodeId) });
    await Promise.all([a.start(), b.start()]);
    await a.resolve(WS);

    health.set("a", true);
    expect(await b.resolve(WS)).toEqual({ local: false, ownerUrl: "http://a:8787" });
    health.delete("a");
    expect(await b.resolve(WS)).toEqual({ local: false, ownerUrl: "http://a:8787" });

    // The cluster reports `a` dead while its lease has 15 s left: no TTL wait.
    health.set("a", false);
    const before = c.clock.now;
    expect(await b.resolve(WS)).toEqual({ local: true, epoch: 2 });
    expect(c.clock.now).toBe(before);
    expect(b.takeoverInfo(WS)?.previousNodeId).toBe("a");
  });

  test("graceful release hands over without a TTL wait and keeps the epoch monotonic", async () => {
    const c = cluster();
    const [a, b, d] = [c.node("a"), c.node("b"), c.node("d")];
    await Promise.all([a.start(), b.start(), d.start()]);
    expect(await a.resolve(WS)).toEqual({ local: true, epoch: 1 });

    // A release under a stale epoch changes nothing.
    await a.release(WS, 7);
    expect((await c.read<OwnershipRecord>(ownershipKey(WS)))!.nodeId).toBe("a");

    await a.release(WS, 1);
    expect(a.ownedWorkspaces()).toEqual([]);
    expect(await c.read<OwnershipRecord>(ownershipKey(WS))).toEqual({ nodeId: "", ownerUrl: "", epoch: 1 });
    const started = performance.now();
    expect(await b.resolve(WS)).toEqual({ local: true, epoch: 2 });
    expect(performance.now() - started).toBeLessThan(100);
    // A clean release leaves nobody to fence.
    expect(b.takeoverInfo(WS)).toMatchObject({ previousNodeId: null, previousEpoch: 1 });

    // Handoff to a named target: everyone else forwards there, and the target claims with epoch + 1.
    await b.release(WS, 2, { nodeId: "d", ownerUrl: "http://d:8787" });
    expect(await a.resolve(WS)).toEqual({ local: false, ownerUrl: "http://d:8787" });
    expect(await d.resolve(WS)).toEqual({ local: true, epoch: 3 });
    expect(await b.resolve(WS)).toEqual({ local: false, ownerUrl: "http://d:8787" });
  });

  test("stop({ release: true }) releases every workspace and removes the node lease", async () => {
    const c = cluster();
    const [a, b] = [c.node("a"), c.node("b")];
    await Promise.all([a.start(), b.start()]);
    await a.resolve(WS);
    await a.resolve("workspaces/ws2");
    expect((await b.liveNodes()).map((n) => n.nodeId)).toEqual(["a", "b"]);
    await a.stop({ release: true });
    expect(await c.read(nodeLeaseKey("a"))).toBeNull();
    expect((await b.liveNodes()).map((n) => n.nodeId)).toEqual(["b"]);
    expect(await b.resolve(WS)).toEqual({ local: true, epoch: 2 });
    expect(await b.resolve("workspaces/ws2")).toEqual({ local: true, epoch: 2 });
  });

  test("stop({ release: true }) during a renewal in flight still removes the node lease and leaves no timer", async () => {
    const mem = new MemoryObjectStore();
    // The renewal's PUT reaches the store at once; its answer is held back until `answer()`.
    let answer: (() => void) | null = null;
    const store: ObjectStoreLike = {
      get: (k, o) => mem.get(k, o),
      list: (o) => mem.list(o),
      delete: (k) => mem.delete(k),
      put: async (k, b, o) => {
        const res = await mem.put(k, b, o);
        if (hold && k === nodeLeaseKey("a")) await new Promise<void>((r) => (answer = r));
        return res;
      },
    };
    let hold = false;
    const c = cluster(store);
    const timers = new Set<() => void>();
    const a = c.node("a", {
      autoRenew: true,
      setTimer: (fn) => {
        timers.add(fn);
        return fn;
      },
      clearTimer: (h) => void timers.delete(h as () => void),
    });
    await a.start();
    expect(await a.resolve(WS)).toEqual({ local: true, epoch: 1 });
    expect(timers.size).toBe(1);

    hold = true;
    const [tick] = [...timers];
    timers.clear();
    tick!(); // the renewal timer fires
    await Bun.sleep(1);
    const stopping = a.stop({ release: true });
    await Bun.sleep(1);
    hold = false;
    answer!();
    await stopping;

    expect(await c.read<NodeLeaseRecord>(nodeLeaseKey("a"))).toBeNull();
    expect(await c.read<OwnershipRecord>(ownershipKey(WS))).toEqual({ nodeId: "", ownerUrl: "", epoch: 1 });
    expect(a.hasValidLease).toBe(false);
    // The renewal that finished during the stop did not re-arm the timer.
    await Bun.sleep(1);
    expect(timers.size).toBe(0);
    expect(c.lost).toEqual([]);
  });

  test("a restarted process with the same node id claims its old workspaces under a new epoch", async () => {
    const c = cluster();
    const a1 = c.node("a");
    await a1.start();
    expect(await a1.resolve(WS)).toEqual({ local: true, epoch: 1 });
    // The process dies; a new one starts under the same id before the lease expires.
    const a2 = c.node("a");
    await a2.start();
    expect(await a2.resolve(WS)).toEqual({ local: true, epoch: 2 });
    // The old process is fail-stopped by its next renewal.
    expect(await a1.renew()).toBe(false);
    expect(c.lost).toEqual([{ nodeId: "a", reason: "conflict" }]);
  });

  test("a cached remote owner is reused within remoteCacheTtlMs and dropped by invalidate", async () => {
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
    const c = cluster(fi);
    const a = c.node("a");
    const b = c.node("b", { remoteCacheTtlMs: 2_000 });
    await Promise.all([a.start(), b.start()]);
    await a.resolve(WS);
    await b.resolve(WS);
    fi.resetCounters();
    expect(await b.resolve(WS)).toEqual({ local: false, ownerUrl: "http://a:8787" });
    expect(fi.counters.get).toBe(0);
    b.invalidate(WS);
    await b.resolve(WS);
    expect(fi.counters.get).toBe(2); // own.json and the owner's node lease
    c.clock.now += 2_001;
    fi.resetCounters();
    await b.resolve(WS);
    expect(fi.counters.get).toBe(2);
  });

  test("hintRemote caches an owner without a store read; peekCachedRemote, resolve and peekOwnership answer from it", async () => {
    const fi = new FaultInjectingObjectStore(new MemoryObjectStore());
    const c = cluster(fi);
    const a = c.node("a");
    const b = c.node("b", { remoteCacheTtlMs: 2_000 });
    await Promise.all([a.start(), b.start()]);
    await a.resolve(WS);
    fi.resetCounters();

    expect(b.peekCachedRemote(WS)).toBeNull();
    b.hintRemote(WS, "http://a:8787/", "a");
    expect(b.peekCachedRemote(WS)).toEqual({ ownerUrl: "http://a:8787", nodeId: "a" });
    expect(await b.peekOwnership(WS)).toBe("remote");
    expect(await b.resolve(WS)).toEqual({ local: false, ownerUrl: "http://a:8787" });
    expect(fi.counters.get).toBe(0);

    // The entry expires after remoteCacheTtlMs, and the next question reads own.json again.
    c.clock.now += 1_999;
    expect(b.peekCachedRemote(WS)).not.toBeNull();
    c.clock.now += 1;
    expect(b.peekCachedRemote(WS)).toBeNull();
    expect(await b.peekOwnership(WS)).toBe("remote");
    expect(fi.counters.get).toBe(1);

    // A node id is optional, and an explicit TTL wins but never outlives the lease TTL.
    b.hintRemote(WS, "http://a:8787", undefined, 500);
    expect(b.peekCachedRemote(WS)).toEqual({ ownerUrl: "http://a:8787", nodeId: "" });
    c.clock.now += 500;
    expect(b.peekCachedRemote(WS)).toBeNull();
    await b.renew();
    b.hintRemote(WS, "http://a:8787", "a", 10 * b.leaseTtlMs);
    c.clock.now += b.leaseTtlMs - 1;
    expect(b.peekCachedRemote(WS)).not.toBeNull();
    c.clock.now += 1;
    expect(b.peekCachedRemote(WS)).toBeNull();
  });

  test("hintRemote ignores this node's own address, an empty address, a workspace it owns, and a node without a lease", async () => {
    const c = cluster();
    const a = c.node("a", { remoteCacheTtlMs: 2_000 });
    const b = c.node("b", { remoteCacheTtlMs: 2_000 });
    const off = c.node("off", { remoteCacheTtlMs: 0 });
    const unset = c.node("unset");

    // No lease yet.
    b.hintRemote(WS, "http://a:8787", "a");
    expect(b.peekCachedRemote(WS)).toBeNull();

    await Promise.all([a.start(), b.start(), off.start(), unset.start()]);
    b.hintRemote(WS, "", "a");
    b.hintRemote(WS, "http://b:8787", "b");
    b.hintRemote(WS, "http://b:8787///", "b");
    expect(b.peekCachedRemote(WS)).toBeNull();

    await a.resolve(WS);
    a.hintRemote(WS, "http://b:8787", "b");
    expect(a.peekCachedRemote(WS)).toBeNull();
    expect(await a.peekOwnership(WS)).toBe("local");
    expect(await a.resolve(WS)).toEqual({ local: true, epoch: 1 });

    // remoteCacheTtlMs 0 turns the cache off; unset, a hint lives for the lease TTL.
    off.hintRemote(WS, "http://a:8787", "a");
    expect(off.peekCachedRemote(WS)).toBeNull();
    unset.hintRemote(WS, "http://a:8787", "a");
    c.clock.now += unset.leaseTtlMs - 1;
    expect(unset.peekCachedRemote(WS)).not.toBeNull();
    c.clock.now += 1;
    expect(unset.peekCachedRemote(WS)).toBeNull();
  });

  test("invalidate, a lost lease and claiming the workspace all drop a hinted owner", async () => {
    const c = cluster();
    const a = c.node("a");
    const b = c.node("b", { remoteCacheTtlMs: 60_000, leaseTtlMs: 60_000 });
    await Promise.all([a.start(), b.start()]);
    await a.resolve(WS);

    b.hintRemote(WS, "http://a:8787", "a");
    b.invalidate(WS);
    expect(b.peekCachedRemote(WS)).toBeNull();

    // A wrong hint for a workspace this node then claims does not survive the claim.
    b.hintRemote("workspaces/free", "http://a:8787", "a");
    b.invalidate("workspaces/free");
    b.hintRemote("workspaces/free", "http://a:8787", "a");
    expect(await b.resolve("workspaces/free")).toEqual({ local: false, ownerUrl: "http://a:8787" });
    b.invalidate("workspaces/free");
    expect(await b.resolve("workspaces/free")).toEqual({ local: true, epoch: 1 });
    expect(b.peekCachedRemote("workspaces/free")).toBeNull();

    b.hintRemote(WS, "http://a:8787", "a");
    expect(b.peekCachedRemote(WS)).not.toBeNull();
    // Another process took the lease object: the next renewal fails and everything cached goes.
    await c.store.put(nodeLeaseKey("b"), JSON.stringify({ nodeId: "b", ownerUrl: "http://elsewhere", expiresAt: 0 }));
    expect(await b.renew()).toBe(false);
    expect(c.lost).toEqual([{ nodeId: "b", reason: "conflict" }]);
    expect(b.peekCachedRemote(WS)).toBeNull();
    b.hintRemote(WS, "http://a:8787", "a");
    expect(b.peekCachedRemote(WS)).toBeNull();
  });

  test("a workspacePrefix mapping decides where own.json lives", async () => {
    const c = cluster();
    const a = c.node("a", { workspacePrefix: (key) => `ab/workspaces/${key}` });
    await a.start();
    await a.resolve("ws9");
    expect((await c.read<OwnershipRecord>("ab/workspaces/ws9/own.json"))!.nodeId).toBe("a");
  });
});

describe("rendezvousPickOwner", () => {
  const nodes = ["a", "b", "c", "d", "e"].map((nodeId) => ({ nodeId, ownerUrl: `http://${nodeId}` }));
  const keys = Array.from({ length: 5_000 }, (_, i) => `workspaces/ws-${i}`);

  test("is deterministic, independent of node order, and null for an empty cluster", () => {
    expect(rendezvousPickOwner("workspaces/x", [])).toBeNull();
    const reversed = nodes.slice().reverse();
    for (const key of keys.slice(0, 500)) {
      const pick = rendezvousPickOwner(key, nodes);
      expect(pick).not.toBeNull();
      expect(rendezvousPickOwner(key, reversed)).toEqual(pick);
      expect(rendezvousPickOwner(key, nodes)).toEqual(pick);
    }
  });

  test("spreads workspaces evenly", () => {
    const counts = new Map<string, number>();
    for (const key of keys) {
      const id = rendezvousPickOwner(key, nodes)!.nodeId;
      counts.set(id, (counts.get(id) ?? 0) + 1);
    }
    expect(counts.size).toBe(5);
    for (const n of counts.values()) {
      expect(n).toBeGreaterThan(800); // 1,000 expected per node
      expect(n).toBeLessThan(1_200);
    }
  });

  test("removing or adding a node only moves the workspaces of that node", () => {
    const without = nodes.filter((n) => n.nodeId !== "c");
    const withExtra = [...nodes, { nodeId: "f", ownerUrl: "http://f" }];
    let movedToNew = 0;
    for (const key of keys) {
      const before = rendezvousPickOwner(key, nodes)!.nodeId;
      const after = rendezvousPickOwner(key, without)!.nodeId;
      if (before !== "c") expect(after).toBe(before);
      else expect(after).not.toBe("c");
      const grown = rendezvousPickOwner(key, withExtra)!.nodeId;
      if (grown !== before) {
        expect(grown).toBe("f");
        movedToNew++;
      }
    }
    // About one sixth moves to the new node.
    expect(movedToNew).toBeGreaterThan(650);
    expect(movedToNew).toBeLessThan(1_020);
  });
});

describe("forwardHttpRequest", () => {
  test("forwards method, path, query, headers and body to the owner and marks the hop", async () => {
    const seen: Array<{ url: string; method: string; headers: Headers; body: string }> = [];
    const fetchImpl = (async (input: string | URL | Request, init?: RequestInit) => {
      seen.push({
        url: String(input),
        method: init?.method ?? "GET",
        headers: new Headers(init?.headers),
        body: init?.body ? new TextDecoder().decode(init.body as ArrayBuffer) : "",
      });
      return new Response("from-owner", { status: 201, headers: { "x-owner": "b" } });
    }) as typeof fetch;

    const res = await forwardHttpRequest(
      "http://b:8787",
      new Request("http://a:8787/sync/mutate?ws=ws1&x=1", {
        method: "POST",
        headers: { authorization: "Bearer t", "content-type": "application/json" },
        body: JSON.stringify({ hello: "world" }),
      }),
      fetchImpl,
      { forwardedBy: "a" },
    );
    expect(res.status).toBe(201);
    expect(await res.text()).toBe("from-owner");
    expect(res.headers.get("x-owner")).toBe("b");
    expect(seen).toHaveLength(1);
    expect(seen[0]!.url).toBe("http://b:8787/sync/mutate?ws=ws1&x=1");
    expect(seen[0]!.method).toBe("POST");
    expect(seen[0]!.headers.get("authorization")).toBe("Bearer t");
    expect(seen[0]!.headers.get(FORWARDED_BY_HEADER)).toBe("a");
    expect(seen[0]!.body).toBe('{"hello":"world"}');

    // GET keeps no body, and an owner URL with a base path is respected.
    await forwardHttpRequest("http://b:8787/base/", new Request("http://a:8787/sync/delta?lastSeq=4"), fetchImpl);
    expect(seen[1]!.url).toBe("http://b:8787/base/sync/delta?lastSeq=4");
    expect(seen[1]!.body).toBe("");
    expect(seen[1]!.headers.get(FORWARDED_BY_HEADER)).toBe("syncbase-node");
  });

  test("loop prevention: a request that was already forwarded is answered 508 without another hop", async () => {
    let calls = 0;
    const fetchImpl = (async () => {
      calls++;
      return new Response("nope");
    }) as unknown as typeof fetch;
    const res = await forwardHttpRequest(
      "http://b:8787",
      new Request("http://a:8787/sync/mutate", { method: "POST", headers: { [FORWARDED_BY_HEADER]: "b" }, body: "{}" }),
      fetchImpl,
    );
    expect(res.status).toBe(508);
    expect(await res.json()).toEqual({ error: "forward-loop", forwardedBy: "b" });
    expect(calls).toBe(0);
  });

  test("two nodes that each think the other owns the workspace stop after one hop", async () => {
    // Node b forwards whatever it receives back to a; a's handler would forward to b again.
    const hops: string[] = [];
    const nodeB = async (req: Request) => {
      hops.push("b");
      return forwardHttpRequest("http://a:8787", req, fetchImpl);
    };
    const fetchImpl = (async (input: string | URL | Request, init?: RequestInit) => {
      const req = new Request(String(input), init);
      return String(input).startsWith("http://b") ? nodeB(req) : new Response("a");
    }) as typeof fetch;
    const res = await forwardHttpRequest("http://b:8787", new Request("http://a:8787/sync/mutate"), fetchImpl);
    expect(res.status).toBe(508);
    expect(hops).toEqual(["b"]);
  });

  test("an unreachable owner is a 502", async () => {
    const fetchImpl = (async () => {
      throw new Error("ECONNREFUSED");
    }) as unknown as typeof fetch;
    const res = await forwardHttpRequest("http://b:8787", new Request("http://a:8787/x"), fetchImpl);
    expect(res.status).toBe(502);
    expect(await res.json()).toMatchObject({ error: "owner-unreachable", ownerUrl: "http://b:8787" });
  });
});

describe("sweepExpiredNodeLeases", () => {
  test("deletes lease records expired past the grace, and leaves live and freshly expired ones", async () => {
    const c = cluster();
    const a = c.node("a");
    const b = c.node("b");
    const crashed = c.node("crashed");
    await a.start();
    await b.start();
    await crashed.start(); // expires at +15,000 and is never renewed
    await c.store.put("nodes/crashed/bundles/0000000001.sbwal", "not a lease");
    await c.store.put("nodes/garbled.json", "{");

    const sweep = (graceMs: number, isNodeDead?: (nodeId: string) => boolean) =>
      sweepExpiredNodeLeases(c.store, { graceMs, now: () => c.clock.now, ...(isNodeDead ? { isNodeDead } : {}) });

    // Nothing has expired: only the unreadable record goes.
    expect(await sweep(0)).toEqual({ deleted: ["nodes/garbled.json"], wouldDelete: [], skippedLive: 3, skippedYoung: 0 });

    c.clock.now += 14_000;
    expect(await a.renew()).toBe(true);
    expect(await b.renew()).toBe(true);
    c.clock.now += 2_000; // `crashed` expired 1,000 ms ago
    const probed: string[] = [];
    expect(
      await sweep(5_000, (id) => {
        probed.push(id);
        return false;
      }),
    ).toEqual({ deleted: [], wouldDelete: [], skippedLive: 2, skippedYoung: 1 });
    // The health check is only asked about the node whose lease ran out.
    expect(probed).toEqual(["crashed"]);

    c.clock.now += 4_000; // exactly the grace
    // A dry run names the record and leaves it.
    expect(await sweepExpiredNodeLeases(c.store, { graceMs: 5_000, now: () => c.clock.now, dryRun: true })).toEqual({
      deleted: [],
      wouldDelete: [nodeLeaseKey("crashed")],
      skippedLive: 2,
      skippedYoung: 0,
    });
    expect(await c.read(nodeLeaseKey("crashed"))).not.toBeNull();
    expect(await sweep(5_000)).toEqual({ deleted: [nodeLeaseKey("crashed")], wouldDelete: [], skippedLive: 2, skippedYoung: 0 });
    expect(await c.read(nodeLeaseKey("crashed"))).toBeNull();
    expect(await c.read(nodeLeaseKey("a"))).not.toBeNull();
    // Only lease records are touched.
    expect(await c.store.get("nodes/crashed/bundles/0000000001.sbwal")).not.toBeNull();
    expect((await a.liveNodes()).map((n) => n.nodeId)).toEqual(["a", "b"]);
  });

  test("a node proven dead loses its expired lease at once; a paused node whose record was swept fail-stops", async () => {
    const c = cluster();
    const a = c.node("a");
    const paused = c.node("paused");
    await a.start();
    await paused.start();
    expect((await paused.resolve(WS)).local).toBe(true);

    c.clock.now += 14_000;
    expect(await a.renew()).toBe(true);
    c.clock.now += 1_500;
    const res = await sweepExpiredNodeLeases(c.store, {
      graceMs: 60_000,
      now: () => c.clock.now,
      isNodeDead: (id) => id === "paused",
    });
    expect(res).toEqual({ deleted: [nodeLeaseKey("paused")], wouldDelete: [], skippedLive: 1, skippedYoung: 0 });

    // The paused node wakes up: it cannot renew, and owns nothing any more.
    expect(await paused.renew()).toBe(false);
    expect(c.lost).toEqual([{ nodeId: "paused", reason: "expired" }]);
    expect(paused.ownedWorkspaces()).toEqual([]);
  });
});
