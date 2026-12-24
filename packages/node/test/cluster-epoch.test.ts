/**
 * RFC 0002 Phase 5: 3-replica cluster tests for `walMode: "epoch"`,
 * speculative relay, and lease-expiry / lease-loss follow-up edges.
 */

import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { type ServerBatch, SyncedStore, WebSocketSyncTransport } from "@syncbase/client";
import { transportStore } from "../../client/test/transport-store.ts";
import {
  type NodeLeaseLostReason,
  type OwnershipRecord,
  nodeLeaseKey,
  workspaceStoragePrefix,
} from "@syncbase/runtime";
import {
  type ClusterSyncbaseServer,
  FileSystemObjectStore,
  createClusterSyncbaseServer,
} from "../src/index.ts";
import {
  GROUPS,
  Memo,
  authenticate,
  defineClusterModeSuite,
  registerClusterCleanup,
  settled,
  startCluster,
  startLoadBalancer,
  texts,
  trackCluster,
  until,
  write,
} from "./cluster-suite.ts";
import { rid } from "../../client/test/rid.ts";

registerClusterCleanup();

defineClusterModeSuite("epoch");

describe("3-replica cluster with speculativeRelay", () => {
  test("deltas reach a client on another replica stamped with durableSeq, and the watermark follows", async () => {
    const c = trackCluster(await startCluster("epoch", { speculativeRelay: true }));
    const ws = "speculative";
    const seed = c.client(ws, "bob", c.replicas[0]!.url);
    await seed.connect();
    await until(() => c.ownerOf(ws) !== undefined, "an owner to be claimed");
    const owner = c.ownerOf(ws)!;
    const other = c.replicas.find((r) => r !== owner)!;
    expect(owner.sequencer(ws)!.speculativeRelay).toBe(true);
    const reader = owner === c.replicas[0] ? seed : c.client(ws, "bob-owner", owner.url);
    const author = other === c.replicas[0] ? seed : c.client(ws, "alice", other.url);
    if (reader !== seed) await reader.connect();
    if (author !== seed) await author.connect();
    await until(() => owner.fanoutBus.shards(workspaceStoragePrefix(ws)).includes(other.url), "the fan-out replica to register");

    for (let i = 0; i < 5; i++) await write(author, rid(`s${i}`), `speculative ${i}`);
    await until(() => texts(reader).length === 5 && texts(author).length === 5, "the relayed writes");
    // Every write ends up durable: the author releases what it held, both watermarks reach the head.
    await until(() => settled(author) && author.durableSeq === 5 && reader.durableSeq === 5, "the durableSeq watermark on both replicas");
    expect(owner.sequencer(ws)!.durableSeq).toBe(5);
    expect(texts(author)).toEqual(texts(reader));
  });
});

describe("3-replica cluster follow-up edges", () => {
  test("TTL-only lease expiry triggers failover without an external isNodeAlive health probe", async () => {
    const c = trackCluster(await startCluster("epoch", {
      // No external health check: survivors must wait for the dead node's lease TTL to expire.
      isNodeAlive: () => undefined,
      leaseTtlMs: 350,
      leaseRenewIntervalMs: 70,
    }));
    const ws = "ttl-failover";
    const a = c.client(ws, "alice");
    await a.connect();
    for (let i = 0; i < 3; i++) await write(a, rid(`ttl-${i}`), `ttl ${i}`);
    await until(() => settled(a) && texts(a).length === 3, "writes before crash");

    const owner = c.ownerOf(ws)!;
    await c.crash(owner);

    // Expire only the crashed replica's lease, without waiting for reconnect backoff.
    const key = nodeLeaseKey(owner.nodeId);
    const lease = JSON.parse(await (await c.store.get(key))!.text());
    await c.store.put(key, JSON.stringify({ ...lease, expiresAt: Date.now() - 1 }));
    await until(() => c.ownerOf(ws) !== undefined, "TTL expiry takeover", 15_000);
    const next = c.ownerOf(ws)!;
    expect(next).not.toBe(owner);
    expect((await c.manifest(ws)).flushedSeq).toBe(3);

    await write(a, rid("ttl-3"), "after ttl failover");
    await until(() => settled(a) && texts(a).length === 4, "write after TTL failover");
    const fresh = c.client(ws, "bob");
    await fresh.connect();
    expect(texts(fresh)).toEqual(texts(a));
  }, 30_000);

  test("onLeaseLost drops owned workspaces, closes sockets, fails /health, and lets survivors take over", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-cluster-lease-lost-"));
    const inner = new FileSystemObjectStore(path.join(dir, "bucket"));
    const lostEvents: Array<{ nodeId: string; reason: NodeLeaseLostReason }> = [];
    const replicas: ClusterSyncbaseServer[] = [];
    const clients: SyncedStore[] = [];
    try {
      for (let i = 0; i < 3; i++) {
        const replica = await createClusterSyncbaseServer({
          models: [Memo],
          objectStore: inner,
          dataDir: path.join(dir, `replica-${i}`),
          nodeName: `r${i}`,
          port: 0,
          authenticate,
          walMode: "epoch",
          flushThresholdEvents: 1_000_000,
          flushThresholdBytes: 0,
          leaseRenewIntervalMs: 70,
          leaseTtlMs: 350,
          shardRefreshMs: 40,
          idleEvictMs: 0,
          clusterSecret: "cluster-test-secret",
          onLeaseLost: (reason) => lostEvents.push({ nodeId: replica.nodeId, reason }),
        });
        replicas.push(replica);
      }
      await Promise.all(replicas.map((r) => r.refreshPeers()));

      const ws = "lease-lost";
      const lb = startLoadBalancer(() => replicas.map((r) => r.url));
      try {
        const client = transportStore({
          models: [Memo],
          transport: new WebSocketSyncTransport({
            baseUrl: lb.url,
            token: `${ws}|alice`,
            userId: "alice",
            reconnectBaseDelayMs: 15,
          }),
          userId: "alice",
          syncGroups: GROUPS,
        });
        clients.push(client);
        await client.connect();
        await write(client, rid("before-loss"), "still alive");
        await until(() => settled(client) && texts(client).length === 1, "initial write");

        const owner = replicas.find((r) => r.ownedWorkspaceIds().includes(ws))!;
        expect(owner).toBeDefined();

        // Delete the owner's lease object so its next If-Match renewal conflicts and loses the lease.
        await inner.delete(nodeLeaseKey(owner.nodeId));

        await until(
          () => lostEvents.some((e) => e.nodeId === owner.nodeId),
          "onLeaseLost to fire on the partitioned owner",
          10_000,
        );
        expect(owner.ownedWorkspaceIds()).toEqual([]);
        expect(owner.socketCount(ws)).toBe(0);
        expect((await fetch(`${owner.url}/health`)).status).toBe(503);

        // Surviving replicas still take over cleanly and preserve the acknowledged write.
        await until(
          () => replicas.some((r) => r !== owner && r.ownedWorkspaceIds().includes(ws)),
          "a healthy replica to take over after lease loss",
          10_000,
        );
        await write(client, rid("after-loss"), "on survivor");
        await until(() => settled(client) && texts(client).length === 2, "write on survivor");
      } finally {
        lb.stop();
      }
    } finally {
      for (const s of clients) s.disconnect();
      await Promise.allSettled(replicas.map((r) => r.stop({ release: false })));
      rmSync(dir, { recursive: true, force: true });
    }
  }, 30_000);

  test("a replica that loses its lease leaves own.json naming it (its WAL tail is unflushed), so a survivor's delta never answers below the committed head", async () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-cluster-lease-lost-read-"));
    const inner = new FileSystemObjectStore(path.join(dir, "bucket"));
    const lost: string[] = [];
    const replicas: ClusterSyncbaseServer[] = [];
    const clients: SyncedStore[] = [];
    try {
      for (let i = 0; i < 3; i++) {
        const replica = await createClusterSyncbaseServer({
          models: [Memo],
          objectStore: inner,
          dataDir: path.join(dir, `replica-${i}`),
          nodeName: `r${i}`,
          port: 0,
          authenticate,
          walMode: "epoch",
          flushThresholdEvents: 1_000_000,
          flushThresholdBytes: 0,
          leaseRenewIntervalMs: 70,
          leaseTtlMs: 350,
          shardRefreshMs: 40,
          idleEvictMs: 0,
          clusterSecret: "cluster-test-secret",
          onLeaseLost: () => lost.push(replica.nodeId),
        });
        replicas.push(replica);
      }
      await Promise.all(replicas.map((r) => r.refreshPeers()));
      const ws = "lease-lost-read";
      const client = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: replicas[0]!.url, token: `${ws}|alice`, userId: "alice", reconnectBaseDelayMs: 15 }),
        userId: "alice",
        syncGroups: GROUPS,
      });
      clients.push(client);
      await client.connect();
      await write(client, rid("only"), "in the WAL");
      await until(() => settled(client), "the write to be acknowledged");
      // No socket left to reconnect and trigger a takeover: only the reads below reach the survivors.
      client.disconnect();
      const owner = replicas.find((r) => r.ownedWorkspaceIds().includes(ws))!;
      const ownKey = `${workspaceStoragePrefix(ws)}/own.json`;
      const ownership = async () => JSON.parse(await (await inner.get(ownKey))!.text()) as OwnershipRecord;
      expect((await ownership()).nodeId).toBe(owner.nodeId);

      await inner.delete(nodeLeaseKey(owner.nodeId));
      await until(() => lost.includes(owner.nodeId), "onLeaseLost on the owner", 10_000);
      // Before the fix the dropped workspace was released (nodeId "") without a flush.
      await Bun.sleep(60);
      expect((await ownership()).nodeId).toBe(owner.nodeId);

      const survivor = replicas.find((r) => r !== owner)!;
      const res = await fetch(`${survivor.url}/sync/delta?lastSeq=1`, { headers: { authorization: `Bearer ${ws}|probe` } });
      expect(res.status).toBe(200);
      const delta = (await res.json()) as ServerBatch;
      expect(delta.rebootstrapRequired ?? false).toBe(false);
      expect(delta.headSeq).toBe(1);
    } finally {
      for (const s of clients) s.disconnect();
      await Promise.allSettled(replicas.map((r) => r.stop({ release: false })));
      rmSync(dir, { recursive: true, force: true });
    }
  }, 30_000);
});
