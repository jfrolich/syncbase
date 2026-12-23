import { expect, test } from "bun:test";
import { registerClusterCleanup, settled, startCluster, texts, trackCluster, until, write } from "./cluster-suite.ts";
import { rid } from "../../client/test/rid.ts";

registerClusterCleanup();

for (const mode of ["epoch", "follower"] as const) {
  test(`${mode} default compaction workers survive takeover after natural lease expiry`, async () => {
    const cluster = trackCluster(await startCluster(mode, {
      compactionWorker: undefined, isNodeAlive: () => undefined, leaseTtlMs: 1000, leaseRenewIntervalMs: 100,
    }));
    const workspace = "natural-expiry";
    const client = cluster.client(workspace, "alice");
    await client.connect();
    await write(client, rid("a"), "before");
    await until(() => settled(client) && texts(client).length === 1, "first durable write");
    const owner = cluster.ownerOf(workspace)!;
    expect(owner.compactionWorker).not.toBeNull();
    await cluster.crash(owner);
    await until(() => !!cluster.ownerOf(workspace), "unassisted TTL takeover", 15000);
    const next = cluster.ownerOf(workspace)!;
    expect(next).not.toBe(owner);
    expect(next.compactionWorker).not.toBeNull();
    await write(client, rid("b"), "after");
    await until(() => settled(client) && texts(client).length === 2, "post-takeover write");
    const fresh = cluster.client(workspace, "bob");
    await fresh.connect();
    expect(texts(fresh)).toEqual(texts(client));
  }, 30000);
}
