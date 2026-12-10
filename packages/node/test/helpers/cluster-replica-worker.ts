/**
 * Child-process cluster replica entrypoint for `packages/node/test/process-chaos.test.ts`.
 * Runs one real `createClusterSyncbaseServer` in its own OS process so the test
 * harness can deliver real `SIGKILL` signals mid-write and verify zero lost
 * acknowledgements across OS process crashes.
 */

import { Model, field, model } from "@syncbase/client";
import type { AuthenticatedUser } from "@syncbase/runtime";
import { type ClusterWalMode, FileSystemObjectStore, createClusterSyncbaseServer } from "../../src/index.ts";

@model({ name: "Memo", loadStrategy: "instant" })
class Memo extends Model {
  @field() accessor text = "";
}

const GROUPS = ["team:all"];

function authenticate(req: Request): AuthenticatedUser | null {
  const header = req.headers.get("authorization");
  const token = header?.startsWith("Bearer ") ? header.slice(7) : new URL(req.url).searchParams.get("token");
  if (!token) return null;
  const [workspaceId, userId] = token.split("|");
  if (!workspaceId || !userId) return null;
  return { workspaceId, userId, syncGroups: GROUPS };
}

const objectDir = process.env.SYNCBASE_CHAOS_OBJECT_DIR;
const dataDir = process.env.SYNCBASE_CHAOS_DATA_DIR;
const nodeName = process.env.SYNCBASE_CHAOS_NODE_NAME ?? "node";
const walMode = (process.env.SYNCBASE_CHAOS_WAL_MODE ?? "follower") as ClusterWalMode;
const leaseTtlMs = Number(process.env.SYNCBASE_CHAOS_LEASE_TTL_MS ?? "1500");
const leaseRenewIntervalMs = Number(process.env.SYNCBASE_CHAOS_LEASE_RENEW_MS ?? "150");
const bundleFlushRaw = process.env.SYNCBASE_CHAOS_BUNDLE_FLUSH_MS;
const bundleFlushIntervalMs =
  bundleFlushRaw === "null" || bundleFlushRaw === undefined ? null : Number(bundleFlushRaw);

if (!objectDir || !dataDir) {
  throw new Error("SYNCBASE_CHAOS_OBJECT_DIR and SYNCBASE_CHAOS_DATA_DIR are required");
}

const server = await createClusterSyncbaseServer({
  models: [Memo],
  objectStore: new FileSystemObjectStore(objectDir),
  dataDir,
  nodeName,
  port: 0,
  authenticate,
  walMode,
  flushThresholdEvents: 1_000_000,
  flushThresholdBytes: 0,
  bundleFlushIntervalMs,
  leaseTtlMs,
  leaseRenewIntervalMs,
  shardRefreshMs: 50,
  idleEvictMs: 0,
  clusterSecret: "process-chaos-secret",
});

// Announce readiness as a single JSON line on stdout.
process.stdout.write(
  `${JSON.stringify({
    ready: true,
    url: server.url,
    nodeId: server.nodeId,
    pid: process.pid,
  })}\n`,
);

// Graceful shutdown on SIGTERM (SIGKILL bypasses this entirely).
let stopping = false;
process.on("SIGTERM", async () => {
  if (stopping) return;
  stopping = true;
  try {
    await server.stop({ release: true });
  } finally {
    process.exit(0);
  }
});
