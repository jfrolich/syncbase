/**
 * Wave 4C: Real multi-process OS `SIGKILL` cluster crash-failover chaos tests.
 *
 * Spawns 3 independent OS child processes (`bun run cluster-replica-worker.ts`)
 * sharing one real POSIX `FileSystemObjectStore`, drives live WebSocket writes,
 * sends an uncatchable OS `SIGKILL` to the active workspace owner while writes
 * exist ONLY in the unuploaded follower disk WAL (or epoch WAL), and verifies:
 *   1. Surviving OS processes detect the dead node lease, fence the dead owner,
 *      recover the follower tail, and keep serving writes with ZERO lost acks.
 *   2. A fresh client connecting after crash failover bootstraps every committed row.
 *   3. `verifyStore()` passes with zero integrity errors on the shared object store.
 */

import { afterEach, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Model, SyncedStore, WebSocketSyncTransport, field, model } from "@syncbase/client";
import { type OwnershipRecord, verifyStorage, workspaceStoragePrefix } from "@syncbase/runtime";
import { rid } from "../../client/test/rid.ts";
import { transportStore } from "../../client/test/transport-store.ts";
import { type ClusterWalMode, FileSystemObjectStore } from "../src/index.ts";

@model({ name: "Memo", loadStrategy: "instant" })
class Memo extends Model {
  @field() accessor text = "";
}

const GROUPS = ["team:all"];
const WORKER_PATH = path.resolve(import.meta.dir, "helpers/cluster-replica-worker.ts");

interface ChildReplica {
  proc: ReturnType<typeof Bun.spawn>;
  url: string;
  nodeId: string;
  pid: number;
  alive: boolean;
}

interface LbData {
  target: string;
  upstream?: WebSocket;
  queue: Array<string | Uint8Array<ArrayBuffer>>;
}

function startLoadBalancer(backends: () => string[]) {
  let next = 0;
  const pick = () => {
    const list = backends();
    return list[next++ % list.length]!;
  };
  const server = Bun.serve<LbData>({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req, srv) {
      const u = new URL(req.url);
      if (u.pathname === "/sync/ws") {
        if (!backends().length) return new Response("no live backend", { status: 503 });
        const target = `${pick().replace(/^http/, "ws")}${u.pathname}${u.search}`;
        return srv.upgrade(req, { data: { target, queue: [] } }) ? undefined : new Response("upgrade failed", { status: 400 });
      }
      const body = req.method === "GET" || req.method === "HEAD" ? undefined : await req.arrayBuffer();
      let last: Response | null = null;
      for (let attempt = 0; attempt < Math.max(1, backends().length * 2); attempt++) {
        try {
          const res = await fetch(`${pick()}${u.pathname}${u.search}`, { method: req.method, headers: req.headers, body });
          if (res.status < 500) return res;
          last = res;
        } catch {
          // Backend was SIGKILLed; retry on a surviving replica.
        }
      }
      return last ?? new Response("no live backend", { status: 503 });
    },
    websocket: {
      open(ws) {
        const upstream = new WebSocket(ws.data.target);
        upstream.binaryType = "arraybuffer";
        ws.data.upstream = upstream;
        upstream.addEventListener("open", () => {
          for (const msg of ws.data.queue) upstream.send(msg);
          ws.data.queue = [];
        });
        upstream.addEventListener("message", (ev) => {
          ws.send(typeof ev.data === "string" ? ev.data : new Uint8Array(ev.data as ArrayBuffer));
        });
        upstream.addEventListener("close", (ev) => {
          const code = ev.code >= 1000 && ev.code <= 4999 && ev.code !== 1004 && ev.code !== 1005 && ev.code !== 1006 ? ev.code : 1011;
          ws.close(code, ev.reason);
        });
        upstream.addEventListener("error", () => ws.close(1011));
      },
      message(ws, message) {
        const upstream = ws.data.upstream;
        const payload = typeof message === "string" ? message : new Uint8Array(message);
        if (upstream && upstream.readyState === WebSocket.OPEN) upstream.send(payload);
        else ws.data.queue.push(payload);
      },
      close(ws, code, reason) {
        const safe = code >= 1000 && code <= 4999 && code !== 1004 && code !== 1005 && code !== 1006 ? code : 1000;
        try {
          ws.data.upstream?.close(safe, reason);
        } catch {
          // ignore if upstream socket already terminated by SIGKILL
        }
      },
    },
  });
  return { url: `http://127.0.0.1:${server.port}`, stop: () => server.stop(true) };
}

async function spawnReplica(opts: {
  objectDir: string;
  dataDir: string;
  nodeName: string;
  walMode: ClusterWalMode;
}): Promise<ChildReplica> {
  const proc = Bun.spawn(["bun", "run", WORKER_PATH], {
    cwd: path.resolve(import.meta.dir, "../../.."),
    stdout: "pipe",
    stderr: "pipe",
    env: {
      ...process.env,
      SYNCBASE_CHAOS_OBJECT_DIR: opts.objectDir,
      SYNCBASE_CHAOS_DATA_DIR: opts.dataDir,
      SYNCBASE_CHAOS_NODE_NAME: opts.nodeName,
      SYNCBASE_CHAOS_WAL_MODE: opts.walMode,
      SYNCBASE_CHAOS_LEASE_TTL_MS: "1200",
      SYNCBASE_CHAOS_LEASE_RENEW_MS: "150",
      SYNCBASE_CHAOS_BUNDLE_FLUSH_MS: "null",
    },
  });

  const reader = proc.stdout.getReader();
  const decoder = new TextDecoder();
  let buf = "";
  const deadline = Date.now() + 12_000;
  try {
    while (Date.now() < deadline) {
      const { value, done } = await reader.read();
      if (done) {
        const errText = await new Response(proc.stderr).text();
        throw new Error(`replica ${opts.nodeName} exited prematurely: ${errText}`);
      }
      buf += decoder.decode(value, { stream: true });
      const nl = buf.indexOf("\n");
      if (nl !== -1) {
        const line = buf.slice(0, nl).trim();
        const msg = JSON.parse(line) as { ready: boolean; url: string; nodeId: string; pid: number };
        if (msg.ready) {
          reader.releaseLock();
          return { proc, url: msg.url, nodeId: msg.nodeId, pid: msg.pid, alive: true };
        }
      }
    }
    throw new Error(`timed out waiting for replica ${opts.nodeName} to become ready`);
  } catch (err) {
    try {
      proc.kill("SIGKILL");
    } catch {
      // ignore
    }
    throw err;
  }
}

async function until(cond: () => boolean | Promise<boolean>, what: string, timeoutMs = 15_000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(25);
  }
}

function readOwnership(objectDir: string, workspaceId: string): OwnershipRecord | null {
  const p = path.join(objectDir, workspaceStoragePrefix(workspaceId), "own.json");
  try {
    return JSON.parse(readFileSync(p, "utf8")) as OwnershipRecord;
  } catch {
    return null;
  }
}

async function writeMemo(s: SyncedStore, id: string, text: string): Promise<void> {
  await s.create(Memo, { text }, { id: rid(id), syncGroups: GROUPS }).save();
}

const settled = (s: SyncedStore) => s.pendingCount === 0 && s.provisionalMutationCount === 0;
const texts = (s: SyncedStore) =>
  s
    .all(Memo)
    .map((m) => m.text)
    .sort();

const cleanupTasks: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanupTasks.length > 0) {
    const fn = cleanupTasks.pop()!;
    await fn().catch(() => {});
  }
});

describe("Single-replica OS SIGKILL chaos (local WAL)", () => {
  test(
    "SIGKILL mid-stream with acknowledged writes only in the local WAL: a new process recovers every one of them",
    async () => {
      const rootDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-sigkill-solo-"));
      const objectDir = path.join(rootDir, "objects");
      const replicas: ChildReplica[] = [];
      const stores: SyncedStore[] = [];
      let lb: ReturnType<typeof startLoadBalancer> | null = null;
      cleanupTasks.push(async () => {
        for (const s of stores) s.disconnect();
        lb?.stop();
        for (const r of replicas) {
          if (!r.alive) continue;
          r.alive = false;
          r.proc.kill("SIGKILL");
          await r.proc.exited;
        }
        rmSync(rootDir, { recursive: true, force: true });
      });

      const first = await spawnReplica({ objectDir, dataDir: path.join(rootDir, "replica-0"), nodeName: "solo0", walMode: "follower" });
      replicas.push(first);
      lb = startLoadBalancer(() => replicas.filter((r) => r.alive).map((r) => r.url));
      const ws = "sigkill-solo";
      const alice = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: lb.url, token: `${ws}|alice`, userId: "alice" }),
        userId: "alice",
        syncGroups: GROUPS,
      });
      stores.push(alice);
      await alice.connect();

      const expected: string[] = [];
      for (let i = 0; i < 12; i++) {
        expected.push(`acked-${i}`);
        await writeMemo(alice, `a-${i}`, `acked-${i}`);
      }
      await until(() => settled(alice) && texts(alice).length === 12, "12 writes acknowledged");
      // No bundle upload (bundleFlushIntervalMs null) and no consolidation: the local WAL holds them alone.
      const nodeDir = path.join(new FileSystemObjectStore(objectDir).localWalDir, encodeURIComponent(first.nodeId));
      expect(readdirSync(nodeDir).filter((f) => f.endsWith(".sblog")).length).toBeGreaterThan(0);
      expect(existsSync(path.join(objectDir, "nodes", encodeURIComponent(first.nodeId), "bundles"))).toBe(false);

      // Keep writing and kill the owner in the middle of the stream: the client resends what was not acknowledged.
      for (let i = 0; i < 12; i++) {
        expected.push(`streamed-${i}`);
        void writeMemo(alice, `s-${i}`, `streamed-${i}`).catch(() => {});
        if (i === 6) {
          first.alive = false;
          first.proc.kill("SIGKILL");
          await first.proc.exited;
        }
        await Bun.sleep(5);
      }

      // A new process (its own data directory, a new node id) on the same objects recovers the dead node's tail.
      const second = await spawnReplica({ objectDir, dataDir: path.join(rootDir, "replica-1"), nodeName: "solo1", walMode: "follower" });
      replicas.push(second);
      await until(() => settled(alice) && texts(alice).length === 24, "every write after the restart", 20_000);
      expect(texts(alice)).toEqual(expected.slice().sort());
      const fresh = transportStore({
        models: [Memo],
        transport: new WebSocketSyncTransport({ baseUrl: second.url, token: `${ws}|bob`, userId: "bob" }),
        userId: "bob",
        syncGroups: GROUPS,
      });
      stores.push(fresh);
      await fresh.connect();
      await until(() => texts(fresh).length === 24, "a fresh client to bootstrap every write");
      expect(readOwnership(objectDir, ws)!.nodeId).toBe(second.nodeId);
      // The recovery stored the tail in the bucket, fenced the dead node, and dropped its log files.
      expect(readdirSync(path.join(objectDir, "nodes", encodeURIComponent(first.nodeId), "recovered")).length).toBe(1);
      expect(readdirSync(nodeDir)).toEqual(["fenced"]);

      for (const s of stores) s.disconnect();
      second.alive = false;
      second.proc.kill("SIGTERM");
      await second.proc.exited;
      const report = await verifyStorage(new FileSystemObjectStore(objectDir), { workspaceKeys: [workspaceStoragePrefix(ws)] });
      expect(report.issues).toEqual([]);
      expect(report.workspaces[0]!.flushedSeq).toBeGreaterThanOrEqual(24);
      // A graceful stop leaves no local WAL behind.
      expect(existsSync(path.join(new FileSystemObjectStore(objectDir).localWalDir, encodeURIComponent(second.nodeId)))).toBe(false);
    },
    45_000,
  );
});

for (const walMode of ["follower", "epoch"] as const) {
  describe(`Multi-process OS SIGKILL chaos (walMode="${walMode}")`, () => {
    test(
      "hard SIGKILL on workspace owner mid-stream preserves 100% of acknowledged writes and passes verifyStore",
      async () => {
        const rootDir = mkdtempSync(path.join(os.tmpdir(), `syncbase-sigkill-${walMode}-`));
        const objectDir = path.join(rootDir, "objects");
        const replicas: ChildReplica[] = [];
        const stores: SyncedStore[] = [];
        let lb: ReturnType<typeof startLoadBalancer> | null = null;

        cleanupTasks.push(async () => {
          for (const s of stores) s.disconnect();
          lb?.stop();
          await Promise.all(
            replicas.map(async (r) => {
              if (!r.alive) return;
              r.alive = false;
              try {
                r.proc.kill("SIGKILL");
                await r.proc.exited;
              } catch {
                // ignore
              }
            }),
          );
          rmSync(rootDir, { recursive: true, force: true });
        });

        for (let i = 0; i < 3; i++) {
          replicas.push(
            await spawnReplica({
              objectDir,
              dataDir: path.join(rootDir, `replica-${i}`),
              nodeName: `p${i}`,
              walMode,
            }),
          );
        }

        // Wait briefly for peer discovery across the 3 OS processes.
        await Bun.sleep(250);

        lb = startLoadBalancer(() => replicas.filter((r) => r.alive).map((r) => r.url));
        const ws = `sigkill-${walMode}`;

        const mkClient = (userId: string) => {
          const s = transportStore({
            models: [Memo],
            transport: new WebSocketSyncTransport({ baseUrl: lb!.url, token: `${ws}|${userId}`, userId }),
            userId,
            syncGroups: GROUPS,
          });
          stores.push(s);
          return s;
        };

        const alice = mkClient("alice");
        const bob = mkClient("bob");
        await alice.connect();
        await bob.connect();

        // Phase 1: commit 8 writes before SIGKILL (with bundleFlushIntervalMs=null, follower
        // mode keeps these ONLY on follower POSIX disks, NOT in objectDir bundles yet!).
        const expectedTexts: string[] = [];
        for (let i = 0; i < 8; i++) {
          const txt = `before-${i}`;
          expectedTexts.push(txt);
          const writer = i % 2 === 0 ? alice : bob;
          await writeMemo(writer, `m-before-${i}`, txt);
        }

        await until(
          () => settled(alice) && settled(bob) && texts(alice).length === 8 && texts(bob).length === 8,
          "initial 8 writes acknowledged on both clients",
        );

        const ownBefore = readOwnership(objectDir, ws);
        expect(ownBefore).not.toBeNull();
        const ownerReplica = replicas.find((r) => r.nodeId === ownBefore!.nodeId);
        expect(ownerReplica).toBeDefined();

        // Phase 2: deliver an uncatchable OS SIGKILL directly to the workspace owner process!
        ownerReplica!.alive = false;
        ownerReplica!.proc.kill("SIGKILL");
        await ownerReplica!.proc.exited;

        // Phase 3: write 8 more rows through the load balancer while surviving OS processes
        // detect lease expiry (~1.2s), seal the dead owner's bundle log, recover the follower
        // tail, and take over epoch 2.
        for (let i = 0; i < 8; i++) {
          const txt = `after-${i}`;
          expectedTexts.push(txt);
          const writer = i % 2 === 0 ? alice : bob;
          await writeMemo(writer, `m-after-${i}`, txt);
          await Bun.sleep(40);
        }

        const sortedExpected = expectedTexts.slice().sort();
        await until(
          () =>
            settled(alice) &&
            settled(bob) &&
            texts(alice).length === 16 &&
            texts(bob).length === 16,
          "all 16 writes converged across surviving OS replicas after SIGKILL failover",
          18_000,
        );

        expect(texts(alice)).toEqual(sortedExpected);
        expect(texts(bob)).toEqual(sortedExpected);

        // Ownership must have advanced to a strictly higher epoch on a surviving process.
        const ownAfter = readOwnership(objectDir, ws);
        expect(ownAfter).not.toBeNull();
        expect(ownAfter!.nodeId).not.toBe(ownerReplica!.nodeId);
        expect(ownAfter!.epoch).toBeGreaterThan(ownBefore!.epoch);

        // Phase 4: a brand-new client connecting post-failover must bootstrap all 16 rows.
        const carol = mkClient("carol");
        await carol.connect();
        await until(() => texts(carol).length === 16, "fresh client carol to bootstrap all 16 rows");
        expect(texts(carol)).toEqual(sortedExpected);

        // Phase 5: gracefully stop surviving replicas so the active owner flushes its hot
        // WAL cleanly to objectDir, then run `verifyStore` offline verifier!
        for (const s of stores) s.disconnect();
        await Promise.all(
          replicas
            .filter((r) => r.alive)
            .map(async (r) => {
              r.alive = false;
              r.proc.kill("SIGTERM");
              await r.proc.exited;
            }),
        );

        const report = await verifyStorage(new FileSystemObjectStore(objectDir), {
          workspaceKeys: [workspaceStoragePrefix(ws)],
        });
        expect(report.ok).toBe(true);
        expect(report.issues).toEqual([]);
        expect(report.workspaces.length).toBe(1);
        expect(report.workspaces[0]!.flushedSeq).toBe(16);
        expect(report.workspaces[0]!.rowsChecked).toBeGreaterThanOrEqual(16);
        expect(report.workspaces[0]!.segmentsChecked).toBeGreaterThanOrEqual(1);
      },
      35_000,
    );

    test(
      "cascading double-SIGKILL across two successive workspace owners loses zero acknowledged writes",
      async () => {
        const rootDir = mkdtempSync(path.join(os.tmpdir(), `syncbase-sigkill2-${walMode}-`));
        const objectDir = path.join(rootDir, "objects");
        const replicas: ChildReplica[] = [];
        const stores: SyncedStore[] = [];
        let lb: ReturnType<typeof startLoadBalancer> | null = null;

        cleanupTasks.push(async () => {
          for (const s of stores) s.disconnect();
          lb?.stop();
          await Promise.all(
            replicas.map(async (r) => {
              if (!r.alive) return;
              r.alive = false;
              try {
                r.proc.kill("SIGKILL");
                await r.proc.exited;
              } catch {
                // ignore
              }
            }),
          );
          rmSync(rootDir, { recursive: true, force: true });
        });

        for (let i = 0; i < 3; i++) {
          replicas.push(
            await spawnReplica({
              objectDir,
              dataDir: path.join(rootDir, `replica-${i}`),
              nodeName: `c${i}`,
              walMode,
            }),
          );
        }
        await Bun.sleep(250);

        lb = startLoadBalancer(() => replicas.filter((r) => r.alive).map((r) => r.url));
        const ws = `cascade-${walMode}`;

        const mkClient = (userId: string) => {
          const s = transportStore({
            models: [Memo],
            transport: new WebSocketSyncTransport({ baseUrl: lb!.url, token: `${ws}|${userId}`, userId }),
            userId,
            syncGroups: GROUPS,
          });
          stores.push(s);
          return s;
        };

        const alice = mkClient("alice");
        await alice.connect();

        // Wave 1 writes on owner #1
        const expected: string[] = [];
        for (let i = 0; i < 4; i++) {
          const txt = `w1-${i}`;
          expected.push(txt);
          await writeMemo(alice, `c1-${i}`, txt);
        }
        await until(() => settled(alice) && texts(alice).length === 4, "wave 1 acked");

        const own1 = readOwnership(objectDir, ws)!;
        const r1 = replicas.find((r) => r.nodeId === own1.nodeId)!;
        r1.alive = false;
        r1.proc.kill("SIGKILL");
        await r1.proc.exited;

        // Wave 2 writes trigger failover onto owner #2
        for (let i = 0; i < 4; i++) {
          const txt = `w2-${i}`;
          expected.push(txt);
          await writeMemo(alice, `c2-${i}`, txt);
          await Bun.sleep(30);
        }
        await until(
          () => {
            const own = readOwnership(objectDir, ws);
            return settled(alice) && texts(alice).length === 8 && own !== null && own.nodeId !== own1.nodeId;
          },
          "wave 2 acked on owner #2",
          18_000,
        );

        // Kill owner #2 with real OS SIGKILL! Only 1 surviving replica remains.
        const own2 = readOwnership(objectDir, ws)!;
        expect(own2.epoch).toBeGreaterThan(own1.epoch);
        const r2 = replicas.find((r) => r.nodeId === own2.nodeId)!;
        r2.alive = false;
        r2.proc.kill("SIGKILL");
        await r2.proc.exited;

        // A brand-new client connecting to the sole surviving 3rd OS process must
        // trigger recovery of owner #2's dead-node tail and observe ALL 8 acknowledged rows!
        const survivor = replicas.find((r) => r.alive)!;
        const fresh = transportStore({
          models: [Memo],
          transport: new WebSocketSyncTransport({ baseUrl: survivor.url, token: `${ws}|bob`, userId: "bob" }),
          userId: "bob",
          syncGroups: GROUPS,
        });
        stores.push(fresh);
        await fresh.connect();
        await until(() => texts(fresh).length === 8, "sole survivor recovers all 8 writes after double-SIGKILL", 18_000);
        expect(texts(fresh)).toEqual(expected.slice().sort());

        // Clean stop survivor and verify object store integrity
        for (const s of stores) s.disconnect();
        survivor.alive = false;
        survivor.proc.kill("SIGTERM");
        await survivor.proc.exited;

        const report = await verifyStorage(new FileSystemObjectStore(objectDir), {
          workspaceKeys: [workspaceStoragePrefix(ws)],
        });
        expect(report.ok).toBe(true);
        expect(report.issues).toEqual([]);
        expect(report.workspaces[0]!.flushedSeq).toBe(8);
      },
      45_000,
    );
  });
}
