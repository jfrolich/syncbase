/**
 * `syncbase serve`: flag and environment parsing, schema loading, and real
 * servers started through `startSyncbaseServe` (standalone, and two cluster
 * replicas over one object directory), plus the CLI process itself for the
 * signal and lease-loss exit codes.
 */

import { afterAll, afterEach, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readdirSync, rmSync, unlinkSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { signSyncbaseToken } from "@syncbase/runtime";
import { SyncedStore, WebSocketSyncTransport, buildSchemaDescriptor } from "@syncbase/client";
import { transportStore } from "../../client/test/transport-store.ts";
import { createLockfile, parseSchemaFromTypeScript, writeLockfile } from "@syncbase/schema";
import { FileSystemObjectStore } from "@syncbase/node";
import { startMockS3 } from "../../node/test/mock-s3.ts";
import { runCli } from "../src/index.ts";
import {
  ServeStartupError,
  ServeUsageError,
  type SyncbaseServeHandle,
  loadServeSchema,
  parseServeConfig,
  runDiagnose,
  startSyncbaseServe,
} from "../src/serve.ts";
import { Memo, shout } from "./fixtures/memo-models.ts";
import { rid } from "../../client/test/rid.ts";

const SCHEMA = path.join(import.meta.dir, "fixtures/memo-models.ts");
const CLI = path.join(import.meta.dir, "../src/index.ts");
const GROUPS = ["team:all"];
const SECRET = "serve-test-jwt-secret";

// Pre-generated lockfile of `SCHEMA`: tests that do not exercise `.ts` parsing or
// command handlers use it to skip running `tsrs` on every server start.
const sharedLockDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-serve-lock-"));
const LOCK_SCHEMA = path.join(sharedLockDir, "syncbase.lock.json");
writeLockfile(LOCK_SCHEMA, createLockfile(await parseSchemaFromTypeScript(SCHEMA), { source: SCHEMA }));
afterAll(() => rmSync(sharedLockDir, { recursive: true, force: true }));

async function until(cond: () => boolean | Promise<boolean>, what: string, timeoutMs = 8_000): Promise<void> {
  const start = Date.now();
  while (!(await cond())) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(3);
  }
}

const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) await fn();
});

function tmpDir(): string {
  const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-serve-"));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

const quiet = { env: {}, log: () => {}, logError: () => {} };

async function serve(argv: string[], opts: Parameters<typeof startSyncbaseServe>[1] = {}): Promise<SyncbaseServeHandle> {
  const handle = await startSyncbaseServe(argv, { ...quiet, ...opts });
  cleanups.push(() => handle.stop({ release: false }).catch(() => {}));
  return handle;
}

function client(baseUrl: string, token: string, userId: string): SyncedStore {
  const store = transportStore({
    models: [Memo],
    commands: [shout],
    transport: new WebSocketSyncTransport({ baseUrl, token, userId, reconnectBaseDelayMs: 15 }),
    userId,
    syncGroups: GROUPS,
  });
  cleanups.push(() => store.dispose());
  return store;
}

const token = (sub: string, workspaceId: string, secret = SECRET) =>
  signSyncbaseToken({ sub, workspaceId, syncGroups: GROUPS }, secret);

const texts = (s: SyncedStore) =>
  s
    .all(Memo)
    .map((m) => m.text)
    .sort();

function usageError(argv: string[], env: Record<string, string> = {}): string {
  try {
    parseServeConfig(argv, env);
  } catch (err) {
    expect(err).toBeInstanceOf(ServeUsageError);
    return (err as Error).message;
  }
  throw new Error(`expected a usage error for: ${argv.join(" ")}`);
}

describe("syncbase serve: flags and environment", () => {
  test("defaults: a cluster replica on 0.0.0.0:8080 with the follower WAL and objects on disk", () => {
    const config = parseServeConfig(["--schema", "models.ts", "--jwt-secret", "s"], {});
    expect(config).toEqual({
      mode: "cluster",
      schemaPath: path.resolve("models.ts"),
      port: 8080,
      hostname: "0.0.0.0",
      dataDir: path.resolve(".syncbase-data"),
      walMode: "follower",
      objectDir: path.resolve(".syncbase-data/objects"),
      skipStoreProbe: false,
      jwtSecret: "s",
      devAuth: false,
      clusterPeers: [],
      workspaceId: "default",
    });
  });

  test("environment variables fill in what no flag gives, and flags win", () => {
    const env = {
      PORT: "9001",
      HOST: "10.0.0.5",
      SYNCBASE_ADVERTISE_URL: "http://replica-a.internal:9001/",
      SYNCBASE_DATA_DIR: "/var/lib/syncbase",
      SYNCBASE_WAL_MODE: "epoch",
      SYNCBASE_JWT_SECRET: "env-secret",
      SYNCBASE_CLUSTER_PEERS: "http://b:9001/, http://c:9001",
      SYNCBASE_CLUSTER_SECRET: "cluster-secret",
      SYNCBASE_NODE_NAME: "replica-a",
      S3_BUCKET: "bucket",
      S3_ENDPOINT: "https://account.r2.cloudflarestorage.com",
      AWS_ACCESS_KEY_ID: "key",
      AWS_SECRET_ACCESS_KEY: "secret",
      S3_PREFIX: "prod",
    };
    const fromEnv = parseServeConfig(["--schema", "/app/models.ts"], env);
    expect(fromEnv).toMatchObject({
      mode: "cluster",
      port: 9001,
      hostname: "10.0.0.5",
      advertiseUrl: "http://replica-a.internal:9001",
      dataDir: "/var/lib/syncbase",
      walMode: "epoch",
      jwtSecret: "env-secret",
      devAuth: false,
      clusterPeers: ["http://b:9001", "http://c:9001"],
      clusterSecret: "cluster-secret",
      nodeName: "replica-a",
      s3: {
        bucket: "bucket",
        endpoint: "https://account.r2.cloudflarestorage.com",
        region: "auto",
        accessKeyId: "key",
        secretAccessKey: "secret",
        keyPrefix: "prod",
      },
    });

    const flagged = parseServeConfig(
      [
        "--schema", "/app/models.ts",
        "--mode", "standalone",
        "--port", "0",
        "--hostname", "127.0.0.1",
        "--wal-mode", "follower",
        "--jwt-secret", "flag-secret",
        "--s3-region", "eu-west-1",
        "--s3-bucket", "other",
        "--cluster-peers", "http://d:1",
        "--idle-evict-ms", "0",
        "--gc-interval-ms", "30000",
        "--checkpoint-lifetime-ms", "60000",
        "--gc-wal-seals", "delete",
        "--gc-wal-seals-min-age-ms", "86400000",
        "--key-prefix-mode", "hashed",
        "--workspace", "acme",
      ],
      env,
    );
    expect(flagged).toMatchObject({
      mode: "standalone",
      port: 0,
      hostname: "127.0.0.1",
      walMode: "follower",
      jwtSecret: "flag-secret",
      clusterPeers: ["http://d:1"],
      idleEvictMs: 0,
      gcIntervalMs: 30_000,
      checkpointLifetimeMs: 60_000,
      gcWalSeals: "delete",
      gcWalSealsMinAgeMs: 86_400_000,
      keyPrefixMode: "hashed",
      workspaceId: "acme",
    });
    expect(flagged.s3).toMatchObject({ bucket: "other", region: "eu-west-1", keyPrefix: "prod" });

    // Without a bucket the objects go to --object-dir, which local replicas share.
    const local = parseServeConfig(["--schema", "m.ts", "--dev-auth", "--data-dir", "/tmp/a", "--object-dir", "/tmp/shared"], {});
    expect(local).toMatchObject({ devAuth: true, dataDir: "/tmp/a", objectDir: "/tmp/shared" });
    expect(local.s3).toBeUndefined();
    expect(local.jwtSecret).toBeUndefined();
  });

  test("refuses to start without authentication, without a schema, or with a bad mode", () => {
    const ok = ["--schema", "m.ts", "--jwt-secret", "s"];
    expect(usageError(["--schema", "m.ts"])).toContain("no authentication");
    // `--dev-auth` is never implied: not by an environment variable either.
    expect(usageError(["--schema", "m.ts"], { SYNCBASE_DEV_AUTH: "1", DEV_AUTH: "true" })).toContain("no authentication");
    expect(usageError(["--schema", "m.ts", "--dev-auth", "--jwt-secret", "s"])).toContain("exclude each other");
    expect(usageError(["--schema", "m.ts", "--dev-auth"], { SYNCBASE_JWT_SECRET: "s" })).toContain("exclude each other");
    expect(usageError(["--jwt-secret", "s"])).toContain("--schema <path> is required");
    expect(usageError([...ok, "--mode", "primary"])).toContain("--mode must be cluster or standalone");
    expect(usageError([...ok, "--wal-mode", "custom"])).toContain("--wal-mode must be follower or epoch");
    expect(usageError(ok, { SYNCBASE_WAL_MODE: "sqlite" })).toContain("--wal-mode must be follower or epoch");
    expect(usageError([...ok, "--key-prefix-mode", "md5"])).toContain("--key-prefix-mode must be plain or hashed");
    expect(usageError([...ok, "--port", "eighty"])).toContain("--port must be a whole number");
    expect(usageError([...ok, "--port", "70000"])).toContain("--port must be a whole number");
    expect(usageError([...ok, "--gc-interval-ms", "-5"])).toContain("--gc-interval-ms");
    expect(usageError([...ok, "--gc-wal-seals", "yes"])).toContain("--gc-wal-seals must be dry-run or delete or off");
    expect(usageError([...ok, "--gc-wal-seals-min-age-ms", "7d"])).toContain("--gc-wal-seals-min-age-ms must be a whole number");
    expect(usageError([...ok, "--advertise", "replica-a:8080"])).toContain("--advertise must be an http(s) URL");
    expect(usageError([...ok, "--s3-bucket", "b"])).toContain("--s3-endpoint");
    expect(usageError([...ok, "--s3-bucket", "b", "--s3-endpoint", "http://s3"])).toContain("--s3-access-key");
    expect(usageError([...ok, "--s3-bucket", "b", "--object-dir", "/tmp/x"])).toContain("exclude each other");
    expect(usageError([...ok, "--prot", "1"])).toContain("unknown flag --prot");
    expect(usageError([...ok, "--port"])).toContain("--port needs a value");
  });

  test("startSyncbaseServe rejects bad flags and an unreadable schema before it binds a port", async () => {
    await expect(startSyncbaseServe(["--schema", SCHEMA], quiet)).rejects.toThrow(ServeUsageError);
    await expect(startSyncbaseServe(["--jwt-secret", "s"], quiet)).rejects.toThrow("--schema <path> is required");
    await expect(
      startSyncbaseServe(["--schema", path.join(tmpDir(), "nope.ts"), "--jwt-secret", "s"], quiet),
    ).rejects.toThrow("cannot load the schema");
  });
});

describe("syncbase serve: schema loading", () => {
  test("a TypeScript module gives the descriptor of its @model classes and its command handlers; a lockfile the same descriptor", async () => {
    const fromTs = await loadServeSchema(SCHEMA);
    expect(fromTs.schema).toEqual(buildSchemaDescriptor([Memo]));
    expect(fromTs.models).toBeUndefined();
    expect(fromTs.commands).toEqual([shout]); // exported once on its own and once in an array
    expect(fromTs.ir?.schemaVersion).toBe(1);

    const fromLock = await loadServeSchema(LOCK_SCHEMA);
    expect(fromLock.schema).toEqual(fromTs.schema);
    expect(fromLock.commands).toBeUndefined();
  });
});

describe("syncbase serve --mode standalone", () => {
  test("--server loads authenticated routes and server commands ahead of shared handlers", async () => {
    const app = path.join(import.meta.dir, "fixtures/memo-server.ts");
    expect(usageError(["--server", app, "--schema", SCHEMA, "--dev-auth"])).toContain("choose either");
    const { url } = await serve(["--mode", "standalone", "--server", app, "--hostname", "127.0.0.1",
      "--port", "0", "--data-dir", tmpDir(), "--jwt-secret", SECRET]);
    const headers = { authorization: `Bearer ${await token("alice", "default")}` };
    expect((await fetch(`${url}/me`)).status).toBe(401);
    expect(await (await fetch(`${url}/me`, { headers })).text()).toBe("alice");
    const op = { op: "command", name: "shout", model: "Memo", id: rid("m"), payload: { suffix: "!" } };
    const body = JSON.stringify({ mutations: [{ localSeq: 1, clientEventId: "one", op }] });
    const response = await fetch(`${url}/sync/mutate`, { headers, method: "POST", body });
    expect(await response.json()).toMatchObject({ events: [], headSeq: 0, ackedClientEventIds: ["one"] });
    const delta = await fetch(`${url}/sync/delta?lastSeq=0`, { headers });
    expect(await delta.json()).toMatchObject({ events: [{ op: { fields: { text: "alice" } } }] });
  });

  test("files on disk are private by default, including empty files", async () => {
    const { url } = await serve(
      ["--mode", "standalone", "--schema", LOCK_SCHEMA, "--port", "0", "--data-dir", tmpDir(), "--jwt-secret", SECRET],
      { env: { SYNCBASE_MAX_FILE_BYTES: "3", HOST: "127.0.0.1" } },
    );
    const alice = client(url, await token("alice", "default"), "alice");
    const bob = client(url, await token("bob", "default"), "bob");
    const file = await alice.files.upload(new Blob());
    expect(file).toMatchObject({ size: 0, syncGroups: [], contentType: "application/octet-stream" });
    expect((await alice.files.download(file.id)).size).toBe(0);
    await expect(bob.files.download(file.id)).rejects.toMatchObject({ status: 404 });
    await expect(bob.files.signedUrl(file.id)).rejects.toMatchObject({ status: 404 });
    const link = await alice.files.signedUrl(file.id);
    expect((await fetch(link)).status).toBe(200);
    expect((await fetch(link, { method: "DELETE" })).status).toBe(403);
    expect((await fetch(link.replace("?", "/sign?"), { method: "POST" })).status).toBe(403);
    await expect(alice.files.signedUrl(file.id, { expiresInSeconds: 0 })).rejects.toMatchObject({ status: 400 });
    await expect(alice.files.signedUrl(file.id, { expiresInSeconds: 3601 })).rejects.toMatchObject({ status: 400 });
    await expect(alice.files.upload(new Uint8Array(4))).rejects.toMatchObject({ status: 413 });
  });

  test("serves /health and JWT-authenticated HTTP and WebSocket sync from a lockfile schema", async () => {
    const dir = tmpDir();
    const lines: string[] = [];
    const handle = await serve(
      ["--mode", "standalone", "--schema", LOCK_SCHEMA, "--port", "0", "--hostname", "127.0.0.1", "--workspace", "acme"],
      // The data directory and the secret come from the environment.
      { env: { SYNCBASE_DATA_DIR: path.join(dir, "data"), SYNCBASE_JWT_SECRET: SECRET }, log: (l) => lines.push(l) },
    );
    expect(handle.mode).toBe("standalone");
    expect(handle.port).toBeGreaterThan(0);
    expect(lines).toHaveLength(1);
    expect(lines[0]).toContain(`standalone workspace "acme" on ${handle.url}`);

    const health = await fetch(`${handle.url}/health`);
    expect(health.status).toBe(200);
    expect(await health.json()).toMatchObject({ ok: true, workspaceId: "acme", headSeq: 0 });

    // No token, a token signed with another secret, and a token for another workspace are all refused.
    expect((await fetch(`${handle.url}/sync/bootstrap`)).status).toBe(401);
    const bearer = (t: string) => ({ headers: { authorization: `Bearer ${t}` } });
    expect((await fetch(`${handle.url}/sync/bootstrap`, bearer(await token("mallory", "acme", "wrong")))).status).toBe(401);
    expect((await fetch(`${handle.url}/sync/bootstrap`, bearer(await token("mallory", "other")))).status).toBe(401);
    // `--dev-auth` was not passed: naming a user is not enough.
    expect((await fetch(`${handle.url}/sync/bootstrap?user=alice&workspace=acme`, { headers: { "x-user": "alice" } })).status).toBe(401);

    const alice = client(handle.url, await token("alice", "acme"), "alice");
    const bob = client(handle.url, await token("bob", "acme"), "bob");
    await alice.connect();
    await bob.connect();
    await alice.create(Memo, { text: "over the socket" }, { id: rid("m1"), syncGroups: GROUPS }).save();
    await until(() => bob.get(Memo, rid("m1")) !== undefined, "the socket write on the other client");

    // A mutation over plain HTTP reaches both sockets too.
    const res = await fetch(`${handle.url}/sync/mutate`, {
      method: "POST",
      headers: { authorization: `Bearer ${await token("carol", "acme")}`, "content-type": "application/json" },
      body: JSON.stringify({
        mutations: [
          {
            localSeq: 1,
            clientEventId: "serve-http-1",
            op: { op: "put", model: "Memo", id: rid("m2"), fields: { text: "over HTTP" }, syncGroups: GROUPS },
          },
        ],
      }),
    });
    expect(res.status).toBe(200);
    await until(() => texts(alice).length === 2 && texts(bob).length === 2, "the HTTP write on both sockets");
    expect(texts(bob)).toEqual(["over HTTP", "over the socket"]);
    expect(await (await fetch(`${handle.url}/health`)).json()).toMatchObject({ headSeq: 2 });
    // Objects went to <data-dir>/objects by default.
    expect(handle.config.objectDir).toBe(path.join(dir, "data", "objects"));
    expect(existsSync(path.join(dir, "data", "objects"))).toBe(true);

    await handle.stop();
    await handle.stop(); // idempotent
    await expect(fetch(`${handle.url}/health`)).rejects.toThrow();
  }, 20_000);
});

describe("syncbase serve --mode cluster", () => {
  test("two replicas over one --object-dir sync a write between clients on different replicas, run commands, and drain", async () => {
    const dir = tmpDir();
    const objects = path.join(dir, "shared-objects");
    const lost: string[] = [];
    const start = (name: string) =>
      serve(
        [
          "--schema", SCHEMA,
          "--port", "0",
          "--hostname", "127.0.0.1",
          "--data-dir", path.join(dir, name),
          "--object-dir", objects,
          "--jwt-secret", SECRET,
          "--cluster-secret", "serve-cluster-secret",
          "--node-name", name,
          "--gc-interval-ms", "0",
        ],
        { onLeaseLost: (reason) => lost.push(`${name}:${reason}`) },
      );
    const [one, two] = await Promise.all([start("one"), start("two")]);
    if (one.mode !== "cluster" || two.mode !== "cluster") throw new Error("expected cluster replicas");
    expect(one.cluster.walMode).toBe("follower");
    expect(one.cluster.nodeId.startsWith("one-")).toBe(true);
    expect(one.url).toBe(`http://127.0.0.1:${one.port}`);
    // Neither was told about the other: they find each other through the node leases in the shared directory.
    await Promise.all([one.cluster.refreshPeers(), two.cluster.refreshPeers()]);

    for (const replica of [one, two]) {
      const health = await fetch(`${replica.url}/health`);
      expect(health.status).toBe(200);
      expect(await health.json()).toMatchObject({ ok: true, walMode: "follower" });
      expect((await fetch(`${replica.url}/sync/bootstrap`)).status).toBe(401);
      // Replica-to-replica routes need the cluster secret.
      expect((await fetch(`${replica.url}/__syncbase/cluster/commit`, { method: "POST", body: "{}" })).status).toBe(401);
    }

    const alice = client(one.url, await token("alice", "acme"), "alice");
    const bob = client(two.url, await token("bob", "acme"), "bob");
    await alice.connect();
    await bob.connect();
    await until(
      () => [one, two].filter((r) => r.cluster.ownedWorkspaceIds().includes("acme")).length === 1,
      "one replica to own the workspace",
    );
    await alice.create(Memo, { text: "from replica one" }, { id: rid("m1"), syncGroups: GROUPS }).save();
    await until(() => bob.get(Memo, rid("m1"))?.text === "from replica one", "the write on the other replica");
    await bob.create(Memo, { text: "from replica two" }, { id: rid("m2"), syncGroups: GROUPS }).save();
    await until(() => alice.get(Memo, rid("m2")) !== undefined, "the write back on the first replica");

    // The command handler exported by the schema module runs on the server.
    await bob.runCommand(shout, rid("m1"), { suffix: "!" });
    await until(() => alice.get(Memo, rid("m1"))?.text === "FROM REPLICA ONE!", "the command result on the other replica");
    await until(() => alice.pendingCount === 0 && bob.pendingCount === 0, "every write to be acknowledged");

    // Drain the owner: it consolidates, hands the workspace back and deletes its lease.
    const owner = one.cluster.ownedWorkspaceIds().includes("acme") ? one : two;
    const other = owner === one ? two : one;
    await owner.stop({ release: true });
    const leases = readdirSync(path.join(objects, "nodes")).filter((f) => f.endsWith(".json"));
    expect(leases).toEqual([`${other.cluster.nodeId}.json`]);
    await expect(fetch(`${owner.url}/health`)).rejects.toThrow();

    // The other replica carries on with everything that was written.
    const survivor = other === one ? alice : bob;
    await survivor.create(Memo, { text: "after the drain" }, { id: rid("m3"), syncGroups: GROUPS }).save();
    await until(() => other.cluster.ownedWorkspaceIds().includes("acme") && survivor.pendingCount === 0, "the survivor to own the workspace");
    const fresh = client(other.url, await token("carol", "acme"), "carol");
    await fresh.connect();
    await until(() => texts(fresh).length === 3, "every write on a fresh client");
    expect(texts(fresh)).toEqual(["FROM REPLICA ONE!", "after the drain", "from replica two"]);

    await other.stop(); // `release: true` is the default
    expect(readdirSync(path.join(objects, "nodes")).filter((f) => f.endsWith(".json"))).toEqual([]);
    expect(lost).toEqual([]);
  }, 30_000);

  test("--dev-auth trusts x-user or ?user=&workspace=&groups=, and a lost node lease is logged and reported", async () => {
    const dir = tmpDir();
    const lost: string[] = [];
    const errors: string[] = [];
    const handle = await serve(
      ["--schema", LOCK_SCHEMA, "--port", "0", "--hostname", "127.0.0.1", "--data-dir", dir, "--dev-auth", "--wal-mode", "epoch", "--gc-interval-ms", "0"],
      { onLeaseLost: (reason) => lost.push(reason), logError: (l) => errors.push(l) },
    );
    if (handle.mode !== "cluster") throw new Error("expected a cluster replica");
    expect(handle.cluster.walMode).toBe("epoch");
    expect((await fetch(`${handle.url}/sync/bootstrap`)).status).toBe(401);

    const mutate = (init: { query?: string; headers?: Record<string, string> }, id: string) =>
      fetch(`${handle.url}/sync/mutate${init.query ?? ""}`, {
        method: "POST",
        headers: { "content-type": "application/json", ...init.headers },
        body: JSON.stringify({
          mutations: [
            {
              localSeq: 1,
              clientEventId: `dev-${id}`,
              op: { op: "put", model: "Memo", id, fields: { text: id }, syncGroups: GROUPS },
            },
          ],
        }),
      });
    expect((await mutate({ query: "?user=alice&workspace=dev-ws&groups=team:all" }, rid("by-query"))).status).toBe(200);
    expect((await mutate({ headers: { "x-user": "bob", "x-workspace": "dev-ws", "x-groups": "team:all" } }, rid("by-header"))).status).toBe(200);
    const delta = await fetch(`${handle.url}/sync/delta?lastSeq=0&user=carol&workspace=dev-ws&groups=team:all`);
    expect(((await delta.json()) as { events: unknown[] }).events).toHaveLength(2);
    // Without groups a user only gets `user:<id>`, and another workspace is another workspace.
    const own = await fetch(`${handle.url}/sync/delta?lastSeq=0&workspace=dev-ws`, { headers: { "x-user": "carol" } });
    expect(((await own.json()) as { events: unknown[] }).events).toHaveLength(0);
    const elsewhere = await fetch(`${handle.url}/sync/delta?lastSeq=0&user=carol&groups=team:all`);
    expect(((await elsewhere.json()) as { events: unknown[] }).events).toHaveLength(0);

    // Someone else takes the node lease away: the replica fail-stops and says so.
    unlinkSync(path.join(handle.config.objectDir, "nodes", `${handle.cluster.nodeId}.json`));
    expect(await handle.cluster.coordinator.renew()).toBe(false);
    expect(lost).toEqual(["conflict"]);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toContain("node lease lost (conflict)");
    expect((await fetch(`${handle.url}/health`)).status).toBe(503);
  }, 20_000);
});

describe("syncbase serve: garbage collection of WAL seals", () => {
  const WEEK = 7 * 24 * 3_600_000;
  /** All that is left of a replica that was replaced long ago: the seal of its pruned bundle log. */
  const SEAL = "nodes/old-replica/bundles/0000000003.sbwal";

  async function replica(extra: string[]) {
    const dir = tmpDir();
    const objects = new FileSystemObjectStore(path.join(dir, "objects"));
    await objects.put(SEAL, new Uint8Array(0));
    const lines: string[] = [];
    const handle = await serve(
      ["--schema", LOCK_SCHEMA, "--port", "0", "--hostname", "127.0.0.1", "--data-dir", dir, "--jwt-secret", SECRET, ...extra],
      { log: (line) => lines.push(line) },
    );
    if (handle.mode !== "cluster") throw new Error("expected a cluster replica");
    return { cluster: handle.cluster, objects, lines };
  }

  test("by default seals older than 7 days are a dry run, and every other resource keeps its policy", async () => {
    const { cluster } = await replica([]);
    expect(cluster.gcPolicies.walSeals).toEqual({ enabled: true, minAgeMs: WEEK, intervalMs: 60_000, dryRun: true });
    expect(cluster.gcPolicies.segments).toEqual({ enabled: true, minAgeMs: 600_000, intervalMs: 60_000, dryRun: false });
    const off = await replica(["--gc-wal-seals", "off", "--gc-interval-ms", "0"]);
    expect(off.cluster.gcPolicies.walSeals).toMatchObject({ enabled: false, intervalMs: 0 });
  }, 20_000);

  test("a dry run logs the seals it found once and keeps them; --gc-wal-seals delete removes them", async () => {
    const dry = await replica(["--gc-interval-ms", "8", "--gc-wal-seals-min-age-ms", "0"]);
    expect(dry.cluster.gcPolicies.walSeals).toEqual({ enabled: true, minAgeMs: 0, intervalMs: 8, dryRun: true });
    const found = () => dry.lines.filter((l) => l.includes("gc found 1 WAL seal(s) older than 0 ms and deleted none (dry run)"));
    await until(() => found().length > 0, "the dry run to be logged");
    await Bun.sleep(25); // several more passes
    expect(found()).toHaveLength(1);
    expect(await dry.objects.get(SEAL)).not.toBeNull();

    const real = await replica(["--gc-interval-ms", "8", "--gc-wal-seals", "delete", "--gc-wal-seals-min-age-ms", "0"]);
    expect(real.cluster.gcPolicies.walSeals).toEqual({ enabled: true, minAgeMs: 0, intervalMs: 8, dryRun: false });
    await until(() => real.lines.some((l) => l.includes("gc deleted 1 old WAL seal(s)")), "the seal to be deleted");
    expect(await real.objects.get(SEAL)).toBeNull();
  }, 20_000);
});

describe("syncbase serve: object store capability check", () => {
  const BUCKET = "serve-probe";

  function mockS3(quirks: Parameters<typeof startMockS3>[1] = {}) {
    const mock = startMockS3(BUCKET, quirks);
    cleanups.push(() => mock.server.stop(true));
    return mock;
  }

  const s3Flags = (mock: ReturnType<typeof mockS3>) => [
    "--s3-bucket", BUCKET,
    "--s3-endpoint", `http://127.0.0.1:${mock.server.port}`,
    "--s3-access-key", "test-access-key",
    "--s3-secret-key", "test-secret-key",
    "--s3-prefix", "prod",
  ];

  const serveFlags = (mock: ReturnType<typeof mockS3>, dir: string) => [
    "--schema", LOCK_SCHEMA,
    "--port", "0",
    "--hostname", "127.0.0.1",
    "--data-dir", dir,
    "--jwt-secret", SECRET,
    "--gc-interval-ms", "0",
    ...s3Flags(mock),
  ];

  const objectKeys = (mock: ReturnType<typeof mockS3>) => mock.mem.keys();
  const wrote = (mock: ReturnType<typeof mockS3>, pattern: RegExp) =>
    mock.requests.some((r) => r.method === "PUT" && pattern.test(r.path));

  test("replicas share files through S3 without claiming the workspace or syncing the bytes", async () => {
    const mock = mockS3();
    const replica = () => serve([...serveFlags(mock, tmpDir()), "--max-file-bytes", "4"]);
    const a = await replica();
    const b = await replica();
    const alice = client(a.url, await token("alice", "acme"), "alice");
    const bob = client(b.url, await token("bob", "acme"), "bob");
    const other = client(b.url, await token("alice", "other"), "alice");
    const bytes = new Uint8Array([0, 128, 255, 7]);
    const file = await alice.files.upload(new File([bytes], "art + café.png", { type: "image/png" }), { syncGroups: GROUPS });
    expect(file).toMatchObject({ name: "art + café.png", size: 4, contentType: "image/png", syncGroups: GROUPS });
    const key = `prod/workspaces/acme/files/${file.id}`;
    expect(new Uint8Array(await (await mock.mem.get(key))!.arrayBuffer())).toEqual(bytes);
    const blob = await bob.files.download(file.id);
    expect(blob.type).toBe("image/png");
    expect(new Uint8Array(await blob.arrayBuffer())).toEqual(bytes);
    await expect(other.files.download(file.id)).rejects.toMatchObject({ status: 404 });
    await expect(other.files.signedUrl(file.id)).rejects.toMatchObject({ status: 404 });
    const link = await bob.files.signedUrl(file.id, { expiresInSeconds: 3600 });
    const shared = await fetch(link.replace(b.url, a.url));
    expect(shared.headers.get("content-disposition")).toStartWith("inline;");
    expect(new Uint8Array(await shared.arrayBuffer())).toEqual(bytes);
    await expect(bob.files.delete(file.id)).rejects.toMatchObject({ status: 403 });
    await alice.files.delete(file.id);
    expect((await fetch(link)).status).toBe(404);
    await expect(bob.files.download(file.id)).rejects.toMatchObject({ status: 404 });
    expect(objectKeys(mock).filter((k) => k.includes("workspaces/"))).toEqual([]);
  });

  test("--skip-store-probe is a flag without a value", () => {
    const base = ["--schema", "m.ts", "--jwt-secret", "s"];
    expect(parseServeConfig([...base, "--skip-store-probe"], {}).skipStoreProbe).toBe(true);
    expect(usageError([...base, "--skip-store-probe", "yes"])).toContain("--skip-store-probe takes no value");
  });

  test("a healthy S3 store passes the check before the replica starts, and the probe object is deleted", async () => {
    const mock = mockS3();
    const handle = await serve(serveFlags(mock, tmpDir()));
    expect((await fetch(`${handle.url}/health`)).status).toBe(200);
    // The check came first: one conditional create, a refused duplicate, a swap, a refused stale swap, a range read, a delete.
    const probe = mock.requests.filter((r) => r.path.includes("/prod/probe/capability-check-"));
    expect(probe.map((r) => r.method)).toEqual(["PUT", "PUT", "PUT", "PUT", "GET", "DELETE"]);
    expect(probe[0]!.headers["if-none-match"]).toBe("*");
    expect(probe[2]!.headers["if-match"]).toBeDefined();
    expect(probe[4]!.headers["range"]).toBe("bytes=8-23");
    expect(mock.requests.indexOf(probe.at(-1)!)).toBeLessThan(mock.requests.findIndex((r) => r.path.includes("/nodes/")));
    expect(objectKeys(mock).some((k) => k.includes("probe/"))).toBe(false);
  }, 20_000);

  for (const [quirk, capability] of [
    ["ignoreIfNoneMatch", "conditional-create"],
    ["ignoreIfMatch", "conditional-update"],
    ["ignoreRange", "range-read"],
  ] as const) {
    test(`a store with ${quirk} is refused (${capability}) before a lease is written or a port bound`, async () => {
      const mock = mockS3({ [quirk]: true });
      let err: unknown;
      try {
        await startSyncbaseServe(serveFlags(mock, tmpDir()), quiet);
      } catch (e) {
        err = e;
      }
      expect(err).toBeInstanceOf(ServeStartupError);
      const message = (err as Error).message;
      expect(message).toContain(`s3://${BUCKET}/prod cannot be used`);
      expect(message).toContain(`failed the ${capability} check`);
      expect(message).toContain("--skip-store-probe");
      // Nothing of a replica reached the bucket, and the probe object is gone.
      expect(wrote(mock, /\/nodes\//)).toBe(false);
      expect(objectKeys(mock)).toEqual([]);
    });
  }

  test("--skip-store-probe starts on the same broken store without sending the check", async () => {
    const mock = mockS3({ ignoreIfNoneMatch: true });
    const handle = await serve([...serveFlags(mock, tmpDir()), "--skip-store-probe"]);
    expect((await fetch(`${handle.url}/health`)).status).toBe(200);
    expect(mock.requests.some((r) => r.path.includes("capability-check-"))).toBe(false);
    expect(wrote(mock, /\/nodes\//)).toBe(true);
  }, 20_000);

  test("an unreachable or refusing store fails startup with what to check", async () => {
    const mock = mockS3();
    const flags = serveFlags(mock, tmpDir()).map((f) => (f === BUCKET ? "no-such-bucket" : f));
    await expect(startSyncbaseServe(flags, quiet)).rejects.toThrow(/capability check of s3:\/\/no-such-bucket\/prod could not run.*credentials/s);
  });

  test("a directory store is not probed", async () => {
    let probed = 0;
    const handle = await serve(
      ["--schema", LOCK_SCHEMA, "--port", "0", "--hostname", "127.0.0.1", "--data-dir", tmpDir(), "--jwt-secret", SECRET, "--gc-interval-ms", "0"],
      { probeStore: async () => void probed++ },
    );
    expect((await fetch(`${handle.url}/health`)).status).toBe(200);
    expect(probed).toBe(0);
  }, 20_000);

  test("syncbase diagnose prints ok for a healthy store and the failed capability for a broken one", async () => {
    const run = async (argv: string[], env: Record<string, string> = {}) => {
      const out: string[] = [];
      const errors: string[] = [];
      const code = await runDiagnose(argv, { env, log: (l) => out.push(l), logError: (l) => errors.push(l) });
      return { code, out: out.join("\n"), errors: errors.join("\n") };
    };
    const good = mockS3();
    const ok = await run(s3Flags(good));
    expect(ok.code).toBe(0);
    expect(ok.out).toContain(`ok: s3://${BUCKET}/prod honors If-None-Match: *, If-Match and Range`);
    expect(objectKeys(good)).toEqual([]);
    // The same store from the environment variables `syncbase serve` reads.
    const fromEnv = await run([], {
      S3_BUCKET: BUCKET,
      S3_ENDPOINT: `http://127.0.0.1:${good.server.port}`,
      AWS_ACCESS_KEY_ID: "k",
      AWS_SECRET_ACCESS_KEY: "s",
    });
    expect(fromEnv.code).toBe(0);

    const broken = await run(s3Flags(mockS3({ ignoreIfMatch: true })));
    expect(broken.code).toBe(1);
    expect(broken.errors).toContain("failed the conditional-update check");
    expect(broken.out).toBe("");

    expect((await run(["--object-dir", tmpDir()])).code).toBe(0);
    const usage = await run([]);
    expect(usage.code).toBe(1);
    expect(usage.errors).toContain("no object store");
    expect((await run(["--schema", "m.ts"])).errors).toContain("unknown flag --schema");
  });
});

describe("syncbase serve: advertise warning", () => {
  const flags = (dir: string, extra: string[]) => [
    "--schema", LOCK_SCHEMA, "--port", "0", "--data-dir", dir, "--jwt-secret", SECRET, "--gc-interval-ms", "0", ...extra,
  ];
  const warnings = async (extra: string[], env: Record<string, string> = {}) => {
    const errors: string[] = [];
    await serve(flags(tmpDir(), extra), { env, logError: (l) => errors.push(l) });
    return errors.filter((l) => l.includes("--advertise"));
  };

  test("a cluster replica on 0.0.0.0 or :: without --advertise warns on stderr", async () => {
    const results = await Promise.all([[], ["--hostname", "0.0.0.0"], ["--hostname", "::"]].map((host) => warnings(host)));
    for (const lines of results) {
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain("warning");
      expect(lines[0]).toContain("--advertise <reachable-url>");
      expect(lines[0]).toContain("SYNCBASE_ADVERTISE_URL");
    }
  }, 30_000);

  test("no warning with --advertise, SYNCBASE_ADVERTISE_URL, a concrete hostname, or standalone mode", async () => {
    const results = await Promise.all([
      warnings(["--hostname", "0.0.0.0", "--advertise", "http://127.0.0.1:1"]),
      warnings([], { SYNCBASE_ADVERTISE_URL: "http://127.0.0.1:1" }),
      warnings(["--hostname", "127.0.0.1"]),
      warnings(["--mode", "standalone"]),
    ]);
    for (const lines of results) expect(lines).toEqual([]);
  }, 30_000);
});

describe("syncbase serve: the CLI process", () => {
  function spawnServe(dir: string, extra: string[] = [], extraEnv: Record<string, string> = {}) {
    const proc = Bun.spawn(
      [
        process.execPath,
        CLI,
        "serve",
        "--schema", LOCK_SCHEMA,
        "--port", "0",
        "--hostname", "127.0.0.1",
        "--data-dir", dir,
        "--jwt-secret", SECRET,
        ...extra,
      ],
      { stdout: "pipe", stderr: "pipe", env: { ...process.env, SYNCBASE_WAL_MODE: "", S3_BUCKET: "", ...extraEnv } },
    );
    cleanups.push(() => {
      proc.kill("SIGKILL");
    });
    return proc;
  }

  async function startupUrl(proc: ReturnType<typeof spawnServe>): Promise<string> {
    const reader = proc.stdout.getReader();
    let out = "";
    for (;;) {
      const { value, done } = await reader.read();
      if (done) throw new Error(`syncbase serve exited before it listened: ${out}`);
      out += new TextDecoder().decode(value);
      const m = /cluster replica \S+ on (http:\/\/\S+)/.exec(out);
      if (m) {
        reader.releaseLock();
        return m[1]!;
      }
    }
  }

  async function runCliInProcess(args: string[], envOverrides: Record<string, string>) {
    const out: string[] = [];
    const err: string[] = [];
    const savedEnv: Record<string, string | undefined> = {};
    for (const [k, v] of Object.entries(envOverrides)) {
      savedEnv[k] = process.env[k];
      process.env[k] = v;
    }
    const origLog = console.log;
    const origErr = console.error;
    console.log = (...a: unknown[]) => out.push(a.map(String).join(" "));
    console.error = (...a: unknown[]) => err.push(a.map(String).join(" "));
    try {
      const code = await runCli(args);
      return { code, out: out.join("\n"), err: err.join("\n") };
    } finally {
      console.log = origLog;
      console.error = origErr;
      for (const [k, v] of Object.entries(savedEnv)) {
        if (v === undefined) delete process.env[k];
        else process.env[k] = v;
      }
    }
  }

  test("a bucket that ignores If-None-Match: * exits 1 with the reason and without the usage; `diagnose` reports the same", async () => {
    const mock = startMockS3("cli-probe", { ignoreIfNoneMatch: true });
    cleanups.push(() => mock.server.stop(true));
    const env = {
      SYNCBASE_WAL_MODE: "",
      S3_BUCKET: "cli-probe",
      S3_ENDPOINT: `http://127.0.0.1:${mock.server.port}`,
      AWS_ACCESS_KEY_ID: "k",
      AWS_SECRET_ACCESS_KEY: "s",
      S3_PREFIX: "",
    };
    const refused = await runCliInProcess(["serve", "--schema", LOCK_SCHEMA, "--port", "0", "--data-dir", tmpDir(), "--jwt-secret", SECRET], env);
    expect(refused.code).toBe(1);
    expect(refused.err).toContain("syncbase serve: s3://cli-probe cannot be used");
    expect(refused.err).toContain("failed the conditional-create check");
    expect(refused.err).not.toContain("Usage:");
    expect(refused.out).toBe("");

    const diagnosed = await runCliInProcess(["diagnose"], env);
    expect(diagnosed.code).toBe(1);
    expect(diagnosed.err).toContain("syncbase diagnose: error: s3://cli-probe cannot be used");

    mock.quirks.ignoreIfNoneMatch = false;
    const healthyOut: string[] = [];
    const healthyErr: string[] = [];
    expect(await runDiagnose([], { env, log: (l) => healthyOut.push(l), logError: (l) => healthyErr.push(l) })).toBe(0);
    expect(healthyOut.join("\n")).toContain("syncbase diagnose: ok: s3://cli-probe honors");
    expect(mock.mem.keys()).toEqual([]);
  }, 30_000);

  test("SIGTERM drains (lease released) and exits 0; a lost node lease exits 3; bad flags exit 1 with the usage", async () => {
    const dirGraceful = tmpDir();
    const dirDoomed = tmpDir();
    const leaseFiles = (dir: string) => {
      const nodes = path.join(dir, "objects", "nodes");
      return existsSync(nodes) ? readdirSync(nodes).filter((f) => f.endsWith(".json")) : [];
    };

    const bad = await runCliInProcess(["serve", "--schema", LOCK_SCHEMA], { SYNCBASE_JWT_SECRET: "" });
    expect(bad.code).toBe(1);
    expect(bad.err).toContain("no authentication");
    expect(bad.err).toContain("Usage: syncbase serve");

    const graceful = spawnServe(dirGraceful);
    const doomed = spawnServe(dirDoomed, [], { SYNCBASE_LEASE_RENEW_MS: "80" });

    await Promise.all([
      (async () => {
        const url = await startupUrl(graceful);
        expect((await fetch(`${url}/health`)).status).toBe(200);
        expect(leaseFiles(dirGraceful)).toHaveLength(1);
        graceful.kill("SIGTERM");
        expect(await graceful.exited).toBe(0);
        expect(await new Response(graceful.stderr).text()).toContain("SIGTERM received, draining");
        expect(leaseFiles(dirGraceful)).toEqual([]);
      })(),
      (async () => {
        await startupUrl(doomed);
        const [lease] = leaseFiles(dirDoomed);
        unlinkSync(path.join(dirDoomed, "objects", "nodes", lease!));
        expect(await doomed.exited).toBe(3);
        expect(await new Response(doomed.stderr).text()).toContain("node lease lost");
      })(),
    ]);
  }, 30_000);
});
