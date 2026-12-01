import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import type { SqlStorageLike } from "../src/bindings.ts";
import { ObjectEpochWalStore, WalFencedError } from "../src/epoch-wal.ts";
import {
  DynamoDbWalStore,
  MockDynamoDbClient,
  MockPgPool,
  POSTGRES_WAL_DDL,
  POSTGRES_WAL_SQL,
  PostgresWalStore,
  dynamoWalBatchSortKey,
  dynamoWalPartitionKey,
} from "../src/external-wal.ts";
import {
  FANOUT_PUSH_PATH,
  HttpFanoutBus,
  MemoryPubSub,
  PubSubFanoutBus,
  decodeFanoutMessage,
  encodeFanoutMessage,
  fanoutSubjectToken,
} from "../src/fanout-bus.ts";
import { FollowerReplica, FollowerWalStore, InMemoryFollowerTransport, NodeWalBundler } from "../src/follower-wal.ts";
import {
  DoSqliteWalStore,
  type FanoutBus,
  type FanoutMessage,
  InProcessFanoutBus,
  type WalBatch,
  type WalStore,
} from "../src/host-adapters.ts";
import { MemoryObjectStore } from "../src/object-store.ts";
import { deferred, ev, mkBatch, seqsOf, tick } from "./wal-test-helpers.ts";

const WS = "workspaces/ws1";

// -----------------------------------------------------------------------------
// WalStore conformance
// -----------------------------------------------------------------------------

interface WalHarness {
  /**
   * A store for a new owner of the same workspace, over the same durable
   * state. Every earlier owner is considered dead.
   */
  open(): WalStore;
  /** False for hosts with one instance by construction (Durable Objects): `append` never fences. */
  fences: boolean;
  /** Flush anything asynchronous (bundle uploads) before the test inspects or hands over. */
  settle?(): Promise<void>;
}

function bunSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        const rows = stmt.all(...(bindings as never[])) as T[];
        return { toArray: () => rows };
      }
      stmt.run(...(bindings as never[]));
      return { toArray: () => [] };
    },
  };
}

function binaryBatch(batchId: string, seq: number): WalBatch {
  const batch = mkBatch(batchId, seq);
  batch.events = [
    ev(seq, {
      op: { op: "crdtUpdate", model: "Issue", id: `i${seq}`, field: "notes", update: new Uint8Array([0, 7, 255]) },
      syncGroups: ["team:a"],
      removedSyncGroups: ["team:b"],
    }),
  ];
  return batch;
}

function runWalStoreConformance(makeHarness: () => WalHarness) {
  test("a fresh log recovers nothing", async () => {
    const h = makeHarness();
    expect(await h.open().recover(1, 0, 0)).toEqual([]);
  });

  test("appended batches are recovered by the next owner in seq order, payloads intact", async () => {
    const h = makeHarness();
    const o1 = h.open();
    await o1.recover(1, 0, 0);
    expect(await o1.append(1, 1, mkBatch("b1", 1, 3))).toBe("ok");
    expect(await o1.append(1, 2, binaryBatch("b2", 4))).toBe("ok");
    expect(await o1.append(1, 3, mkBatch("b3", 5, 6))).toBe("ok");
    await h.settle?.();

    const recovered = await h.open().recover(2, 1, 0);
    expect(seqsOf(recovered)).toEqual([1, 2, 3, 4, 5, 6]);
    for (let i = 1; i < recovered.length; i++) expect(recovered[i]!.firstSeq).toBe(recovered[i - 1]!.lastSeq + 1);
    const events = recovered.flatMap((b) => b.events);
    expect(events[0]).toEqual(ev(1));
    expect(events[3]).toEqual(binaryBatch("b2", 4).events[0]!);
    expect((events[3]!.op as { update: Uint8Array }).update).toBeInstanceOf(Uint8Array);
    expect(events.map((e) => e.clientEventId)).toEqual(["c-1", "c-2", "c-3", "c-4", "c-5", "c-6"]);
  });

  test("recover returns only what the manifest does not cover", async () => {
    const h = makeHarness();
    const o1 = h.open();
    await o1.recover(1, 0, 0);
    await o1.append(1, 1, mkBatch("b1", 1, 2));
    await o1.append(1, 2, mkBatch("b2", 3, 4));
    await o1.append(1, 3, mkBatch("b3", 5, 5));
    await h.settle?.();
    expect(seqsOf(await h.open().recover(2, 1, 2))).toEqual([3, 4, 5]);
    expect(seqsOf(await h.open().recover(3, 1, 4))).toEqual([5]);
    expect(await h.open().recover(4, 1, 5)).toEqual([]);
  });

  test("a stale writer is fenced once a newer owner has recovered, and its batch is never seen", async () => {
    const h = makeHarness();
    const stale = h.open();
    await stale.recover(1, 0, 0);
    expect(await stale.append(1, 1, mkBatch("old-1", 1))).toBe("ok");
    await h.settle?.();

    const next = h.open();
    expect(seqsOf(await next.recover(2, 1, 0))).toEqual([1]);
    if (h.fences) {
      expect(await stale.append(1, 2, mkBatch("old-2", 2))).toBe("fenced");
      // Fenced for good, whatever slot it tries.
      expect(await stale.append(1, 3, mkBatch("old-3", 3))).toBe("fenced");
    }
    expect(await next.append(2, 1, mkBatch("new-1", 2))).toBe("ok");
    expect(await next.append(2, 2, mkBatch("new-2", 3))).toBe("ok");
    await h.settle?.();

    // The manifest was never fenced (still epoch 1), so the third owner recovers both earlier epochs.
    const recovered = await h.open().recover(3, 1, 0);
    expect(seqsOf(recovered)).toEqual([1, 2, 3]);
    if (h.fences) {
      expect(recovered.flatMap((b) => b.events.map((e) => e.clientEventId))).toEqual(["c-1", "c-2", "c-3"]);
      const ids = recovered.map((b) => b.batchId);
      expect(ids).not.toContain("old-2");
      expect(ids).not.toContain("old-3");
    }
  });

  test("the same batch appended twice by its owner (a retry) stays one batch", async () => {
    const h = makeHarness();
    if (!h.fences) return; // the SQLite store has no batch identity: the sequencer never retries there
    const o1 = h.open();
    await o1.recover(1, 0, 0);
    const batch = mkBatch("b1", 1, 2);
    expect(await o1.append(1, 1, batch)).toBe("ok");
    expect(await o1.append(1, 1, batch)).toBe("ok");
    await h.settle?.();
    const again = await h.open().recover(2, 1, 0);
    expect(seqsOf(again)).toEqual([1, 2]);
  });

  test("trim removes covered batches and keeps the rest, across a takeover", async () => {
    const h = makeHarness();
    const o1 = h.open();
    await o1.recover(1, 0, 0);
    await o1.append(1, 1, mkBatch("b1", 1, 2));
    await o1.append(1, 2, mkBatch("b2", 3, 4));
    await o1.append(1, 3, mkBatch("b3", 5, 6));
    await h.settle?.();
    // Consolidation committed flushedSeq 4 to the manifest.
    await o1.trim(4);
    await h.settle?.();
    if (o1.readFrom) expect(seqsOf(await o1.readFrom(0)).filter((s) => s > 4)).toEqual([5, 6]);
    expect(await o1.append(1, 4, mkBatch("b4", 7))).toBe("ok");
    await h.settle?.();

    const o2 = h.open();
    expect(seqsOf(await o2.recover(2, 1, 4))).toEqual([5, 6, 7]);
    await o2.trim(7);
    await h.settle?.();
    expect(await h.open().recover(3, 2, 7)).toEqual([]);
    if (h.fences) expect(await o1.append(1, 5, mkBatch("late", 8))).toBe("fenced");
  });

  test("readFrom serves the hot tail after a cursor", async () => {
    const h = makeHarness();
    const o1 = h.open();
    await o1.recover(1, 0, 0);
    await o1.append(1, 1, mkBatch("b1", 1, 2));
    await o1.append(1, 2, mkBatch("b2", 3, 4));
    if (!o1.readFrom) return;
    expect(seqsOf(await o1.readFrom(2))).toEqual([3, 4]);
    expect(await o1.readFrom(4)).toEqual([]);
  });
}

describe("WalStore conformance: DoSqliteWalStore", () => {
  runWalStoreConformance(() => {
    const sql = bunSqlite();
    return { fences: false, open: () => new DoSqliteWalStore(sql) };
  });
});

describe("WalStore conformance: ObjectEpochWalStore", () => {
  runWalStoreConformance(() => {
    const store = new MemoryObjectStore();
    return { fences: true, open: () => new ObjectEpochWalStore(store, WS) };
  });
});

describe("WalStore conformance: FollowerWalStore", () => {
  runWalStoreConformance(() => {
    const store = new MemoryObjectStore();
    const transport = new InMemoryFollowerTransport();
    const followerUrls = ["http://f1", "http://f2"];
    for (const url of followerUrls) transport.register(url, new FollowerReplica());
    const bundlers: NodeWalBundler[] = [];
    let opened = 0;
    return {
      fences: true,
      // Every owner is a new node; the ones before it are dead.
      open() {
        const nodeId = `node-${++opened}`;
        const bundler = new NodeWalBundler({ store, nodeId, flushIntervalMs: null, transport, followerUrls });
        bundlers.push(bundler);
        return new FollowerWalStore({
          store,
          bundler,
          workspaceKey: WS,
          transport,
          followerUrls,
          isNodeDead: (id) => id !== nodeId,
          // The test never uploads on its own: recovery has to find the tail on the followers.
          recoverySources: () => bundlers.map((b) => b.nodeId),
        });
      },
    };
  });
});

describe("WalStore conformance: PostgresWalStore (MockPgPool)", () => {
  runWalStoreConformance(() => {
    const pool = new MockPgPool();
    return { fences: true, open: () => new PostgresWalStore(pool, WS) };
  });
});

describe("WalStore conformance: DynamoDbWalStore (MockDynamoDbClient)", () => {
  runWalStoreConformance(() => {
    const client = new MockDynamoDbClient();
    client.pageSize = 2; // force paginated queries
    return { fences: true, open: () => new DynamoDbWalStore(client, "syncbase", WS) };
  });
});

describe("PostgresWalStore", () => {
  test("the DDL creates sb_wal keyed by (workspace, epoch, batch_num) and the fence table", async () => {
    expect(POSTGRES_WAL_DDL).toContain("CREATE TABLE IF NOT EXISTS sb_wal_fence");
    expect(POSTGRES_WAL_DDL).toContain("PRIMARY KEY (workspace_key, epoch, batch_num)");
    const pool = new MockPgPool();
    await new PostgresWalStore(pool, WS).ensureSchema();
    expect(pool.queries).toHaveLength(3);
    // The fence check and the insert are one statement.
    expect(POSTGRES_WAL_SQL.append).toMatch(/FOR SHARE[\s\S]*INSERT INTO sb_wal[\s\S]*WHERE fence\.epoch <= \$2/);
  });

  test("a stale epoch is rejected by the append statement itself, with no row written", async () => {
    const pool = new MockPgPool();
    const old = new PostgresWalStore(pool, WS);
    await old.recover(1, 0, 0);
    await old.append(1, 1, mkBatch("o1", 1));
    await new PostgresWalStore(pool, WS).recover(2, 1, 0);
    pool.queries = [];
    expect(await old.append(1, 2, mkBatch("o2", 2))).toBe("fenced");
    expect(pool.queries).toEqual([POSTGRES_WAL_SQL.append, POSTGRES_WAL_SQL.check]);
    expect(pool.rows.map((r) => r.batch_id)).toEqual(["o1"]);
    expect(pool.fences.get(WS)).toEqual({ epoch: 2, trimmed_seq: 0 });
    // An owner that is itself behind the fence cannot recover.
    await expect(old.recover(1, 1, 0)).rejects.toBeInstanceOf(WalFencedError);
  });

  test("a lost connection: committed inserts are recognized, uncommitted ones retried", async () => {
    const pool = new MockPgPool();
    const wal = new PostgresWalStore(pool, WS);
    await wal.recover(1, 0, 0);
    pool.failNext(POSTGRES_WAL_SQL.append, "after");
    expect(await wal.append(1, 1, mkBatch("b1", 1))).toBe("ok");
    pool.failNext(POSTGRES_WAL_SQL.append, "before");
    expect(await wal.append(1, 2, mkBatch("b2", 2))).toBe("ok");
    expect(pool.rows.map((r) => r.batch_id)).toEqual(["b1", "b2"]);
    // A slot taken by a different batch means another writer under this epoch: step down.
    expect(await wal.append(1, 2, mkBatch("other", 2))).toBe("fenced");
  });

  test("an append before any recover creates the fence row; workspaces are independent", async () => {
    const pool = new MockPgPool();
    expect(await new PostgresWalStore(pool, "workspaces/a").append(3, 1, mkBatch("a1", 1))).toBe("ok");
    expect(pool.fences.get("workspaces/a")).toEqual({ epoch: 3, trimmed_seq: 0 });
    const b = new PostgresWalStore(pool, "workspaces/b");
    await b.recover(9, 0, 0);
    await b.append(9, 1, mkBatch("b1", 1));
    expect(seqsOf(await new PostgresWalStore(pool, "workspaces/a").recover(4, 3, 0))).toEqual([1]);
    expect((await new PostgresWalStore(pool, "workspaces/b").recover(10, 9, 0)).map((x) => x.batchId)).toEqual(["b1"]);
  });

  test("pipelined inserts: a batch past a missing one is not recovered", async () => {
    const pool = new MockPgPool();
    const wal = new PostgresWalStore(pool, WS);
    await wal.recover(1, 0, 0);
    await wal.append(1, 1, mkBatch("b1", 1, 2));
    await wal.append(1, 3, mkBatch("b3", 5, 6)); // batch 2 (seq 3..4) never committed
    expect(seqsOf(await new PostgresWalStore(pool, WS).recover(2, 1, 0))).toEqual([1, 2]);
    // After a trim the hole left by deleted rows is not mistaken for a lost batch.
    const pool2 = new MockPgPool();
    const w2 = new PostgresWalStore(pool2, WS);
    await w2.recover(1, 0, 0);
    for (let n = 1; n <= 4; n++) await w2.append(1, n, mkBatch(`b${n}`, n));
    await w2.trim(2);
    expect(seqsOf(await new PostgresWalStore(pool2, WS).recover(2, 1, 0))).toEqual([3, 4]);
  });
});

describe("DynamoDbWalStore", () => {
  const TABLE = "syncbase";

  test("an append is one transaction: fence check plus a put with attribute_not_exists(SK)", async () => {
    const client = new MockDynamoDbClient();
    const seen: unknown[] = [];
    const transactWrite = client.transactWrite.bind(client);
    client.transactWrite = (input) => {
      seen.push(input);
      return transactWrite(input);
    };
    const wal = new DynamoDbWalStore(client, TABLE, WS);
    await wal.recover(4, 0, 0);
    expect(await wal.append(4, 7, mkBatch("b7", 1))).toBe("ok");
    expect(seen).toHaveLength(1);
    const [check, put] = (seen[0] as { TransactItems: Array<Record<string, any>> }).TransactItems;
    expect(check!.ConditionCheck).toMatchObject({
      Key: { PK: dynamoWalPartitionKey(WS), SK: "FENCE" },
      ConditionExpression: "attribute_exists(PK) AND #e <= :e",
      ExpressionAttributeValues: { ":e": 4 },
    });
    expect(put!.Put.ConditionExpression).toBe("attribute_not_exists(SK)");
    expect(put!.Put.Item).toMatchObject({
      PK: "WS#workspaces/ws1#WAL",
      SK: dynamoWalBatchSortKey(4, 7),
      epoch: 4,
      batchNum: 7,
      batchId: "b7",
      firstSeq: 1,
      lastSeq: 1,
    });
    expect(dynamoWalBatchSortKey(4, 7)).toBe("B#0000000004#0000000007");
  });

  test("a stale epoch is cancelled by the fence condition, with no item written", async () => {
    const client = new MockDynamoDbClient();
    const old = new DynamoDbWalStore(client, TABLE, WS);
    await old.recover(1, 0, 0);
    await old.append(1, 1, mkBatch("o1", 1));
    await new DynamoDbWalStore(client, TABLE, WS).recover(2, 1, 0);
    expect(await old.append(1, 2, mkBatch("o2", 2))).toBe("fenced");
    expect(client.items(TABLE).map((i) => i.SK).sort()).toEqual(["B#0000000001#0000000001", "FENCE"]);
    await expect(old.recover(1, 1, 0)).rejects.toBeInstanceOf(WalFencedError);
  });

  test("a lost response: a written batch is recognized, an unwritten one retried, a foreign one fences", async () => {
    const client = new MockDynamoDbClient();
    const wal = new DynamoDbWalStore(client, TABLE, WS);
    await wal.recover(1, 0, 0);
    client.failNext("transactWrite", "after");
    expect(await wal.append(1, 1, mkBatch("b1", 1))).toBe("ok");
    client.failNext("transactWrite", "before");
    expect(await wal.append(1, 2, mkBatch("b2", 2))).toBe("ok");
    expect(await wal.append(1, 2, mkBatch("other", 2))).toBe("fenced");
    expect(seqsOf(await new DynamoDbWalStore(client, TABLE, WS).recover(2, 1, 0))).toEqual([1, 2]);
  });

  test("an append before any recover creates the fence item", async () => {
    const client = new MockDynamoDbClient();
    expect(await new DynamoDbWalStore(client, TABLE, WS).append(3, 1, mkBatch("b1", 1))).toBe("ok");
    expect(client.items(TABLE).find((i) => i.SK === "FENCE")).toMatchObject({ epoch: 3 });
  });

  test("trim deletes in batches of 25 and records how far, so recovery starts after the hole", async () => {
    const client = new MockDynamoDbClient();
    const wal = new DynamoDbWalStore(client, TABLE, WS);
    await wal.recover(1, 0, 0);
    for (let n = 1; n <= 60; n++) await wal.append(1, n, mkBatch(`b${n}`, n));
    client.calls.batchWrite = 0;
    await wal.trim(55);
    expect(client.calls.batchWrite).toBe(3); // 25 + 25 + 5
    expect(client.items(TABLE).find((i) => i.SK === "TRIM")).toMatchObject({ trimmedSeq: 55 });
    // A stale flushedSeq of 0 still finds the tail.
    expect(seqsOf(await new DynamoDbWalStore(client, TABLE, WS).recover(2, 1, 0))).toEqual([56, 57, 58, 59, 60]);
    // The trim watermark never moves back.
    await wal.trim(10);
    expect(client.items(TABLE).find((i) => i.SK === "TRIM")).toMatchObject({ trimmedSeq: 55 });
  });
});

// -----------------------------------------------------------------------------
// Fan-out buses
// -----------------------------------------------------------------------------

const message = (workspaceKey: string, seq: number): FanoutMessage => ({
  workspaceKey,
  batch: { ...mkBatch(`b${seq}`, seq), epoch: 1, batchNum: seq },
});

/** What every `FanoutBus` does for subscribers in reach. */
function runFanoutBusConformance(
  make: () => { publisher: FanoutBus; subscriber: FanoutBus; settle(): Promise<void>; isolatesHandlers?: boolean },
) {
  test("delivers per workspace, in publish order, until unsubscribed", async () => {
    const { publisher, subscriber, settle } = make();
    const got: string[] = [];
    const off = subscriber.subscribe("ws1", (m) => void got.push(`a:${m.batch.batchId}`));
    subscriber.subscribe("ws1", (m) => void got.push(`a2:${m.batch.batchId}`));
    subscriber.subscribe("ws2", (m) => void got.push(`b:${m.batch.batchId}`));
    await settle();
    await publisher.publish(message("ws1", 1));
    await publisher.publish(message("ws2", 2));
    await publisher.publish(message("ws1", 3));
    await settle();
    expect(got).toEqual(["a:b1", "a2:b1", "b:b2", "a:b3", "a2:b3"]);
    off();
    off(); // idempotent
    await publisher.publish(message("ws1", 4));
    await settle();
    expect(got.slice(5)).toEqual(["a2:b4"]);
  });

  test("binary payloads arrive as bytes and a throwing handler does not starve the others", async () => {
    const { publisher, subscriber, settle, isolatesHandlers = true } = make();
    const got: FanoutMessage[] = [];
    if (isolatesHandlers) {
      subscriber.subscribe("ws1", () => {
        throw new Error("handler bug");
      });
    }
    subscriber.subscribe("ws1", (m) => void got.push(m));
    await settle();
    const m = message("ws1", 1);
    m.batch.events = [ev(1, { op: { op: "crdtUpdate", model: "Issue", id: "i1", field: "notes", update: new Uint8Array([3, 2, 1]) } })];
    await publisher.publish(m).catch(() => {});
    await settle();
    expect(got).toHaveLength(1);
    expect((got[0]!.batch.events[0]!.op as { update: Uint8Array }).update).toEqual(new Uint8Array([3, 2, 1]));
  });
}

/** Routes pushes of an owner-side `HttpFanoutBus` to shard-side buses by URL. */
function shardNetwork(shards: Record<string, HttpFanoutBus>) {
  const log: string[] = [];
  const failures = new Map<string, number>();
  const down = new Set<string>();
  let inFlight = 0;
  let peak = 0;
  const fetchImpl = (async (input: string | URL | Request, init?: RequestInit) => {
    const url = new URL(String(input));
    const origin = url.origin;
    peak = Math.max(peak, ++inFlight);
    try {
      await tick(1);
      const id = decodeFanoutMessage(init!.body as string).batch.batchId;
      if (down.has(origin)) throw new Error("ECONNREFUSED");
      const left = failures.get(origin) ?? 0;
      if (left > 0) {
        failures.set(origin, left - 1);
        log.push(`${origin} ${id} 503`);
        return new Response("busy", { status: 503 });
      }
      log.push(`${origin} ${id} ok`);
      return (await shards[origin]!.handleRequest(new Request(String(input), init)))!;
    } finally {
      inFlight--;
    }
  }) as typeof fetch;
  return { fetchImpl, log, failures, down, peak: () => peak };
}

describe("FanoutBus conformance: InProcessFanoutBus", () => {
  runFanoutBusConformance(() => {
    // In process a handler that throws synchronously stops the publish, so that part is skipped here.
    const bus = new InProcessFanoutBus();
    return { publisher: bus, subscriber: bus, settle: async () => {}, isolatesHandlers: false };
  });
});

describe("FanoutBus conformance: HttpFanoutBus (owner pushes to a shard over HTTP)", () => {
  runFanoutBusConformance(() => {
    const shard = new HttpFanoutBus();
    const net = shardNetwork({ "http://shard-1": shard });
    const owner = new HttpFanoutBus({ fetch: net.fetchImpl });
    owner.registerShard("ws1", "http://shard-1");
    owner.registerShard("ws2", "http://shard-1");
    return { publisher: owner, subscriber: shard, settle: () => owner.idle() };
  });
});

describe("FanoutBus conformance: PubSubFanoutBus", () => {
  runFanoutBusConformance(() => {
    const broker = new MemoryPubSub();
    return { publisher: new PubSubFanoutBus(broker), subscriber: new PubSubFanoutBus(broker), settle: () => tick(1) };
  });
});

describe("HttpFanoutBus", () => {
  test("pushes each batch to every registered shard of the workspace, and to local subscribers", async () => {
    const shards = { "http://s1": new HttpFanoutBus(), "http://s2": new HttpFanoutBus(), "http://s3": new HttpFanoutBus() };
    const net = shardNetwork(shards);
    const owner = new HttpFanoutBus({ fetch: net.fetchImpl });
    const got: string[] = [];
    for (const [url, shard] of Object.entries(shards)) shard.subscribe("ws1", (m) => void got.push(`${url}:${m.batch.batchId}`));
    owner.subscribe("ws1", (m) => void got.push(`local:${m.batch.batchId}`));
    owner.registerShard("ws1", "http://s1");
    const dropS2 = owner.registerShard("ws1", "http://s2");
    owner.registerShard("ws2", "http://s3");
    expect(owner.shards("ws1")).toEqual(["http://s1", "http://s2"]);

    await owner.publish(message("ws1", 1));
    expect(got.slice().sort()).toEqual(["http://s1:b1", "http://s2:b1", "local:b1"]);
    dropS2();
    await owner.publish(message("ws1", 2));
    expect(got.filter((g) => g.endsWith("b2")).sort()).toEqual(["http://s1:b2", "local:b2"]);
    expect(owner.stats).toEqual({ delivered: 3, retried: 0, dropped: 0 });
    // The receiving side only answers its own path.
    expect(await shards["http://s1"].handleRequest(new Request("http://s1/sync/delta"))).toBeNull();
    expect((await shards["http://s1"].handleRequest(new Request(`http://s1${FANOUT_PUSH_PATH}`, { method: "POST", body: "{" })))!.status).toBe(400);
  });

  test("a failing shard is retried in place, so it still sees batches in order", async () => {
    const shard = new HttpFanoutBus();
    const net = shardNetwork({ "http://s1": shard });
    const sleeps: number[] = [];
    const owner = new HttpFanoutBus({ fetch: net.fetchImpl, retryBaseDelayMs: 10, sleep: async (ms) => void sleeps.push(ms) });
    owner.registerShard("ws1", "http://s1");
    const got: string[] = [];
    shard.subscribe("ws1", (m) => void got.push(m.batch.batchId));

    net.failures.set("http://s1", 2);
    // Not awaited one by one: the owner keeps committing while the shard is unhappy.
    await Promise.all([1, 2, 3].map((n) => owner.publish(message("ws1", n))));
    expect(net.log).toEqual(["http://s1 b1 503", "http://s1 b1 503", "http://s1 b1 ok", "http://s1 b2 ok", "http://s1 b3 ok"]);
    expect(got).toEqual(["b1", "b2", "b3"]);
    expect(sleeps).toEqual([10, 20]); // exponential backoff
    expect(owner.stats).toEqual({ delivered: 3, retried: 2, dropped: 0 });
  });

  test("a dead shard costs its own messages only: they are dropped after the retries and others proceed", async () => {
    const live = new HttpFanoutBus();
    const net = shardNetwork({ "http://live": live, "http://dead": new HttpFanoutBus() });
    net.down.add("http://dead");
    const drops: string[] = [];
    const owner = new HttpFanoutBus({
      fetch: net.fetchImpl,
      maxRetries: 2,
      sleep: async () => {},
      onDrop: (url, m, reason) => drops.push(`${url} ${m.batch.batchId} ${reason}`),
    });
    owner.registerShard("ws1", "http://live");
    owner.registerShard("ws1", "http://dead");
    const got: string[] = [];
    live.subscribe("ws1", (m) => void got.push(m.batch.batchId));
    await Promise.all([owner.publish(message("ws1", 1)), owner.publish(message("ws1", 2))]);
    expect(got).toEqual(["b1", "b2"]);
    expect(drops).toEqual(["http://dead b1 retries", "http://dead b2 retries"]);
    expect(owner.stats).toEqual({ delivered: 2, retried: 4, dropped: 2 });
  });

  test("bounded concurrency across shards and a bounded queue per shard", async () => {
    const shards: Record<string, HttpFanoutBus> = {};
    for (let i = 0; i < 12; i++) shards[`http://s${i}`] = new HttpFanoutBus();
    const net = shardNetwork(shards);
    const owner = new HttpFanoutBus({ fetch: net.fetchImpl, concurrency: 3 });
    const got: string[] = [];
    for (const [url, shard] of Object.entries(shards)) {
      owner.registerShard("ws1", url);
      shard.subscribe("ws1", (m) => void got.push(`${url}:${m.batch.batchId}`));
    }
    await Promise.all([owner.publish(message("ws1", 1)), owner.publish(message("ws1", 2))]);
    expect(net.peak()).toBe(3);
    expect(got).toHaveLength(24);
    for (const url of Object.keys(shards)) {
      expect(got.filter((g) => g.startsWith(`${url}:`))).toEqual([`${url}:b1`, `${url}:b2`]);
    }

    // A shard that stops answering fills its queue; further batches for it are dropped, not buffered forever.
    const hang = deferred();
    const drops: string[] = [];
    const slow = new HttpFanoutBus({
      fetch: (async () => {
        await hang.promise;
        return new Response(null, { status: 204 });
      }) as unknown as typeof fetch,
      maxQueuePerShard: 2,
      onDrop: (_url, m, reason) => drops.push(`${m.batch.batchId} ${reason}`),
    });
    slow.registerShard("ws1", "http://stuck");
    const pending = [1, 2, 3, 4].map((n) => slow.publish(message("ws1", n)));
    await tick(2);
    expect(drops).toEqual(["b3 overflow", "b4 overflow"]);
    hang.resolve();
    await Promise.all(pending);
    await slow.idle();
    expect(slow.stats).toEqual({ delivered: 2, retried: 0, dropped: 2 });
  });
});

describe("PubSubFanoutBus", () => {
  test("owner egress is one publish per batch, however many shards subscribe", async () => {
    const broker = new MemoryPubSub();
    const owner = new PubSubFanoutBus(broker);
    const got: string[] = [];
    const shardBuses = Array.from({ length: 60 }, (_, i) => {
      const bus = new PubSubFanoutBus(broker);
      bus.subscribe("workspaces/ws1", (m) => void got.push(`s${i}:${m.batch.batchId}`));
      return bus;
    });
    await owner.publish(message("workspaces/ws1", 1));
    await owner.publish(message("workspaces/ws1", 2));
    await tick(1);
    expect(broker.published).toBe(2);
    expect(got).toHaveLength(120);
    expect(got.filter((g) => g.startsWith("s59:"))).toEqual(["s59:b1", "s59:b2"]);
    expect(shardBuses).toHaveLength(60);
  });

  test("holds one broker subscription per workspace and drops it with the last handler", async () => {
    const broker = new MemoryPubSub();
    const bus = new PubSubFanoutBus(broker, { subjectPrefix: "sb" });
    const subject = bus.subjectFor("workspaces/ws1");
    expect(subject).toBe("sb.workspaces=2Fws1");
    const off1 = bus.subscribe("workspaces/ws1", () => {});
    const off2 = bus.subscribe("workspaces/ws1", () => {});
    await tick();
    expect(broker.subscriberCount(subject)).toBe(1);
    off1();
    await tick();
    expect(broker.subscriberCount(subject)).toBe(1);
    off2();
    await tick();
    expect(broker.subscriberCount(subject)).toBe(0);
  });

  test("works with a promise-returning subscribe and an unsubscribe object (NATS style), and bytes payloads", async () => {
    const handlers = new Map<string, (payload: Uint8Array) => void>();
    let unsubscribed = 0;
    const errors: unknown[] = [];
    const bus = new PubSubFanoutBus(
      {
        publish: async (subject, payload) => handlers.get(subject)?.(new TextEncoder().encode(payload)),
        subscribe: async (subject, handler) => {
          handlers.set(subject, handler);
          return { unsubscribe: () => void unsubscribed++ };
        },
      },
      { onError: (e) => errors.push(e) },
    );
    const got: string[] = [];
    const off = bus.subscribe("ws1", (m) => void got.push(m.batch.batchId));
    await tick();
    await bus.publish(message("ws1", 1));
    handlers.get(bus.subjectFor("ws1"))!(new TextEncoder().encode("not json"));
    await tick();
    expect(got).toEqual(["b1"]);
    expect(errors).toHaveLength(1);
    off();
    await tick();
    expect(unsubscribed).toBe(1);
  });

  test("subject tokens are safe for NATS and Redis and never collide", () => {
    expect(fanoutSubjectToken("ws_1-a")).toBe("ws_1-a");
    expect(fanoutSubjectToken("a.b*c>d e")).toBe("a=2Eb=2Ac=3Ed=20e");
    expect(fanoutSubjectToken("a=2Eb")).not.toBe(fanoutSubjectToken("a.b"));
    expect(fanoutSubjectToken("é")).toBe("=C3=A9");
    const m = message("ws1", 1);
    expect(decodeFanoutMessage(encodeFanoutMessage(m))).toEqual(m);
    expect(() => decodeFanoutMessage("{}")).toThrow();
  });
});
