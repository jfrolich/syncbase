/**
 * RFC 0003 Phase 4b: the edge reader under concurrency, through the real
 * endpoints (`createSyncbaseWorker`: `/sync/query`, `/sync/aggregate`,
 * `/sync/explain`, `/sync/partial`).
 *
 * Deterministic forced interleavings, compaction checkpoints, partitioned hot
 * shadowing, and I/O round bounds. The randomized differential suite lives in
 * `edge-read-concurrency.fuzz.ts` (`bun run test:fuzz`).
 */

import { describe, expect, test } from "bun:test";
import type { AggregateResult, MutationOp, QueryCursor, QueryResult, QuerySpec } from "@syncbase/client";
import {
  CHECKPOINT_BUCKETS,
  DEFAULT_CHECKPOINT_LIFETIME_MS,
  MAX_MISSING_RESTARTS,
  MAX_SETTLE_ATTEMPTS,
  MemoryObjectStore,
  ObjectEpochWalStore,
  PartitionedWorkspaceSequencer,
  WorkspaceFanout,
  WorkspaceSequencer,
  manifestObjectKeys,
  objectStoreAsR2Bucket,
  parseManifestV2,
  sweepOrphans,
  syncGroupPartitionResolver,
} from "../src/index.ts";
import { at, bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import {
  EventRows,
  GROUPS,
  type GetHook,
  MAX_COLD_ROUNDS,
  MAX_WARM_ROUNDS,
  USERS,
  WORDS,
  type Worker,
  buildOracle,
  call,
  expectedPage,
  idOf,
  instrumentedR2,
  issueSchema,
  loadIndexWasm,
  logical,
  makeWorker,
  newLog,
  rng,
  sortsByScore,
} from "./edge-read-concurrency-helpers.ts";
import { rid } from "../../client/test/rid.ts";

interface Hooks {
  /** Before the owner's tail is read. */
  beforeTail?: () => Promise<void> | void;
  /** After it was read, before it is returned. */
  afterTail?: () => Promise<void> | void;
  /** Before any GET of the bucket (manifests, levels, segments, index files). */
  get?: GetHook;
}

/**
 * One workspace with an owner, the rows of its events, and a worker whose reads run `hooks`.
 * `checkpointLifetimeMs: 0`: compactions delete what they replace at once (default: kept 15 minutes).
 */
async function workspace(seed: number, opts: { checkpointLifetimeMs?: number } = {}) {
  const { codec } = await loadIndexWasm();
  const inner = new MemoryObjectStore();
  const schemaOf = { schema: issueSchema(), schemaVersion: 1 };
  const prefix = "workspaces/ws";
  let epoch = 0;
  const open = (schema = schemaOf.schema) =>
    new WorkspaceSequencer({
      workspaceId: "ws",
      schema,
      schemaVersion: schemaOf.schemaVersion,
      objectStore: inner,
      segmentCodec: codec,
      walStore: new ObjectEpochWalStore(inner, prefix, { retryBaseDelayMs: 1 }),
      ownerEpoch: ++epoch,
      flushThresholdEvents: 1_000_000,
      flushThresholdBytes: 0,
      autoCompaction: { l0FanIn: 100, maxSegmentBytes: 64 * 1024 },
      indexCompaction: { fanIn: 100, maxFileBytes: 64 * 1024 },
      ...(opts.checkpointLifetimeMs !== undefined ? { checkpointLifetimeMs: opts.checkpointLifetimeMs } : {}),
    });
  const ws = {
    seq: open(),
    inner,
    codec,
    rows: new EventRows(schemaOf.schema),
    hooks: {} as Hooks,
    log: newLog(),
    tailReads: 0,
    manifestReads: 0,
    open,
  };
  const r = rng(seed);
  const commit = async (ops: MutationOp[]) => ws.rows.apply(await ws.seq.commitBatch(entry(uniqueTag(`w${seed}`), ops, GROUPS)));
  const put = (n: number, title: string, votes = n % 5, group = GROUPS[n % 3]!): MutationOp => ({
    op: "put",
    model: "Issue",
    id: idOf(n),
    fields: { title, body: "x", votes, teamId: group.slice(5) },
    syncGroups: [group],
  });
  // The owner, with hooks around its tail reads. Like an owner over RPC (Cloudflare), it does not
  // lend its in-memory root, so every query reads manifest.json where the hooks can interleave
  // (the randomized differential runs owners that do).
  const owner = new Proxy({} as WorkspaceSequencer, {
    get(_t, prop) {
      if (prop === "currentResolvedManifest") return undefined;
      if (prop === "readTail") {
        return async (model: string, ids?: readonly string[]) => {
          ws.tailReads++;
          if (process.env.SB_KEYS) console.log("TAIL");
          await ws.hooks.beforeTail?.();
          const tail = await ws.seq.readTail(model, ids);
          await ws.hooks.afterTail?.();
          return tail;
        };
      }
      const v = (ws.seq as unknown as Record<string | symbol, unknown>)[prop];
      return typeof v === "function" ? (v as (...a: unknown[]) => unknown).bind(ws.seq) : v;
    },
  });
  const r2 = instrumentedR2(inner, {
    log: ws.log,
    get: async (key, ranged) => {
      if (key.endsWith("/manifest.json")) ws.manifestReads++;
      if (process.env.SB_KEYS) console.log("GET", key, ranged);
      await ws.hooks.get?.(key, ranged);
    },
  });
  const worker = (schema = schemaOf.schema) =>
    makeWorker({ schema, schemaVersion: schemaOf.schemaVersion, migrations: [], codec, r2, sequencer: () => owner });
  return { ...ws, ws, r, commit, put, worker, oracle: () => buildOracle(schemaOf.schema, new Map([["", ws.rows]])) };
}

/** `/sync/query` as `user` must equal the oracle after it (and report that headSeq). */
async function expectQuery(w: Awaited<ReturnType<typeof workspace>>, worker: Worker, spec: QuerySpec, user = "admin", headSeq?: number) {
  const res = await call<QueryResult & { headSeq: number }>(worker, "POST", "/sync/query", { spec }, user);
  // After the request: hooks may write while it runs.
  const o = await w.oracle();
  expect(res.status, JSON.stringify(res.body)).toBe(200);
  const want = expectedPage(o, user, spec);
  expect(logical(res.body.hits, true)).toEqual(logical(want.hits, true));
  expect(res.body.hasNext).toBe(want.hasNext);
  expect(res.body.headSeq).toBe(headSeq ?? w.ws.rows.headSeq);
  return res.body;
}

const TEXT_SPEC: QuerySpec = {
  model: "Issue",
  filter: { type: "text", field: "title", query: "rust" },
  sort: [{ field: "_score", direction: "desc" }],
  limit: 5,
  includeTotal: true,
};
const SORTED_SPEC: QuerySpec = {
  model: "Issue",
  filter: { type: "eq", field: "teamId", value: "a" },
  sort: [{ field: "votes", direction: "desc" }],
  limit: 4,
};

describe("edge reader: forced interleavings", () => {
  test("a consolidation between the tail read and the manifest read: the tail is read again", async () => {
    const w = await workspace(1);
    await w.commit(Array.from({ length: 12 }, (_, n) => w.put(n, n % 2 ? "rust index" : "merge")));
    await w.ws.seq.flushL0ToR2();
    await w.commit(Array.from({ length: 6 }, (_, n) => w.put(n + 12, "rust fence")));
    let fired = 0;
    w.ws.hooks.afterTail = async () => {
      if (fired++ > 0) return;
      await w.ws.seq.flushL0ToR2();
    };
    for (const spec of [TEXT_SPEC, SORTED_SPEC]) {
      fired = 0;
      w.ws.tailReads = 0;
      await w.commit([w.put(40 + fired, "rust level")]);
      await expectQuery(w, w.worker(), spec);
      // The first tail was older than the manifest: read once more, fresh.
      expect(w.ws.tailReads).toBe(2);
    }
  });

  test("a consolidation between the manifest read and the first range read: the snapshot still answers", async () => {
    const w = await workspace(2);
    await w.commit(Array.from({ length: 12 }, (_, n) => w.put(n, n % 2 ? "rust index" : "merge")));
    await w.ws.seq.flushL0ToR2();
    await w.commit(Array.from({ length: 6 }, (_, n) => w.put(n + 12, "rust fence")));
    const before = await w.oracle();
    const head = w.ws.rows.headSeq;
    let fired = false;
    w.ws.hooks.get = async (key, ranged) => {
      if (fired || !ranged) return;
      fired = true;
      // A write and its consolidation land after the manifest was read.
      await w.commit([w.put(30, "rust rust rust")]);
      await w.ws.seq.flushL0ToR2();
      void key;
    };
    const res = await call<QueryResult & { headSeq: number }>(w.worker(), "POST", "/sync/query", { spec: TEXT_SPEC }, "admin");
    expect(res.status).toBe(200);
    expect(fired).toBe(true);
    // The answer is the snapshot's: before the write, at its headSeq.
    expect(res.body.headSeq).toBe(head);
    const want = expectedPage(before, "admin", TEXT_SPEC);
    expect(logical(res.body.hits, true)).toEqual(logical(want.hits, true));
    expect(res.body.total).toBe(want.total);
    // The next query sees the write.
    w.ws.hooks.get = undefined;
    await expectQuery(w, w.worker(), TEXT_SPEC);
  });

  test("regression: manifest and tail that never settle answer a retryable 503 (was a 500) after bounded reloads", async () => {
    const w = await workspace(3);
    await w.commit(Array.from({ length: 8 }, (_, n) => w.put(n, "rust")));
    await w.ws.seq.flushL0ToR2();
    let n = 100;
    const consolidate = async () => {
      await w.commit([w.put(n++, "rust merge")]);
      await w.ws.seq.flushL0ToR2();
    };
    // A consolidation before every tail read and every manifest read: the
    // tail is always ahead of the manifest just read, or behind the next.
    w.ws.hooks.beforeTail = consolidate;
    w.ws.hooks.get = async (key) => {
      if (key.endsWith("/manifest.json")) await consolidate();
    };
    w.ws.tailReads = 0;
    w.ws.manifestReads = 0;
    const res = await call<{ error: string; retryable: boolean }>(w.worker(), "POST", "/sync/query", { spec: TEXT_SPEC }, "admin");
    expect(res.status).toBe(503);
    expect(res.retryAfter).toBe("1");
    expect(res.body.retryable).toBe(true);
    expect(res.body.error).toMatch(/index-changing: manifest and tail did not settle/);
    // One read of each, then MAX_SETTLE_ATTEMPTS reloads (of the tail,
    // then the manifest it is now ahead of): the bound, reached.
    expect([w.ws.tailReads, w.ws.manifestReads]).toEqual([1 + MAX_SETTLE_ATTEMPTS, 1 + MAX_SETTLE_ATTEMPTS]);
    // Once writes pause, the same request answers.
    w.ws.hooks = {};
    await expectQuery(w, w.worker(), TEXT_SPEC);
  });

  /** Compact everything (rows and index) so every object the last manifest named is deleted. */
  const compactAll = async (w: Awaited<ReturnType<typeof workspace>>, n: number) => {
    // Rewrites every row segment (the write overlaps them all) and index file.
    await w.commit([w.put(n % 16, "rust token"), w.put(0, `rust ${n}`)]);
    await w.ws.seq.flushL0ToR2();
    await w.ws.seq.waitForBackgroundWork();
    await w.ws.seq.compactLeveled({ force: true });
    await w.ws.seq.compactIndex({ force: true });
  };

  for (const deletions of [1, 2]) {
    test(`${deletions === 2 ? "regression (was a 500): " : ""}a compaction without checkpoints deletes an object mid-query (${deletions === 1 ? "once" : "again during the restart"}): the query restarts on the new manifest`, async () => {
      const w = await workspace(4 + deletions, { checkpointLifetimeMs: 0 });
      await w.commit(Array.from({ length: 16 }, (_, n) => w.put(n, n % 2 ? "rust index" : "merge")));
      await w.ws.seq.flushL0ToR2();
      await w.ws.seq.compactLeveled({ force: true });
      await w.commit(Array.from({ length: 4 }, (_, n) => w.put(n + 16, "rust fence")));
      const deleted: string[] = [];
      let calls = 0;
      let executions = 0;
      let armed = false;
      w.ws.hooks.get = async (key, ranged) => {
        if (key.endsWith("/manifest.json")) armed = true;
        // The first range read of an execution (one manifest read each).
        if (ranged && armed) {
          armed = false;
          executions++;
          if (executions <= deletions) {
            await compactAll(w, 200 + ++calls);
            expect(await w.ws.inner.get(key), `${key} deleted by the compaction`).toBeNull();
            deleted.push(key);
          }
        }
      };
      for (const spec of [TEXT_SPEC, SORTED_SPEC]) {
        executions = 0;
        deleted.length = 0;
        await expectQuery(w, w.worker(), spec);
        expect(deleted.length).toBe(deletions);
        expect(executions).toBe(deletions + 1);
      }
    });
  }

  test("regression: objects deleted under every restart answer a retryable 503 (was a 500) after bounded restarts", async () => {
    const w = await workspace(7, { checkpointLifetimeMs: 0 });
    await w.commit(Array.from({ length: 16 }, (_, n) => w.put(n, "rust index")));
    await w.ws.seq.flushL0ToR2();
    let executions = 0;
    let armed = false;
    w.ws.hooks.get = async (key, ranged) => {
      if (key.endsWith("/manifest.json")) armed = true;
      if (ranged && armed) {
        armed = false;
        executions++;
        await compactAll(w, 300 + executions);
      }
    };
    const res = await call<{ error: string; retryable: boolean }>(w.worker(), "POST", "/sync/query", { spec: TEXT_SPEC }, "admin");
    expect(res.status).toBe(503);
    expect(res.body.retryable).toBe(true);
    expect(res.body.error).toMatch(/index-changing: .* was gone after/);
    expect(executions).toBe(MAX_MISSING_RESTARTS + 1);
    w.ws.hooks = {};
    await expectQuery(w, w.worker(), TEXT_SPEC);
  });

  test("a reindex without checkpoints lands mid-query: the restart finds the index built for another schema (503 index-building)", async () => {
    const w = await workspace(8, { checkpointLifetimeMs: 0 });
    await w.commit(Array.from({ length: 16 }, (_, n) => w.put(n, "rust index")));
    await w.ws.seq.flushL0ToR2();
    await w.ws.seq.compactLeveled({ force: true });
    const oldWorker = w.worker();
    let fired = false;
    w.ws.hooks.get = async (key, ranged) => {
      if (fired || !ranged || !key.endsWith(".sbidx")) return;
      fired = true;
      // The new owner runs a schema with another full-text field: its
      // index compaction reindexes and deletes the old index files.
      await w.ws.seq.flushL0ToR2();
      w.ws.seq = w.ws.open(issueSchema(true));
      await w.ws.seq.compactIndex();
      expect(await w.ws.inner.get(key)).toBeNull();
    };
    const res = await call<{ error: string; retryable: boolean }>(oldWorker, "POST", "/sync/query", { spec: TEXT_SPEC }, "admin");
    expect(fired).toBe(true);
    expect(res.status).toBe(503);
    expect(res.body.retryable).toBe(true);
    expect(res.body.error).toMatch(/index-building/);
    // A worker on the new schema answers.
    w.ws.hooks = {};
    const worker = w.worker(issueSchema(true));
    const o = await w.oracle();
    const ok = await call<QueryResult & { headSeq: number }>(worker, "POST", "/sync/query", { spec: TEXT_SPEC }, "admin");
    expect(ok.status).toBe(200);
    expect(ok.body.hits.map((h) => h.id)).toEqual(expectedPage(o, "admin", TEXT_SPEC).hits.map((h) => h.id));
  });

  // -------------------------------------------------------------------------
  // Compaction checkpoints (default lifetime): what a compaction replaced
  // stays until its checkpoint expires
  // -------------------------------------------------------------------------

  const PREFIX = "workspaces/ws";
  const storedObjects = (w: Awaited<ReturnType<typeof workspace>>) =>
    w.ws.inner.keys().filter((k) => /\/(segments|index|manifests)\//.test(k)).sort();
  const namedObjects = async (w: Awaited<ReturnType<typeof workspace>>) => {
    const root = parseManifestV2(await (await w.ws.inner.get(`${PREFIX}/manifest.json`))!.text());
    return { root, keys: [...(await manifestObjectKeys(w.ws.inner, PREFIX, root))].sort() };
  };

  test("compactions and sweeps land between the rounds of a query: every object stays, nothing restarts, the snapshot answers", async () => {
    const w = await workspace(21);
    await w.commit(Array.from({ length: 16 }, (_, n) => w.put(n, n % 2 ? "rust index" : "merge")));
    await w.ws.seq.flushL0ToR2();
    await w.ws.seq.compactLeveled({ force: true });
    await w.commit(Array.from({ length: 4 }, (_, n) => w.put(n + 16, "rust fence")));
    let n = 0;
    for (const spec of [TEXT_SPEC, SORTED_SPEC]) {
      const before = await w.oracle();
      const head = w.ws.rows.headSeq;
      const namedBefore = (await namedObjects(w)).keys;
      w.ws.manifestReads = 0;
      w.ws.log.missing.length = 0;
      w.ws.log.objects.clear();
      let waves = 0;
      let busy = false;
      w.ws.hooks.get = async (_key, ranged) => {
        // Once per wave of range reads; the other reads of the wave go on meanwhile.
        if (!ranged || busy) return;
        busy = true;
        waves++;
        // Writes, their consolidation, a rewrite of every row segment and
        // index file, and a sweep without grace.
        await compactAll(w, 400 + ++n);
        const swept = await sweepOrphans(w.ws.inner, PREFIX, { graceMs: 0 });
        expect(swept.deleted).toEqual([]);
        busy = false;
      };
      const res = await call<QueryResult & { headSeq: number }>(w.worker(), "POST", "/sync/query", { spec }, "admin");
      w.ws.hooks.get = undefined;
      expect(res.status, JSON.stringify(res.body)).toBe(200);
      // The query ran over several rounds with a compaction in each of them.
      expect(waves).toBeGreaterThanOrEqual(2);
      // One manifest, read once: no object was gone, nothing restarted.
      expect(w.ws.log.missing).toEqual([]);
      expect(w.ws.manifestReads).toBe(1);
      // The answer is the snapshot's: the rows and headSeq of that manifest and tail.
      expect(res.body.headSeq).toBe(head);
      const want = expectedPage(before, "admin", spec);
      expect(logical(res.body.hits, true)).toEqual(logical(want.hits, true));
      expect(res.body.hasNext).toBe(want.hasNext);
      if (spec.includeTotal) expect(res.body.total).toBe(want.total);
      // Every object the query read was replaced under it (the manifest names
      // none of them any more), and all its manifest named is still there.
      const { root, keys: namedNow } = await namedObjects(w);
      expect(w.ws.log.objects.size).toBeGreaterThan(1);
      expect([...w.ws.log.objects].filter((k) => namedNow.includes(k))).toEqual([]);
      const stored = storedObjects(w);
      expect(namedBefore.filter((k) => !stored.includes(k))).toEqual([]);
      // The manifest stays small: one entry, whatever the number of compactions.
      expect(root.checkpoints).toHaveLength(1);
      // The next query sees the writes.
      await expectQuery(w, w.worker(), spec);
    }

    // Past the lifetime the sweeper removes the checkpoint and what it kept;
    // queries run on what the manifest names.
    const late = Date.now() + DEFAULT_CHECKPOINT_LIFETIME_MS + DEFAULT_CHECKPOINT_LIFETIME_MS / CHECKPOINT_BUCKETS;
    const swept = await sweepOrphans(w.ws.inner, PREFIX, { graceMs: 0, nowMs: late });
    expect(swept.expiredCheckpoints).toHaveLength(1);
    expect(swept.deleted.length).toBeGreaterThan(10);
    const { root, keys } = await namedObjects(w);
    expect(root.checkpoints).toBeUndefined();
    expect(storedObjects(w)).toEqual(keys);
    w.ws.log.missing.length = 0;
    for (const spec of [TEXT_SPEC, SORTED_SPEC]) await expectQuery(w, w.worker(), spec);
    // The owner's next swap rebases onto the manifest the sweeper wrote.
    await w.commit([w.put(90, "rust after the sweep")]);
    await w.ws.seq.flushL0ToR2();
    await expectQuery(w, w.worker(), TEXT_SPEC);
    expect(w.ws.log.missing).toEqual([]);
  });

  test("a reindex lands mid-query: the query finishes on the index files it started on", async () => {
    const w = await workspace(22);
    await w.commit(Array.from({ length: 16 }, (_, n) => w.put(n, "rust index")));
    await w.ws.seq.flushL0ToR2();
    await w.ws.seq.compactLeveled({ force: true });
    const before = await w.oracle();
    const head = w.ws.rows.headSeq;
    const oldWorker = w.worker();
    let fired = false;
    w.ws.hooks.get = async (key, ranged) => {
      if (fired || !ranged || !key.endsWith(".sbidx")) return;
      fired = true;
      // The new owner runs a schema with another full-text field: its index
      // compaction reindexes. The old index files stay behind its checkpoint.
      w.ws.seq = w.ws.open(issueSchema(true));
      const [reindex] = await w.ws.seq.compactIndex();
      expect(reindex!.kind).toBe("reindex");
      expect(reindex!.pinnedKeys).toContain(key);
      expect(await w.ws.inner.get(key)).not.toBeNull();
    };
    w.ws.manifestReads = 0;
    const res = await call<QueryResult & { headSeq: number }>(oldWorker, "POST", "/sync/query", { spec: TEXT_SPEC }, "admin");
    expect(fired).toBe(true);
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    expect(w.ws.manifestReads).toBe(1);
    expect(w.ws.log.missing).toEqual([]);
    expect(res.body.headSeq).toBe(head);
    const want = expectedPage(before, "admin", TEXT_SPEC);
    expect(logical(res.body.hits, true)).toEqual(logical(want.hits, true));
    expect(res.body.total).toBe(want.total);
    // Its next query loads the new manifest: the index is built for another schema.
    w.ws.hooks = {};
    const next = await call<{ error: string }>(oldWorker, "POST", "/sync/query", { spec: TEXT_SPEC }, "admin");
    expect(next.status).toBe(503);
    expect(next.body.error).toMatch(/index-building/);
  });

  test("a query that outlives the checkpoint lifetime restarts on the new manifest, as without checkpoints", async () => {
    const w = await workspace(23);
    await w.commit(Array.from({ length: 16 }, (_, n) => w.put(n, n % 2 ? "rust index" : "merge")));
    await w.ws.seq.flushL0ToR2();
    await w.commit(Array.from({ length: 4 }, (_, n) => w.put(n + 16, "rust fence")));
    let fired = false;
    w.ws.hooks.get = async (key, ranged) => {
      if (fired || !ranged) return;
      fired = true;
      await compactAll(w, 500);
      expect(await w.ws.inner.get(key)).not.toBeNull();
      // The sweeper's clock is past the checkpoint: the object goes.
      await sweepOrphans(w.ws.inner, PREFIX, { graceMs: 0, nowMs: Date.now() + 2 * DEFAULT_CHECKPOINT_LIFETIME_MS });
      expect(await w.ws.inner.get(key)).toBeNull();
    };
    w.ws.manifestReads = 0;
    await expectQuery(w, w.worker(), TEXT_SPEC);
    expect(fired).toBe(true);
    expect(w.ws.manifestReads).toBe(2);
    expect(w.ws.log.missing.length).toBeGreaterThan(0);
  });

  test("hot rows shadow flushed rows: patches, deletes and recreations in the tail", async () => {
    const w = await workspace(9);
    await w.commit(Array.from({ length: 20 }, (_, n) => w.put(n, n % 2 ? "rust index" : "merge level")));
    await w.ws.seq.flushL0ToR2();
    await w.ws.seq.compactLeveled({ force: true });
    // Rows that stop matching, start matching, move group, are deleted
    // and recreated, all unflushed.
    await w.commit([
      { op: "patch", model: "Issue", id: idOf(1), fields: { title: "merge" } },
      { op: "patch", model: "Issue", id: idOf(2), fields: { title: "rust rust" } },
      { op: "patch", model: "Issue", id: idOf(3), fields: { votes: 4 } },
      { op: "delete", model: "Issue", id: idOf(5) },
      { op: "delete", model: "Issue", id: idOf(7) },
      w.put(7, "rust again", 4, "team:b"),
      w.put(9, "rust", 0, "team:c"),
    ]);
    const worker = w.worker();
    for (const user of Object.keys(USERS)) {
      for (const spec of [TEXT_SPEC, SORTED_SPEC, { ...SORTED_SPEC, filter: { type: "range", field: "votes", gte: 2 } } as QuerySpec]) {
        await expectQuery(w, worker, spec, user);
      }
    }
  });
});

// ---------------------------------------------------------------------------
// Partitioned reads
// ---------------------------------------------------------------------------

async function partitioned() {
  const { codec } = await loadIndexWasm();
  const inner = new MemoryObjectStore();
  const schema = issueSchema();
  const resolver = syncGroupPartitionResolver();
  const parts = new Map<string, WorkspaceSequencer>();
  const roots = new Map<string, EventRows>();
  const sharded = new PartitionedWorkspaceSequencer({
    workspaceId: "ws",
    resolver,
    getPartition: (pid) => {
      let s = parts.get(pid);
      if (!s) {
        s = new WorkspaceSequencer({
          workspaceId: "ws",
          partitionId: pid,
          schema,
          sql: bunSqlite(),
          objectStore: inner,
          segmentCodec: codec,
          flushThresholdEvents: 1_000_000,
          flushThresholdBytes: 0,
        });
        parts.set(pid, s);
        roots.set(pid, new EventRows(schema));
      }
      return s;
    },
  });
  const worker = makeWorker({
    schema,
    schemaVersion: 1,
    migrations: [],
    codec,
    r2: objectStoreAsR2Bucket(inner),
    sequencer: () => sharded,
    partitioned: (groups) => resolver.partitionsForUser(groups),
  });
  const commit = async (group: string, ops: MutationOp[]) => {
    const batch = await sharded.commitBatch(entry(uniqueTag("lp"), ops.map((op) => at(group, op)), [group]));
    sharded.getPartition(group);
    await roots.get(group)!.apply(batch);
    return batch;
  };
  const oracle = () => buildOracle(schema, roots, (groups) => resolver.partitionsForUser(groups));
  return { sharded, parts, roots, worker, commit, oracle };
}

const put = (id: string, group: string, title: string, votes: number): MutationOp => ({
  op: "put",
  model: "Issue",
  id,
  fields: { title, body: "x", votes, teamId: group.slice(5) },
  syncGroups: [group],
});

describe("edge reader: immutable partitions", () => {
  for (const flushed of [false, true]) {
    test(`regression: a superseded version in one partition never answers for its row (${flushed ? "flushed" : "hot"})`, async () => {
      const p = await partitioned();
      await p.commit("team:a", [put(rid("m-1"), "team:a", "rust", 3), put(rid("m-2"), "team:a", "rust", 1), put(rid("k-1"), "team:a", "rust", 2)]);
      await p.commit("team:b", [put(rid("k-2"), "team:b", "rust", 2)]);
      if (flushed) await p.sharded.flushAllL0ToR2();
      const conflict = await p.sharded.commitBatch(entry(uniqueTag("lp"), [
        at("team:a", put(rid("m-1"), "team:b", "merge", 0)), at("team:a", put(rid("m-2"), "team:b", "rust", 4))]));
      expect(conflict.rejected.map(r => r.reason)).toEqual(["immutable_partition_key", "immutable_partition_key"]);
      if (flushed) await p.sharded.flushAllL0ToR2();
      const o = await p.oracle();
      const specs: QuerySpec[] = [
        { ...TEXT_SPEC, limit: 10 },
        { model: "Issue", filter: { type: "range", field: "votes", gte: 2 }, sort: [{ field: "votes", direction: "desc" }], limit: 10, includeTotal: true },
        { model: "Issue", filter: { type: "eq", field: "teamId", value: "a" }, limit: 10, includeTotal: true },
        // Page by one: the partition with more hits than it returned.
        { model: "Issue", filter: { type: "range", field: "votes", gte: 1 }, sort: [{ field: "votes", direction: "desc" }], limit: 1 },
      ];
      for (const spec of specs) {
        const ids: string[] = [];
        let after: QueryCursor | undefined;
        for (let i = 0; i < 10; i++) {
          const res = await call<QueryResult>(p.worker, "POST", "/sync/query", { spec: { ...spec, ...(after ? { after } : {}) } }, "admin");
          expect(res.status, JSON.stringify(res.body)).toBe(200);
          if (i === 0 && spec.includeTotal) expect(res.body.total).toBe(expectedPage(o, "admin", spec, true).total);
          ids.push(...res.body.hits.map((h) => h.id));
          const every = expectedPage(o, "admin", { ...spec, limit: undefined }, true).hits;
          for (const h of res.body.hits) expect(h.fields).toEqual(every.find((x) => x.id === h.id)!.fields);
          if (!res.body.hasNext) break;
          after = res.body.nextCursor!;
        }
        const { limit: _l, ...all } = spec;
        const want = expectedPage(o, "admin", all, true).hits.map((h) => h.id);
        // `_score` is per partition: the order across partitions is not the oracle's.
        if (sortsByScore(spec)) expect([...ids].sort(), JSON.stringify(spec)).toEqual([...want].sort());
        else expect(ids, JSON.stringify(spec)).toEqual(want);
        const { sort: _s, limit: _l2, includeTotal: _t, ...filterOnly } = spec;
        const ex = await call<{ counts: { rowsMatched: number } }>(p.worker, "POST", "/sync/explain", { spec: { ...filterOnly, includeTotal: true }, analyze: true }, "admin");
        expect(ex.status).toBe(200);
        expect(ex.body.counts.rowsMatched).toBe(o.visible("admin").countQuery(filterOnly));
        const agg = {
          model: "Issue",
          ...(spec.filter ? { filter: spec.filter } : {}),
          aggregate: { groups: [{ name: "team", field: "teamId", form: "value" }], measures: [{ name: "n", kind: "countAll" }, { name: "votes", kind: "sum", field: "votes" }] },
        } as QuerySpec;
        const ag = await call<AggregateResult>(p.worker, "POST", "/sync/aggregate", agg, "admin");
        expect(ag.status).toBe(200);
        expect(ag.body.groups).toEqual(o.visible("admin").aggregate(agg).groups);
      }
    });

    test(`regression: superseded rows that empty a page before its offset continue past them (was an error) (${flushed ? "flushed" : "hot"})`, async () => {
      const p = await partitioned();
      // Three formerly matching rows drop out before the page offset.
      await p.commit("team:a", [put(rid("m-1"), "team:a", "rust", 10), put(rid("m-2"), "team:a", "rust", 9), put(rid("m-3"), "team:a", "rust", 8), put(rid("a-1"), "team:a", "rust", 3), put(rid("a-2"), "team:a", "rust", 2), put(rid("a-3"), "team:a", "rust", 1)]);
      if (flushed) await p.sharded.flushAllL0ToR2();
      await p.commit("team:b", [put(rid("b-1"), "team:b", "rust", 1)]);
      await p.commit("team:a", [put(rid("m-1"), "team:a", "rust", 0), put(rid("m-2"), "team:a", "rust", 0), put(rid("m-3"), "team:a", "rust", 0)]);
      if (flushed) await p.sharded.flushAllL0ToR2();
      const o = await p.oracle();
      const base: QuerySpec = { model: "Issue", filter: { type: "range", field: "votes", gte: 1 }, sort: [{ field: "votes", direction: "desc" }], includeTotal: true };
      const all = expectedPage(o, "admin", base, true).hits.map((h) => h.id);
      expect(all).toEqual([rid("a-1"), rid("a-2"), rid("a-3"), rid("b-1")]);
      for (const limit of [1, 2]) {
        for (let offset = 1; offset <= all.length + 1; offset++) {
          const spec = { ...base, limit, offset };
          const res = await call<QueryResult>(p.worker, "POST", "/sync/query", { spec }, "admin");
          expect(res.status, `${limit}/${offset}: ${JSON.stringify(res.body)}`).toBe(200);
          expect(res.body.total).toBe(all.length);
          // Pages through the cursor to the end: exactly the hits from the offset on.
          const ids = res.body.hits.map((h) => h.id);
          let next = res.body;
          for (let i = 0; next.hasNext && i < 10; i++) {
            const r = await call<QueryResult>(p.worker, "POST", "/sync/query", { spec: { ...base, limit, after: next.nextCursor } }, "admin");
            expect(r.status).toBe(200);
            ids.push(...r.body.hits.map((h) => h.id));
            next = r.body;
          }
          expect(ids, `${limit}/${offset}`).toEqual(all.slice(offset));
        }
      }
    });
  }
});

describe("edge reader: an ID two partitions use", () => {
  // Which of the two rows, and the segment they were deleted or updated in, are flushed.
  for (const flushes of ["", "a", "b", "ab"]) {
    test(`every read gives whole rows, a merged one that of the first partition the caller may see (flushed: ${flushes || "none"})`, async () => {
      const p = await partitioned();
      const fanout = new WorkspaceFanout({}, { commitBatch: entry => p.sharded.commitBatch(entry),
        readHotSnapshot: async () => (await Promise.all([...p.parts.values()].map(s => s.readHotSnapshot()))).flat() }, { schema: issueSchema() });
      const commit = async (group: string, ops: MutationOp[]) => {
        const batch = await p.commit(group, ops);
        expect(batch.rejected).toEqual([]);
        await fanout.broadcastDelta({ ...batch, partitionId: group, headSeq: batch.partitionSeqs![group]! });
      };
      const flush = async () => {
        for (const f of flushes) await p.parts.get(`team:${f}`)!.flushL0ToR2();
      };
      // `b`'s clock is ahead and only its row matches the filter.
      await commit("team:b", [put(rid("b-1"), "team:b", "rust", 7), put(rid("b-2"), "team:b", "rust", 0), put(rid("x"), "team:b", "merge", 9)]);
      await commit("team:a", [put(rid("x"), "team:a", "rust", 3), put(rid("a-1"), "team:a", "rust", 8)]);
      const check = async (user: string, want: Record<string, number>, ...inBoot: string[]) => {
        const context = `${user} ${flushes}`;
        const seen = (rows: Array<{ id: string; votes: unknown; teamId: unknown }>) => {
          expect(Object.fromEntries(rows.map(r => [r.id, r.votes])), context).toEqual(want);
          expect(rows, context).toHaveLength(Object.keys(want).length);
          for (const r of rows) if (r.id === rid("x")) expect(r.teamId, context).toBe(r.votes === 3 ? "a" : "b");
        };
        type Loaded = { rows: Array<{ key: { id: string }; row: { partition?: string; fields: Record<string, { value: unknown }> } }> };
        const loaded = (r: Loaded) => r.rows.map(({ key, row }) => ({ id: key.id, votes: row.fields.votes!.value, teamId: row.fields.teamId!.value }));
        // A snapshot has both rows, each whole: the replica picks one and reports the clash.
        const boot = (await call<Loaded>(p.worker, "GET", "/sync/bootstrap", null, user)).body;
        const shared = boot.rows.filter(r => r.key.id === rid("x")).sort((r, s) => (r.row.partition! < s.row.partition! ? -1 : 1));
        expect(shared.map(r => r.row.partition), context).toEqual(inBoot);
        for (const r of shared) expect(r.row.fields, context).toMatchObject(r.row.partition === "team:a" ? { votes: { value: 3 }, teamId: { value: "a" } } : { votes: { value: 9 }, teamId: { value: "b" } });
        seen(loaded({ rows: boot.rows.filter(r => !shared.slice(1).includes(r)) }));
        const mirrored = await fanout.readHotRows(USERS[user]!);
        expect(mirrored.warm).toBeTrue();
        const part = async (id: string) => loaded((await call<Loaded>(p.worker, "GET", `/sync/partial?model=Issue&index=id&value=${id}`, null, user)).body);
        seen((await Promise.all([rid("x"), rid("a-1"), rid("b-1"), rid("b-2")].map(part))).flat());
        for (const limit of [1, 10]) {
          const base: QuerySpec = { model: "Issue", filter: { type: "range", field: "votes", gte: 5 }, sort: [{ field: "votes", direction: "desc" }], limit, includeTotal: true };
          const high = Object.keys(want).filter(id => want[id]! >= 5).sort((a, b) => want[b]! - want[a]!);
          const ids: string[] = [];
          for (let after: QueryCursor | undefined, i = 0; i < 10; i++) {
            const { body } = await call<QueryResult>(p.worker, "POST", "/sync/query", { spec: { ...base, ...(after && { after }) } }, user);
            expect(body.total, context).toBe(high.length);
            ids.push(...body.hits.map(h => h.id));
            if (!body.hasNext) break;
            after = body.nextCursor!;
          }
          expect(ids, context).toEqual(high);
        }
        const sum = await call<AggregateResult>(p.worker, "POST", "/sync/aggregate",
          { model: "Issue", aggregate: { groups: [], measures: [{ name: "n", kind: "countAll" }, { name: "votes", kind: "sum", field: "votes" }] } }, user);
        expect(sum.body.groups[0]!.columns, context).toMatchObject({ n: Object.keys(want).length, votes: Object.values(want).reduce((a, b) => a + b, 0) });
        return mirrored.rows.filter(r => r.key.id === rid("x")).map(r => r.row.partition).sort();
      };
      const b = { [rid("b-1")]: 7, [rid("b-2")]: 0 };
      // The mirror starts with what is not flushed.
      await fanout.readHotRows([]);
      // With nothing flushed yet every case is the same: the one without flushes checks it.
      await flush();
      expect(await check("admin", { ...b, [rid("a-1")]: 8, [rid("x")]: 3 }, "team:a", "team:b")).toEqual(["team:a", "team:b"]);
      await check("a", { [rid("a-1")]: 8, [rid("x")]: 3 }, "team:a");
      await check("bc", { ...b, [rid("x")]: 9 }, "team:b");
      // The row of `a` goes: its tombstone hides `a`'s own versions only.
      await commit("team:a", [{ op: "delete", model: "Issue", id: rid("x") }]);
      for (const flushed of flushes ? [false, true] : [false]) {
        if (flushed) await flush();
        expect(await check("admin", { ...b, [rid("a-1")]: 8, [rid("x")]: 9 }, "team:b")).toEqual(["team:a", "team:b"]);
        await check("a", { [rid("a-1")]: 8 });
      }
      fanout.dispose();
    });
  }
});

// ---------------------------------------------------------------------------
// I/O through the endpoints
// ---------------------------------------------------------------------------

describe("edge reader: I/O through the endpoints", () => {
  test("range reads only, rounds within the bound, warm repeats flat", async () => {
    const w = await workspace(10);
    for (let b = 0; b < 4; b++) {
      await w.commit(Array.from({ length: 16 }, (_, n) => w.put(b * 16 + n, `${WORDS[n % 8]} ${WORDS[(n * 3 + b) % 8]}`)));
      await w.ws.seq.flushL0ToR2();
    }
    await w.ws.seq.compactLeveled({ force: true });
    await w.commit(Array.from({ length: 10 }, (_, n) => w.put(200 + n, "rust tail")));
    const specs: QuerySpec[] = [TEXT_SPEC, SORTED_SPEC, { model: "Issue", limit: 20 }, { model: "Issue", filter: { type: "range", field: "votes", gte: 3 }, includeTotal: true, limit: 5 }];
    for (const spec of specs) {
      const worker = w.worker();
      const perRun: number[] = [];
      for (let i = 0; i < 3; i++) {
        w.ws.log.ranged = 0;
        w.ws.log.whole.length = 0;
        const ex = await call<{ io: { rounds: number } }>(worker, "POST", "/sync/explain", { spec, analyze: true }, "admin");
        expect(ex.status).toBe(200);
        expect(ex.body.io.rounds, JSON.stringify(spec)).toBeLessThanOrEqual(i === 0 ? MAX_COLD_ROUNDS : MAX_WARM_ROUNDS);
        await expectQuery(w, worker, spec);
        expect(w.ws.log.whole).toEqual([]);
        perRun.push(w.ws.log.ranged);
      }
      // Warm: the repeats read the same (nothing, from the caches) as each other.
      expect(perRun[2], `${JSON.stringify(spec)} ${perRun}`).toBe(perRun[1]);
      expect(perRun[1]).toBeLessThanOrEqual(perRun[0]!);
    }
  });
});
