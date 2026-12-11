/**
 * RFC 0003 Phase 4b: randomized differential suite of the edge reader through
 * the real endpoints. Run explicitly via `bun run test:fuzz`.
 */

import { describe, expect, test } from "bun:test";
import {
  type AggregateResult,
  type ExplainReport,
  type MutationOp,
  type QueryCursor,
  type QueryResult,
  type QuerySpec,
  type RowKey,
  type RowState,
  type SchemaMigration,
  type ServerBatch,
  toWireCursor,
} from "@syncbase/client";
import {
  DEFAULT_CHECKPOINT_LIFETIME_MS,
  FaultInjectingObjectStore,
  MemoryObjectStore,
  ObjectEpochWalStore,
  PartitionedWorkspaceSequencer,
  WorkspaceSequencer,
  manifestObjectKeys,
  parseManifestV2,
  sweepOrphans,
  syncGroupPartitionResolver,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import {
  EventRows,
  GROUPS,
  MAX_COLD_ROUNDS,
  MAX_WARM_ROUNDS,
  type Oracle,
  type ReadLog,
  USERS,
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
  randomOp,
  randomSpec,
  rng,
  sortsByScore,
  upperTitles,
} from "./edge-read-concurrency-helpers.ts";

const coverage = new Map<string, number>();
const count = (k: string) => coverage.set(k, (coverage.get(k) ?? 0) + 1);

/**
 * Check one query (paged to the end, with `between` run between pages)
 * plus its count, aggregate, explain and partial load against the oracle.
 */
async function checkEndpoints(
  ctx: string,
  worker: Worker,
  oracle: () => Promise<Oracle>,
  spec: QuerySpec,
  user: string,
  log: ReadLog,
  opts: { compareScores: boolean; between?: () => Promise<void>; headSeq?: () => number },
): Promise<void> {
  log.whole.length = 0;
  let o = await oracle();
  // Pages to the end; writes may land between pages: each page equals the
  // oracle at its own headSeq, continuing from the cursor.
  let cursor: QueryCursor | undefined;
  let pageSpec: QuerySpec = spec;
  let emptyNext = false;
  for (let page = 0; page < 30; page++) {
    const res = await call<QueryResult & { headSeq: number; error?: string }>(worker, "POST", "/sync/query", { spec: pageSpec }, user);
    expect(res.status, `${ctx} page ${page}: ${JSON.stringify(res.body)}`).toBe(200);
    if (opts.headSeq) expect(res.body.headSeq, `${ctx} page ${page} headSeq`).toBe(opts.headSeq());
    const want = expectedPage(o, user, pageSpec, !opts.compareScores);
    const score = opts.compareScores || !sortsByScore(spec);
    if (score) {
      // Over partitions a page ends early (with a cursor) when hits of a
      // partition that had more were superseded by another partition.
      const short = !opts.compareScores && res.body.hits.length < want.hits.length && res.body.hasNext;
      const expected = short ? want.hits.slice(0, res.body.hits.length) : want.hits;
      if (short) count("short-page");
      expect(logical(res.body.hits, opts.compareScores), `${ctx} page ${page} hits`).toEqual(logical(expected, opts.compareScores));
      // A partition with more hits than it returned makes `hasNext` true
      // even when those hits are all superseded elsewhere: the next page
      // is then empty and last.
      const spurious = !opts.compareScores && res.body.hasNext && !want.hasNext && !short;
      if (spurious) {
        count("spurious-has-next");
        expect(emptyNext, `${ctx} page ${page}: two spurious pages`).toBe(false);
      }
      if (emptyNext) expect([res.body.hits.length, res.body.hasNext], `${ctx} page ${page} after a spurious hasNext`).toEqual([0, false]);
      emptyNext = spurious && !opts.between;
      if (!spurious) expect(res.body.hasNext, `${ctx} page ${page} hasNext`).toBe(short || want.hasNext);
    } else {
      // Scores per partition: the page holds matches, no duplicates.
      const all = new Set(expectedPage(o, user, { ...pageSpec, limit: undefined, offset: undefined }, true).hits.map((h) => h.id));
      const got = res.body.hits.map((h) => h.id);
      expect(new Set(got).size, `${ctx} duplicates`).toBe(got.length);
      for (const id of got) expect(all.has(id), `${ctx} ${id} matches`).toBe(true);
    }
    if (spec.includeTotal && page === 0) expect(res.body.total, `${ctx} total`).toBe(want.total);
    expect(!!res.body.nextCursor, `${ctx} cursor iff hasNext`).toBe(res.body.hasNext);
    if (!res.body.hasNext || !score) break;
    cursor = res.body.nextCursor!;
    pageSpec = { ...spec, after: cursor, offset: undefined };
    if (opts.between) {
      await opts.between();
      o = await oracle();
    }
  }
  // Count and explain.
  const ex = await call<ExplainReport & { headSeq: number }>(worker, "POST", "/sync/explain", { spec: { ...spec, limit: undefined, offset: undefined, after: undefined, includeTotal: true }, analyze: true }, user);
  expect(ex.status, `${ctx} explain ${JSON.stringify(ex.body)}`).toBe(200);
  const matches = o.visible(user).countQuery({ ...spec, limit: undefined, offset: undefined, after: undefined });
  expect((ex.body as unknown as { counts: { rowsMatched: number } }).counts.rowsMatched, `${ctx} explain matched`).toBe(matches);
  const rounds = (ex.body as unknown as { io: { rounds: number } }).io.rounds;
  expect(rounds, `${ctx} rounds`).toBeLessThanOrEqual(MAX_COLD_ROUNDS);
  const dry = await call<ExplainReport>(worker, "POST", "/sync/explain", { spec, analyze: false }, user);
  expect(dry.status).toBe(200);
  // Aggregate: count and sum of votes per team.
  const agg: QuerySpec = {
    model: "Issue",
    ...(spec.filter ? { filter: spec.filter } : {}),
    aggregate: {
      groups: [{ name: "team", field: "teamId", form: "value" }],
      measures: [
        { name: "n", kind: "countAll" },
        { name: "votes", kind: "sum", field: "votes" },
      ],
    },
  } as QuerySpec;
  const ag = await call<AggregateResult & { headSeq: number }>(worker, "POST", "/sync/aggregate", agg, user);
  expect(ag.status, `${ctx} aggregate ${JSON.stringify(ag.body)}`).toBe(200);
  const wantAgg = o.visible(user).aggregate(agg);
  expect(ag.body.groups, `${ctx} aggregate groups`).toEqual(wantAgg.groups);
  // Partial load of one team, paged by cursor.
  const team = spec.filter && spec.filter.type === "eq" && spec.filter.field === "teamId" ? String(spec.filter.value) : "a";
  const want = o
    .rowsOf(user)
    .filter((r) => r.row.fields.teamId?.kind === "scalar" && r.row.fields.teamId.value === team)
    .map((r) => r.key.id)
    .sort();
  const got: string[] = [];
  let pcursor: QueryCursor | undefined;
  for (let i = 0; i < 40; i++) {
    const qs = new URLSearchParams({ model: "Issue", index: "teamId", value: team, limit: "4" });
    if (pcursor) qs.set("cursor", JSON.stringify(toWireCursor(pcursor)));
    const pr = await call<{ rows: Array<{ key: RowKey; row: RowState }>; nextCursor?: QueryCursor }>(worker, "GET", `/sync/partial?${qs}`, null, user);
    expect(pr.status, `${ctx} partial ${JSON.stringify(pr.body)}`).toBe(200);
    for (const r of pr.body.rows) {
      got.push(r.key.id);
      const mine = o.rowsOf(user).find((x) => x.key.id === r.key.id);
      expect(r.row.fields, `${ctx} partial row ${r.key.id}`).toEqual(mine?.row.fields as typeof r.row.fields);
    }
    if (!pr.body.nextCursor) break;
    pcursor = pr.body.nextCursor;
  }
  expect(got, `${ctx} partial ${team}`).toEqual(want);
  expect(log.whole, `${ctx}: whole-object reads`).toEqual([]);
}

// ---------------------------------------------------------------------------
// Randomized differential, single workspace
// ---------------------------------------------------------------------------

describe("edge reader: randomized differential through the endpoints", () => {

  for (const seed of [3, 11, 2027, 777]) {
    test(`single workspace with restarts, takeover, compactions, reindex and migration (seed ${seed})`, async () => {
      const { codec } = await loadIndexWasm();
      const r = rng(seed);
      const inner = new MemoryObjectStore();
      let schema = issueSchema();
      let schemaVersion = 1;
      let migrations: SchemaMigration[] = [];
      let epoch = 0;
      let faults = new FaultInjectingObjectStore(inner);
      const prefix = "workspaces/ws";
      const open = () =>
        new WorkspaceSequencer({
          workspaceId: "ws",
          schema,
          schemaVersion,
          migrations,
          objectStore: faults,
          segmentCodec: codec,
          walStore: new ObjectEpochWalStore(faults, prefix, { retryBaseDelayMs: 1 }),
          ownerEpoch: ++epoch,
          flushThresholdEvents: 1_000_000,
          flushThresholdBytes: 0,
          autoCompaction: { l0FanIn: 3, maxSegmentBytes: 4 * 1024, levelSizeMultiplier: 2 },
          indexCompaction: { fanIn: 3, maxFileBytes: 2 * 1024 },
        });
      let seq = open();
      const log = newLog();
      // Between the range reads of a query: a forced row and index compaction
      // and a sweep without grace. None changes a row, so the oracle holds;
      // the checkpoints must keep every object the query's manifest names.
      const chaos = rng(seed ^ 0x5bd1e995);
      let maintenance: "idle" | "running" = "idle";
      const r2 = instrumentedR2(inner, {
        log,
        get: async (_key, ranged) => {
          if (!ranged || maintenance === "running" || chaos.next() >= 0.2) return;
          maintenance = "running";
          try {
            await seq.compactLeveled({ force: true });
            await seq.compactIndex({ force: chaos.next() < 0.5 });
            await sweepOrphans(inner, prefix, { graceMs: 0 });
            count("maintenance-mid-query");
          } finally {
            maintenance = "idle";
          }
        },
      });
      let worker = makeWorker({ schema, schemaVersion, migrations, codec, r2, sequencer: () => seq });
      const rows = new EventRows(schema);
      const commit = async (ops: MutationOp[], s: WorkspaceSequencer = seq) => {
        const batch = await s.commitBatch(entry(uniqueTag(`e${seed}`), ops, GROUPS));
        await rows.apply(batch);
      };
      const oracle = () => buildOracle(schema, new Map([["", rows]]));
      const history: string[] = [];
      for (let step = 0; step < 45; step++) {
        const roll = r.next();
        let action = "?";
        if (roll < 0.4) {
          action = "commit";
          await commit(Array.from({ length: 1 + r.int(6) }, () => randomOp(r, 30, GROUPS)));
        } else if (roll < 0.6) {
          action = "flush";
          await seq.flushL0ToR2();
          await seq.waitForBackgroundWork();
        } else if (roll < 0.66) {
          action = "compact-force";
          await seq.compactLeveled({ force: true });
        } else if (roll < 0.7) {
          action = "compact-index";
          await seq.compactIndex();
        } else if (roll < 0.76) {
          action = "restart";
          await seq.flushL0ToR2().catch(() => {});
          seq = open();
        } else if (roll < 0.8) {
          // The new owner takes over while the old one is between upload and
          // manifest swap: the old swap is fenced.
          action = "takeover";
          let release!: () => void;
          const held = new Promise<void>((res) => (release = res));
          let reached!: () => void;
          const atSwap = new Promise<void>((res) => (reached = res));
          let armed = false;
          faults = new FaultInjectingObjectStore(inner, {
            delayMs: (op, key) => (armed && op === "put" && key.endsWith("/manifest.json") ? 1 : 0),
            sleep: async () => {
              reached();
              await held;
            },
          });
          const old = open();
          await old.ensureInitialized();
          await commit([randomOp(r, 30, GROUPS)], old);
          armed = true;
          const oldFlush = old.flushL0ToR2().then(
            () => "swapped",
            (err: Error) => err.message,
          );
          await atSwap;
          faults = new FaultInjectingObjectStore(inner);
          seq = open();
          await seq.ensureInitialized();
          release();
          expect(await oldFlush).toMatch(/fenced|conflict|epoch/i);
        } else if (roll < 0.86 && !schema.models.Issue!.fields[1]!.fullText) {
          action = "schema-change";
          await seq.flushL0ToR2();
          schema = issueSchema(true);
          seq = open();
          worker = makeWorker({ schema, schemaVersion, migrations, codec, r2, sequencer: () => seq });
          // Until the reindex finished, queries answer 503 index-building.
          const res = await call<{ error: string; retryable: boolean }>(worker, "POST", "/sync/query", { spec: { model: "Issue", limit: 3 } }, "admin");
          expect(res.status).toBe(503);
          expect(res.body.retryable).toBe(true);
          expect(res.body.error).toMatch(/index-building/);
          await seq.compactIndex();
        } else if (roll < 0.9 && schemaVersion === 1) {
          action = "migrate";
          await seq.flushL0ToR2();
          schemaVersion = 2;
          migrations = [upperTitles];
          seq = open();
          await seq.compactLeveled({ force: true });
          await rows.migrate(upperTitles);
          worker = makeWorker({ schema, schemaVersion, migrations, codec, r2, sequencer: () => seq });
        } else {
          action = "query";
        }
        history.push(action);
        count(action);
        if (action !== "query" && r.next() < 0.5) continue;
        const user = r.pick(Object.keys(USERS));
        const spec = randomSpec(r);
        const ctx = `seed ${seed} step ${step} (${history.slice(-4).join(", ")}) user ${user} spec ${JSON.stringify(spec)}`;
        const between = r.next() < 0.5
          ? async () => {
              count("write-between-pages");
              await commit(Array.from({ length: 1 + r.int(3) }, () => randomOp(r, 30, GROUPS)));
              if (r.next() < 0.3) await seq.flushL0ToR2();
            }
          : undefined;
        try {
          await checkEndpoints(ctx, worker, oracle, spec, user, log, {
            compareScores: true,
            headSeq: () => rows.headSeq,
            ...(between ? { between } : {}),
          });
        } catch (err) {
          throw new Error(`${ctx}: ${(err as Error)?.stack ?? String(err)}`);
        }
        count("checked");
      }
      if (process.env.SB_TALLY) console.log(`seed ${seed}: ${history.join(",")}`);
      // No read of the whole run found an object gone: no execution restarted.
      expect(log.missing).toEqual([]);
      // Once the checkpoints expired, the sweeper leaves what the manifest names.
      await seq.flushL0ToR2().catch(() => {});
      await seq.waitForBackgroundWork();
      const swept = await sweepOrphans(inner, prefix, { graceMs: 0, nowMs: Date.now() + 2 * DEFAULT_CHECKPOINT_LIFETIME_MS });
      if (swept.expiredCheckpoints.length > 0) count("checkpoints-expired");
      const root = parseManifestV2(await (await inner.get(`${prefix}/manifest.json`))!.text());
      expect(root.checkpoints).toBeUndefined();
      expect(inner.keys().filter((k) => /\/(segments|index|manifests)\//.test(k)).sort()).toEqual([...(await manifestObjectKeys(inner, prefix, root))].sort());
      await checkEndpoints(`seed ${seed} after the sweep`, worker, oracle, { model: "Issue", limit: 5, includeTotal: true }, "admin", log, {
        compareScores: true,
        headSeq: () => rows.headSeq,
      });
      expect(log.missing).toEqual([]);
    }, 120_000);
  }

  test("randomized: partitioned workspace with moves and rows live in two partitions", async () => {
    const { codec } = await loadIndexWasm();
    const r = rng(4242);
    const inner = new MemoryObjectStore();
    const schema = issueSchema();
    const resolver = syncGroupPartitionResolver();
    const parts = new Map<string, WorkspaceSequencer>();
    const rootsOf = new Map<string, EventRows>();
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
            autoCompaction: { l0FanIn: 3, maxSegmentBytes: 4 * 1024 },
            indexCompaction: { fanIn: 3, maxFileBytes: 2 * 1024 },
          });
          parts.set(pid, s);
          rootsOf.set(pid, new EventRows(schema));
        }
        return s;
      },
    });
    const log = newLog();
    const r2 = instrumentedR2(inner, { log });
    const worker = makeWorker({
      schema,
      schemaVersion: 1,
      migrations: [],
      codec,
      r2,
      sequencer: () => sharded,
      partitioned: (groups) => resolver.partitionsForUser(groups),
    });
    const applyBatch = async (batch: ServerBatch, pid?: string) => {
      const byPart = new Map<string, ServerBatch["events"]>();
      for (const ev of batch.events) {
        const p = ev.partitionId ?? pid;
        if (!p) throw new Error("event without partition");
        if (!byPart.has(p)) byPart.set(p, []);
        byPart.get(p)!.push(ev);
      }
      for (const [p, events] of byPart) {
        sharded.getPartition(p);
        await rootsOf.get(p)!.apply({ events, rejected: [], headSeq: Math.max(...events.map((e) => e.seq)) });
      }
    };
    const commit = async (group: string, ops: MutationOp[]) => {
      const batch = await sharded.commitBatch(entry(uniqueTag("p"), ops, [group]));
      await applyBatch(batch, group);
    };
    const oracle = () => buildOracle(schema, rootsOf, (groups) => resolver.partitionsForUser(groups));
    for (let step = 0; step < 40; step++) {
      const roll = r.next();
      if (roll < 0.5) {
        const group = r.pick(GROUPS);
        await commit(group, Array.from({ length: 1 + r.int(5) }, () => {
          const op = randomOp(r, 25, [group]);
          return op.op === "put" ? { ...op, syncGroups: [group], fields: { ...op.fields, teamId: group.slice(5) } } : op;
        }));
      } else if (roll < 0.62) {
        // A row moves: the destination's put lands first, then the source's tombstone.
        const live = (await oracle()).rowsOf("admin").filter((x) => x.row.syncGroups.length === 1);
        if (live.length > 0) {
          const row = r.pick(live);
          const from = row.row.syncGroups[0]!;
          const to = r.pick(GROUPS.filter((g) => g !== from));
          const moved = await sharded.moveRowPartition({
            userId: "admin",
            syncGroups: GROUPS,
            model: "Issue",
            id: row.key.id,
            fromPartition: from,
            toPartition: to,
            newSyncGroups: [to],
          });
          if (process.env.SB_DEBUG) console.log("move", row.key.id, from, to, JSON.stringify(moved.putBatch.events), JSON.stringify(moved.deleteBatch.events));
          await applyBatch(moved.putBatch, to);
          await applyBatch(moved.deleteBatch, from);
          count("move");
        }
      } else if (roll < 0.8) {
        await sharded.flushAllL0ToR2();
        for (const s of parts.values()) await s.waitForBackgroundWork();
      } else if (roll < 0.88) {
        for (const s of parts.values()) await s.compactLeveled({ force: r.next() < 0.5 });
      }
      const user = r.pick(Object.keys(USERS));
      const spec = randomSpec(r);
      const ctx = `partitioned step ${step} user ${user} spec ${JSON.stringify(spec)}`;
      if (process.env.SB_DEBUG) {
        for (const [pid, s] of parts) {
          const srv = s.getAuthoritativeRow ? await s.getAuthoritativeRow("Issue", "i-015") : null;
          const mine = rootsOf.get(pid)!.engine.getRawConfirmed("Issue", "i-015");
          console.log(step, pid, JSON.stringify(srv), JSON.stringify(mine));
        }
      }
      await checkEndpoints(ctx, worker, oracle, spec, user, log, {
        compareScores: false,
        between: async () => commit(r.pick(GROUPS), [randomOp(r, 25, GROUPS)]),
      });
    }
  }, 120_000);

  test("randomized runs covered every action", () => {
    if (process.env.SB_TALLY) console.log(JSON.stringify([...coverage]));
    for (const a of ["commit", "flush", "compact-force", "compact-index", "restart", "takeover", "schema-change", "migrate", "checked", "write-between-pages", "maintenance-mid-query", "checkpoints-expired"]) {
      expect(coverage.get(a) ?? 0, a).toBeGreaterThan(0);
    }
  });
});

// ---------------------------------------------------------------------------
// Forced interleavings, one workspace
// ---------------------------------------------------------------------------

