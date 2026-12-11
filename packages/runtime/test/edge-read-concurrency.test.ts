/**
 * RFC 0003 Phase 4b: the edge reader under concurrency, through the real
 * endpoints (`createSyncbaseWorker`: `/sync/query`, `/sync/aggregate`,
 * `/sync/explain`, `/sync/partial`).
 *
 * - A randomized differential: commits, consolidations, row and index
 *   compactions (automatic and forced), a schema change with its reindex, a
 *   migration, restarts and a takeover that fences the old owner, with
 *   queries in between (single and partitioned, with sync-group filters,
 *   sorts, text and cursors paged to the end while writes land between
 *   pages). Every answer equals brute force over the server's rows at the
 *   `headSeq` it reports. The oracle (`query-oracle.ts`) tests every row
 *   against the filter, sorts and pages, over the rows the committed events
 *   produce in a rows-only Rust engine: nothing of the index, the planner,
 *   `index_exec`, the segments or the edge reader.
 * - Forced interleavings: a consolidation between the tail read and the
 *   manifest read, and between the manifest read and the first range read;
 *   the bound on reloads; a compaction that deletes an object mid-query (and
 *   again during the restart); a reindex starting mid-query.
 * - Compaction checkpoints: row and index compactions, a reindex and the
 *   orphan sweeper land between the rounds of a query; no object is ever
 *   missing and no execution restarts, until the checkpoints expire.
 * - Hot rows shadowing flushed rows, also for a row live in two partitions
 *   while it moves.
 * - I/O through a counting store: range reads only, rounds within the
 *   bound of RFC 0003 section 9.2, warm repeats flat.
 */

import { describe, expect, test } from "bun:test";
import {
  type AggregateResult,
  type ExplainReport,
  type FilterExpr,
  type MutationOp,
  type QueryCursor,
  type QueryResult,
  type QuerySpec,
  type RowKey,
  type RowState,
  type RustWasmModule,
  type SchemaDescriptor,
  type SchemaMigration,
  type ServerBatch,
  SYNCBASE_BINARY_MIME,
  decodeWire,
  isRowDeleted,
  toWireCursor,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  CHECKPOINT_BUCKETS,
  DEFAULT_CHECKPOINT_LIFETIME_MS,
  FaultInjectingObjectStore,
  MAX_MISSING_RESTARTS,
  MAX_SETTLE_ATTEMPTS,
  MemoryObjectStore,
  ObjectEpochWalStore,
  type ObjectStoreLike,
  PartitionedWorkspaceSequencer,
  type R2BucketLike,
  RustEngine,
  type SegmentCodec,
  type SyncbaseIndexWasm,
  WorkspaceSequencer,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  hasSearchIndex,
  manifestObjectKeys,
  objectStoreAsR2Bucket,
  parseManifestV2,
  sweepOrphans,
  syncGroupPartitionResolver,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { QueryOracle } from "./query-oracle.ts";

const rustWasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

// ---------------------------------------------------------------------------
// Schema, data and randomness
// ---------------------------------------------------------------------------

function issueSchema(bodyFullText = false): SchemaDescriptor {
  return {
    models: {
      Issue: {
        name: "Issue",
        loadStrategy: "instant",
        fields: [
          { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
          { name: "body", fieldType: "string", indexed: false, lazy: false, fullText: bodyFullText },
          { name: "votes", fieldType: "number", indexed: true, lazy: false },
          { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        ],
        indexes: [{ name: "byTeamVotes", fields: ["teamId", "votes"] }],
        allowedSyncGroupPrefixes: ["team:"],
      },
    },
  };
}

/** v1 -> v2: titles upper-cased, so every title posting changes. */
const upperTitles: SchemaMigration = {
  fromVersion: 1,
  toVersion: 2,
  up(row: RowState) {
    const t = row.fields.title;
    if (!t || t.kind !== "scalar" || typeof t.value !== "string") return row;
    return { ...row, fields: { ...row.fields, title: { ...t, value: t.value.toUpperCase() } } };
  },
};

const WORDS = ["rust", "range", "index", "merge", "query", "level", "fence", "token"];
const GROUPS = ["team:a", "team:b", "team:c"];
const USERS: Record<string, string[]> = { admin: GROUPS, a: ["team:a"], bc: ["team:b", "team:c"], none: [] };

function rng(seed: number) {
  let s = seed >>> 0 || 1;
  const next = () => {
    s ^= s << 13;
    s >>>= 0;
    s ^= s >>> 17;
    s ^= s << 5;
    s >>>= 0;
    return s / 0x1_0000_0000;
  };
  return {
    next,
    int: (n: number) => Math.floor(next() * n),
    pick: <T>(xs: readonly T[]) => xs[Math.floor(next() * xs.length)]!,
  };
}
type Rng = ReturnType<typeof rng>;

const idOf = (n: number) => `i-${String(n).padStart(3, "0")}`;

function randomOp(r: Rng, ids: number, groups: readonly string[]): MutationOp {
  const id = idOf(r.int(ids));
  const title = Array.from({ length: 1 + r.int(3) }, () => r.pick(WORDS)).join(" ");
  const roll = r.next();
  if (roll < 0.12) return { op: "delete", model: "Issue", id };
  if (roll < 0.4) {
    return { op: "patch", model: "Issue", id, fields: r.next() < 0.5 ? { title } : { votes: r.int(5) } };
  }
  // Public rows (no group) too.
  const group = r.next() < 0.1 ? null : r.pick(groups);
  return {
    op: "put",
    model: "Issue",
    id,
    fields: { title, body: r.pick(WORDS), votes: r.int(5), teamId: group ? group.slice(5) : "" },
    syncGroups: group ? [group] : [],
  };
}

function randomFilter(r: Rng): FilterExpr | undefined {
  const leaf = (): FilterExpr => {
    switch (r.int(5)) {
      case 0:
        return { type: "eq", field: "teamId", value: r.pick(["a", "b", "c", ""]) };
      case 1:
        return { type: "range", field: "votes", gte: r.int(3), lt: 2 + r.int(4) };
      case 2:
        return { type: "text", field: "title", query: r.pick(WORDS) };
      case 3:
        return { type: "text", field: "title", query: `${r.pick(WORDS)} ${r.pick(WORDS)}` };
      default:
        return { type: "in", field: "votes", values: [r.int(5), r.int(5)] };
    }
  };
  switch (r.int(6)) {
    case 0:
      return undefined;
    case 1:
      return { type: "and", clauses: [leaf(), leaf()] };
    case 2:
      return { type: "or", clauses: [leaf(), leaf()] };
    case 3:
      return { type: "and", clauses: [leaf(), { type: "not", clause: leaf() }] };
    default:
      return leaf();
  }
}

function randomSpec(r: Rng): QuerySpec {
  const filter = randomFilter(r);
  const sorts: QuerySpec["sort"][] = [
    undefined,
    [{ field: "votes", direction: "desc" }],
    [{ field: "votes", direction: "asc" }, { field: "_id", direction: "desc" }],
    [{ field: "_score", direction: "desc" }],
    [{ field: "_id", direction: "desc" }],
  ];
  const spec: QuerySpec = { model: "Issue", ...(filter ? { filter } : {}) };
  const sort = r.pick(sorts);
  if (sort) spec.sort = sort;
  if (r.next() < 0.8) spec.limit = 1 + r.int(7);
  if (r.next() < 0.3) spec.includeTotal = true;
  return spec;
}

// ---------------------------------------------------------------------------
// The oracle: brute force over the rows committed events produce
// ---------------------------------------------------------------------------

/** A rows-only Rust engine (no index): what the events fold to, read by key range. */
function rowsEngine(schema: SchemaDescriptor): RustEngine {
  const engine = new RustEngine(rustWasm, schema);
  engine.setRowsOnly(true);
  return engine;
}

/** Rows of one storage root (the workspace or one partition), from its committed events. */
class EventRows {
  engine: RustEngine;
  constructor(readonly schema: SchemaDescriptor) {
    this.engine = rowsEngine(schema);
  }
  /** Largest seq of an applied event. */
  headSeq = 0;
  async apply(batch: ServerBatch): Promise<void> {
    for (const e of batch.events) this.headSeq = Math.max(this.headSeq, e.seq);
    if (batch.events.length > 0) await this.engine.applyServerBatch({ ...batch, rejected: [] });
  }
  /** Apply a migration to every row, as a forced compaction does. */
  async migrate(m: SchemaMigration): Promise<void> {
    const rows = this.engine.exportConfirmedRows().map(({ key, row }) => ({ key, row: m.up!(row, key) as RowState }));
    const next = rowsEngine(this.schema);
    if (rows.length > 0) await next.hydrateRows(rows);
    this.engine = next;
  }
  rows(): Array<{ key: RowKey; row: RowState }> {
    return this.engine.scanModel("Issue").filter((r) => !isRowDeleted(r.row));
  }
}

const visibleTo = (groups: readonly string[] | null) => (row: RowState) =>
  groups === null || row.syncGroups.length === 0 || row.syncGroups.some((g) => groups.includes(g));

interface Oracle {
  /** Every live row (largest `updatedSeq` when live in two partitions). */
  all: QueryOracle;
  /** The live rows a user sees. */
  visible(user: string): QueryOracle;
  rowsOf(user: string): Array<{ key: RowKey; row: RowState }>;
}

/**
 * The oracle over storage roots: a user reads the roots `rootsFor` names
 * (every root without partitions); a row live in two of them counts once,
 * with its largest `updatedSeq`.
 */
async function buildOracle(
  schema: SchemaDescriptor,
  roots: Map<string, EventRows>,
  rootsFor: (groups: string[]) => string[] = () => [...roots.keys()],
): Promise<Oracle> {
  const mergedOf = (pids: string[]) => {
    const merged = new Map<string, { key: RowKey; row: RowState }>();
    for (const pid of pids) {
      const root = roots.get(pid);
      if (!root) continue;
      for (const r of root.rows()) {
        const k = `${r.key.model}\x1f${r.key.id}`;
        const prev = merged.get(k);
        if (!prev || r.row.updatedSeq > prev.row.updatedSeq) merged.set(k, r);
      }
    }
    return [...merged.values()];
  };
  const fullText = new Set(schema.models.Issue!.fields.filter((f) => f.fullText).map((f) => f.name));
  const all = new QueryOracle(mergedOf([...roots.keys()]), fullText);
  const perUser = new Map<string, { oracle: QueryOracle; rows: Array<{ key: RowKey; row: RowState }> }>();
  for (const [u, groups] of Object.entries(USERS)) {
    const rows = mergedOf(rootsFor(groups)).filter((r) => visibleTo(groups)(r.row));
    perUser.set(u, { oracle: new QueryOracle(rows, fullText), rows });
  }
  return {
    all,
    visible: (u) => perUser.get(u)!.oracle,
    rowsOf: (u) => perUser.get(u)!.rows,
  };
}

/**
 * What a page must hold for `user`. Without partitions: `all`'s order
 * (workspace statistics, as the server scores), filtered by visibility.
 * With partitions (`perUser`): the user's own rows (sorts without `_score`
 * do not depend on statistics).
 */
function expectedPage(o: Oracle, user: string, spec: QuerySpec, perUser = false) {
  const { limit, offset, ...unlimited } = spec;
  const visibleIds = new Set(o.rowsOf(user).map((r) => r.key.id));
  const engine = perUser ? o.visible(user) : o.all;
  const hits = engine.query({ ...unlimited, includeTotal: false }).hits.filter((h) => visibleIds.has(h.id));
  const from = offset ?? 0;
  const page = limit == null ? hits.slice(from) : hits.slice(from, from + limit);
  const hasNext = limit != null && hits.length > from + limit;
  let total: number | undefined;
  if (spec.includeTotal) {
    const { after: _a, ...noCursor } = unlimited;
    total = engine.query({ ...noCursor, includeTotal: false }).hits.filter((h) => visibleIds.has(h.id)).length;
  }
  return { hits: page, hasNext, total };
}

const logical = (hits: QueryResult["hits"], withScore: boolean) =>
  hits.map((h) => ({ id: h.id, fields: h.fields, ...(withScore ? { score: h.score ?? null } : {}) }));

const sortsByScore = (spec: QuerySpec) => (spec.sort ?? []).some((s) => s.field === "_score");

// ---------------------------------------------------------------------------
// The server under test
// ---------------------------------------------------------------------------

let wasmPromise: Promise<{ wasm: SyncbaseIndexWasm; codec: SegmentCodec }> | null = null;
function loadIndexWasm() {
  wasmPromise ??= loadSyncbaseWasm().then((mod) => {
    if (!hasSearchIndex(mod)) throw new Error("syncbase-wasm has no search index exports (rebuild it)");
    const codec = createWasmSegmentCodec(mod as unknown as Parameters<typeof createWasmSegmentCodec>[0], { blockSize: 512 });
    return { wasm: mod, codec };
  });
  return wasmPromise;
}

/** Every GET of a segment or index file: with or without a range. */
interface ReadLog {
  whole: string[];
  ranged: number;
  objects: Set<string>;
  /** GETs of a segment, index file or `manifests/` object that found nothing. */
  missing: string[];
}
const newLog = (): ReadLog => ({ whole: [], ranged: 0, objects: new Set(), missing: [] });

type GetHook = (key: string, ranged: boolean) => Promise<void> | void;

/** An R2 view of `store` that logs object reads and runs `hooks.get` before each. */
function instrumentedR2(store: ObjectStoreLike, hooks: { get?: GetHook; log?: ReadLog }): R2BucketLike {
  const base = objectStoreAsR2Bucket(store);
  return {
    ...base,
    get: async (key, options) => {
      const ranged = !!(options && "range" in options && options.range);
      if (/\.(sbseg|sbidx)$/.test(key) && hooks.log) {
        if (ranged) hooks.log.ranged++;
        else hooks.log.whole.push(key);
        hooks.log.objects.add(key);
      }
      await hooks.get?.(key, ranged);
      const found = await base.get(key, options);
      if (!found && hooks.log && /\/(segments|index|manifests)\//.test(key)) hooks.log.missing.push(key);
      return found;
    },
  } as R2BucketLike;
}

type Worker = ReturnType<typeof createSyncbaseWorker>;

async function call<T>(worker: Worker, method: "GET" | "POST", path: string, body: unknown, user: string) {
  const res = await worker.fetch(
    new Request(`https://edge.test${path}`, {
      method,
      headers: { "content-type": "application/json", "x-user": user },
      ...(method === "POST" ? { body: JSON.stringify(body) } : {}),
    }),
    {},
  );
  const ct = res.headers.get("content-type") ?? "";
  const text = ct.includes(SYNCBASE_BINARY_MIME) ? null : await res.text();
  const parsed = ct.includes(SYNCBASE_BINARY_MIME)
    ? decodeWire<T>(new Uint8Array(await res.arrayBuffer()))
    : (() => {
        try {
          return JSON.parse(text!) as T;
        } catch {
          return text as unknown as T;
        }
      })();
  return { status: res.status, body: parsed, retryAfter: res.headers.get("retry-after") };
}

function makeWorker(params: {
  schema: SchemaDescriptor;
  schemaVersion: number;
  migrations: SchemaMigration[];
  codec: SegmentCodec;
  r2: R2BucketLike;
  sequencer: () => unknown;
  partitioned?: (groups: string[]) => string[];
}): Worker {
  return createSyncbaseWorker({
    schema: params.schema,
    schemaVersion: params.schemaVersion,
    migrations: params.migrations,
    segmentCodec: params.codec,
    authenticate: async (req) => {
      const user = req.headers.get("x-user") ?? "admin";
      const groups = USERS[user];
      return groups ? { workspaceId: "ws", userId: user, syncGroups: groups } : null;
    },
    getR2: () => params.r2,
    getSequencer: () => params.sequencer() as never,
    ...(params.partitioned ? { resolvePartitions: (auth: { syncGroups: string[] }) => params.partitioned!(auth.syncGroups) } : {}),
    upgradeToFanout: async () => new Response("ws"),
  });
}

const coverage = new Map<string, number>();
const count = (k: string) => coverage.set(k, (coverage.get(k) ?? 0) + 1);

/** Most rounds of a query (RFC 0003 section 9.2, with an ordered walk's extra round). */
const MAX_COLD_ROUNDS = 7;
const MAX_WARM_ROUNDS = 4;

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
// Rows live in two partitions
// ---------------------------------------------------------------------------

describe("edge reader: rows live in two partitions", () => {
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
      const batch = await sharded.commitBatch(entry(uniqueTag("lp"), ops, [group]));
      sharded.getPartition(group);
      await roots.get(group)!.apply(batch);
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

  for (const flushed of [false, true]) {
    test(`regression: a superseded version in one partition never answers for its row (${flushed ? "flushed" : "hot"})`, async () => {
      const p = await partitioned();
      await p.commit("team:a", [put("m-1", "team:a", "rust", 3), put("m-2", "team:a", "rust", 1), put("k-1", "team:a", "rust", 2)]);
      await p.commit("team:b", [put("k-2", "team:b", "rust", 2)]);
      if (flushed) await p.sharded.flushAllL0ToR2();
      // m-1 and m-2 move to team:b and change on the way: the destination
      // holds the newer versions, the source's tombstones are not written
      // yet (both partitions hold them live).
      await p.commit("team:b", [put("m-1", "team:b", "merge", 0), put("m-2", "team:b", "rust", 4)]);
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
      // team:a ranks three rows first that all moved to team:b with votes
      // 0 (team:b's newer versions do not match `votes >= 1`), so the
      // first `offset + limit` hits of team:a are all superseded.
      await p.commit("team:a", [put("m-1", "team:a", "rust", 10), put("m-2", "team:a", "rust", 9), put("m-3", "team:a", "rust", 8), put("a-1", "team:a", "rust", 3), put("a-2", "team:a", "rust", 2), put("a-3", "team:a", "rust", 1)]);
      if (flushed) await p.sharded.flushAllL0ToR2();
      // Partitions number their own seqs: team:b's second batch is newer than team:a's first.
      await p.commit("team:b", [put("b-1", "team:b", "rust", 1)]);
      await p.commit("team:b", [put("m-1", "team:b", "rust", 0), put("m-2", "team:b", "rust", 0), put("m-3", "team:b", "rust", 0)]);
      if (flushed) await p.sharded.flushAllL0ToR2();
      const o = await p.oracle();
      const base: QuerySpec = { model: "Issue", filter: { type: "range", field: "votes", gte: 1 }, sort: [{ field: "votes", direction: "desc" }], includeTotal: true };
      const all = expectedPage(o, "admin", base, true).hits.map((h) => h.id);
      expect(all).toEqual(["a-1", "a-2", "a-3", "b-1"]);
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

// ---------------------------------------------------------------------------
// I/O through the endpoints
// ---------------------------------------------------------------------------

describe("edge reader: I/O through the endpoints", () => {
  test("range reads only, rounds within the bound, warm repeats flat", async () => {
    const w = await workspace(10);
    for (let b = 0; b < 4; b++) {
      await w.commit(Array.from({ length: 40 }, (_, n) => w.put(b * 40 + n, `${WORDS[n % 8]} ${WORDS[(n * 3 + b) % 8]}`)));
      await w.ws.seq.flushL0ToR2();
    }
    await w.ws.seq.compactLeveled({ force: true });
    await w.commit(Array.from({ length: 10 }, (_, n) => w.put(200 + n, "rust tail")));
    const specs: QuerySpec[] = [TEXT_SPEC, SORTED_SPEC, { model: "Issue", limit: 20 }, { model: "Issue", filter: { type: "range", field: "votes", gte: 3 }, includeTotal: true, limit: 5 }];
    for (const spec of specs) {
      const worker = w.worker();
      const perRun: number[] = [];
      for (let i = 0; i < 4; i++) {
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
      expect(perRun[3]).toBe(perRun[1]);
      expect(perRun[1]).toBeLessThanOrEqual(perRun[0]!);
    }
  });
});
