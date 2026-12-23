import {
  type FilterExpr,
  type MutationOp,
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
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type ObjectStoreLike,
  type R2BucketLike,
  RustEngine,
  type SegmentCodec,
  type SyncbaseIndexWasm,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  hasSearchIndex,
  objectStoreAsR2Bucket,
} from "../src/index.ts";
import { QueryOracle } from "./query-oracle.ts";
import { rid } from "../../client/test/rid.ts";

const rustWasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

export function issueSchema(bodyFullText = false): SchemaDescriptor {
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
export const upperTitles: SchemaMigration = {
  fromVersion: 1,
  toVersion: 2,
  up(row: RowState) {
    const t = row.fields.title;
    if (!t || t.kind !== "scalar" || typeof t.value !== "string") return row;
    return { ...row, fields: { ...row.fields, title: { ...t, value: t.value.toUpperCase() } } };
  },
};

export const WORDS = ["rust", "range", "index", "merge", "query", "level", "fence", "token"];
export const GROUPS = ["team:a", "team:b", "team:c"];
export const USERS: Record<string, string[]> = { admin: GROUPS, a: ["team:a"], bc: ["team:b", "team:c"], none: [] };

export function rng(seed: number) {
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
export type Rng = ReturnType<typeof rng>;

export const idOf = (n: number) => rid(`i-${String(n).padStart(3, "0")}`);

export function randomOp(r: Rng, ids: number, groups: readonly string[]): MutationOp {
  const id = idOf(r.int(ids));
  const title = Array.from({ length: 1 + r.int(3) }, () => r.pick(WORDS)).join(" ");
  const roll = r.next();
  if (roll < 0.12) return { op: "delete", model: "Issue", id };
  if (roll < 0.4) {
    return { op: "patch", model: "Issue", id, fields: r.next() < 0.5 ? { title } : { votes: r.int(5) } };
  }
  const group = r.next() < 0.1 ? null : r.pick(groups);
  return {
    op: "put",
    model: "Issue",
    id,
    fields: { title, body: r.pick(WORDS), votes: r.int(5), teamId: group ? group.slice(5) : "" },
    syncGroups: group ? [group] : [],
  };
}

export function randomFilter(r: Rng): FilterExpr | undefined {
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

export function randomSpec(r: Rng): QuerySpec {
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

function rowsEngine(schema: SchemaDescriptor): RustEngine {
  const engine = new RustEngine(rustWasm, schema);
  engine.setRowsOnly(true);
  return engine;
}

export class EventRows {
  engine: RustEngine;
  constructor(readonly schema: SchemaDescriptor) {
    this.engine = rowsEngine(schema);
  }
  headSeq = 0;
  async apply(batch: ServerBatch): Promise<void> {
    for (const e of batch.events) this.headSeq = Math.max(this.headSeq, e.seq);
    if (batch.events.length > 0) await this.engine.applyServerBatch({ ...batch, rejected: [] });
  }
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

export interface Oracle {
  all: QueryOracle;
  visible(user: string): QueryOracle;
  rowsOf(user: string): Array<{ key: RowKey; row: RowState }>;
}

export async function buildOracle(
  schema: SchemaDescriptor,
  roots: Map<string, EventRows>,
  rootsFor: (groups: string[]) => string[] = () => [...roots.keys()],
): Promise<Oracle> {
  // Of an ID two partitions use: the row a caller may see in the partition whose name sorts first.
  const mergedOf = (pids: string[], visible: (row: RowState) => boolean = () => true) => {
    const merged = new Map<string, { key: RowKey; row: RowState }>();
    for (const pid of [...pids].sort()) {
      const root = roots.get(pid);
      if (!root) continue;
      for (const r of root.rows()) {
        const k = `${r.key.model}\x1f${r.key.id}`;
        if (!merged.has(k) && visible(r.row)) merged.set(k, r);
      }
    }
    return [...merged.values()];
  };
  const fullText = new Set(schema.models.Issue!.fields.filter((f) => f.fullText).map((f) => f.name));
  const all = new QueryOracle(mergedOf([...roots.keys()]), fullText);
  const perUser = new Map<string, { oracle: QueryOracle; rows: Array<{ key: RowKey; row: RowState }> }>();
  for (const [u, groups] of Object.entries(USERS)) {
    const rows = mergedOf(rootsFor(groups), visibleTo(groups));
    perUser.set(u, { oracle: new QueryOracle(rows, fullText), rows });
  }
  return {
    all,
    visible: (u) => perUser.get(u)!.oracle,
    rowsOf: (u) => perUser.get(u)!.rows,
  };
}

export function expectedPage(o: Oracle, user: string, spec: QuerySpec, perUser = false) {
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

export const logical = (hits: QueryResult["hits"], withScore: boolean) =>
  hits.map((h) => ({ id: h.id, fields: h.fields, ...(withScore ? { score: h.score ?? null } : {}) }));

export const sortsByScore = (spec: QuerySpec) => (spec.sort ?? []).some((s) => s.field === "_score");

let wasmPromise: Promise<{ wasm: SyncbaseIndexWasm; codec: SegmentCodec }> | null = null;
export function loadIndexWasm() {
  wasmPromise ??= loadSyncbaseWasm().then((mod) => {
    if (!hasSearchIndex(mod)) throw new Error("syncbase-wasm has no search index exports (rebuild it)");
    const codec = createWasmSegmentCodec(mod as unknown as Parameters<typeof createWasmSegmentCodec>[0], { blockSize: 512 });
    return { wasm: mod, codec };
  });
  return wasmPromise;
}

export interface ReadLog {
  whole: string[];
  ranged: number;
  objects: Set<string>;
  missing: string[];
}
export const newLog = (): ReadLog => ({ whole: [], ranged: 0, objects: new Set(), missing: [] });

export type GetHook = (key: string, ranged: boolean) => Promise<void> | void;

export function instrumentedR2(store: ObjectStoreLike, hooks: { get?: GetHook; log?: ReadLog }): R2BucketLike {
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

export type Worker = ReturnType<typeof createSyncbaseWorker>;

export async function call<T>(worker: Worker, method: "GET" | "POST", path: string, body: unknown, user: string) {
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

export function makeWorker(params: {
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

/** Most rounds of a query (RFC 0003 section 9.2, with an ordered walk's extra round). */
export const MAX_COLD_ROUNDS = 7;
export const MAX_WARM_ROUNDS = 4;
