/**
 * The cases of Rust's own query tests (`query/tests.rs`, `query/index_exec/tests.rs`) that are data:
 * a schema, writes and flushes, a query, and what the test asserts of the answer. `query.ts` runs
 * them through both engines. Rows are written whole, as a flush of the engine writes them.
 */
import { type Model, type Row, type Scalar, tagged } from "./oracle";

export { cases, merged, type Case, type Step, type Want };

type Json = any;
type Fields = Record<string, Scalar>;
/** `put` merges with the row there is, as a patch does; `null` deletes it. */
type Step = { put: string; fields: Fields | null; groups?: string[]; layer?: "overlay" } | "flush";
type Want = {
  ids?: string[]; total?: number; next?: boolean; pages?: string[][];
  groups?: Fields[]; plan?: string; counts?: Record<string, number>; io?: Record<string, number>; atMost?: Record<string, number>;
  explain?: string; check?: (x: Json, all: Json[]) => void;
};
type Case = { name: string; model: Model; steps: Step[]; asks: { spec: Json; groups?: string[]; want: Want }[] };

const field = (name: string, type = "string", indexed = false, text = false) => ({ name, type, indexed, text });
const eq = (f: string, v: Scalar) => ({ type: "eq", field: f, value: tagged(v) }), and = (...clauses: Json[]) => ({ type: "and", clauses });
const ok = (what: string, x: boolean) => { if (!x) throw new Error(what); };

const ISSUE: Model = {
  name: "M", indexes: [{ name: "by_team_status", fields: ["teamId", "status"] }],
  fields: [field("teamId", "string", true), field("status", "string", true), field("assigneeId", "string", true), field("priority", "number"), field("estimate", "number"), field("title", "string", false, true), field("labels", "json"), field("createdAt")],
};
const issue = (id: string, team: string, status: string, who: string | null, priority: bigint, estimate: number | null, title: string, labels: string[], at: string): Step => ({
  put: id, groups: [`team:${team}`],
  fields: { teamId: team, status, ...(who ? { assigneeId: who } : {}), priority, ...(estimate === null ? {} : { estimate }), title, labels: { json: JSON.stringify(labels) }, createdAt: at },
});
/** `seed_engine`: a segment, then a memtable that hides one of its rows. */
const SEED: Step[] = [
  issue("iss-1", "eng", "todo", "u1", 2n, 3, "Fix query planner crash on empty range", ["bug", "query"], "2026-08-20T10:15:00Z"),
  issue("iss-2", "eng", "in_progress", "u1", 1n, 5, "Build roaring docset container for query engine", ["feature", "query"], "2026-08-20T18:45:00Z"),
  issue("iss-3", "eng", "done", "u2", 3n, 2, "Add compound index fusion rewrite", ["query", "perf"], "2026-08-21T09:00:00Z"),
  issue("iss-4", "design", "todo", null, 4n, null, "Design explain trace inspector panel", ["ui"], "2026-08-21T12:30:00Z"),
  "flush",
  issue("iss-5", "eng", "todo", "u2", 1n, 8, "Optimize query query query BM25 scoring", ["perf", "query"], "2026-08-21T16:00:00Z"),
  { put: "iss-1", fields: { status: "done" } },
];
const TODO = { model: "M", filter: and(eq("teamId", "eng"), eq("status", "todo")) };
const rollup = (group: Json, more: Json = {}) => ({ model: "M", aggregate: { groups: [group], measures: [{ name: "n", kind: "countAll" }], ...more } });

/** `schema_variant(false)`. */
const MAIN: Model = {
  name: "M", indexes: [{ name: "by_kind", fields: ["kind"] }, { name: "by_team_kind", fields: ["team", "kind"] }, { name: "by_team_status_rank", fields: ["team", "status", "rank"] }, { name: "by_kind_created", fields: ["kind", "createdAt"] }],
  fields: [field("team", "string", true), field("status", "string", true), field("rank", "number", true), field("done", "boolean", true), field("title", "string", false, true), field("body", "string", false, true), field("notes"), field("weight", "number"), field("kind"), field("createdAt")],
};
const range = (n: number) => Array.from({ length: n }, (_, i) => i), pad = (n: number, k: number) => String(n).padStart(k, "0");
const rows = (n: number, f: (i: number) => Step, flushAt: (i: number) => boolean) => range(n).flatMap((i): Step[] => [f(i), ...(flushAt(i) ? ["flush" as const] : [])]);
const text = (query: string, f = "title") => ({ type: "text", field: f, query }), byScore = [{ field: "_score", direction: "desc" }];
const pagesOf = (ids: string[], n: number) => range(Math.ceil(ids.length / n)).map((i) => ids.slice(i * n, (i + 1) * n));
const bytes = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

type Merged = { name: string; model: Model; parts: { flushed: [string, Row][]; held: [string, Row][] }[]; asks: { spec: Json; groups?: string[]; pages: string[][]; total?: number }[] };
/** The cases over several partitions: their rows, flushed and not. */
function merged(): Merged[] {
  const row = (id: string, seq: number, fields: Fields, groups: string[] = []): [string, Row] => [`M/${id}`, { seq, groups, fields }];
  const d = (id: string, seq: number, rank: bigint, weight: Scalar, done: boolean) => row(id, seq, { rank, weight, done });
  const spec = { model: "M", distinctBy: "weight", includeTotal: true, filter: eq("done", true), sort: [{ field: "rank", direction: "desc" }] };
  const teams = (i: number) => ["eng", "ops"][i % 2]!, sixty = range(60).map((i) => row(`t${pad(i, 2)}`, i + 1, { team: teams(i), rank: BigInt(i) }, [`g:${teams(i)}`]));
  const ids = { type: "in", field: "_id", values: ["t01", "t02", "t03", "t04", "t05", "t07", "t99", "zz"].map((x) => tagged(x)) };
  return [
    { name: "distinct_by_drops_hidden_rows_before_grouping_and_pages_after_grouping", model: MAIN, asks: [{ spec: { ...spec, limit: 100_000 }, pages: [["y", "r", "z"]], total: 3 }, { spec: { ...spec, limit: 1 }, pages: [["y"], ["r"], ["z"]], total: 3 }], parts: [
      { flushed: [], held: [d("x", 10, 100n, 1n, false), d("y", 11, 90n, 1n, true), d("z", 12, 60n, null, true)] },
      { flushed: [], held: [d("x", 20, 100n, 1n, true), d("runner", 19, 85n, 1n, true), d("r", 21, 80n, 1, true), d("q", 22, 50n, null, true)] },
    ] },
    { name: "id_lookups_read_rows_without_the_index: merged", model: MAIN, asks: [
      { spec: { model: "M", filter: ids, sort: [{ field: "rank", direction: "desc" }], limit: 2 }, pages: [["t07", "t99"], ["t05", "t04"], ["t03", "t02"], ["t01"]] },
      { spec: { model: "M", filter: and(eq("team", "ops"), ids), limit: 10 }, groups: ["g:ops"], pages: [["t01", "t03", "t05", "t07", "t99"]] },
    ], parts: [{ flushed: sixty.filter((_, i) => i % 3), held: [] }, { flushed: sixty.filter((_, i) => i % 3 === 0), held: [row("t99", 61, { team: "ops", rank: 7n }, ["g:ops"])] }] },
  ];
}

function cases(): Case[] {
  const out: Case[] = [];
  const local: Step[] = [{ put: "iss-2", fields: { status: "todo" }, layer: "overlay" }, { put: "iss-5", fields: null, layer: "overlay" }];
  const fork = { ...(issue("iss-6", "eng", "todo", "u3", 1n, 1, "Draft branch issue", ["draft"], "2026-08-22T08:00:00Z") as object), layer: "overlay" } as Step;
  out.push(
    { name: "end_to_end_query: confirmed", model: ISSUE, steps: SEED, asks: [{ spec: TODO, want: { ids: ["iss-5"] } }, { spec: { model: "M" }, groups: ["team:design"], want: { ids: ["iss-4"] } }] },
    { name: "end_to_end_query: optimistic", model: ISSUE, steps: [...SEED, ...local], asks: [{ spec: TODO, want: { ids: ["iss-2"] } }] },
    { name: "end_to_end_query: fork", model: ISSUE, steps: [...SEED, fork], asks: [{ spec: TODO, want: { ids: ["iss-5", "iss-6"] } }] },
    { name: "keyset_cursor_pagination_and_bm25_text_search", model: ISSUE, steps: SEED, asks: [
      { spec: { model: "M", sort: [{ field: "priority" }], limit: 2, includeTotal: true }, want: { total: 5, pages: [["iss-2", "iss-5"], ["iss-1", "iss-3"], ["iss-4"]] } },
      { spec: { model: "M", filter: text("query"), sort: byScore }, want: { check: (x) => ok("iss-5 first of 3", x.hits.length === 3 && x.hits[0].id === "iss-5" && x.hits[0].score > x.hits[1].score) } },
    ] },
    { name: "aggregates_group_by_unnest_date_trunc_having_and_explain_analyze", model: ISSUE, steps: SEED, asks: [
      { spec: { model: "M", filter: eq("teamId", "eng"), aggregate: { groups: [{ name: "status", field: "status", form: "value" }], measures: [{ name: "issues", kind: "countAll" }, { name: "points", kind: "sum", field: "estimate" }, { name: "avgPriority", kind: "avg", field: "priority" }], having: { type: "range", field: "issues", gte: tagged(2n) }, orderBy: [{ field: "points", direction: "desc" }] } },
        want: { groups: [{ status: "done", issues: 2n, points: 5, avgPriority: 2.5 }] } },
      { spec: rollup({ name: "label", field: "labels", form: "expand" }, { orderBy: [{ field: "n", direction: "desc" }], limit: 2 }), want: { groups: [{ label: "query", n: 4n }, { label: "perf", n: 2n }], next: true } },
      { spec: rollup({ name: "day", field: "createdAt", form: "bucket", bucket: "day" }, { orderBy: [{ field: "day" }] }), want: { groups: [{ day: "2026-08-20T00:00:00Z", n: 2n }, { day: "2026-08-21T00:00:00Z", n: 3n }] } },
      { spec: { model: "M", filter: and(eq("teamId", "eng"), eq("assigneeId", "nobody")) }, want: { ids: [], explain: "analyzed" } },
    ] },
  );

  const teams = (i: number) => ["eng", "ops"][i % 2]!, ids = ["t01", "t02", "t03", "t04", "t05", "t07", "t99", "zz"], lookup = { type: "in", field: "_id", values: ids.map((x) => tagged(x)) };
  const mine = range(60).filter((i) => i % 3 !== 0);
  out.push({ name: "id_lookups_read_rows_without_the_index", model: MAIN, asks: [
    { spec: { model: "M", filter: lookup }, want: { ids: ["t01", "t04", "t05", "t07"], plan: "IdLookup", io: { indexFooters: 0, indexBlocks: 0 } } },
    { spec: { model: "M", filter: lookup, sort: [{ field: "rank", direction: "desc" }], limit: 2 }, want: { ids: ["t01", "t07"], next: true, plan: "IdLookup", io: { indexFooters: 0, indexBlocks: 0 } } },
    { spec: { model: "M", filter: and(eq("team", "ops"), lookup), limit: 10 }, groups: ["g:ops"], want: { ids: ["t01", "t05", "t07"], plan: "IdLookup", io: { indexFooters: 0, indexBlocks: 0 } } },
  ], steps: [...mine.map((i): Step => ({ put: `t${pad(i, 2)}`, fields: { team: teams(i), rank: BigInt(i) }, groups: [`g:${teams(i)}`] })), "flush", { put: "t01", fields: { team: "ops", rank: 100n }, groups: ["g:ops"] }, { put: "t02", fields: null }] });

  const between = { type: "range", field: "rank", gte: tagged(100n), lte: tagged(149n) }, ranks = (from: number, step: number) => range(10).map((i) => BigInt(from + step * i));
  const hasRanks = (want: bigint[]) => (x: Json) => ok(`ranks ${want}`, x.hits.map((h: Json) => String(h.fields.rank.v)).join() === want.join());
  out.push({ name: "range_on_the_sort_field_fetches_only_the_page", model: MAIN, steps: rows(400, (i) => ({ put: `r${pad(i, 4)}`, fields: { rank: BigInt((i * 7919) % 400) }, groups: ["g:a"] }), (i) => i % 50 === 49), asks: [
    { spec: { model: "M", filter: between, sort: [{ field: "rank" }], limit: 10 }, want: { next: true, plan: "OrderedWalk(__ord:rank", counts: { rowsFetched: 10 }, check: hasRanks(ranks(100, 1)) } },
    { spec: { model: "M", filter: between, sort: [{ field: "rank", direction: "desc" }], limit: 10 }, want: { next: true, plan: "OrderedWalk(__ord:rank", counts: { rowsFetched: 10 }, check: hasRanks(ranks(149, -1)) } },
  ] });
  const three = ["eng", "ops", "design"];
  out.push({ name: "ranked_query_reads_only_its_lists_and_the_page", model: MAIN, steps: rows(400, (i) => ({ put: `r${pad(i, 4)}`, fields: { title: i % 97 === 0 ? "rare beta" : "common alpha words here", team: three[i % 3]! }, groups: [`g:${three[i % 3]}`] }), (i) => i % 50 === 49),
    asks: [{ spec: { model: "M", filter: text("rare"), sort: byScore, limit: 2 }, want: { ids: ["r0000", "r0097"], next: true, counts: { maybeDocs: 0, rowsFetched: 2 }, atMost: { rounds: 6 } } }] });

  const count = (groups: string[], filter?: Json) => ({ model: "M", ...(filter ? { filter } : {}), aggregate: { groups: groups.map((g) => ({ name: g, field: g, form: "value" })), measures: [{ name: "n", kind: "countAll" }] } });
  const lists: Want = { counts: { rowsFetched: 0, docsResolved: 0 }, io: { dataBlocks: 0 }, plan: "counts from lists" };
  out.push({ name: "counting_aggregates_read_no_rows", model: MAIN, asks: [
    { spec: count([]), want: { ...lists, groups: [{ n: 429n }] } },
    { spec: count(["team"]), want: { ...lists, check: (x) => ok("4 groups, one without a team", x.groups.length === 4 && x.groups.some((g: Json) => g.columns.team.t === "Null")) } },
    { spec: count(["team"], eq("done", true)), want: lists }, { spec: count(["team"]), groups: ["g:eng"], want: lists }, { spec: count(["done"], eq("done", true)), groups: ["g:eng"], want: lists },
    { spec: count(["rank"]), want: { check: (x) => ok("1 and 1.0 apart", x.groups.length === 2) } },
  ], steps: [...rows(430, (i) => ({ put: `r${pad(i, 4)}`, groups: [`g:${three[i % 3]}`], fields: { title: "words", rank: i % 2 ? 1 : 1n, done: i % 5 === 0, ...(i % 40 === 7 ? {} : { team: three[i % 3]! }) } }), (i) => i % 50 === 49 && i < 400), { put: "r0003", fields: null }, { put: "r0004", fields: { team: "eng" } }] });

  const twelve = rows(12, (i) => ({ put: `r${pad(i, 2)}`, fields: { title: i % 2 ? "alpha alpha gamma delta" : "alpha beta" } }), (i) => i === 11), stats = (docs: number) => (x: Json) => ok(`${docs} documents`, x.nextCursor.scoreStats.fields.title.docs === docs && x.nextCursor.scoreStats.df.title.alpha === docs);
  const alpha = { model: "M", filter: text("alpha"), sort: byScore, limit: 3 };
  out.push({ name: "score_cursor_keeps_first_page_statistics: before", model: MAIN, steps: twelve, asks: [{ spec: alpha, want: { check: stats(12) } }] },
    { name: "score_cursor_keeps_first_page_statistics: after", model: MAIN, steps: [...twelve, ...rows(28, (i) => ({ put: `r${i + 12}`, fields: { title: "alpha" } }), (i) => i === 27)], asks: [{ spec: alpha, want: { check: stats(40) } }] });
  out.push({ name: "explain_reports_plan_and_io", model: MAIN, steps: rows(30, (i) => ({ put: `r${pad(i, 2)}`, fields: { title: "query planner", notes: "x y" } }), (i) => i === 29), asks: [{
    spec: { model: "M", filter: and(text("query"), text("x", "notes"), { type: "not", clause: eq("team", "eng") }), sort: byScore, limit: 5 },
    want: { counts: { maybeDocs: 30, rowsReturned: 5 }, explain: 'List(__ft:title="query")' },
  }] });
  out.push(
    { name: "rows_the_old_executor_missed: a compound key from two versions", model: MAIN, steps: [{ put: "t13", fields: { kind: "chore" } }, "flush", { put: "t13", fields: { team: "ops" } }], asks: [{ spec: { model: "M", filter: and(eq("team", "ops"), eq("kind", "chore")) }, want: { ids: ["t13"] } }] },
    { name: "rows_the_old_executor_missed: the same, flushed", model: MAIN, steps: [{ put: "t13", fields: { kind: "chore" } }, "flush", { put: "t13", fields: { team: "ops" } }, "flush"], asks: [{ spec: { model: "M", filter: and(eq("team", "ops"), eq("kind", "chore")) }, want: { ids: ["t13"] } }] },
    { name: "rows_the_old_executor_missed: a sort value of an older segment", model: MAIN, steps: [{ put: "t01", fields: { done: true } }, { put: "t02", fields: { done: false } }, "flush", { put: "t01", fields: { title: "x" } }, "flush"], asks: [{ spec: { model: "M", sort: [{ field: "done", direction: "desc" }], limit: 1 }, want: { ids: ["t01"], next: true } }] },
  );
  const six = range(600).map((i): Step => ({ put: `r${pad(i, 4)}`, fields: { team: ["eng", "design", "ops"][i % 3]!, status: ["todo", "doing", "done"][Math.floor(i / 3) % 3]!, rank: BigInt((i * 7919) % 1000) } }));
  const doing = range(600).filter((i) => i % 3 === 0 && Math.floor(i / 3) % 3 === 1).sort((a, b) => ((a * 7919) % 1000) - ((b * 7919) % 1000) || a - b).slice(0, 5).map((i) => `r${pad(i, 4)}`);
  for (const flushed of [false, true]) out.push({ name: `compound_index_answers_filter_and_order_with_a_range_read: ${flushed ? "flushed" : "in memory"}`, model: MAIN, steps: flushed ? [...six, "flush"] : six,
    asks: [{ spec: { model: "M", filter: and(eq("team", "eng"), eq("status", "doing")), sort: [{ field: "rank" }], limit: 5 }, want: { ids: doing, plan: "OrderedWalk(__ordx:by_team_status_rank", atMost: { rowsFetched: 6 } } }] });

  const now = new Map<string, number>(), mixed: Step[] = [], put = (id: string, i: number, rank: bigint | null): Step => { now.set(id, i); return { put: id, fields: { team: i % 3 ? "eng" : "ops", ...(rank === null ? {} : { rank }) }, groups: ["g:a"] }; };
  for (const i of range(240)) { mixed.push(put(`k${pad((i * 37) % 240, 3)}`, i, BigInt(i))); if (i % 60 === 59) mixed.push("flush"); }
  for (let i = 0; i < 240; i += 7) { const id = `k${pad(i, 3)}`; if (i % 2) mixed.push(put(id, 1, -1n)); else { mixed.push({ put: id, fields: null }); now.delete(id); } }
  mixed.push("flush", ...["k001", "k500", "a000"].map((id) => put(id, 1, null)));
  const eng = [...now].filter(([, i]) => i % 3).map(([id]) => id).sort(bytes);
  out.push({ name: "id_ordered_pages_over_interleaved_files_match_a_full_sort", model: MAIN, steps: mixed, asks: [false, true].flatMap((desc) => {
    const want = desc ? [...eng].reverse() : eng, spec = { model: "M", filter: eq("team", "eng"), sort: [{ field: "_id", direction: desc ? "desc" : "asc" }] };
    return [{ spec: { ...spec, limit: 7 }, want: { pages: pagesOf(want, 7) } }, { spec: { ...spec, limit: 1, includeTotal: true }, want: { ids: want.slice(0, 1), total: want.length } }];
  }) });
  const rankOf = (i: number) => (i % 3 === 0 ? i % 10 : 10 + (i % 200)), open = range(600).filter((i) => i % 2 === 0).sort((a, b) => rankOf(b) - rankOf(a) || b - a).map((i) => `w${pad(i, 4)}`);
  out.push({ name: "ordered_walk_over_large_and_small_keys_matches_a_full_sort", model: MAIN, steps: rows(600, (i) => ({ put: `w${pad(i, 4)}`, fields: { team: "eng", status: i % 2 ? "done" : "open", rank: BigInt(rankOf(i)) }, groups: ["g:a"] }), (i) => i % 150 === 149),
    asks: [{ spec: { model: "M", filter: and(eq("team", "eng"), eq("status", "open")), sort: [{ field: "rank", direction: "desc" }, { field: "_id", direction: "desc" }], limit: 23 }, want: { pages: pagesOf(open, 23) } }] });
  const words = rows(6, (i) => ({ put: `p${i}`, fields: { title: i ? "alpha gamma gamma gamma" : "alpha alpha beta" } }), () => false), find = (w: string) => ({ model: "M", filter: text(w), sort: byScore }), n = (k: number) => (x: Json) => ok(`${k} hits`, x.hits.length === k);
  const first: Json[] = [];
  const asBefore = (x: Json) => { first.push(x); ok("scores as before", JSON.stringify(first[0].hits.map((h: Json) => [h.id, h.score])) === JSON.stringify(x.hits.map((h: Json) => [h.id, h.score])) && x.hits.length === 6); };
  for (const [i, status] of [null, "open", "done"].entries()) out.push({ name: `scalar_patches_keep_text_postings: ${i}`, model: MAIN, steps: [...words, ...(status ? [{ put: "p0", fields: { status } }] : [])], asks: [{ spec: find("alpha"), want: { check: asBefore } }, { spec: find("beta"), want: { check: n(1) } }] });
  out.push({ name: "text_patches_replace_them", model: MAIN, steps: [...words, { put: "p0", fields: { title: "delta" } }], asks: [{ spec: find("beta"), want: { ids: [] } }, { spec: find("delta"), want: { ids: ["p0"] } }, { spec: find("alpha"), want: { check: n(5) } }] });
  return out;
}
