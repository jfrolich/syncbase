import type { FilterExpr, SyncedStore } from "@syncbase/client";
import { Issue, type LinearStatus } from "../shared/models.ts";
import type { ViewScope } from "./routes.ts";

/** Statuses the list and the board show, in their order (canceled issues are not shown). */
export const VIEW_STATUSES: readonly LinearStatus[] = ["in_progress", "in_review", "todo", "backlog", "done"];

/**
 * Rows a list group or board column asks the host for at first; it grows by this much as you
 * scroll. A phone or desktop list shows about 21 rows: 60 covers the screen, its overscan and
 * the prefetch distance (`PREFETCH_ROWS`) without a second request, and every view's first
 * answer reads 40% fewer rows in the engine than 100 did (RFC 0004 section 10.8).
 */
export const PAGE = 60;

/** The statuses a view shows. */
export function scopeStatuses(scope: ViewScope): readonly LinearStatus[] {
  if (scope.kind !== "team" || scope.filter === "all") return VIEW_STATUSES;
  if (scope.filter === "backlog") return ["backlog"];
  return ["in_progress", "in_review", "todo"];
}

/**
 * The search box's filter: every word must be a word of the title (full-text tokens, answered
 * from the title's postings) and the word being typed the start of one (`segment c` finds
 * "segment cache"), or text shaped like an identifier is the start of one (`syn-12`).
 */
export function searchFilter(search: string): FilterExpr | null {
  const q = search.trimStart();
  if (!q.trim()) return null;
  const title: FilterExpr = { type: "text", field: "title", query: q, prefix: true };
  // Only text shaped like an identifier (`syn-12`, `SYN-`) is matched against identifiers: "s"
  // would otherwise match every issue of a team whose key starts with S.
  const word = q.trim();
  if (!/^[a-z]+-\d*$/i.test(word)) return title;
  return { type: "or", clauses: [title, { type: "prefix", field: "identifier", prefix: word.toUpperCase() }] };
}

/** Issues of a view in one status (no paging): the base of its page and count queries. */
function scopedIssues(store: SyncedStore, scope: ViewScope, status: LinearStatus, search: string) {
  const q = store.query(Issue);
  if (scope.kind === "team") q.where("teamId", scope.teamId);
  else if (scope.kind === "cycle") q.where("cycleId", scope.cycleId);
  else q.where("projectId", scope.projectId);
  q.where("status", status);
  const f = searchFilter(search);
  if (f) q.whereExpr(f);
  return q;
}

/** The first `limit` issues of a view in one status, in manual order. */
export function groupQuery(store: SyncedStore, scope: ViewScope, status: LinearStatus, search: string, limit: number) {
  return scopedIssues(store, scope, status, search).orderBy("sortOrder").limit(limit);
}

/** How many issues of a view are in one status (`.count()`). */
export function groupCountQuery(store: SyncedStore, scope: ViewScope, status: LinearStatus, search: string) {
  return scopedIssues(store, scope, status, search);
}

/** How many issues a team has (`.count()`): the server's number, kept current by the client. */
export function teamCountQuery(store: SyncedStore, teamId: string) {
  return store.query(Issue).where("teamId", teamId).limit(0);
}

/** Every query a view's first screen reads: route loaders and hover preload these. */
export function viewQueries(store: SyncedStore, scope: ViewScope, search = "") {
  return scopeStatuses(scope).flatMap((status) => [
    groupQuery(store, scope, status, search, PAGE),
    groupCountQuery(store, scope, status, search).limit(0),
  ]);
}

/** Load a view's first screen (fire and forget): hover, touchstart, and before navigating. */
export function preloadView(store: SyncedStore, scope: ViewScope, search = ""): Promise<void> {
  return Promise.all(viewQueries(store, scope, search).map((q) => store.preload(q))).then(() => undefined);
}

const firstAnswers = new Map<string, Promise<void>>();

/**
 * Resolves when the host has a result for any of `queries` (the same promise for the same
 * `key` until then, as a render that suspends on it needs).
 */
export function firstAnswer(store: SyncedStore, key: string, queries: ReadonlyArray<Parameters<SyncedStore["preload"]>[0]>): Promise<void> {
  let p = firstAnswers.get(key);
  if (!p) {
    p = Promise.race(queries.map((q) => store.preload(q).catch(() => undefined))).then(() => void firstAnswers.delete(key));
    firstAnswers.set(key, p);
  }
  return p;
}

/**
 * Whether every query of a view's first screen is cached (preloaded on hover, or shown
 * before): the view can then render in the click's own frame, with nothing to wait for.
 */
export function viewCached(store: SyncedStore, scope: ViewScope, search = ""): boolean {
  return viewQueries(store, scope, search).every((q) => store.isCached(q));
}
