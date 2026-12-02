/**
 * The fixed query classes of the search benchmark, derived only from the
 * generator's exact term frequencies (`WorkspaceMeta`). They are plain
 * `QuerySpec`s plus the caller's sync groups, so any implementation that
 * answers `/sync/query` semantics can run them.
 */

import type { FilterExpr, QuerySpec } from "../../../packages/client/src/index.ts";
import { ALL_TEAM_GROUPS, MODEL, teamGroup } from "./generator.ts";
import type { WorkspaceMeta } from "./paths.ts";

export interface QueryTerm {
  word: string;
  /** Exact number of rows whose `description` contains the word. */
  df: number;
  /** Position in the corpus ordered by descending `df` (0 = most frequent). */
  dfRank: number;
}

export interface QueryClass {
  id: string;
  description: string;
  spec: QuerySpec;
  /** Sync groups of the caller (all teams unless the class restricts them). */
  syncGroups: string[];
  terms: QueryTerm[];
  /** Exact matching-row count when the generator knows it (single term, optionally per team). */
  expectedMatches?: number;
}

export const TEXT_FIELD = "description";
export const FILTER_TEAM_INDEX = 3;
const BY_SCORE = [{ field: "_score", direction: "desc" as const }];

const text = (query: string): FilterExpr => ({ type: "text", field: TEXT_FIELD, query });

/** Term ranks (by descending df) used by the multi-term classes. */
export const AND2_RANKS = [50, 500];
/** Chosen so the five-way AND still matches about 0.05% of rows. */
export const FIVE_RANKS = [5, 15, 40, 100, 250];
export const FILTERED_RANK = 500;

export function buildQueryClasses(meta: WorkspaceMeta): QueryClass[] {
  const order = meta.descriptionDf
    .map((df, rank) => ({ rank, df }))
    .filter((t) => t.df > 0)
    .sort((a, b) => b.df - a.df || a.rank - b.rank);
  const term = (dfRank: number): QueryTerm => {
    const t = order[Math.min(dfRank, order.length - 1)]!;
    return { word: meta.words[t.rank]!, df: t.df, dfRank: Math.min(dfRank, order.length - 1) };
  };
  const common = term(0);
  const rare = term(order.length - 1);
  const and2 = AND2_RANKS.map(term);
  const five = FIVE_RANKS.map(term);
  const filtered = term(FILTERED_RANK);
  const team = meta.teams[FILTER_TEAM_INDEX]!.teamId;
  const filteredWordRank = meta.words.indexOf(filtered.word);
  const filteredInTeam = meta.descriptionDfByTeam[FILTER_TEAM_INDEX]![filteredWordRank]!;

  const ranked = (filter: FilterExpr, extra: Partial<QuerySpec> = {}): QuerySpec => ({
    model: MODEL,
    filter,
    sort: BY_SCORE,
    limit: 10,
    ...extra,
  });

  return [
    {
      id: "rare_term",
      description: "Rarest description term in the corpus",
      spec: ranked(text(rare.word)),
      syncGroups: ALL_TEAM_GROUPS,
      terms: [rare],
      expectedMatches: rare.df,
    },
    {
      id: "common_term",
      description: "Most frequent description term",
      spec: ranked(text(common.word)),
      syncGroups: ALL_TEAM_GROUPS,
      terms: [common],
      expectedMatches: common.df,
    },
    {
      id: "common_term_total",
      description: "Most frequent term with includeTotal",
      spec: ranked(text(common.word), { includeTotal: true }),
      syncGroups: ALL_TEAM_GROUPS,
      terms: [common],
      expectedMatches: common.df,
    },
    {
      id: "and2",
      description: `Two-term AND (df ranks ${AND2_RANKS.join(", ")}) in one text clause`,
      spec: ranked(text(and2.map((t) => t.word).join(" "))),
      syncGroups: ALL_TEAM_GROUPS,
      terms: and2,
    },
    {
      id: "and5",
      description: `Five-term AND (df ranks ${FIVE_RANKS.join(", ")}) in one text clause`,
      spec: ranked(text(five.map((t) => t.word).join(" "))),
      syncGroups: ALL_TEAM_GROUPS,
      terms: five,
    },
    {
      id: "or5",
      description: "Same five terms as an `or` of text clauses",
      spec: ranked({ type: "or", clauses: five.map((t) => text(t.word)) }),
      syncGroups: ALL_TEAM_GROUPS,
      terms: five,
    },
    {
      id: "text_team_filter",
      description: `Term (df rank ${FILTERED_RANK}) AND teamId = ${team}`,
      spec: ranked({ type: "and", clauses: [text(filtered.word), { type: "eq", field: "teamId", value: team }] }),
      syncGroups: ALL_TEAM_GROUPS,
      terms: [filtered],
      expectedMatches: filteredInTeam,
    },
    {
      id: "text_one_group",
      description: `Same term, caller sees only sync group ${teamGroup(team)}`,
      spec: ranked(text(filtered.word)),
      syncGroups: [teamGroup(team)],
      terms: [filtered],
      expectedMatches: filteredInTeam,
    },
    {
      id: "eq_team",
      description: `teamId = ${team}, limit 50, no text (comparison)`,
      spec: { model: MODEL, filter: { type: "eq", field: "teamId", value: team }, limit: 50 },
      syncGroups: ALL_TEAM_GROUPS,
      terms: [],
      expectedMatches: meta.teams[FILTER_TEAM_INDEX]!.rows,
    },
  ];
}
