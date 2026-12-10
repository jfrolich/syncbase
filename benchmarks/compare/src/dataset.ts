/**
 * The rows and queries every system of the comparison runs.
 *
 * Rows are the search benchmark's issues (Zipfian `title` and `description`,
 * 20 teams, 6 statuses) plus three fields a relational workload needs:
 * `priority` (0-4), `assigneeId` (200 users) and `createdAt` (a millisecond
 * timestamp in a shuffled order, so it does not follow the id).
 */

import type { ModelSchema, SchemaDescriptor } from "../../../packages/client/src/index.ts";
import { ALL_TEAM_GROUPS, IssueGenerator, STATUSES, TEAM_COUNT, rowId, teamId } from "../../search/src/generator.ts";

export { ALL_TEAM_GROUPS, STATUSES, TEAM_COUNT, rowId, teamId };

export const MODEL = "Issue";
export const WORKSPACE_ID = "ws-compare-bench";
export const CREATED_AT_BASE = 1_700_000_000_000;
export const CREATED_AT_STEP_MS = 60_000;

export const ISSUE_MODEL: ModelSchema = {
  name: MODEL,
  loadStrategy: "partial",
  fields: [
    { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
    { name: "description", fieldType: "string", indexed: false, lazy: false, fullText: true },
    { name: "teamId", fieldType: "string", indexed: true, lazy: false },
    { name: "status", fieldType: "string", indexed: true, lazy: false },
    { name: "priority", fieldType: "number", indexed: true, lazy: false },
    { name: "assigneeId", fieldType: "string", indexed: true, lazy: false },
    { name: "createdAt", fieldType: "number", indexed: true, lazy: false },
  ],
  indexes: [{ name: "team_status_created", fields: ["teamId", "status", "createdAt"] }],
  allowedSyncGroupPrefixes: [],
};

export const SCHEMA: SchemaDescriptor = { models: { [MODEL]: ISSUE_MODEL } };

export interface Issue {
  id: string;
  title: string;
  description: string;
  teamId: string;
  status: string;
  priority: number;
  assigneeId: string;
  createdAt: number;
  syncGroups: string[];
}

/** Rows `0..rows` in order, and the exact description term frequencies. */
export class Dataset {
  readonly gen = new IssueGenerator();
  constructor(readonly rows: number) {}

  /** Row `i`; call each index once and in order while loading (the generator counts terms as it goes). */
  row(i: number): Issue {
    return decorate(this.gen.row(i), i, this.rows);
  }
}

function decorate(base: ReturnType<IssueGenerator["row"]>, i: number, rows: number): Issue {
  return {
    ...base,
    priority: i % 5,
    assigneeId: `user-${String((i * 31) % 200).padStart(3, "0")}`,
    // A permutation of 0..rows (7919 is prime and no benchmark size is a multiple of it).
    createdAt: CREATED_AT_BASE + ((i * 7919) % rows) * CREATED_AT_STEP_MS,
  };
}

/** A row outside the loaded range, for the write workloads. */
export function extraRow(gen: IssueGenerator, i: number, rows: number): Issue {
  return decorate(gen.row(i), i, rows);
}

/** What the read workloads ask for, chosen from the loaded data. */
export interface QueryPlan {
  rows: number;
  /** Description terms by descending document frequency. */
  rareTerm: string;
  midTerm: string;
  commonTerm: string;
  and2: [string, string];
  termDf: Record<string, number>;
  teamRows: number[];
}

export function planOf(data: Dataset): QueryPlan {
  const df = data.gen.descriptionDf;
  const order = Array.from(df, (n, rank) => ({ rank, n }))
    .filter((t) => t.n > 0)
    .sort((a, b) => b.n - a.n || a.rank - b.rank);
  const word = (pos: number) => data.gen.words[order[Math.min(pos, order.length - 1)]!.rank]!;
  const terms = { rare: word(order.length - 1), mid: word(500), common: word(0), a: word(50), b: word(500) };
  const termDf: Record<string, number> = {};
  for (const w of Object.values(terms)) termDf[w] = df[data.gen.words.indexOf(w)]!;
  return {
    rows: data.rows,
    rareTerm: terms.rare,
    midTerm: terms.mid,
    commonTerm: terms.common,
    and2: [terms.a, terms.b],
    termDf,
    teamRows: Array.from(data.gen.teamRows),
  };
}
