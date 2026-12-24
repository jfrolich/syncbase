import { type MutationOp, stableId } from "@syncbase/client";
import { type Category, type Department, QUARTERS, type Quarter, type RowStatus } from "./models.ts";

/** The workbook the demo opens, and the sync group its lines and comments live in. */
export const WORKBOOK_ID = stableId("fy2026");
export const SHEET_GROUP = `sheet:${WORKBOOK_ID}`;

export interface Person {
  handle: string;
  name: string;
  color: string;
}

/** The planning team; `?user=<handle>` picks who you are. */
export const PEOPLE: readonly Person[] = [
  { handle: "jaap", name: "Jaap Frolich", color: "#5e6ad2" },
  { handle: "elena", name: "Elena Rostova", color: "#e5484d" },
  { handle: "marcus", name: "Marcus Chen", color: "#2f9e66" },
  { handle: "priya", name: "Priya Natarajan", color: "#d9822b" },
];

export function personOf(handle: string): Person {
  return PEOPLE.find((p) => p.handle === handle) ?? { handle, name: handle, color: "#8a8f98" };
}

export const DEPARTMENTS: ReadonlyArray<{ key: Department; color: string }> = [
  { key: "Engineering", color: "#5e6ad2" },
  { key: "Design", color: "#d6409f" },
  { key: "Infrastructure", color: "#0f9f8f" },
  { key: "Marketing", color: "#e79d13" },
  { key: "Operations", color: "#8e4ec6" },
];

export const CATEGORIES: readonly Category[] = ["People", "Cloud", "Tools", "Travel", "Other"];
export const STATUSES: readonly RowStatus[] = ["planned", "approved", "flagged"];

/** The fields of a line a scenario reads (a model or a plain object). */
export interface LineValues {
  id: string;
  item: string;
  category: Category;
  status: RowStatus;
  q1: number;
  q2: number;
  q3: number;
  q4: number;
}

export type ScenarioId = "q4-growth" | "trim-cloud" | "categorize";

export interface Scenario {
  id: ScenarioId;
  label: string;
  description: string;
  /** The writes the analyst proposes, staged into a named overlay (never sent until committed). */
  ops(lines: readonly LineValues[]): MutationOp[];
}

const command = (name: string, id: string, payload: unknown): MutationOp => ({ op: "command", name, model: "BudgetRow", id, payload });

/** What the analyst reads a line's category as, from its name; `null` when nothing matches. */
export function inferCategory(item: string): Category | null {
  const s = item.toLowerCase();
  if (/\b(aws|gcp|azure|cloud|compute|cdn|datadog|observability|hosting|database|edge)\b/.test(s)) return "Cloud";
  if (/\b(salar(y|ies)|fte|hire|hiring|contract|contractors?|developers?|engineers?|designers?|headcount)\b/.test(s)) return "People";
  if (/\b(licen[cs]es?|seats?|figma|github|software|tools?|subscriptions?)\b/.test(s)) return "Tools";
  if (/\b(travel|offsite|conferences?|summit|flights?)\b/.test(s)) return "Travel";
  return null;
}

export const SCENARIOS: readonly Scenario[] = [
  {
    id: "q4-growth",
    label: "+10% Q4 growth forecast",
    description: "Scale every line's Q4 by 10% for the growth case.",
    ops: (lines) => lines.map((l) => command("scaleRow", l.id, { percent: 10, quarters: ["q4"] satisfies Quarter[] })),
  },
  {
    id: "trim-cloud",
    label: "Trim Cloud 15%",
    description: "Cut every Cloud line by 15% in all quarters.",
    ops: (lines) => lines.filter((l) => l.category === "Cloud").map((l) => command("scaleRow", l.id, { percent: -15 })),
  },
  {
    id: "categorize",
    label: "Auto-categorize & approve planned",
    description: "File uncategorized lines by their name, then approve every line still planned.",
    ops: (lines) =>
      lines.flatMap((l) => {
        const out: MutationOp[] = [];
        const inferred = l.category === "Other" ? inferCategory(l.item) : null;
        if (inferred) out.push({ op: "patch", model: "BudgetRow", id: l.id, fields: { category: inferred } });
        if (l.status === "planned") out.push(command("setRowStatus", l.id, { status: "approved", from: ["planned"] }));
        return out;
      }),
  },
];

export function lineTotal(l: Pick<LineValues, Quarter>): number {
  return QUARTERS.reduce((sum, q) => sum + l[q], 0);
}
