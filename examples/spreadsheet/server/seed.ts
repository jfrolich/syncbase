import { type MutationOp, type PendingMutation, fractionalKeysBetween, stableId } from "@syncbase/client";
import type { Category, Department, RowStatus } from "../src/shared/models.ts";
import { SHEET_GROUP, WORKBOOK_ID } from "../src/shared/plan.ts";

/** Sync groups the spreadsheet demo seed writes into. */
export const SPREADSHEET_SEED_GROUPS = [SHEET_GROUP];

type Line = [id: string, department: Department, item: string, category: Category, q: [number, number, number, number], owner: string, status: RowStatus, notes?: string];

/** A SaaS company's FY2026 operating plan: 14 lines across five departments. */
const LINES: Line[] = [
  ["r01", "Engineering", "Platform engineering salaries (8 FTE)", "People", [480_000, 492_000, 505_000, 518_000], "elena", "approved"],
  ["r02", "Engineering", "Contract mobile developers", "Other", [60_000, 60_000, 75_000, 75_000], "marcus", "planned", "Two contractors through the iOS rewrite; a third joins in Q3."],
  ["r03", "Engineering", "GitHub Enterprise & CI minutes", "Tools", [18_400, 18_400, 19_600, 21_000], "jaap", "approved"],
  ["r04", "Design", "Product design team (3 FTE)", "People", [135_000, 138_000, 141_000, 144_000], "priya", "approved"],
  ["r05", "Design", "Figma Organization seats", "Other", [6_000, 6_000, 6_600, 6_600], "priya", "planned"],
  ["r06", "Design", "User research panel incentives", "Other", [9_000, 12_000, 12_000, 15_000], "priya", "planned"],
  ["r07", "Infrastructure", "AWS production compute", "Cloud", [92_000, 98_000, 106_000, 118_000], "marcus", "approved", "Includes the reserved-instance renewal in Q3."],
  ["r08", "Infrastructure", "Managed Postgres & Redis", "Cloud", [24_000, 25_500, 27_000, 29_000], "marcus", "planned"],
  ["r09", "Infrastructure", "Datadog observability", "Other", [15_500, 16_000, 17_200, 18_800], "jaap", "flagged", "Ingest grew 40% after the tracing rollout. Renegotiate before Q2."],
  ["r10", "Infrastructure", "Cloudflare CDN & edge", "Cloud", [8_200, 8_600, 9_100, 9_800], "marcus", "planned"],
  ["r11", "Marketing", "Paid acquisition (search & social)", "Other", [110_000, 125_000, 140_000, 180_000], "elena", "flagged", "The Q4 ramp depends on the Series B closing."],
  ["r12", "Marketing", "SaaStr & Web Summit conferences", "Other", [0, 42_000, 0, 38_000], "elena", "planned"],
  ["r13", "Operations", "Company offsite (Lisbon)", "Travel", [0, 0, 68_000, 0], "jaap", "planned"],
  ["r14", "Operations", "Legal, audit & SOC 2", "Other", [22_000, 14_000, 14_000, 31_000], "jaap", "approved"],
];

const COMMENTS: Array<[id: string, rowId: string, authorId: string, body: string, minutesAgo: number]> = [
  ["c1", "r09", "elena", "Most of the ingest is debug logs from the edge workers. Can we sample those at 10%?", 2_880],
  ["c2", "r09", "marcus", "Sampling lands next sprint. I'd keep Q2 flat until we see the new volume.", 1_440],
  ["c3", "r11", "jaap", "Let's hold the Q4 ramp until after the board meeting.", 600],
  ["c4", "r07", "marcus", "Q3 includes the reserved-instance renewal, so the jump is expected.", 300],
  ["c5", "r13", "priya", "Venue quote came in at €61k; the rest is flights.", 90],
];

/** A fixed reference time, so the seed is the same on every server. */
const SEEDED_AT = Date.UTC(2026, 11, 7, 9, 0, 0);

/** Seed mutations for the FY2026 plan (shared by the Bun dev server and the Cloudflare demo rooms). */
export function spreadsheetSeedMutations(): PendingMutation[] {
  // Sheet order: fractional indexes in line order, without jitter so every server seeds the same keys.
  const sortKeys = fractionalKeysBetween(null, null, LINES.length, { jitter: false });
  const ops: MutationOp[] = [
    { op: "put", model: "Workbook", id: WORKBOOK_ID, fields: { title: "FY2026 Operating Plan", currency: "USD", fiscalYear: 2026 }, syncGroups: [] },
    ...LINES.map(([id, department, item, category, [q1, q2, q3, q4], owner, status, notes], i): MutationOp => ({
      op: "put",
      model: "BudgetRow",
      id: stableId(id),
      fields: { workbookId: WORKBOOK_ID, department, item, category, q1, q2, q3, q4, owner, status, notes: notes ?? "", sortKey: sortKeys[i]! },
      syncGroups: [SHEET_GROUP],
    })),
    ...COMMENTS.map(([id, rowId, authorId, body, minutesAgo]): MutationOp => ({
      op: "put",
      model: "RowComment",
      id: stableId(id),
      fields: { workbookId: WORKBOOK_ID, rowId: stableId(rowId), authorId, body, createdAt: SEEDED_AT - minutesAgo * 60_000 },
      syncGroups: [SHEET_GROUP],
    })),
  ];
  return ops.map((op, i) => ({ localSeq: i + 1, clientEventId: `seed-${i}`, op }));
}
