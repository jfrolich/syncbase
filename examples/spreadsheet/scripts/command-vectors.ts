// Runs the spreadsheet's commands (the JS `apply` the server runs) on a fixed
// set of rows and payloads and writes what they return to
// `command-vectors.json`. Native clients run their own port of each command
// and test it against these vectors, so a port that drifts from the JS fails
// its tests instead of flickering in the app.
//
//   bun scripts/command-vectors.ts           # rewrite command-vectors.json
//   bun scripts/command-vectors.ts --check   # fail when it is out of date
import { type RowState, stableId } from "@syncbase/client";
import { SPREADSHEET_COMMANDS } from "../src/shared/models.ts";
import { SHEET_GROUP, WORKBOOK_ID } from "../src/shared/plan.ts";

const LINE_ID = stableId("r07");

/** A case: the target row's plain field values (`null`: no row) and the payload. */
type Case = [name: string, current: Record<string, unknown> | null, payload: unknown];

const line = { workbookId: WORKBOOK_ID, item: "AWS production compute", q1: 92_000, q2: 98_000, q3: 106_000, q4: 118_000, status: "planned" };

const CASES: Case[] = [
  // Each quarter, up and down; whole and half deltas (`Math.round` rounds .5 up, also below zero).
  ...(["q1", "q2", "q3", "q4"] as const).flatMap((quarter): Case[] => [
    ["adjustQuarter", line, { quarter, delta: 5_000 }],
    ["adjustQuarter", line, { quarter, delta: -2_000 }],
  ]),
  ["adjustQuarter", { ...line, q1: 0 }, { quarter: "q1", delta: 2.5 }],
  ["adjustQuarter", { ...line, q1: 0 }, { quarter: "q1", delta: -2.5 }],
  ["adjustQuarter", { ...line, q2: 10 }, { quarter: "q2", delta: -10.5 }],
  ["adjustQuarter", { workbookId: WORKBOOK_ID }, { quarter: "q3", delta: 1_000 }],
  ["adjustQuarter", { ...line, q4: null }, { quarter: "q4", delta: 7 }],
  ["adjustQuarter", null, { quarter: "q2", delta: 1_000 }],

  // All quarters by default, or the ones named; rounding at .5 both sides of zero.
  ["scaleRow", line, { percent: 10 }],
  ["scaleRow", line, { percent: -15 }],
  ["scaleRow", line, { percent: 10, quarters: ["q4"] }],
  ["scaleRow", { ...line, q1: 5, q2: -5, q3: 25, q4: 105 }, { percent: 10 }],
  ["scaleRow", { ...line, q1: 25, q2: -25, q3: 15, q4: 1 }, { percent: -10 }],
  ["scaleRow", { ...line, q1: 8_200, q2: 8_600 }, { percent: 33.3, quarters: ["q1", "q2"] }],
  ["scaleRow", null, { percent: 10 }],

  // With `from`, only a line still in one of those statuses moves.
  ["setRowStatus", line, { status: "approved" }],
  ["setRowStatus", line, { status: "approved", from: ["planned"] }],
  ["setRowStatus", { ...line, status: "flagged" }, { status: "approved", from: ["planned"] }],
  ["setRowStatus", { ...line, status: "flagged" }, { status: "planned", from: ["flagged", "approved"] }],
  ["setRowStatus", { workbookId: WORKBOOK_ID }, { status: "approved", from: ["planned"] }],
  ["setRowStatus", null, { status: "flagged", from: ["planned"] }],
  ["setRowStatus", null, { status: "flagged", from: ["approved"] }],
];

/** The row a command reads, as the engine hands it to `apply`. */
function rowState(fields: Record<string, unknown>): RowState {
  return {
    fields: Object.fromEntries(Object.entries(fields).map(([k, value]) => [k, { seq: 1, kind: "scalar" as const, value: value as never }])),
    deletedAt: null,
    syncGroups: [SHEET_GROUP],
    updatedSeq: 1,
  };
}

const vectors = CASES.map(([name, current, payload]) => {
  const def = SPREADSHEET_COMMANDS.find((c) => c.name === name)!;
  const ops = def.apply({ model: "BudgetRow", id: LINE_ID, current: current ? rowState(current) : null, payload: payload as never });
  return { name, model: "BudgetRow", id: LINE_ID, current, payload, ops };
});

const out = `${JSON.stringify({ generatedBy: "examples/spreadsheet/scripts/command-vectors.ts", vectors }, null, 2)}\n`;
const path = new URL("../command-vectors.json", import.meta.url);
if (process.argv.includes("--check")) {
  const file = Bun.file(path);
  if (!(await file.exists()) || (await file.text()) !== out) {
    console.error("command-vectors.json is out of date: run `bun run --cwd examples/spreadsheet vectors`");
    process.exit(1);
  }
} else {
  await Bun.write(path, out);
  console.log(`wrote ${vectors.length} vectors`);
}
