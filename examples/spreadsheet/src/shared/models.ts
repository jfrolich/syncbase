import {
  type CommandDefinition,
  Model,
  type ReactiveCollection,
  defineCommand,
  field,
  hasMany,
  model,
} from "@syncbase/client";

export type Department = "Engineering" | "Design" | "Infrastructure" | "Marketing" | "Operations";
export type Category = "People" | "Cloud" | "Tools" | "Travel" | "Other";
export type RowStatus = "planned" | "approved" | "flagged";
export type Quarter = "q1" | "q2" | "q3" | "q4";

export const QUARTERS: readonly Quarter[] = ["q1", "q2", "q3", "q4"];

/** A budget workbook: everyone sees the list of workbooks; its lines live in `sheet:<id>`. */
@model({ name: "Workbook" })
export class Workbook extends Model {
  @field() accessor title = "";
  @field() accessor currency = "USD";
  @field() accessor fiscalYear = 2026;
  @hasMany(() => BudgetRow, { foreignKey: "workbookId", orderBy: "sortKey" }) accessor rows!: ReactiveCollection<BudgetRow>;
}

/**
 * One line of the plan. Every cell is its own field, so two people editing different cells of
 * the same line both win (per-field last-writer-wins). The lines are `instant`: a sheet needs
 * every line on the device for its totals, filters and what-if previews.
 */
@model({
  name: "BudgetRow",
  syncGroups: (r: BudgetRow) => (r.workbookId ? [`sheet:${r.workbookId}`] : []),
  indexes: [{ name: "sheet_department_order", fields: ["workbookId", "department", "sortKey"] }],
})
export class BudgetRow extends Model {
  @field({ indexed: true }) accessor workbookId = "";
  @field<Department>({ indexed: true, default: () => "Engineering" }) accessor department: Department = "Engineering";
  @field({ fullText: true }) accessor item = "";
  @field<Category>({ default: () => "Other" }) accessor category: Category = "Other";
  @field({ default: () => 0 }) accessor q1 = 0;
  @field({ default: () => 0 }) accessor q2 = 0;
  @field({ default: () => 0 }) accessor q3 = 0;
  @field({ default: () => 0 }) accessor q4 = 0;
  @field() accessor owner = "";
  @field<RowStatus>({ indexed: true, default: () => "planned" }) accessor status: RowStatus = "planned";
  @field() accessor notes = "";
  /** Sheet order: a fractional index (`fractionalKeyBetween`), so inserting a line writes only that line. */
  @field({ indexed: true }) accessor sortKey = "";
}

/** Comments on a line, loaded per line when its drawer opens. */
@model({
  name: "RowComment",
  loadStrategy: "partial",
  syncGroups: (c: RowComment) => (c.workbookId ? [`sheet:${c.workbookId}`] : []),
})
export class RowComment extends Model {
  @field({ indexed: true }) accessor workbookId = "";
  @field({ indexed: true }) accessor rowId = "";
  @field() accessor authorId = "";
  @field() accessor body = "";
  @field({ indexed: true, default: () => Date.now() }) accessor createdAt = Date.now();
}

type Current = Parameters<CommandDefinition<unknown>["apply"]>[0]["current"];

function num(current: Current, name: string): number {
  const f = current?.fields[name];
  return f?.kind === "scalar" ? Number(f.value ?? 0) : 0;
}

/**
 * Add `delta` to one quarter. It runs on the current value wherever it runs (the tab, the host,
 * the sequencer), so two people adding +5,000 and −2,000 at once end at +3,000.
 */
export const adjustQuarter = defineCommand<{ quarter: Quarter; delta: number }>({
  name: "adjustQuarter",
  model: "BudgetRow",
  apply: ({ model: modelName, id, current, payload }) => [
    { op: "patch", model: modelName, id, fields: { [payload.quarter]: Math.round(num(current, payload.quarter) + payload.delta) } },
  ],
});

/** Scale quarters (all by default) by a percentage, rounded to whole units: +10% twice is +21%. */
export const scaleRow = defineCommand<{ percent: number; quarters?: Quarter[] }>({
  name: "scaleRow",
  model: "BudgetRow",
  apply: ({ model: modelName, id, current, payload }) => {
    const fields: Record<string, number> = {};
    for (const q of payload.quarters ?? QUARTERS) fields[q] = Math.round(num(current, q) * (1 + payload.percent / 100));
    return [{ op: "patch", model: modelName, id, fields }];
  },
});

/**
 * Move a line to `status`. With `from`, only a line still in one of those statuses moves: an
 * "approve everything planned" that lands after someone flagged a line leaves the flag.
 */
export const setRowStatus = defineCommand<{ status: RowStatus; from?: RowStatus[] }>({
  name: "setRowStatus",
  model: "BudgetRow",
  apply: ({ model: modelName, id, current, payload }) => {
    const f = current?.fields.status;
    const prev = f?.kind === "scalar" ? String(f.value ?? "planned") : "planned";
    if (payload.from && !payload.from.includes(prev as RowStatus)) return [];
    return [{ op: "patch", model: modelName, id, fields: { status: payload.status } }];
  },
});

export const SPREADSHEET_MODELS = [Workbook, BudgetRow, RowComment];
export const SPREADSHEET_COMMANDS = [adjustQuarter, scaleRow, setRowStatus];
