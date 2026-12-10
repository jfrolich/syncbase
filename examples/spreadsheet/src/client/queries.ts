import type { SyncedStore } from "@syncbase/client";
import { BudgetRow, type Department, QUARTERS, type Quarter, type RowStatus } from "../shared/models.ts";
import { WORKBOOK_ID } from "../shared/plan.ts";

export interface SheetFilter {
  department: Department | null;
  status: RowStatus | null;
  search: string;
}

/**
 * The lines the grid shows, in sheet order: department and status are equality reads of indexed
 * fields, and the search box is a full-text query on the line item (the word being typed matches
 * as a prefix, so `data` finds "Datadog"). `overlay` reads the same lines in a named what-if draft.
 */
export function linesQuery(store: SyncedStore, filter: SheetFilter, overlay: string | null = null) {
  const q = store.query(BudgetRow).where("workbookId", WORKBOOK_ID);
  if (filter.department) q.where("department", filter.department);
  if (filter.status) q.where("status", filter.status);
  const search = filter.search.trimStart();
  if (search.trim()) q.whereExpr({ type: "text", field: "item", query: search, prefix: true });
  return q.orderBy("sortOrder").inOverlay(overlay);
}

export type QuarterTotals = Record<Quarter, number> & { total: number; lines: number };

export interface PlanTotals extends QuarterTotals {
  byDepartment: Partial<Record<Department, QuarterTotals>>;
}

const zero = (): QuarterTotals => ({ q1: 0, q2: 0, q3: 0, q4: 0, total: 0, lines: 0 });

/**
 * The plan's totals, per quarter and per department, from one grouped aggregate in the engine:
 * of the live sheet, or of a named what-if overlay (the KPI strip shows the difference).
 */
export function planTotals(store: SyncedStore, overlay: string | null = null): PlanTotals {
  const res = store
    .query(BudgetRow)
    .where("workbookId", WORKBOOK_ID)
    .inOverlay(overlay)
    .aggregate(
      {
        groups: [{ name: "department", field: "department", form: "value" }],
        measures: [{ name: "lines", kind: "countAll" }, ...QUARTERS.map((q) => ({ name: q, kind: "sum" as const, field: q }))],
      },
      { suspend: false },
    );
  const out: PlanTotals = { ...zero(), byDepartment: {} };
  for (const g of res.groups) {
    const d = zero();
    for (const q of QUARTERS) {
      d[q] = Number(g.columns[q] ?? 0);
      d.total += d[q];
      out[q] += d[q];
    }
    d.lines = Number(g.columns.lines ?? 0);
    out.total += d.total;
    out.lines += d.lines;
    out.byDepartment[g.columns.department as Department] = d;
  }
  return out;
}
