import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { type PendingMutation, type RustWasmModule, SyncedStore, createInProcessHost, resolveSchema, stableId } from "@syncbase/client";
import { MemoryR2Bucket, type SqlStorageLike, WorkspaceSequencer, createWasmSegmentCodec } from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { linesQuery, planTotals } from "../src/client/queries.ts";
import { BudgetRow, SPREADSHEET_COMMANDS, SPREADSHEET_MODELS, Workbook } from "../src/shared/models.ts";
import { SCENARIOS, SHEET_GROUP, WORKBOOK_ID } from "../src/shared/plan.ts";
import { SPREADSHEET_SEED_GROUPS, spreadsheetSeedMutations } from "../server/seed.ts";
import lockfile from "../syncbase.lock.json";

const wasm = await loadSyncbaseWasm();

/** The seed's lines as plain values, read from the seed itself (the expected numbers below derive from them). */
const SEED_LINES = spreadsheetSeedMutations()
  .map((m) => m.op)
  .filter((op) => op.op === "put" && op.model === "BudgetRow")
  .map((op) => ({ id: (op as { id: string }).id, ...(op as { fields: Record<string, any> }).fields }) as { id: string; q4: number; [field: string]: any });

function sqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    transactionSync: fn => db.transaction(fn).immediate(),
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
  };
}

/** The app's tab and engine host without a server, holding the seeded plan. */
async function seededStore() {
  const host = createInProcessHost({
    models: SPREADSHEET_MODELS,
    lockfile,
    commands: SPREADSHEET_COMMANDS,
    wasm: wasm as unknown as RustWasmModule,
    opfsOptions: { getOpfsRoot: async () => null },
  });
  const store = new SyncedStore({ userId: "u", models: SPREADSHEET_MODELS, lockfile, host, syncGroups: SPREADSHEET_SEED_GROUPS });
  await store.create(Workbook, { title: "FY2026 Operating Plan" }, { id: WORKBOOK_ID }).save();
  for (const { id, ...fields } of SEED_LINES) await store.create(BudgetRow, fields, { id, syncGroups: [SHEET_GROUP] }).save();
  const settle = async () => {
    for (let i = 0; i < 3; i++) {
      await host.settled();
      await store.settled();
    }
  };
  const read = async <T>(fn: () => T): Promise<T> => {
    fn();
    await settle();
    return fn();
  };
  return { store, settle, read };
}

describe("examples/spreadsheet", () => {
  test("the sequencer merges concurrent cell edits per field and composes deltas, percentages and guarded status changes", async () => {
    const schema = resolveSchema({ models: SPREADSHEET_MODELS, lockfile }).schema;
    const sequencer = new WorkspaceSequencer({
      workspaceId: "sheet-test",
      schema,
      sql: sqlite(),
      r2: new MemoryR2Bucket(),
      segmentCodec: createWasmSegmentCodec(wasm, { blockSize: 1024 }),
      commands: SPREADSHEET_COMMANDS,
    });
    await sequencer.commitBatch({ userId: "system", syncGroups: SPREADSHEET_SEED_GROUPS, mutations: spreadsheetSeedMutations() });

    // Alice and Bob both start from the seeded "Managed Postgres & Redis" line (q1 24,000, q2 25,500,
    // q4 29,000, owner marcus) and write at the same time, each naming only the cells they touched.
    let seq = 0;
    const m = (op: PendingMutation["op"]): PendingMutation => ({ localSeq: ++seq, clientEventId: `t-${seq}`, op });
    const cmd = (name: string, id: string, payload: unknown) => m({ op: "command", name, model: "BudgetRow", id, payload });
    await sequencer.commitMultiUserBatch([
      {
        userId: "alice",
        syncGroups: SPREADSHEET_SEED_GROUPS,
        mutations: [
          m({ op: "patch", model: "BudgetRow", id: stableId("r08"), fields: { q2: 31_000 } }),
          cmd("adjustQuarter", stableId("r08"), { quarter: "q1", delta: 5_000 }),
          cmd("scaleRow", stableId("r08"), { percent: 10, quarters: ["q4"] }),
          // Elena flags the CDN line...
          m({ op: "patch", model: "BudgetRow", id: stableId("r10"), fields: { status: "flagged" } }),
        ],
      },
      {
        userId: "bob",
        syncGroups: SPREADSHEET_SEED_GROUPS,
        mutations: [
          m({ op: "patch", model: "BudgetRow", id: stableId("r08"), fields: { owner: "priya" } }),
          cmd("adjustQuarter", stableId("r08"), { quarter: "q1", delta: -2_000 }),
          cmd("scaleRow", stableId("r08"), { percent: 10, quarters: ["q4"] }),
          // ...while Bob's "approve everything planned" for it lands after: the flag stays.
          cmd("setRowStatus", stableId("r10"), { status: "approved", from: ["planned"] }),
          cmd("setRowStatus", stableId("r13"), { status: "approved", from: ["planned"] }),
        ],
      },
    ]);

    const rows = new Map(sequencer.readHotRows(SPREADSHEET_SEED_GROUPS, "BudgetRow").map(({ key, row }) => [key.id, row]));
    const value = (id: string, f: string) => {
      const field = rows.get(id)?.fields[f];
      return field?.kind === "scalar" ? field.value : undefined;
    };
    expect(value(stableId("r08"), "q2")).toBe(31_000); // Alice's cell
    expect(value(stableId("r08"), "owner")).toBe("priya"); // Bob's cell on the same line
    expect(value(stableId("r08"), "q1")).toBe(27_000); // 24,000 + 5,000 − 2,000
    expect(value(stableId("r08"), "q4")).toBe(35_090); // 29,000 × 1.1 × 1.1
    expect(value(stableId("r08"), "q3")).toBe(27_000); // untouched
    expect(value(stableId("r10"), "status")).toBe("flagged");
    expect(value(stableId("r13"), "status")).toBe("approved");
  });

  test("a what-if scenario stages into a named overlay: the overlay's aggregate shows the delta, the sheet stays, commit applies it", async () => {
    const { store, settle, read } = await seededStore();
    const filter = { department: null, status: null, search: "" };
    const live = await read(() => planTotals(store));
    const seedQ4 = SEED_LINES.reduce((s, l) => s + l.q4, 0);
    expect(live.q4).toBe(seedQ4);
    expect(live.lines).toBe(14);

    store.createOverlay("whatif", { fromOptimistic: true });
    const growth = SCENARIOS.find((s) => s.id === "q4-growth")!;
    for (const op of growth.ops(await read(() => linesQuery(store, filter).all()))) await store.applyLocalToOverlay("whatif", op);
    await settle();

    const expectedQ4 = SEED_LINES.reduce((s, l) => s + Math.round(l.q4 * 1.1), 0);
    const draft = await read(() => planTotals(store, "whatif"));
    expect(draft.q4).toBe(expectedQ4);
    expect(draft.q1).toBe(live.q1);
    expect(draft.byDepartment.Marketing!.q4).toBe(Math.round(180_000 * 1.1) + Math.round(38_000 * 1.1));
    // The sheet itself has not moved, and the overlay's rows carry the proposed values.
    expect((await read(() => planTotals(store))).q4).toBe(seedQ4);
    expect(store.get(BudgetRow, stableId("r11"))!.q4).toBe(180_000);
    const draftRow = (await read(() => linesQuery(store, filter, "whatif").all())).find((r) => r.id === stableId("r11"))!;
    expect(draftRow.q4).toBe(198_000);

    expect(store.discardOverlay("whatif")).toBe(true);
    expect(store.listOverlays()).toEqual([]);

    // Trim Cloud 15%, then commit it to the sheet.
    store.createOverlay("trim", { fromOptimistic: true });
    const trim = SCENARIOS.find((s) => s.id === "trim-cloud")!;
    const ops = trim.ops(await read(() => linesQuery(store, filter).all()));
    expect(ops.map((op) => (op as { id: string }).id)).toEqual([stableId("r07"), stableId("r08"), stableId("r10")]);
    for (const op of ops) await store.applyLocalToOverlay("trim", op);
    await store.promoteOverlay("trim");
    await settle();
    expect(store.get(BudgetRow, stableId("r07"))!.q3).toBe(Math.round(106_000 * 0.85));
    expect(store.get(BudgetRow, stableId("r01"))!.q3).toBe(505_000);
  });

  test("auto-categorize files uncategorized lines and approves only planned ones", async () => {
    const { store, settle, read } = await seededStore();
    const filter = { department: null, status: null, search: "" };
    store.createOverlay("cat", { fromOptimistic: true });
    const scenario = SCENARIOS.find((s) => s.id === "categorize")!;
    for (const op of scenario.ops(await read(() => linesQuery(store, filter).all()))) await store.applyLocalToOverlay("cat", op);
    await settle();
    const draft = new Map((await read(() => linesQuery(store, filter, "cat").all())).map((r) => [r.id, { category: r.category, status: r.status }]));
    expect(draft.get(stableId("r02"))).toEqual({ category: "People", status: "approved" });
    expect(draft.get(stableId("r05"))).toEqual({ category: "Tools", status: "approved" });
    expect(draft.get(stableId("r09"))).toEqual({ category: "Cloud", status: "flagged" });
    expect(draft.get(stableId("r12"))).toEqual({ category: "Travel", status: "approved" });
    expect(draft.get(stableId("r06"))).toEqual({ category: "Other", status: "approved" });
    expect(draft.get(stableId("r11"))).toEqual({ category: "Other", status: "flagged" });
  });

  test("the grid's department filter and as-you-type line search", async () => {
    const { store, read } = await seededStore();
    const ids = (f: Partial<Parameters<typeof linesQuery>[1]>) =>
      read(() => linesQuery(store, { department: null, status: null, search: "", ...f }).all().map((r) => r.id));
    expect(await ids({ department: "Infrastructure" })).toEqual([stableId("r07"), stableId("r08"), stableId("r09"), stableId("r10")]);
    expect(await ids({ search: "data" })).toEqual([stableId("r09")]);
    expect(await ids({ search: "conf" })).toEqual([stableId("r12")]);
    expect(await ids({ status: "flagged" })).toEqual([stableId("r09"), stableId("r11")]);
    expect(await ids({ department: "Design", search: "figma" })).toEqual([stableId("r05")]);
  });
});
