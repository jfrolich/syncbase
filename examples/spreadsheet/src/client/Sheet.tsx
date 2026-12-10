import * as stylex from "@stylexjs/stylex";
import { Avatar, Dot } from "@syncbase/ui";
import { color, font, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import { useSyncbase } from "@syncbase/react";
import type { SyncedStore } from "@syncbase/client";
import { MessageSquare, Pencil, Plus } from "lucide-react";
import { type KeyboardEvent, type ReactNode, useEffect, useLayoutEffect, useRef } from "react";
import { flushSync } from "react-dom";
import { BudgetRow, type Category, type Department, QUARTERS, type Quarter, type RowStatus, adjustQuarter, scaleRow, setRowStatus } from "../shared/models.ts";
import { CATEGORIES, DEPARTMENTS, type LineValues, PEOPLE, STATUSES, lineTotal, personOf } from "../shared/plan.ts";
import { amount, parseAmount } from "./format.ts";

/* ────────────────────────────── Columns ──────────────────────────── */

export type ColKey = "item" | "department" | "category" | "owner" | Quarter | "total" | "status";
type EnumKey = "department" | "category" | "owner" | "status";

interface Col {
  key: ColKey;
  label: string;
  kind: "text" | "enum" | "number" | "computed";
}

export const COLS: readonly Col[] = [
  { key: "item", label: "Line item", kind: "text" },
  { key: "department", label: "Department", kind: "enum" },
  { key: "category", label: "Category", kind: "enum" },
  { key: "owner", label: "Owner", kind: "enum" },
  ...QUARTERS.map((q): Col => ({ key: q, label: q.toUpperCase(), kind: "number" })),
  { key: "total", label: "FY total", kind: "computed" },
  { key: "status", label: "Status", kind: "enum" },
];

const OPTIONS: Record<EnumKey, readonly string[]> = {
  department: DEPARTMENTS.map((d) => d.key),
  category: CATEGORIES,
  owner: PEOPLE.map((p) => p.handle),
  status: STATUSES,
};

/** Row number, the columns above, comments. Its minimum width is `SHEET_MIN_WIDTH`. */
const TEMPLATE = "40px minmax(186px, 1fr) 132px 86px 100px repeat(4, 96px) 110px 100px 44px";
const SHEET_MIN_WIDTH = 40 + 186 + 132 + 86 + 100 + 4 * 96 + 110 + 100 + 44;
const ROW_H = 38;

const colOf = (key: ColKey) => COLS.find((c) => c.key === key)!;
const isQuarter = (key: ColKey): key is Quarter => (QUARTERS as readonly string[]).includes(key);

/** A line's cell values: the live row's or a what-if draft's. */
export type Line = LineValues & { department: Department; owner: string };

const valueOf = (line: Line, col: ColKey): string | number => (col === "total" ? lineTotal(line) : line[col]);

/* ─────────────────────────────── Types ───────────────────────────── */

export interface CellRef {
  row: string;
  col: ColKey;
}

export interface Editing extends CellRef {
  /** Distinguishes one edit from the next, so it is committed once. */
  id: number;
  draft: string;
  /** The highlighted option of an enum cell. */
  index: number;
  /** Started by typing (the key replaced the value) rather than by Enter (the value is selected). */
  typed?: boolean;
}

export interface PeerCursor extends CellRef {
  clientId: string;
  handle: string;
  editing: boolean;
}

/* ──────────────────────────── Cell values ────────────────────────── */

const STATUS_META: Record<RowStatus, { label: string; tone: "muted" | "success" | "danger" }> = {
  planned: { label: "Planned", tone: "muted" },
  approved: { label: "Approved", tone: "success" },
  flagged: { label: "Flagged", tone: "danger" },
};

export function StatusPill({ status }: { status: RowStatus }) {
  const meta = STATUS_META[status] ?? STATUS_META.planned;
  return (
    <span {...stylex.props(s.pill, pillTones[meta.tone])}>
      <span {...stylex.props(s.pillDot)} />
      {meta.label}
    </span>
  );
}

export function deptColor(d: string): string {
  return DEPARTMENTS.find((x) => x.key === d)?.color ?? "#8a8f98";
}

function renderValue(col: ColKey, value: string | number): ReactNode {
  if (typeof value === "number") return amount(value);
  if (col === "department") {
    return (
      <span {...stylex.props(s.inline)}>
        <Dot tint={deptColor(value)} size={7} />
        <span {...stylex.props(s.ellipsis)}>{value}</span>
      </span>
    );
  }
  if (col === "category") return <span {...stylex.props(s.tag)}>{value}</span>;
  if (col === "owner") {
    const p = personOf(value);
    return (
      <span {...stylex.props(s.inline)}>
        <Avatar name={p.name} tint={p.color} size={18} />
        <span {...stylex.props(s.ellipsis)}>{p.name.split(" ")[0]}</span>
      </span>
    );
  }
  if (col === "status") return <StatusPill status={value as RowStatus} />;
  return <span {...stylex.props(s.ellipsis)}>{value || <span {...stylex.props(s.placeholder)}>Untitled line</span>}</span>;
}

/** A cell's value as plain text: the struck-through "before" of a what-if change. */
function plainValue(col: ColKey, value: string | number): string {
  if (typeof value === "number") return amount(value);
  if (col === "status") return STATUS_META[value as RowStatus]?.label ?? value;
  if (col === "owner") return personOf(value).name.split(" ")[0]!;
  return value;
}

function optionLabel(col: EnumKey, v: string): ReactNode {
  if (col === "owner") {
    const p = personOf(v);
    return (
      <>
        <Avatar name={p.name} tint={p.color} size={16} />
        {p.name}
      </>
    );
  }
  if (col === "department") {
    return (
      <>
        <Dot tint={deptColor(v)} size={7} />
        {v}
      </>
    );
  }
  if (col === "status") return <StatusPill status={v as RowStatus} />;
  return v;
}

/* ───────────────────────────── Commits ───────────────────────────── */

/**
 * Write an edit. A plain value is a field write (per-field last-writer-wins: someone else's edit
 * of another cell of the line is untouched). `+5k` and `10%` in a quarter are commands that run
 * on the current value, so they compose with concurrent edits; so is a status change.
 */
async function applyEdit(store: SyncedStore, e: Editing): Promise<void> {
  const row = store.get(BudgetRow, e.row);
  if (!row) return;
  const col = colOf(e.col);
  if (col.kind === "text") {
    const next = e.draft.trim();
    if (next !== row.item) {
      row.item = next;
      await row.save();
    }
    return;
  }
  if (isQuarter(e.col)) {
    const parsed = parseAmount(e.draft);
    if (!parsed) return;
    if (parsed.kind === "delta") return store.runCommand(adjustQuarter, row, { quarter: e.col, delta: parsed.delta });
    if (parsed.kind === "percent") return store.runCommand(scaleRow, row, { percent: parsed.percent, quarters: [e.col] });
    if (parsed.value !== row[e.col]) {
      row[e.col] = parsed.value;
      await row.save();
    }
    return;
  }
  const key = e.col as EnumKey;
  const value = OPTIONS[key][e.index];
  if (value === undefined || value === row[key]) return;
  if (key === "status") return store.runCommand(setRowStatus, row, { status: value as RowStatus });
  if (key === "department") row.department = value as Department;
  else if (key === "category") row.category = value as Category;
  else row.owner = value;
  await row.save();
}

/* ─────────────────────────────── Sheet ───────────────────────────── */

export interface SheetProps {
  rows: readonly BudgetRow[];
  /** The what-if overlay's version of each line, while one is previewed. */
  draft: ReadonlyMap<string, Line> | null;
  peers: readonly PeerCursor[];
  active: CellRef | null;
  onActive: (cell: CellRef | null) => void;
  editing: Editing | null;
  onEditing: (e: Editing | null) => void;
  commentCounts: ReadonlyMap<string, number>;
  commentsRowId: string | null;
  onOpenComments: (rowId: string) => void;
  onAddLine: () => void;
}

let editSeq = 0;
export const nextEditId = () => ++editSeq;

export function Sheet(p: SheetProps) {
  const { rows, draft, active, editing } = p;
  const store = useSyncbase();
  const gridRef = useRef<HTMLDivElement>(null);
  const finished = useRef(0);

  const lines: Line[] = rows.map((r) => ({
    id: r.id,
    item: r.item,
    department: r.department,
    category: r.category,
    owner: r.owner,
    status: r.status,
    q1: r.q1,
    q2: r.q2,
    q3: r.q3,
    q4: r.q4,
  }));

  const peersAt = new Map<string, PeerCursor[]>();
  const peersOnRow = new Map<string, PeerCursor[]>();
  for (const peer of p.peers) {
    const k = `${peer.row}:${peer.col}`;
    peersAt.set(k, [...(peersAt.get(k) ?? []), peer]);
    peersOnRow.set(peer.row, [...(peersOnRow.get(peer.row) ?? []), peer]);
  }

  // Keep the active cell in view (the sticky header and first columns are scroll padding).
  useEffect(() => {
    if (!active) return;
    gridRef.current?.querySelector(`[data-cell="${active.row}:${active.col}"]`)?.scrollIntoView({ block: "nearest", inline: "nearest" });
  }, [active?.row, active?.col]);

  const focusGrid = () => gridRef.current?.focus({ preventScroll: true });

  const move = (from: CellRef, dRow: number, dCol: number, wrap = false) => {
    let r = rows.findIndex((x) => x.id === from.row);
    let c = COLS.findIndex((x) => x.key === from.col) + dCol;
    if (wrap && c >= COLS.length) {
      c = 0;
      r += 1;
    } else if (wrap && c < 0) {
      c = COLS.length - 1;
      r -= 1;
    }
    r = Math.max(0, Math.min(rows.length - 1, r + dRow));
    c = Math.max(0, Math.min(COLS.length - 1, c));
    if (rows[r]) p.onActive({ row: rows[r]!.id, col: COLS[c]!.key });
  };

  const startEdit = (cell: CellRef, typed?: string) => {
    const col = colOf(cell.col);
    const line = lines.find((l) => l.id === cell.row);
    if (!line || col.kind === "computed") return;
    const current = valueOf(line, cell.col);
    const index = col.kind === "enum" ? Math.max(0, OPTIONS[cell.col as EnumKey].indexOf(String(current))) : 0;
    // Synchronously, so the input has focus before the next key of a fast typist arrives.
    flushSync(() => {
      p.onActive(cell);
      p.onEditing({ ...cell, id: ++editSeq, draft: typed ?? String(current), index, typed: typed !== undefined });
    });
  };

  /** End the edit once (Enter, Tab, Escape, a click elsewhere), then move the selection. */
  const finish = (commit: boolean, then?: [dRow: number, dCol: number]) => {
    const e = editing;
    if (!e || finished.current === e.id) return;
    finished.current = e.id;
    if (commit) void applyEdit(store, e);
    p.onEditing(null);
    if (then) {
      move(e, then[0], then[1], then[1] !== 0);
      focusGrid();
    }
  };

  const onKeyDown = (ev: KeyboardEvent<HTMLDivElement>) => {
    if (editing) {
      // Text and number cells edit in an input, which handles its own keys; one that reached the
      // grid before the input took focus still belongs to the edit.
      if (colOf(editing.col).kind !== "enum") {
        if (ev.key.length === 1 && !ev.metaKey && !ev.ctrlKey) {
          ev.preventDefault();
          p.onEditing({ ...editing, draft: editing.draft + ev.key });
        } else if (ev.key === "Enter" || ev.key === "Tab" || ev.key === "Escape") {
          ev.preventDefault();
          finish(ev.key !== "Escape", ev.key === "Tab" ? [0, ev.shiftKey ? -1 : 1] : ev.key === "Enter" ? [1, 0] : [0, 0]);
        }
        return;
      }
      const count = OPTIONS[editing.col as EnumKey].length;
      if (ev.key === "ArrowDown" || ev.key === "ArrowUp") {
        ev.preventDefault();
        const index = (editing.index + (ev.key === "ArrowDown" ? 1 : count - 1)) % count;
        p.onEditing({ ...editing, index });
      } else if (ev.key === "Enter" || ev.key === " ") {
        ev.preventDefault();
        finish(true, [0, 0]);
      } else if (ev.key === "Tab") {
        ev.preventDefault();
        finish(true, [0, ev.shiftKey ? -1 : 1]);
      } else if (ev.key === "Escape") {
        ev.preventDefault();
        finish(false, [0, 0]);
      }
      return;
    }
    if (!active) {
      if (rows[0] && ["ArrowDown", "ArrowRight", "Enter", "Tab"].includes(ev.key)) {
        ev.preventDefault();
        p.onActive({ row: rows[0].id, col: "item" });
      }
      return;
    }
    const col = colOf(active.col);
    const nav: Record<string, [number, number]> = { ArrowUp: [-1, 0], ArrowDown: [1, 0], ArrowLeft: [0, -1], ArrowRight: [0, 1] };
    if (nav[ev.key]) {
      ev.preventDefault();
      const [dr, dc] = nav[ev.key]!;
      if (ev.metaKey || ev.ctrlKey) move(active, dr * rows.length, dc * COLS.length);
      else move(active, dr, dc);
    } else if (ev.key === "Tab") {
      ev.preventDefault();
      move(active, 0, ev.shiftKey ? -1 : 1, true);
    } else if (ev.key === "Home" || ev.key === "End") {
      ev.preventDefault();
      move(active, 0, ev.key === "Home" ? -COLS.length : COLS.length);
    } else if (ev.key === "Enter" && ev.shiftKey) {
      ev.preventDefault();
      p.onOpenComments(active.row);
    } else if (ev.key === "Enter" || ev.key === "F2" || (ev.key === " " && col.kind === "enum")) {
      ev.preventDefault();
      if (col.kind === "computed") move(active, 1, 0);
      else startEdit(active);
    } else if (ev.key === "Escape") {
      p.onActive(null);
    } else if ((ev.key === "]" || ev.key === "[") && isQuarter(active.col)) {
      // A ±1,000 nudge is a command: two people nudging at once both count.
      ev.preventDefault();
      const row = store.get(BudgetRow, active.row);
      if (row) void store.runCommand(adjustQuarter, row, { quarter: active.col, delta: ev.key === "]" ? 1_000 : -1_000 });
    } else if ((ev.key === "Backspace" || ev.key === "Delete") && isQuarter(active.col)) {
      ev.preventDefault();
      void applyEdit(store, { ...active, id: ++editSeq, draft: "0", index: 0 });
    } else if (ev.key.length === 1 && !ev.metaKey && !ev.ctrlKey && !ev.altKey && (col.kind === "text" || col.kind === "number")) {
      ev.preventDefault();
      startEdit(active, ev.key);
    }
  };

  const visibleTotals = (pick: (id: string) => Line | undefined) => {
    const t = { q1: 0, q2: 0, q3: 0, q4: 0, total: 0 };
    for (const l of lines) {
      const v = pick(l.id) ?? l;
      for (const q of QUARTERS) t[q] += v[q];
      t.total += lineTotal(v);
    }
    return t;
  };
  const liveTotals = visibleTotals(() => undefined);
  const draftTotals = draft ? visibleTotals((id) => draft.get(id)) : null;

  return (
    <div
      ref={gridRef}
      role="grid"
      aria-label="Budget lines"
      aria-rowcount={rows.length + 1}
      tabIndex={0}
      onKeyDown={onKeyDown}
      {...stylex.props(s.scroller)}
    >
      <div {...stylex.props(s.sheet)}>
        <div role="row" {...stylex.props(s.row, s.headerRow)}>
          <div role="columnheader" {...stylex.props(s.cell, s.headCell, s.stickyNum, s.stickyHead)} />
          {COLS.map((c) => (
            <div
              key={c.key}
              role="columnheader"
              {...stylex.props(s.cell, s.headCell, c.key === "item" && s.stickyItem, c.key === "item" && s.stickyHead, (c.kind === "number" || c.kind === "computed") && s.right)}
            >
              {c.label}
            </div>
          ))}
          <div role="columnheader" aria-label="Comments" {...stylex.props(s.cell, s.headCell, s.lastCell)} />
        </div>

        {lines.map((line, i) => {
          const draftLine = draft?.get(line.id);
          const rowPeers = peersOnRow.get(line.id);
          const isActiveRow = active?.row === line.id;
          const comments = p.commentCounts.get(line.id) ?? 0;
          return (
            <div key={line.id} role="row" aria-rowindex={i + 2} {...stylex.props(s.row, s.bodyRow, isActiveRow && s.activeRow)}>
              <div role="rowheader" {...stylex.props(s.cell, s.numCell, s.stickyNum, isActiveRow && s.numActive)}>
                {rowPeers ? <Dot tint={personOf(rowPeers[0]!.handle).color} size={7} /> : i + 1}
              </div>
              {COLS.map((c) => {
                const key = `${line.id}:${c.key}`;
                const value = valueOf(line, c.key);
                const proposed = draftLine ? valueOf(draftLine, c.key) : undefined;
                const changed = proposed !== undefined && proposed !== value;
                const isActive = active?.row === line.id && active.col === c.key;
                const isEditing = editing?.row === line.id && editing.col === c.key;
                const peers = peersAt.get(key);
                const peer = peers?.[0];
                const numeric = c.kind === "number" || c.kind === "computed";
                return (
                  <div
                    key={c.key}
                    role="gridcell"
                    data-cell={key}
                    aria-selected={isActive}
                    onMouseDown={(ev) => {
                      if (isEditing) return;
                      ev.preventDefault();
                      p.onActive({ row: line.id, col: c.key });
                      focusGrid();
                    }}
                    onDoubleClick={() => startEdit({ row: line.id, col: c.key })}
                    {...stylex.props(
                      s.cell,
                      s.bodyCell,
                      c.key === "item" && s.stickyItem,
                      numeric && s.right,
                      numeric && s.numeric,
                      c.kind === "computed" && s.computed,
                      changed && s.changed,
                      peer && !isActive && dyn.peerRing(personOf(peer.handle).color),
                      isActive && s.activeCell,
                      isEditing && s.editingCell,
                    )}
                  >
                    {isEditing && c.kind !== "enum" ? (
                      <CellInput
                        editing={editing}
                        numeric={c.kind === "number"}
                        onDraft={(draftText) => p.onEditing({ ...editing, draft: draftText })}
                        onFinish={finish}
                      />
                    ) : changed ? (
                      <span {...stylex.props(s.diff, numeric && s.diffRight)}>
                        <span {...stylex.props(s.diffOld)}>{plainValue(c.key, value)}</span>
                        <span {...stylex.props(s.diffNew)}>{renderValue(c.key, proposed)}</span>
                      </span>
                    ) : (
                      renderValue(c.key, value)
                    )}
                    {isEditing && c.kind === "enum" && (
                      <div role="listbox" {...stylex.props(s.options, c.key === "status" && s.optionsEnd)}>
                        {OPTIONS[c.key as EnumKey].map((opt, k) => (
                          <div
                            key={opt}
                            role="option"
                            aria-selected={k === editing.index}
                            onMouseDown={(ev) => {
                              ev.preventDefault();
                              ev.stopPropagation();
                              p.onEditing({ ...editing, index: k });
                              void applyEdit(store, { ...editing, index: k });
                              finished.current = editing.id;
                              p.onEditing(null);
                              focusGrid();
                            }}
                            {...stylex.props(s.option, k === editing.index && s.optionActive)}
                          >
                            {optionLabel(c.key as EnumKey, opt)}
                          </div>
                        ))}
                      </div>
                    )}
                    {isEditing && c.kind === "number" && (
                      <div {...stylex.props(s.hint)}>
                        <b>48k</b> sets · <b>+5k</b> adds · <b>−10%</b> scales
                      </div>
                    )}
                    {peer && (
                      <span {...stylex.props(s.peerBadge, dyn.bg(personOf(peer.handle).color))}>
                        {peer.editing && <Pencil size={9} strokeWidth={2.5} />}
                        {personOf(peer.handle).name.split(" ")[0]}
                        {peers!.length > 1 && ` +${peers!.length - 1}`}
                      </span>
                    )}
                  </div>
                );
              })}
              <div {...stylex.props(s.cell, s.bodyCell, s.lastCell)}>
                <button
                  type="button"
                  aria-label={`Comments on ${line.item || "line"}`}
                  onClick={() => p.onOpenComments(line.id)}
                  {...stylex.props(s.commentBtn, (comments > 0 || p.commentsRowId === line.id) && s.commentBtnOn)}
                >
                  <MessageSquare size={13} strokeWidth={1.75} />
                  {comments > 0 && comments}
                </button>
              </div>
            </div>
          );
        })}

        <div {...stylex.props(s.addRow)}>
          <button type="button" onClick={p.onAddLine} {...stylex.props(s.addBtn)}>
            <Plus size={13} strokeWidth={2} />
            Add line
          </button>
        </div>
        {/* Room to scroll the last lines out from under the floating proposal bar. */}
        <div {...stylex.props(s.flexFill, draft && s.proposalRoom)} />

        <div role="row" {...stylex.props(s.row, s.footerRow)}>
          <div {...stylex.props(s.cell, s.footCell, s.stickyNum, s.stickyFoot)} />
          {COLS.map((c) => {
            const live = c.key === "total" || isQuarter(c.key) ? liveTotals[c.key as Quarter | "total"] : null;
            const proposed = live !== null && draftTotals ? draftTotals[c.key as Quarter | "total"] : null;
            return (
              <div
                key={c.key}
                {...stylex.props(s.cell, s.footCell, c.key === "item" && s.stickyItem, c.key === "item" && s.stickyFoot, live !== null && s.right, live !== null && s.numeric)}
              >
                {c.key === "item" ? (
                  <span {...stylex.props(s.footLabel)}>
                    Total <span {...stylex.props(s.footMuted)}>· {lines.length} lines</span>
                  </span>
                ) : live === null ? null : proposed !== null && proposed !== live ? (
                  <span {...stylex.props(s.diff, s.diffRight)}>
                    <span {...stylex.props(s.diffOld)}>{amount(live)}</span>
                    <span {...stylex.props(s.diffNew)}>{amount(proposed)}</span>
                  </span>
                ) : (
                  amount(live)
                )}
              </div>
            );
          })}
          <div {...stylex.props(s.cell, s.footCell, s.lastCell)} />
        </div>
      </div>
    </div>
  );
}

function CellInput({
  editing,
  numeric,
  onDraft,
  onFinish,
}: {
  editing: Editing;
  numeric: boolean;
  onDraft: (draft: string) => void;
  onFinish: (commit: boolean, then?: [number, number]) => void;
}) {
  const ref = useRef<HTMLInputElement>(null);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    el.focus();
    // Enter edits the value (select it); typing replaced it (caret at the end).
    if (!editing.typed) el.select();
    else el.setSelectionRange(el.value.length, el.value.length);
  }, [editing.id]);
  return (
    <input
      ref={ref}
      aria-label="Cell value"
      value={editing.draft}
      inputMode={numeric ? "decimal" : "text"}
      onChange={(e) => onDraft(e.target.value)}
      onBlur={() => onFinish(true)}
      onMouseDown={(e) => e.stopPropagation()}
      onKeyDown={(e) => {
        e.stopPropagation();
        if (e.key === "Enter") {
          e.preventDefault();
          onFinish(true, [e.shiftKey ? -1 : 1, 0]);
        } else if (e.key === "Tab") {
          e.preventDefault();
          onFinish(true, [0, e.shiftKey ? -1 : 1]);
        } else if (e.key === "Escape") {
          e.preventDefault();
          onFinish(false, [0, 0]);
        }
      }}
      {...stylex.props(s.input, numeric && s.right, numeric && s.numeric)}
    />
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const fill = (c: string) => `linear-gradient(${c}, ${c})`;

const dyn = stylex.create({
  bg: (c: string) => ({ backgroundColor: c }),
  peerRing: (c: string) => ({ boxShadow: `inset 0 0 0 2px ${c}`, zIndex: 1 }),
});

const pillTones = stylex.create({
  muted: { color: color.textMuted, backgroundColor: color.hover },
  success: { color: color.success, backgroundColor: color.successSoft },
  danger: { color: color.danger, backgroundColor: color.dangerSoft },
});

const s = stylex.create({
  scroller: {
    position: "relative",
    flexGrow: 1,
    minHeight: 0,
    overflow: "auto",
    outline: "none",
    scrollPaddingTop: ROW_H,
    scrollPaddingBottom: ROW_H,
    scrollPaddingLeft: 240,
    overscrollBehavior: "contain",
  },
  sheet: {
    display: "flex",
    flexDirection: "column",
    minWidth: SHEET_MIN_WIDTH,
    minHeight: "100%",
  },
  flexFill: { flexGrow: 1 },
  proposalRoom: { minHeight: 72 },
  row: {
    display: "grid",
    gridTemplateColumns: TEMPLATE,
    backgroundColor: color.panel,
  },
  headerRow: {
    position: "sticky",
    top: 0,
    zIndex: 3,
    backgroundColor: color.sunken,
  },
  bodyRow: {
    backgroundImage: { default: "none", ":hover": fill(color.hover) },
  },
  activeRow: {
    backgroundImage: { default: fill(color.selected), ":hover": fill(color.selected) },
  },
  footerRow: {
    position: "sticky",
    bottom: 0,
    zIndex: 3,
    backgroundColor: color.sunken,
  },
  cell: {
    position: "relative",
    display: "flex",
    alignItems: "center",
    minWidth: 0,
    height: ROW_H,
    paddingInline: 10,
    borderRightWidth: 1,
    borderRightStyle: "solid",
    borderRightColor: color.border,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
    whiteSpace: "nowrap",
  },
  lastCell: { borderRightWidth: 0, justifyContent: "center", paddingInline: 0 },
  headCell: {
    height: 34,
    color: color.textMuted,
    fontSize: text.xs,
    fontWeight: 500,
    letterSpacing: "0.01em",
    userSelect: "none",
    borderBottomColor: color.borderStrong,
  },
  bodyCell: {
    color: color.text,
    fontSize: text.md,
    cursor: "cell",
  },
  footCell: {
    height: 40,
    borderBottomWidth: 0,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.borderStrong,
    color: color.text,
    fontWeight: 600,
  },
  footLabel: { fontWeight: 600 },
  footMuted: { color: color.textMuted, fontWeight: 400 },
  numCell: {
    justifyContent: "center",
    paddingInline: 0,
    color: color.textFaint,
    fontSize: text.xs,
    fontVariantNumeric: "tabular-nums",
    userSelect: "none",
  },
  numActive: { color: color.accentFg, fontWeight: 600 },
  // The row number and line item stay put while the quarters scroll sideways.
  stickyNum: {
    position: "sticky",
    left: 0,
    zIndex: 2,
    backgroundColor: "inherit",
    backgroundImage: "inherit",
  },
  stickyItem: {
    position: "sticky",
    left: 40,
    zIndex: 2,
    backgroundColor: "inherit",
    backgroundImage: "inherit",
    boxShadow: `1px 0 0 ${color.border}`,
  },
  stickyHead: { zIndex: 4 },
  stickyFoot: { zIndex: 4 },
  right: { justifyContent: "flex-end", textAlign: "right" },
  numeric: {
    fontVariantNumeric: "tabular-nums",
    fontFeatureSettings: '"tnum"',
    letterSpacing: "-0.005em",
  },
  computed: { fontWeight: 600, backgroundImage: fill(color.hover) },
  changed: { backgroundImage: fill(color.accentSoft) },
  activeCell: {
    zIndex: 2,
    boxShadow: `inset 0 0 0 2px ${color.accent}`,
  },
  editingCell: {
    zIndex: 5,
    backgroundColor: color.raised,
    backgroundImage: "none",
    boxShadow: `inset 0 0 0 2px ${color.accent}, 0 4px 16px -4px rgba(0,0,0,0.18)`,
  },
  inline: { display: "inline-flex", alignItems: "center", gap: 7, minWidth: 0 },
  ellipsis: { overflow: "hidden", textOverflow: "ellipsis", minWidth: 0 },
  placeholder: { color: color.textFaint },
  tag: {
    display: "inline-flex",
    alignItems: "center",
    height: 20,
    paddingInline: 7,
    borderRadius: radius.sm,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.textSecondary,
    fontSize: text.xs,
    fontWeight: 500,
  },
  pill: {
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    height: 20,
    paddingInline: 8,
    borderRadius: radius.full,
    fontSize: text.xs,
    fontWeight: 500,
  },
  pillDot: { width: 6, height: 6, borderRadius: radius.full, backgroundColor: "currentColor" },
  diff: {
    display: "flex",
    flexDirection: "column",
    alignItems: "flex-start",
    gap: 1,
    minWidth: 0,
    lineHeight: 1.1,
  },
  diffRight: { alignItems: "flex-end" },
  diffOld: {
    color: color.textFaint,
    fontSize: text.xxs,
    textDecorationLine: "line-through",
    whiteSpace: "nowrap",
  },
  diffNew: { color: color.accentFg, fontWeight: 600, whiteSpace: "nowrap", minWidth: 0, display: "inline-flex" },
  input: {
    appearance: "none",
    width: "100%",
    height: "100%",
    padding: 0,
    borderWidth: 0,
    borderStyle: "none",
    backgroundColor: "transparent",
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.md,
    outline: "none",
  },
  options: {
    position: "absolute",
    top: "calc(100% + 4px)",
    left: 0,
    zIndex: 30,
    minWidth: "max(100%, 168px)",
    padding: 4,
    borderRadius: radius.lg,
    backgroundColor: color.overlay,
    boxShadow: shadow.popover,
  },
  optionsEnd: { left: "auto", right: 0 },
  option: {
    display: "flex",
    alignItems: "center",
    gap: 8,
    height: 28,
    paddingInline: 8,
    borderRadius: radius.sm,
    color: color.textSecondary,
    cursor: "pointer",
    backgroundColor: { default: "transparent", ":hover": color.hover },
  },
  optionActive: { backgroundColor: { default: color.active, ":hover": color.active }, color: color.text },
  hint: {
    position: "absolute",
    top: "calc(100% + 4px)",
    right: 0,
    zIndex: 30,
    paddingBlock: 5,
    paddingInline: 8,
    borderRadius: radius.md,
    backgroundColor: color.overlay,
    boxShadow: shadow.popover,
    color: color.textMuted,
    fontSize: text.xs,
    fontWeight: 400,
    whiteSpace: "nowrap",
  },
  peerBadge: {
    position: "absolute",
    top: -8,
    right: -1,
    zIndex: 6,
    display: "inline-flex",
    alignItems: "center",
    gap: 3,
    height: 15,
    paddingInline: 5,
    borderRadius: radius.xs,
    color: "#fff",
    fontSize: 10,
    fontWeight: 600,
    lineHeight: 1,
    pointerEvents: "none",
    boxShadow: "0 1px 2px rgba(0,0,0,0.2)",
  },
  commentBtn: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 3,
    height: 22,
    paddingInline: 5,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.sm,
    backgroundColor: { default: "transparent", ":hover": color.active },
    color: { default: color.textFaint, ":hover": color.text },
    fontSize: text.xs,
    fontVariantNumeric: "tabular-nums",
    cursor: "pointer",
  },
  commentBtnOn: { color: color.textSecondary },
  addRow: {
    position: "sticky",
    left: 0,
    display: "flex",
    alignItems: "center",
    height: ROW_H,
    paddingLeft: 44,
  },
  addBtn: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    height: 26,
    paddingInline: 8,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: { default: color.textMuted, ":hover": color.text },
    fontSize: text.sm,
    fontWeight: 500,
    cursor: "pointer",
  },
});
