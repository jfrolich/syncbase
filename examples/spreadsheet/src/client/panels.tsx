import * as stylex from "@stylexjs/stylex";
import { Avatar, Button, Dot, Kbd, Spinner, TextArea, Tooltip } from "@syncbase/ui";
import { color, font, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import { useQuery, useSyncbase } from "@syncbase/react";
import { Check, MessageSquare, Sparkles, Trash2, X } from "lucide-react";
import { useEffect, useState } from "react";
import { BudgetRow, QUARTERS, RowComment } from "../shared/models.ts";
import { DEPARTMENTS, SCENARIOS, type ScenarioId, WORKBOOK_ID, lineTotal, personOf } from "../shared/plan.ts";
import { compact, money, signedMoney, timeAgo } from "./format.ts";
import type { PlanTotals } from "./queries.ts";
import { StatusPill, deptColor } from "./Sheet.tsx";

const MOBILE = "@media (max-width: 760px)";

const SHORT: Partial<Record<string, string>> = { Engineering: "Eng", Infrastructure: "Infra", Marketing: "Mktg", Operations: "Ops" };

/* ───────────────────────────── KPI strip ─────────────────────────── */

/** `+$42,500`: more spend reads warm, a saving green. */
export function DeltaBadge({ delta, size = "sm" }: { delta: number; size?: "sm" | "md" }) {
  if (delta === 0) return null;
  return <span {...stylex.props(s.delta, size === "md" && s.deltaMd, delta > 0 ? s.deltaUp : s.deltaDown)}>{signedMoney(delta)}</span>;
}

export function KpiStrip({
  live,
  draft,
  fiscalYear,
  counts,
}: {
  live: PlanTotals;
  /** The what-if overlay's totals, while one is previewed. */
  draft: PlanTotals | null;
  fiscalYear: number;
  counts: { approved: number; flagged: number };
}) {
  const shown = draft ?? live;
  const peak = Math.max(...QUARTERS.map((q) => shown[q]), 1);
  return (
    <section aria-label="Plan summary" {...stylex.props(s.kpis)}>
      <div {...stylex.props(s.kpi, s.kpiMain)}>
        <div {...stylex.props(s.kpiLabel, s.kpiLabelRow)}>FY{fiscalYear} total</div>
        <div {...stylex.props(s.kpiValueRow)}>
          <Tooltip content={money(shown.total)}>
            <span {...stylex.props(s.kpiValue, s.kpiValueLg)}>{compact(shown.total)}</span>
          </Tooltip>
          {draft && <DeltaBadge delta={draft.total - live.total} size="md" />}
        </div>
        <div {...stylex.props(s.kpiSub)}>
          {live.lines} lines · <span {...stylex.props(s.subOk)}>{counts.approved} approved</span> ·{" "}
          <span {...stylex.props(counts.flagged > 0 && s.subBad)}>{counts.flagged} flagged</span>
        </div>
      </div>
      {QUARTERS.map((q) => (
        <div key={q} {...stylex.props(s.kpi)}>
          <div {...stylex.props(s.kpiLabel, s.kpiLabelRow)}>
            {q.toUpperCase()}
            {draft && <DeltaBadge delta={draft[q] - live[q]} />}
          </div>
          <div {...stylex.props(s.kpiValueRow)}>
            <Tooltip content={money(shown[q])}>
              <span {...stylex.props(s.kpiValue)}>{compact(shown[q])}</span>
            </Tooltip>
          </div>
          <div {...stylex.props(s.meter)}>
            <span {...stylex.props(s.meterFill, dyn.width(`${(shown[q] / peak) * 100}%`), draft && draft[q] !== live[q] && s.meterDraft)} />
          </div>
        </div>
      ))}
      <div {...stylex.props(s.kpi, s.kpiDepts)}>
        <div {...stylex.props(s.kpiLabel, s.kpiLabelRow)}>By department</div>
        <div {...stylex.props(s.stack)}>
          {DEPARTMENTS.map((d) => {
            const v = shown.byDepartment[d.key]?.total ?? 0;
            return v > 0 ? <span key={d.key} title={`${d.key} ${money(v)}`} {...stylex.props(s.stackSeg, dyn.seg(d.color, v))} /> : null;
          })}
        </div>
        <div {...stylex.props(s.legend)}>
          {DEPARTMENTS.map((d) => {
            const v = shown.byDepartment[d.key]?.total ?? 0;
            const delta = draft ? v - (live.byDepartment[d.key]?.total ?? 0) : 0;
            return (
              <span key={d.key} {...stylex.props(s.legendItem)}>
                <Dot tint={d.color} size={6} />
                <span {...stylex.props(s.legendName)}>{SHORT[d.key] ?? d.key}</span>
                <span {...stylex.props(s.legendValue, delta !== 0 && (delta > 0 ? s.legendUp : s.legendDown))}>{compact(v)}</span>
              </span>
            );
          })}
        </div>
      </div>
    </section>
  );
}

/* ──────────────────────────── Analyst bar ────────────────────────── */

export function AnalystBar({
  active,
  busy,
  onRun,
}: {
  active: ScenarioId | null;
  busy: boolean;
  onRun: (id: ScenarioId) => void;
}) {
  return (
    <div {...stylex.props(s.analyst)}>
      <Tooltip content="Scenarios are staged in a named overlay: nothing is sent until you commit">
        <span {...stylex.props(s.analystLabel)}>
          <Sparkles size={14} strokeWidth={1.75} />
          AI Analyst
        </span>
      </Tooltip>
      <div {...stylex.props(s.scenarios)}>
        {SCENARIOS.map((sc) => {
          const on = active === sc.id;
          return (
            <Tooltip key={sc.id} content={sc.description}>
              <button type="button" aria-pressed={on} onClick={() => onRun(sc.id)} {...stylex.props(s.scenario, on && s.scenarioOn)}>
                {on && busy ? <Spinner size={11} /> : on ? <Check size={12} strokeWidth={2.25} /> : null}
                {sc.label}
              </button>
            </Tooltip>
          );
        })}
      </div>
    </div>
  );
}

/** The floating "previewing" bar of a what-if overlay: Commit to Sheet promotes it, Discard drops it. */
export function ProposalBar({
  label,
  cells,
  lines,
  delta,
  onCommit,
  onDiscard,
}: {
  label: string;
  cells: number;
  lines: number;
  delta: number;
  onCommit: () => void;
  onDiscard: () => void;
}) {
  return (
    <div role="status" {...stylex.props(s.proposal)}>
      <span {...stylex.props(s.proposalIcon)}>
        <Sparkles size={14} strokeWidth={2} />
      </span>
      <div {...stylex.props(s.proposalText)}>
        <div {...stylex.props(s.proposalTitle)}>Previewing · {label}</div>
        <div {...stylex.props(s.proposalSub)}>
          {cells === 0 ? "No changes" : `${cells} ${cells === 1 ? "cell" : "cells"} on ${lines} ${lines === 1 ? "line" : "lines"}`} · not sent yet
        </div>
      </div>
      <DeltaBadge delta={delta} size="md" />
      <div {...stylex.props(s.proposalActions)}>
        <Button variant="ghost" size="md" onClick={onDiscard}>
          Discard
        </Button>
        <Button variant="primary" size="md" shortcut="⌘↵" onClick={onCommit} disabled={cells === 0}>
          Commit to sheet
        </Button>
      </div>
    </div>
  );
}

/* ─────────────────────────── Comments drawer ─────────────────────── */

export function CommentsDrawer({ rowId, me, onClose }: { rowId: string; me: string; onClose: () => void }) {
  const store = useSyncbase();
  const row = useQuery((st) => st.get(BudgetRow, rowId));
  // Comments are a partial model: the drawer asks for this line's, and follows them live.
  const comments = useQuery((st) => st.query(RowComment).where("rowId", rowId).orderBy("createdAt").limit(50).all({ suspend: false }));
  const [body, setBody] = useState("");
  const [notes, setNotes] = useState(row?.notes ?? "");
  useEffect(() => setNotes(row?.notes ?? ""), [rowId, row?.notes]);

  if (!row) return null;
  const owner = personOf(row.owner);
  const send = async () => {
    const text = body.trim();
    if (!text) return;
    setBody("");
    await store.create(RowComment, { workbookId: WORKBOOK_ID, rowId, authorId: me, body: text, createdAt: Date.now() }).save();
  };
  const saveNotes = async () => {
    const live = store.get(BudgetRow, rowId);
    if (live && live.notes !== notes) {
      live.notes = notes;
      await live.save();
    }
  };

  return (
    <aside aria-label="Line details" {...stylex.props(s.drawer)}>
      <header {...stylex.props(s.drawerHead)}>
        <MessageSquare size={14} strokeWidth={1.75} {...stylex.props(s.faint)} />
        <span {...stylex.props(s.drawerTitle)}>Line details</span>
        <Button variant="ghost" size="sm" iconOnly aria-label="Close" onClick={onClose}>
          <X size={14} />
        </Button>
      </header>
      <div {...stylex.props(s.drawerBody)}>
        <div {...stylex.props(s.lineTitle)}>{row.item || "Untitled line"}</div>
        <div {...stylex.props(s.props)}>
          <span>Department</span>
          <span {...stylex.props(s.propValue)}>
            <Dot tint={deptColor(row.department)} size={7} /> {row.department}
          </span>
          <span>Owner</span>
          <span {...stylex.props(s.propValue)}>
            <Avatar name={owner.name} tint={owner.color} size={16} /> {owner.name}
          </span>
          <span>Status</span>
          <span {...stylex.props(s.propValue)}>
            <StatusPill status={row.status} />
          </span>
          <span>FY total</span>
          <span {...stylex.props(s.propValue, s.tabular)}>{money(lineTotal(row))}</span>
        </div>

        <label {...stylex.props(s.sectionLabel)} htmlFor="line-notes">
          Notes
        </label>
        <TextArea
          id="line-notes"
          appearance="field"
          rows={3}
          value={notes}
          placeholder="Assumptions, vendor quotes, links…"
          onChange={(e) => setNotes(e.target.value)}
          onBlur={() => void saveNotes()}
          xstyle={s.notes}
        />

        <div {...stylex.props(s.sectionLabel)}>
          Comments <span {...stylex.props(s.faint)}>{comments.length}</span>
        </div>
        <div {...stylex.props(s.thread)}>
          {comments.length === 0 && <div {...stylex.props(s.empty)}>No comments on this line yet.</div>}
          {comments.map((c) => {
            const author = personOf(c.authorId);
            return (
              <div key={c.id} {...stylex.props(s.comment)}>
                <Avatar name={author.name} tint={author.color} size={22} />
                <div {...stylex.props(s.commentMain)}>
                  <div {...stylex.props(s.commentHead)}>
                    <span {...stylex.props(s.commentAuthor)}>{author.name}</span>
                    <span {...stylex.props(s.faint)}>{timeAgo(c.createdAt)}</span>
                  </div>
                  <div {...stylex.props(s.commentBody)}>{c.body}</div>
                </div>
              </div>
            );
          })}
        </div>
      </div>
      <div {...stylex.props(s.composer)}>
        <TextArea
          appearance="field"
          rows={2}
          value={body}
          aria-label="Add a comment"
          placeholder="Comment on this line…"
          onChange={(e) => setBody(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
              e.preventDefault();
              void send();
            }
            if (e.key === "Escape") onClose();
          }}
          xstyle={s.notes}
        />
        <div {...stylex.props(s.composerRow)}>
          <Button
            variant="danger"
            size="sm"
            icon={<Trash2 size={12} />}
            onClick={() => {
              onClose();
              void store.get(BudgetRow, rowId)?.delete();
            }}
          >
            Delete line
          </Button>
          <span {...stylex.props(s.grow)} />
          <Kbd>⌘↵</Kbd>
          <Button variant="primary" size="sm" onClick={() => void send()} disabled={!body.trim()}>
            Comment
          </Button>
        </div>
      </div>
    </aside>
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const dyn = stylex.create({
  width: (w: string) => ({ width: w }),
  seg: (c: string, grow: number) => ({ backgroundColor: c, flexGrow: grow }),
});

const s = stylex.create({
  faint: { color: color.textFaint },
  grow: { flexGrow: 1 },
  tabular: { fontVariantNumeric: "tabular-nums" },
  kpis: {
    display: "grid",
    gridTemplateColumns: {
      default: "minmax(170px, 1.25fr) repeat(4, minmax(118px, 1fr)) minmax(250px, 1.9fr)",
      [MOBILE]: "210px repeat(4, 132px) 260px",
    },
    gap: 0,
    flexShrink: 0,
    overflowX: "auto",
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  kpi: {
    display: "flex",
    flexDirection: "column",
    gap: 6,
    minWidth: 0,
    paddingBlock: { default: 12, [MOBILE]: 10 },
    paddingInline: { default: 16, [MOBILE]: 12 },
    borderRightWidth: 1,
    borderRightStyle: "solid",
    borderRightColor: color.border,
  },
  kpiMain: {},
  kpiDepts: { borderRightWidth: 0, gap: 8 },
  kpiLabel: { color: color.textMuted, fontSize: text.xs, fontWeight: 500 },
  kpiLabelRow: { display: "flex", alignItems: "center", justifyContent: "space-between", gap: 6, height: 16 },
  kpiValueRow: { display: "flex", alignItems: "center", gap: 8, minWidth: 0, height: 26 },
  kpiValue: {
    color: color.text,
    fontSize: text.xl,
    fontWeight: 600,
    letterSpacing: "-0.02em",
    fontVariantNumeric: "tabular-nums",
    lineHeight: 1.1,
  },
  kpiValueLg: { fontSize: 22 },
  kpiSub: { color: color.textMuted, fontSize: text.xs, whiteSpace: "nowrap" },
  subOk: { color: color.success },
  subBad: { color: color.danger },
  meter: { height: 3, borderRadius: radius.full, backgroundColor: color.hover, overflow: "hidden", marginTop: 2 },
  meterFill: { display: "block", height: "100%", borderRadius: radius.full, backgroundColor: color.borderStrong, transitionProperty: "width", transitionDuration: "240ms" },
  meterDraft: { backgroundColor: color.accent },
  stack: { display: "flex", gap: 2, height: 8, borderRadius: radius.full, overflow: "hidden" },
  stackSeg: { display: "block", height: "100%", flexBasis: 0, transitionProperty: "flex-grow", transitionDuration: "240ms" },
  legend: { display: { default: "flex", [MOBILE]: "none" }, flexWrap: "wrap", columnGap: 12, rowGap: 3 },
  legendItem: { display: "inline-flex", alignItems: "center", gap: 5, fontSize: text.xs, whiteSpace: "nowrap" },
  legendName: { color: color.textMuted },
  legendValue: { color: color.textSecondary, fontVariantNumeric: "tabular-nums", fontWeight: 500 },
  legendUp: { color: color.warning },
  legendDown: { color: color.success },
  delta: {
    display: "inline-flex",
    alignItems: "center",
    height: 18,
    paddingInline: 6,
    borderRadius: radius.full,
    fontSize: text.xxs,
    fontWeight: 600,
    fontVariantNumeric: "tabular-nums",
    whiteSpace: "nowrap",
  },
  deltaMd: { height: 20, fontSize: text.xs },
  deltaUp: { color: color.warning, backgroundColor: color.warningSoft },
  deltaDown: { color: color.success, backgroundColor: color.successSoft },
  analyst: {
    display: "flex",
    alignItems: "center",
    gap: 12,
    flexShrink: 0,
    minHeight: 44,
    paddingInline: { default: 16, [MOBILE]: 12 },
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
    overflowX: "auto",
  },
  analystLabel: {
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    flexShrink: 0,
    color: color.accentFg,
    fontSize: text.sm,
    fontWeight: 600,
  },
  scenarios: { display: "flex", alignItems: "center", gap: 6 },
  scenario: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    height: 26,
    paddingInline: 10,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.full,
    backgroundColor: { default: color.raised, ":hover": color.hover },
    boxShadow: { default: `inset 0 0 0 1px ${color.borderStrong}`, ":focus-visible": shadow.focus },
    color: { default: color.textSecondary, ":hover": color.text },
    fontFamily: font.sans,
    fontSize: text.sm,
    fontWeight: 500,
    whiteSpace: "nowrap",
    cursor: "pointer",
    outline: "none",
    transitionProperty: "background-color, color, box-shadow",
    transitionDuration: "120ms",
  },
  scenarioOn: {
    backgroundColor: { default: color.accentSoft, ":hover": color.accentSoft },
    boxShadow: { default: `inset 0 0 0 1px ${color.borderFocus}`, ":focus-visible": shadow.focus },
    color: { default: color.accentFg, ":hover": color.accentFg },
  },
  proposal: {
    position: "absolute",
    left: "50%",
    bottom: 56,
    zIndex: 20,
    transform: "translateX(-50%)",
    display: "flex",
    alignItems: "center",
    gap: 12,
    width: "max-content",
    maxWidth: "calc(100% - 24px)",
    paddingBlock: 8,
    paddingLeft: 10,
    paddingRight: 8,
    borderRadius: radius.xl,
    backgroundColor: color.overlay,
    boxShadow: shadow.dialog,
    flexWrap: { default: "nowrap", [MOBILE]: "wrap" },
  },
  proposalIcon: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 28,
    height: 28,
    flexShrink: 0,
    borderRadius: radius.lg,
    backgroundColor: color.accent,
    color: "#fff",
  },
  proposalText: { display: "flex", flexDirection: "column", gap: 2, minWidth: 0 },
  proposalTitle: { color: color.text, fontSize: text.md, fontWeight: 600, whiteSpace: "nowrap" },
  proposalSub: { color: color.textMuted, fontSize: text.xs, whiteSpace: "nowrap" },
  proposalActions: { display: "flex", alignItems: "center", gap: 6, marginLeft: 4 },
  drawer: {
    display: "flex",
    flexDirection: "column",
    width: { default: 340, [MOBILE]: "100%" },
    flexShrink: 0,
    minHeight: 0,
    borderLeftWidth: 1,
    borderLeftStyle: "solid",
    borderLeftColor: color.border,
    backgroundColor: color.panel,
    position: { default: "relative", [MOBILE]: "absolute" },
    inset: { default: null, [MOBILE]: 0 },
    zIndex: { default: null, [MOBILE]: 25 },
  },
  drawerHead: {
    display: "flex",
    alignItems: "center",
    gap: 8,
    height: 44,
    paddingLeft: 16,
    paddingRight: 10,
    flexShrink: 0,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  drawerTitle: { flexGrow: 1, color: color.textSecondary, fontSize: text.sm, fontWeight: 500 },
  drawerBody: { display: "flex", flexDirection: "column", gap: 10, flexGrow: 1, minHeight: 0, overflowY: "auto", padding: 16 },
  lineTitle: { color: color.text, fontSize: text.lg, fontWeight: 600, letterSpacing: "-0.01em", lineHeight: 1.35 },
  props: {
    display: "grid",
    gridTemplateColumns: "88px 1fr",
    rowGap: 8,
    alignItems: "center",
    color: color.textMuted,
    fontSize: text.sm,
    paddingBottom: 6,
  },
  propValue: { display: "inline-flex", alignItems: "center", gap: 7, color: color.text, fontSize: text.sm },
  sectionLabel: { display: "flex", gap: 6, marginTop: 6, color: color.textMuted, fontSize: text.xs, fontWeight: 600 },
  notes: { height: "auto", paddingBlock: 8, fontSize: text.sm, lineHeight: 1.5 },
  thread: { display: "flex", flexDirection: "column", gap: 14 },
  empty: { color: color.textFaint, fontSize: text.sm },
  comment: { display: "flex", gap: 10 },
  commentMain: { display: "flex", flexDirection: "column", gap: 3, minWidth: 0 },
  commentHead: { display: "flex", alignItems: "baseline", gap: 8, fontSize: text.xs },
  commentAuthor: { color: color.text, fontWeight: 600, fontSize: text.sm },
  commentBody: { color: color.textSecondary, fontSize: text.sm, lineHeight: 1.5 },
  composer: {
    display: "flex",
    flexDirection: "column",
    gap: 8,
    padding: 12,
    flexShrink: 0,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
  },
  composerRow: { display: "flex", alignItems: "center", gap: 8 },
});
