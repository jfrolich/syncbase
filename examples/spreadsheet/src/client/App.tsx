import * as stylex from "@stylexjs/stylex";
import {
  AppShell,
  Avatar,
  BootScreen,
  Button,
  Chip,
  Dot,
  Kbd,
  Menu,
  MenuContent,
  MenuGroup,
  MenuItem,
  MenuLabel,
  MenuSeparator,
  MenuTrigger,
  NavItem,
  PanelHeader,
  SidebarBody,
  SidebarFooter,
  SidebarHeader,
  SidebarSection,
  SidebarToggle,
  SyncbaseMark,
  TextInput,
  Tooltip,
} from "@syncbase/ui";
import { color, radius, text } from "@syncbase/ui/tokens.stylex";
import { createBrowserSyncbase, fractionalKeyBetween } from "@syncbase/client";
import { SyncbaseProvider, useAwareness, useQuery, useSyncbase } from "@syncbase/react";
import { Check, ChevronRight, CircleAlert, CircleCheck, CircleDashed, ExternalLink, Layers, Search, Sheet as SheetIcon, Wifi, WifiOff } from "lucide-react";
import { Suspense, useDeferredValue, useEffect, useMemo, useRef, useState } from "react";
import { BudgetRow, type Department, RowComment, type RowStatus, SPREADSHEET_MODELS, Workbook } from "../shared/models.ts";
import { DEPARTMENTS, PEOPLE, SCENARIOS, type ScenarioId, WORKBOOK_ID, personOf } from "../shared/plan.ts";
import lockfile from "../../syncbase.lock.json";
import { compact } from "./format.ts";
import { AnalystBar, CommentsDrawer, KpiStrip, ProposalBar } from "./panels.tsx";
import { type SheetFilter, linesQuery, planTotals } from "./queries.ts";
import { ROOM_SUFFIX, SERVER_URL, currentUser, filterFromUrl, userUrl, writeFilterToUrl } from "./routes.ts";
import { COLS, type CellRef, type Editing, type Line, type PeerCursor, Sheet, nextEditId } from "./Sheet.tsx";

const MOBILE = "@media (max-width: 760px)";
const ALL_LINES: SheetFilter = { department: null, status: null, search: "" };
const CHANNEL = `sheet:${WORKBOOK_ID}`;
const enc = new TextEncoder();
const dec = new TextDecoder();

/* ─────────────────────────────── App ─────────────────────────────── */

export function App() {
  const [me] = useState(currentUser);
  const [ready, setReady] = useState(false);
  const [{ store, dispose }] = useState(() =>
    createBrowserSyncbase({
      models: SPREADSHEET_MODELS,
      lockfile,
      // The engine host (with the commands) runs in this worker, shared by the app's tabs.
      worker: (kind, name) =>
        kind === "shared"
          ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
          : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
      baseUrl: SERVER_URL,
      userId: me,
      syncGroups: [`sheet:${WORKBOOK_ID}`],
      dbName: `spreadsheet-${me}${ROOM_SUFFIX}`,
    }),
  );

  useEffect(() => {
    (window as unknown as { __syncbase?: unknown }).__syncbase = store;
    let cancelled = false;
    // A replica saved by an earlier visit renders at once; the server catch-up runs behind it.
    void store.restoreLocal().then((restored) => {
      if (restored && !cancelled) setReady(true);
    });
    void store.connect().then(() => {
      if (!cancelled) setReady(true);
    });
    return () => {
      cancelled = true;
      dispose();
    };
  }, [store, dispose]);

  if (!ready) return <BootScreen label="Opening FY2026 Operating Plan" />;
  return (
    <SyncbaseProvider store={store}>
      <Suspense fallback={<BootScreen label="Opening FY2026 Operating Plan" />}>
        <Planner me={me} />
      </Suspense>
    </SyncbaseProvider>
  );
}

/* ───────────────────────────── Planner ───────────────────────────── */

interface ActiveScenario {
  id: ScenarioId;
  label: string;
  overlay: string;
}

function toLine(r: BudgetRow): Line {
  return { id: r.id, item: r.item, department: r.department, category: r.category, owner: r.owner, status: r.status, q1: r.q1, q2: r.q2, q3: r.q3, q4: r.q4 };
}

function Planner({ me }: { me: string }) {
  const store = useSyncbase();
  const [filter, setFilter] = useState<SheetFilter>(() => ({ ...filterFromUrl(), search: "" }));
  const deferredFilter = useDeferredValue(filter);
  const [active, setActive] = useState<CellRef | null>(null);
  const [editing, setEditing] = useState<Editing | null>(null);
  const [commentsRowId, setCommentsRowId] = useState<string | null>(null);
  const [scenario, setScenario] = useState<ActiveScenario | null>(null);
  const [staging, setStaging] = useState(false);
  const overlaySeq = useRef(0);
  const searchRef = useRef<HTMLInputElement>(null);

  useEffect(() => writeFilterToUrl(filter), [filter.department, filter.status]);

  const workbook = useQuery((s) => s.get(Workbook, WORKBOOK_ID));
  const allLines = useQuery((s) => linesQuery(s, ALL_LINES).all());
  const rows = useQuery((s) => linesQuery(s, deferredFilter).all());
  const live = useQuery((s) => planTotals(s));
  // The what-if overlay: its totals (one aggregate in the overlay) and its version of each line.
  const draftTotals = useQuery((s) => (scenario ? planTotals(s, scenario.overlay) : null));
  const draftLines = useQuery((s) => (scenario ? linesQuery(s, ALL_LINES, scenario.overlay).all({ suspend: false }).map(toLine) : null));
  const commentCounts = useQuery((s) => {
    const res = s
      .query(RowComment)
      .where("workbookId", WORKBOOK_ID)
      .aggregate({ groups: [{ name: "row", field: "rowId", form: "value" }], measures: [{ name: "n", kind: "countAll" }] }, { suspend: false });
    return new Map(res.groups.map((g) => [String(g.columns.row), Number(g.columns.n)]));
  });

  const draft = useMemo(() => (draftLines ? new Map(draftLines.map((l) => [l.id, l])) : null), [draftLines]);
  // An overlay whose aggregate has not answered yet has no lines: show the live numbers meanwhile.
  const shownDraftTotals = draftTotals && draftTotals.lines > 0 ? draftTotals : null;
  const diff = useMemo(() => {
    let cells = 0;
    let lines = 0;
    if (!draft) return { cells, lines };
    for (const l of allLines) {
      const d = draft.get(l.id);
      if (!d) continue;
      const n = COLS.filter((c) => c.key !== "total" && d[c.key as keyof Line] !== l[c.key as keyof BudgetRow]).length;
      cells += n;
      if (n > 0) lines++;
    }
    return { cells, lines };
  }, [draft, allLines]);

  /* Presence: everyone in the sheet publishes who they are and the cell they are on. */
  const { peers, setAwareness } = useAwareness(CHANNEL);
  useEffect(() => {
    setAwareness(enc.encode(JSON.stringify({ u: me, r: active?.row ?? null, c: active?.col ?? null, e: editing !== null })));
  }, [me, active?.row, active?.col, editing !== null, setAwareness]);
  const others = useMemo(() => {
    const out: Array<{ clientId: string; handle: string; cursor: PeerCursor | null }> = [];
    for (const frame of peers) {
      if (frame.clientId === store.clientId) continue;
      try {
        const p = JSON.parse(dec.decode(frame.payload)) as { u: string; r: string | null; c: PeerCursor["col"] | null; e: boolean };
        out.push({ clientId: frame.clientId, handle: p.u, cursor: p.r && p.c ? { clientId: frame.clientId, handle: p.u, row: p.r, col: p.c, editing: p.e } : null });
      } catch {}
    }
    return out;
  }, [peers, store]);
  const cursors = others.flatMap((o) => (o.cursor ? [o.cursor] : []));

  /* What-if scenarios: staged into a fresh named overlay, previewed, then committed or discarded. */
  const runScenario = async (id: ScenarioId) => {
    if (scenario) store.discardOverlay(scenario.overlay);
    if (scenario?.id === id) {
      setScenario(null);
      return;
    }
    const sc = SCENARIOS.find((x) => x.id === id)!;
    const overlay = `whatif:${id}:${++overlaySeq.current}`;
    store.createOverlay(overlay, { fromOptimistic: true });
    setScenario({ id, label: sc.label, overlay });
    setStaging(true);
    try {
      for (const op of sc.ops(allLines)) await store.applyLocalToOverlay(overlay, op);
    } finally {
      setStaging(false);
    }
  };
  const commitScenario = async () => {
    if (!scenario) return;
    setScenario(null);
    await store.promoteOverlay(scenario.overlay);
  };
  const discardScenario = () => {
    if (!scenario) return;
    store.discardOverlay(scenario.overlay);
    setScenario(null);
  };

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const typing = e.target instanceof HTMLElement && /^(INPUT|TEXTAREA)$/.test(e.target.tagName);
      if (e.key === "/" && !typing) {
        e.preventDefault();
        searchRef.current?.focus();
      } else if (e.key === "Enter" && (e.metaKey || e.ctrlKey) && scenario && !typing) {
        e.preventDefault();
        void commitScenario();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  });

  const addLine = async () => {
    const row = store.create(BudgetRow, {
      workbookId: WORKBOOK_ID,
      department: filter.department ?? "Operations",
      item: "",
      category: "Other",
      owner: me,
      sortKey: fractionalKeyBetween(allLines.at(-1)?.sortKey || null, null),
    });
    await row.save();
    setFilter((f) => ({ ...f, status: null, search: "" }));
    setActive({ row: row.id, col: "item" });
    setEditing({ row: row.id, col: "item", id: nextEditId(), draft: "", index: 0 });
  };

  const counts = { approved: 0, flagged: 0, planned: 0 } as Record<RowStatus, number>;
  for (const l of allLines) counts[l.status]++;
  const pickDept = (department: Department | null) => setFilter((f) => ({ ...f, department, status: null }));
  const pickStatus = (status: RowStatus | null) => setFilter((f) => ({ ...f, status, department: null }));

  const sidebar = (
    <>
      <SidebarHeader>
        <SyncbaseMark />
        <span {...stylex.props(s.brand)}>Budget Planner</span>
      </SidebarHeader>
      <SidebarBody>
        <SidebarSection title="Workbook">
          <NavItem icon={<SheetIcon size={15} strokeWidth={1.75} />} label="All lines" active={!filter.department && !filter.status} onClick={() => pickDept(null)} trailing={compact(live.total)} />
        </SidebarSection>
        <SidebarSection title="Departments">
          {DEPARTMENTS.map((d) => (
            <NavItem
              key={d.key}
              icon={<Dot tint={d.color} size={8} />}
              label={d.key}
              active={filter.department === d.key}
              onClick={() => pickDept(filter.department === d.key ? null : d.key)}
              trailing={compact(live.byDepartment[d.key]?.total ?? 0)}
            />
          ))}
        </SidebarSection>
        <SidebarSection title="Status">
          <NavItem icon={<CircleDashed size={15} strokeWidth={1.75} />} label="Planned" active={filter.status === "planned"} onClick={() => pickStatus(filter.status === "planned" ? null : "planned")} trailing={counts.planned} />
          <NavItem icon={<CircleCheck size={15} strokeWidth={1.75} {...stylex.props(s.ok)} />} label="Approved" active={filter.status === "approved"} onClick={() => pickStatus(filter.status === "approved" ? null : "approved")} trailing={counts.approved} />
          <NavItem icon={<CircleAlert size={15} strokeWidth={1.75} {...stylex.props(s.bad)} />} label="Flagged" active={filter.status === "flagged"} onClick={() => pickStatus(filter.status === "flagged" ? null : "flagged")} trailing={counts.flagged} />
        </SidebarSection>
      </SidebarBody>
      <SidebarFooter>
        <div {...stylex.props(s.tip)}>
          <div {...stylex.props(s.tipTitle)}>See it live</div>
          <div {...stylex.props(s.tipText)}>Open the sheet as a teammate: cell selections, edits and comments sync instantly.</div>
          <Button size="sm" icon={<ExternalLink size={12} />} onClick={() => window.open(userUrl(me === "elena" ? "marcus" : "elena"), "_blank")}>
            Open as {personOf(me === "elena" ? "marcus" : "elena").name.split(" ")[0]}
          </Button>
        </div>
      </SidebarFooter>
    </>
  );

  const title = filter.department ?? (filter.status ? `${filter.status[0]!.toUpperCase()}${filter.status.slice(1)} lines` : "All lines");

  return (
    <AppShell sidebar={sidebar} sidebarWidth={232}>
      <PanelHeader xstyle={s.header}>
        <SidebarToggle />
        <div {...stylex.props(s.crumbs)}>
          <span {...stylex.props(s.crumbParent)}>{workbook?.title ?? "FY2026 Operating Plan"}</span>
          <ChevronRight size={13} {...stylex.props(s.crumbSep)} />
          <span {...stylex.props(s.crumbTitle)}>{title}</span>
          <Chip mono xstyle={s.currency}>
            {workbook?.currency ?? "USD"}
          </Chip>
        </div>
        <span {...stylex.props(s.grow)} />
        <TextInput
          ref={searchRef}
          icon={<Search size={13} />}
          appearance="field"
          placeholder="Search lines"
          aria-label="Search lines"
          value={filter.search}
          onChange={(e) => setFilter((f) => ({ ...f, search: e.target.value }))}
          onKeyDown={(e) => {
            if (e.key === "Escape") {
              setFilter((f) => ({ ...f, search: "" }));
              e.currentTarget.blur();
            }
          }}
          xstyle={s.search}
        />
        <Presence others={others} />
        <OfflineToggle />
        <UserMenu me={me} />
      </PanelHeader>

      <KpiStrip live={live} draft={shownDraftTotals} fiscalYear={workbook?.fiscalYear ?? 2026} counts={counts} />
      <AnalystBar active={scenario?.id ?? null} busy={staging} onRun={(id) => void runScenario(id)} />

      <div {...stylex.props(s.body)}>
        <div {...stylex.props(s.gridArea)}>
          {rows.length === 0 && filter.search ? (
            <div {...stylex.props(s.noResults)}>
              <Search size={18} {...stylex.props(s.faint)} />
              No lines match “{filter.search}”
            </div>
          ) : (
            <Sheet
              rows={rows}
              draft={draft}
              peers={cursors}
              active={active}
              onActive={setActive}
              editing={editing}
              onEditing={setEditing}
              commentCounts={commentCounts}
              commentsRowId={commentsRowId}
              onOpenComments={(id) => setCommentsRowId((cur) => (cur === id ? null : id))}
              onAddLine={() => void addLine()}
            />
          )}
          {scenario && (
            <ProposalBar
              label={scenario.label}
              cells={diff.cells}
              lines={diff.lines}
              delta={shownDraftTotals ? shownDraftTotals.total - live.total : 0}
              onCommit={() => void commitScenario()}
              onDiscard={discardScenario}
            />
          )}
        </div>
        {commentsRowId && (
          <Suspense fallback={null}>
            <CommentsDrawer rowId={commentsRowId} me={me} onClose={() => setCommentsRowId(null)} />
          </Suspense>
        )}
      </div>

      <footer {...stylex.props(s.footer)}>
        <span {...stylex.props(s.keys)}>
          <Kbd>↑↓←→</Kbd> move <Kbd>Enter</Kbd> edit <Kbd>Tab</Kbd> next <Kbd>Esc</Kbd> cancel <Kbd>[</Kbd>
          <Kbd>]</Kbd> ±1k <Kbd>⇧Enter</Kbd> comments <Kbd>/</Kbd> search
        </span>
        <span {...stylex.props(s.grow)} />
        <span {...stylex.props(s.footNote)}>
          <Layers size={12} /> Every cell merges on its own · nudges and % edits are commands
        </span>
      </footer>
    </AppShell>
  );
}

/* ─────────────────────────── Header pieces ───────────────────────── */

function Presence({ others }: { others: Array<{ clientId: string; handle: string; cursor: PeerCursor | null }> }) {
  const byHandle = new Map<string, PeerCursor | null>();
  for (const o of others) if (!byHandle.has(o.handle) || o.cursor) byHandle.set(o.handle, o.cursor);
  if (byHandle.size === 0) return null;
  return (
    <div {...stylex.props(s.presence)}>
      {[...byHandle].map(([handle, cursor]) => {
        const p = personOf(handle);
        const where = cursor ? `${cursor.editing ? "editing" : "on"} ${COLS.find((c) => c.key === cursor.col)?.label ?? cursor.col}` : "viewing";
        return (
          <Tooltip key={handle} content={`${p.name} · ${where}`}>
            <span {...stylex.props(s.presenceAvatar, dyn.ring(p.color))}>
              <Avatar name={p.name} tint={p.color} size={22} />
            </span>
          </Tooltip>
        );
      })}
    </div>
  );
}

function OfflineToggle() {
  const store = useSyncbase();
  const { connectionState, pendingCount } = useQuery((st) => ({ connectionState: st.connectionState, pendingCount: st.pendingCount }));
  const [online, setOnline] = useState(true);
  const toggle = async () => {
    if (online) {
      store.disconnect();
      setOnline(false);
    } else {
      setOnline(true);
      await store.connect();
    }
  };
  const live = online && connectionState === "connected";
  return (
    <Tooltip content={online ? "Go offline: edits keep applying and replay on reconnect" : "Reconnect and replay queued edits"}>
      <button type="button" aria-pressed={!online} onClick={() => void toggle()} {...stylex.props(s.syncPill, !online && s.syncPillOff)}>
        {online ? <Wifi size={13} strokeWidth={2} /> : <WifiOff size={13} strokeWidth={2} />}
        <span {...stylex.props(s.syncLabel)}>{!online ? "Offline" : live ? "Live" : "Connecting"}</span>
        {pendingCount > 0 && <span {...stylex.props(s.pending)}>{pendingCount}</span>}
        <Dot tint={live ? "#4cb782" : online ? "#8a8f98" : "#f2a65a"} size={6} />
      </button>
    </Tooltip>
  );
}

function UserMenu({ me }: { me: string }) {
  const person = personOf(me);
  return (
    <Menu>
      <MenuTrigger render={<button type="button" aria-label={`Signed in as ${person.name}`} {...stylex.props(s.userBtn)} />}>
        <Avatar name={person.name} tint={person.color} size={24} />
      </MenuTrigger>
      <MenuContent align="end" width={230}>
        <MenuGroup>
          <MenuLabel>Switch user</MenuLabel>
          {PEOPLE.map((p) => (
            <MenuItem key={p.handle} icon={<Avatar name={p.name} tint={p.color} size={16} />} onClick={() => p.handle !== me && window.location.assign(userUrl(p.handle))}>
              <span {...stylex.props(s.menuUser)}>
                {p.name}
                {p.handle === me && <Check size={13} />}
              </span>
            </MenuItem>
          ))}
        </MenuGroup>
        <MenuSeparator />
        <MenuGroup>
          <MenuLabel>Open in a new tab as</MenuLabel>
          {PEOPLE.filter((p) => p.handle !== me).map((p) => (
            <MenuItem key={p.handle} icon={<ExternalLink size={13} />} onClick={() => window.open(userUrl(p.handle), "_blank")}>
              {p.name.split(" ")[0]}
            </MenuItem>
          ))}
        </MenuGroup>
      </MenuContent>
    </Menu>
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const dyn = stylex.create({
  ring: (c: string) => ({ boxShadow: `0 0 0 2px ${color.panel}, 0 0 0 3.5px ${c}` }),
});

const s = stylex.create({
  grow: { flexGrow: 1 },
  faint: { color: color.textFaint },
  ok: { color: color.success },
  bad: { color: color.danger },
  brand: { color: color.text, fontSize: text.md, fontWeight: 600, letterSpacing: "-0.01em" },
  header: { gap: 10 },
  crumbs: { display: "flex", alignItems: "center", gap: 6, minWidth: 0, fontSize: text.md },
  crumbParent: { display: { default: "inline", [MOBILE]: "none" }, color: color.textMuted, whiteSpace: "nowrap" },
  crumbSep: { display: { default: "inline", [MOBILE]: "none" }, color: color.textFaint, flexShrink: 0 },
  crumbTitle: { color: color.text, fontWeight: 600, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" },
  currency: { display: { default: "inline-flex", [MOBILE]: "none" } },
  search: { width: { default: 220, [MOBILE]: 132 }, flexShrink: 1, minWidth: 96 },
  presence: { display: { default: "flex", [MOBILE]: "none" }, alignItems: "center", gap: 6, paddingInline: 2 },
  presenceAvatar: { display: "inline-flex", borderRadius: radius.full },
  syncPill: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    height: 28,
    paddingInline: 9,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.textSecondary,
    fontSize: text.sm,
    fontWeight: 500,
    cursor: "pointer",
    flexShrink: 0,
  },
  syncPillOff: { backgroundColor: { default: color.warningSoft, ":hover": color.warningSoft }, color: color.warning, boxShadow: "none" },
  syncLabel: { display: { default: "inline", [MOBILE]: "none" } },
  pending: {
    minWidth: 16,
    height: 16,
    paddingInline: 4,
    borderRadius: radius.full,
    backgroundColor: color.warning,
    color: "#fff",
    fontSize: 10,
    fontWeight: 700,
    lineHeight: "16px",
    textAlign: "center",
    fontVariantNumeric: "tabular-nums",
  },
  userBtn: {
    appearance: "none",
    display: "inline-flex",
    padding: 2,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.full,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    cursor: "pointer",
    flexShrink: 0,
  },
  menuUser: { display: "inline-flex", alignItems: "center", justifyContent: "space-between", gap: 8, width: "100%" },
  body: { position: "relative", display: "flex", flexGrow: 1, minHeight: 0 },
  gridArea: { position: "relative", display: "flex", flexDirection: "column", flexGrow: 1, minWidth: 0, minHeight: 0 },
  noResults: { display: "flex", flexDirection: "column", alignItems: "center", justifyContent: "center", gap: 8, flexGrow: 1, color: color.textMuted },
  footer: {
    display: { default: "flex", [MOBILE]: "none" },
    alignItems: "center",
    gap: 12,
    height: 32,
    paddingInline: 14,
    flexShrink: 0,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
    color: color.textMuted,
    fontSize: text.xs,
  },
  keys: { display: "inline-flex", alignItems: "center", gap: 5, whiteSpace: "nowrap", overflow: "hidden" },
  footNote: { display: "inline-flex", alignItems: "center", gap: 5, color: color.textFaint, whiteSpace: "nowrap" },
  tip: {
    display: "flex",
    flexDirection: "column",
    alignItems: "flex-start",
    gap: 6,
    width: "100%",
    padding: 12,
    borderRadius: radius.lg,
    backgroundColor: color.panel,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
  },
  tipTitle: { color: color.text, fontSize: text.sm, fontWeight: 600 },
  tipText: { color: color.textMuted, fontSize: text.xs, lineHeight: 1.45, marginBottom: 2 },
});
