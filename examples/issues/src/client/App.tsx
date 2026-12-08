import * as stylex from "@stylexjs/stylex";
import {
  AppShell,
  Avatar,
  BootScreen,
  Button,
  Chip,
  Dot,
  EmptyState,
  Menu,
  MenuContent,
  MenuItem,
  MenuTrigger,
  NavItem,
  PanelHeader,
  ScrollArea,
  Select,
  type SelectOption,
  SidebarBody,
  SidebarFooter,
  SidebarHeader,
  SidebarSection,
  SidebarToggle,
  StatusIcon,
  SyncbaseMark,
  TextArea,
  TextInput,
  Tooltip,
  type WorkflowState,
} from "@syncbase/ui";
import { color, font, radius, text } from "@syncbase/ui/tokens.stylex";
import { createBrowserSyncbase } from "@syncbase/client";
import {
  SyncbaseDevTools,
  SyncbaseProvider,
  useAwareness,
  useCollection,
  useCrdt,
  useQuery,
  useSyncbase,
} from "@syncbase/react";
import { ArrowLeft, ChevronUp, Ellipsis, Layers, Lock, Merge, Plus, Trash2, Wifi, WifiOff } from "lucide-react";
import { Suspense, memo, useEffect, useState } from "react";
import { BrowserRouter } from "react-router";
import type * as Y from "yjs";
import lockfile from "../../syncbase.lock.json";
import { ISSUES_MODELS, Issue, type IssueStatus, Team, upvoteIssue } from "../shared/models.ts";
import { APP_BASE, useIssuesRoute } from "./routes.ts";

/** Hosted demo rooms (`/<app>/r/<room>/`) each keep their own local replica. */
const ROOM_SUFFIX = (() => {
  const room = /\/r\/([^/]+)/.exec(window.location.pathname)?.[1];
  return room ? `-${room}` : "";
})();

const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_SYNCBASE_URL ??
  (window.location.port === "5179"
    ? "http://127.0.0.1:8787"
    : `${window.location.origin}${APP_BASE}`);

const STATUS: Record<IssueStatus, { label: string; glyph: WorkflowState }> = {
  backlog: { label: "Backlog", glyph: "backlog" },
  in_progress: { label: "In Progress", glyph: "progress" },
  done: { label: "Done", glyph: "done" },
};

const NEXT_STATUS: Record<IssueStatus, IssueStatus> = {
  backlog: "in_progress",
  in_progress: "done",
  done: "backlog",
};

const STATUS_OPTIONS: SelectOption<IssueStatus>[] = (Object.keys(STATUS) as IssueStatus[]).map((k) => ({
  value: k,
  label: STATUS[k].label,
  icon: <StatusIcon state={STATUS[k].glyph} />,
}));

interface EngineStats {
  manifest: {
    generation: number;
    headSeq: number;
    segments: Array<{ id: string; level: number; byteSize: number; rowCount: number }>;
  };
  walSize: number;
  r2RangeReads: number;
  r2FullReads: number;
  r2BytesRead: number;
  sequencerRpcCount: number;
}

function getInitialUser(): { userId: string; syncGroups: string[]; firstTeam: string } {
  const userId = new URLSearchParams(window.location.search).get("user") ?? "alice";
  const syncGroups = userId === "carol" ? ["team:design"] : ["team:eng", "team:design", "team:infra"];
  const firstTeam = /\/team\/([^/]+)/.exec(window.location.pathname)?.[1] ?? (userId === "carol" ? "design" : "eng");
  return { userId, syncGroups, firstTeam };
}

/* ─────────────────────────────── App ─────────────────────────────── */

export function App() {
  const [{ userId, syncGroups, firstTeam }] = useState(getInitialUser);
  const [ready, setReady] = useState(false);

  const [{ store, dispose }] = useState(() =>
    createBrowserSyncbase({
      models: ISSUES_MODELS,
      lockfile,
      // The engine host (with the commands) runs in this worker, shared by the app's tabs.
      worker: (kind, name) =>
        kind === "shared"
          ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
          : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
      baseUrl: SERVER_URL,
      userId,
      syncGroups,
      dbName: `issues-${userId}${ROOM_SUFFIX}`,
    }),
  );

  useEffect(() => {
    let cancelled = false;
    // A replica saved by an earlier visit renders at once; the server catch-up runs behind it.
    // The first screen: the teams and the opened team's issues, loaded before it renders.
    const firstScreen = () =>
      Promise.all([store.preload(store.query(Team)), store.preload(store.query(Issue).where("teamId", firstTeam))]);
    void store.restoreLocal().then(async (restored) => {
      if (!restored) return;
      await firstScreen();
      if (!cancelled) setReady(true);
    });
    void store.connect().then(async () => {
      await firstScreen();
      if (!cancelled) setReady(true);
    });
    return () => {
      cancelled = true;
      dispose();
    };
  }, [store, dispose, firstTeam]);

  if (!ready) return <BootScreen label="Loading workspace from R2 segments" />;

  return (
    <SyncbaseProvider store={store}>
      <BrowserRouter basename={APP_BASE}>
        <Workspace userId={userId} />
      </BrowserRouter>
      <SyncbaseDevTools />
    </SyncbaseProvider>
  );
}

function Workspace({ userId }: { userId: string }) {
  const store = useSyncbase();
  const teams = useQuery((st) => st.all(Team));
  // The URL is the navigation state: `/team/eng`, `/team/eng/issue/<id>`.
  const { teamId, issueId: selectedIssueId, openTeam, openIssue } = useIssuesRoute(userId === "carol" ? "design" : "eng");
  const [online, setOnline] = useState(true);
  const [stats, setStats] = useState<EngineStats | null>(null);
  const [compacting, setCompacting] = useState(false);
  const team = teams.find((t) => t.id === teamId) ?? teams[0];

  const refreshStats = async () => {
    try {
      const res = await fetch(`${SERVER_URL}/api/stats`);
      if (res.ok) setStats((await res.json()) as EngineStats);
    } catch {
      // offline
    }
  };

  // Engine stats change only when synced data changes, so follow the sync cursor instead of polling
  // the server. The host's status carries the cursor; nothing here reads rows.
  const { headSeq, pendingCount } = useQuery((st) => ({ headSeq: st.headSeq, pendingCount: st.pendingCount }));
  useEffect(() => {
    const timer = setTimeout(() => void refreshStats(), 250);
    return () => clearTimeout(timer);
  }, [headSeq]);

  const toggleOnline = async () => {
    if (online) {
      store.disconnect();
      setOnline(false);
    } else {
      await store.connect();
      setOnline(true);
      void refreshStats();
    }
  };

  const compact = async () => {
    setCompacting(true);
    try {
      await fetch(`${SERVER_URL}/api/compact`, { method: "POST" });
      await refreshStats();
    } finally {
      setCompacting(false);
    }
  };

  const sidebar = (
    <>
      <SidebarHeader>
        <SyncbaseMark size={20} />
        <span {...stylex.props(s.brand)}>Issues</span>
        <Chip xstyle={s.brandChip}>demo</Chip>
      </SidebarHeader>
      <SidebarBody>
        <SidebarSection title="Teams">
          {teams.map((t) => {
            const allowed = store.syncGroups.includes(`team:${t.id}`);
            return (
              <NavItem
                key={t.id}
                icon={<Dot tint={t.color} size={8} />}
                label={t.name}
                active={team?.id === t.id}
                trailing={allowed ? t.key : <Lock size={12} />}
                onClick={() => void openTeam(t.id)}
              />
            );
          })}
        </SidebarSection>

        <SidebarSection title="Engine">
          <div {...stylex.props(s.metrics)}>
            <Metric label="Head sequence" value={`#${stats?.manifest.headSeq ?? headSeq}`} />
            <Metric
              label="R2 segments"
              value={stats ? `${stats.manifest.segments.length} · gen ${stats.manifest.generation}` : "–"}
            />
            <Metric label="Range reads" value={stats ? String(stats.r2RangeReads) : "–"} />
            <Metric label="Hot WAL" value={stats ? `${stats.walSize} ops` : "–"} />
            <Metric label="Pending local" value={String(pendingCount)} />
          </div>
          <Button
            size="sm"
            icon={<Merge size={13} />}
            disabled={compacting || !online}
            onClick={() => void compact()}
            xstyle={s.compact}
          >
            {compacting ? "Compacting…" : "Flush and compact"}
          </Button>
        </SidebarSection>
      </SidebarBody>
      <SidebarFooter>
        <Tooltip content={online ? "Go offline (edits stay optimistic)" : "Reconnect"} side="top">
          <button type="button" {...stylex.props(s.syncPill)} onClick={() => void toggleOnline()}>
            {online ? <Wifi size={13} /> : <WifiOff size={13} />}
            {online ? "Online" : "Offline"}
          </button>
        </Tooltip>
        <span {...stylex.props(s.grow)} />
        <Tooltip content={`Signed in as ${userId}. Try ?user=bob or ?user=carol in another tab.`} side="top">
          <span {...stylex.props(s.inlineFlex)}>
            <Avatar name={userId} size={22} />
          </span>
        </Tooltip>
      </SidebarFooter>
    </>
  );

  return (
    <AppShell sidebar={sidebar}>
      {team ? (
        <Suspense
          fallback={
            <EmptyState
              title="Hydrating team"
              description={`Loading team:${team.id} with R2 range reads…`}
            />
          }
        >
          <TeamView team={team} selectedIssueId={selectedIssueId} onSelect={(id) => void openIssue(id)} />
        </Suspense>
      ) : (
        <EmptyState title="Select a team" />
      )}
    </AppShell>
  );
}

function Metric({ label, value }: { label: string; value: string }) {
  return (
    <>
      <span>{label}</span>
      <span {...stylex.props(s.metricValue)}>{value}</span>
    </>
  );
}

/* ─────────────────────────────── Team ────────────────────────────── */

function TeamView({
  team,
  selectedIssueId,
  onSelect,
}: {
  team: Team;
  selectedIssueId: string | null;
  onSelect: (id: string | null) => void;
}) {
  const store = useSyncbase();
  const issues = useCollection(team.issues); // the first page; suspends on first open
  const [draft, setDraft] = useState("");
  const active = issues.find((i) => i.id === selectedIssueId) ?? null;

  const create = async () => {
    const title = draft.trim();
    if (!title) return;
    setDraft("");
    const issue = store.create(Issue, {
      identifier: `${team.key}-${100 + issues.length + Math.floor(Math.random() * 90)}`,
      title,
      status: "backlog",
      votes: 1,
      teamId: team.id,
    });
    await issue.save();
    onSelect(issue.id);
  };

  return (
    <>
      <PanelHeader>
        <SidebarToggle />
        <Dot tint={team.color} size={8} />
        <span {...stylex.props(s.title)}>{team.name}</span>
        <span {...stylex.props(s.count)}>{issues.count}</span>
        <span {...stylex.props(s.grow)} />
        <Chip mono xstyle={s.hideOnMobile}>
          team:{team.id}
        </Chip>
      </PanelHeader>
      <div {...stylex.props(s.split)}>
        <ScrollArea xstyle={s.list}>
          <form
            {...stylex.props(s.newRow)}
            onSubmit={(e) => {
              e.preventDefault();
              void create();
            }}
          >
            <Plus size={15} {...stylex.props(s.faint)} />
            <TextInput
              appearance="bare"
              placeholder={`New issue in ${team.name}…`}
              value={draft}
              onChange={(e) => setDraft(e.target.value)}
            />
            {draft.trim() && (
              <Button type="submit" size="sm" variant="primary">
                Create
              </Button>
            )}
          </form>
          {issues.length === 0 ? (
            <EmptyState
              icon={<Layers size={28} strokeWidth={1.25} />}
              title="No issues"
              description={`Nothing synced for team:${team.id} yet.`}
            />
          ) : (
            issues.map((issue) => (
              <IssueRow
                key={issue.id}
                issue={issue}
                selected={active?.id === issue.id}
                onSelect={() => onSelect(issue.id)}
              />
            ))
          )}
          {issues.hasMore && (
            <Button variant="ghost" size="sm" onClick={() => void issues.loadMore()}>
              Show more ({issues.length} of {issues.count})
            </Button>
          )}
        </ScrollArea>
        {active ? (
          <IssueDetail issue={active} onClose={() => onSelect(null)} />
        ) : (
          <div {...stylex.props(s.placeholder)}>
            <EmptyState
              title="Select an issue"
              description="Open the same issue in two tabs and type: the description is a Yjs document that merges edits."
            />
          </div>
        )}
      </div>
    </>
  );
}

const IssueRow = memo(function IssueRow({
  issue,
  selected,
  onSelect,
}: {
  issue: Issue;
  selected: boolean;
  onSelect: () => void;
}) {
  const store = useSyncbase();
  return (
    <div
      role="button"
      tabIndex={0}
      onClick={onSelect}
      onKeyDown={(e) => e.key === "Enter" && onSelect()}
      {...stylex.props(s.row, selected && s.rowSelected)}
    >
      <Tooltip content={`${STATUS[issue.status].label} · click to advance`}>
        <button
          type="button"
          aria-label="Advance status"
          {...stylex.props(s.statusBtn)}
          onClick={(e) => {
            e.stopPropagation();
            issue.status = NEXT_STATUS[issue.status] ?? "backlog";
            void issue.save();
          }}
        >
          <StatusIcon state={STATUS[issue.status].glyph} />
        </button>
      </Tooltip>
      <span {...stylex.props(s.identifier)}>{issue.identifier}</span>
      <span {...stylex.props(s.rowTitle)}>{issue.title}</span>
      <button
        type="button"
        aria-label="Upvote"
        {...stylex.props(s.vote)}
        onClick={(e) => {
          e.stopPropagation();
          void store.runCommand(upvoteIssue, issue, { delta: 1 });
        }}
      >
        <ChevronUp size={13} strokeWidth={2} />
        {issue.votes}
      </button>
    </div>
  );
});

/* ────────────────────────────── Detail ───────────────────────────── */

function IssueDetail({ issue, onClose }: { issue: Issue; onClose: () => void }) {
  const store = useSyncbase();
  const { doc } = useCrdt<Y.Doc>(issue, "description");
  const { peers, setAwareness } = useAwareness(`doc:${issue.id}`);
  const yText = doc.getText("content");
  const value = yText.toString();

  const updateDescription = (next: string) => {
    const cur = yText.toString();
    if (next === cur) return;
    // Minimal prefix/suffix diff so concurrent edits from other peers merge cleanly.
    let start = 0;
    while (start < cur.length && start < next.length && cur[start] === next[start]) start++;
    let endOld = cur.length;
    let endNew = next.length;
    while (endOld > start && endNew > start && cur[endOld - 1] === next[endNew - 1]) {
      endOld--;
      endNew--;
    }
    doc.transact(() => {
      if (endOld > start) yText.delete(start, endOld - start);
      if (endNew > start) yText.insert(start, next.slice(start, endNew));
    });
  };

  const broadcastCursor = (pos: number) =>
    setAwareness(new TextEncoder().encode(JSON.stringify({ userId: store.userId, cursor: pos })));

  const others = peers
    .filter((p) => p.clientId !== store.clientId)
    .map((p) => {
      try {
        return JSON.parse(new TextDecoder().decode(p.payload)) as { userId: string; cursor: number };
      } catch {
        return { userId: p.userId, cursor: 0 };
      }
    });

  return (
    <aside {...stylex.props(s.detail)}>
      <header {...stylex.props(s.detailHeader)}>
        <Button variant="ghost" size="sm" iconOnly aria-label="Back" onClick={onClose} xstyle={s.mobileOnly}>
          <ArrowLeft size={15} />
        </Button>
        <span {...stylex.props(s.identifier)}>{issue.identifier}</span>
        <span {...stylex.props(s.grow)} />
        <Button
          size="sm"
          icon={<ChevronUp size={14} strokeWidth={2} />}
          onClick={() => void store.runCommand(upvoteIssue, issue, { delta: 1 })}
        >
          {issue.votes}
        </Button>
        <Menu>
          <Tooltip content="More">
            <MenuTrigger render={<Button variant="ghost" size="sm" iconOnly aria-label="More actions" />}>
              <Ellipsis size={15} />
            </MenuTrigger>
          </Tooltip>
          <MenuContent align="end" width={180}>
            <MenuItem
              danger
              icon={<Trash2 size={14} />}
              onClick={async () => {
                await issue.delete();
                onClose();
              }}
            >
              Delete issue
            </MenuItem>
          </MenuContent>
        </Menu>
      </header>

      <ScrollArea xstyle={s.grow}>
        <div {...stylex.props(s.detailBody)}>
          <TextArea
            rows={1}
            aria-label="Title"
            value={issue.title}
            onChange={(e) => {
              issue.title = e.target.value;
            }}
            onBlur={() => {
              if (issue.isDirty) void issue.save();
            }}
            xstyle={s.detailTitle}
          />
          <div {...stylex.props(s.props)}>
            <Select
              label="Status"
              appearance="pill"
              value={issue.status}
              onValueChange={(next) => {
                issue.status = next;
                void issue.save();
              }}
              options={STATUS_OPTIONS}
              width={180}
            />
            <Chip>{issue.votes} votes</Chip>
          </div>
          <TextArea
            aria-label="Description"
            value={value}
            onChange={(e) => {
              updateDescription(e.target.value);
              broadcastCursor(e.target.selectionStart);
            }}
            onSelect={(e) => broadcastCursor(e.currentTarget.selectionStart)}
            placeholder="Write a description. Edits merge live across tabs."
            xstyle={s.description}
          />
        </div>
      </ScrollArea>

      <footer {...stylex.props(s.presence)}>
        {others.length === 0 ? (
          <span>Only you are here</span>
        ) : (
          <>
            {others.map((p, i) => (
              <Avatar key={`${p.userId}-${i}`} name={p.userId} size={16} tint="#4cb782" />
            ))}
            <span>
              {others.map((p) => `${p.userId} at ${p.cursor}`).join(", ")}
            </span>
          </>
        )}
      </footer>
    </aside>
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const MOBILE = "@media (max-width: 760px)";

const s = stylex.create({
  grow: { flexGrow: 1, minHeight: 0 },
  inlineFlex: { display: "inline-flex" },
  faint: { color: color.textFaint, flexShrink: 0 },
  hideOnMobile: { display: { default: "inline-flex", [MOBILE]: "none" } },
  mobileOnly: { display: { default: "none", [MOBILE]: "inline-flex" }, marginLeft: -6 },

  brand: { fontSize: text.md, fontWeight: 600, letterSpacing: "-0.01em" },
  brandChip: { marginLeft: "auto" },
  metrics: {
    display: "grid",
    gridTemplateColumns: "1fr auto",
    rowGap: 8,
    paddingInline: 8,
    paddingBlock: 6,
    color: color.textMuted,
    fontSize: text.sm,
  },
  metricValue: { color: color.textSecondary, fontFamily: font.mono, fontSize: text.xs, textAlign: "right" },
  compact: { marginTop: 8, marginInline: 8 },
  syncPill: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 7,
    height: 26,
    paddingInline: 8,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.textMuted,
    fontSize: text.sm,
    fontWeight: 500,
    cursor: "pointer",
  },

  title: { fontWeight: 500 },
  count: { color: color.textFaint, fontSize: text.sm },
  split: {
    position: "relative",
    display: "grid",
    gridTemplateColumns: { default: "minmax(0, 1fr) minmax(0, 1fr)", [MOBILE]: "minmax(0, 1fr)" },
    flexGrow: 1,
    minHeight: 0,
  },
  list: { height: "100%", borderRightWidth: 1, borderRightStyle: "solid", borderRightColor: color.border },
  placeholder: { display: { default: "flex", [MOBILE]: "none" }, minWidth: 0 },
  newRow: {
    display: "flex",
    alignItems: "center",
    gap: 10,
    height: 44,
    paddingLeft: 18,
    paddingRight: 10,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  row: {
    display: "flex",
    alignItems: "center",
    gap: 10,
    height: 42,
    paddingLeft: 12,
    paddingRight: 14,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    cursor: "default",
    outline: "none",
  },
  rowSelected: {
    backgroundColor: { default: color.selected, ":hover": color.selected },
    boxShadow: `inset 2px 0 0 ${color.accent}`,
  },
  statusBtn: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 26,
    height: 26,
    flexShrink: 0,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.active },
    cursor: "pointer",
  },
  identifier: { width: 62, flexShrink: 0, color: color.textMuted, fontSize: text.sm, fontVariantNumeric: "tabular-nums" },
  rowTitle: { flexGrow: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", fontWeight: 500 },
  vote: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 3,
    height: 24,
    paddingLeft: 5,
    paddingRight: 8,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.accentSoft },
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: { default: color.textMuted, ":hover": color.accentFg },
    fontSize: text.xs,
    fontWeight: 600,
    fontVariantNumeric: "tabular-nums",
    cursor: "pointer",
  },

  detail: {
    display: "flex",
    flexDirection: "column",
    minWidth: 0,
    minHeight: 0,
    backgroundColor: color.panel,
    position: { default: "relative", [MOBILE]: "absolute" },
    inset: { default: null, [MOBILE]: 0 },
    zIndex: { default: null, [MOBILE]: 5 },
  },
  detailHeader: {
    display: "flex",
    alignItems: "center",
    gap: 6,
    height: 44,
    paddingLeft: 24,
    paddingRight: 10,
    flexShrink: 0,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  detailBody: { display: "flex", flexDirection: "column", gap: 16, paddingInline: 24, paddingTop: 24, paddingBottom: 32 },
  detailTitle: {
    fieldSizing: "content",
    fontSize: text.xxl,
    fontWeight: 600,
    letterSpacing: "-0.012em",
    lineHeight: 1.35,
  },
  props: { display: "flex", alignItems: "center", gap: 6, marginTop: -4 },
  description: { fieldSizing: "content", fontSize: text.lg, lineHeight: 1.7, color: color.textSecondary, minHeight: 160 },
  presence: {
    display: "flex",
    alignItems: "center",
    gap: 6,
    height: 38,
    paddingInline: 24,
    flexShrink: 0,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
    color: color.textFaint,
    fontSize: text.xs,
  },
});
