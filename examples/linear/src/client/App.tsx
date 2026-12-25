import { Autocomplete } from "@base-ui/react/autocomplete";
import * as stylex from "@stylexjs/stylex";
import {
  AppShell,
  Avatar,
  BootScreen,
  Button,
  Chip,
  Dialog,
  DialogContent,
  DialogTitle,
  Dot,
  EmptyState,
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
  Popover,
  PopoverContent,
  PopoverTrigger,
  PriorityIcon,
  ScrollArea,
  SegmentedControl,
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
  stateClass,
} from "@syncbase/ui";
import { color, font, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import { createBrowserSyncbase, fractionalKeyBetween } from "@syncbase/client";
import {
  SyncbaseDevTools,
  SyncbaseProvider,
  useYjsAwareness,
  useCollection,
  QUERY_PENDING_DELAY_MS,
  useCrdt,
  useModel,
  useQuery,
  useQueryPending,
  useReactive,
  useSyncbase,
} from "@syncbase/react";
import { autorun } from "@syncbase/reactive";
import {
  ArrowRight,
  Box,
  ChevronDown,
  ChevronRight,
  Columns3,
  Layers,
  List,
  Minus,
  Plus,
  RefreshCcw,
  Search,
  SquarePen,
  Wifi,
  WifiOff,
  X,
} from "lucide-react";
import {
  type MouseEvent as ReactMouseEvent,
  Suspense,
  memo,
  startTransition,
  useCallback,
  useDeferredValue,
  useEffect,
  useEffectEvent,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import type * as Y from "yjs";
import {
  Comment,
  Cycle,
  Issue,
  LINEAR_MODELS,
  type LinearPriority,
  type LinearStatus,
  Project,
  TEAM_GROUPS,
  TEAM_IDS,
  Team,
  User,
  bumpEstimate,
  moveIssueStatus,
} from "../shared/models.ts";
import lockfile from "../../syncbase.lock.json";
import { convertLegacyDescription } from "../shared/rich-text.ts";
import { RichTextEditor, useEditingPeers } from "./RichText.tsx";
import { PAGE, firstAnswer, groupCountQuery, groupQuery, preloadView, scopeStatuses, teamCountQuery, viewCached } from "./queries.ts";
import { APP_BASE, type Layout, LinearRouter, type ViewScope, rememberView, useLinearRoute, viewToOpen } from "./routes.ts";

/** Hosted demo rooms (`/<app>/r/<room>/`) each keep their own local replica. */
const ROOM_SUFFIX = (() => {
  const room = /\/r\/([^/]+)/.exec(window.location.pathname)?.[1];
  return room ? `-${room}` : "";
})();

/**
 * Everyone sees every team: the sync groups are the workspace's teams. The last list seen is kept,
 * so a reload asks for the same groups at once. On a first visit they come with the page where the
 * server put them there (`window.__linearSyncGroups`, the hosted examples), else from the server
 * (`/api/sync-groups`, the dev server's; the seed's teams where there is none), so the first
 * queries already carry them.
 */
const syncGroupsKey = (dbName: string) => `${dbName}:sync-groups`;

/** The groups known without asking: the last list seen, or the list that came with the page. */
function knownSyncGroups(dbName: string): string[] | null {
  const saved = localStorage.getItem(syncGroupsKey(dbName));
  if (saved) return JSON.parse(saved) as string[];
  const inPage = (window as { __linearSyncGroups?: unknown }).__linearSyncGroups;
  if (!Array.isArray(inPage) || inPage.length === 0) return null;
  localStorage.setItem(syncGroupsKey(dbName), JSON.stringify(inPage));
  return inPage as string[];
}

async function workspaceSyncGroups(dbName: string): Promise<string[]> {
  const res = await fetch(`${SERVER_URL}/api/sync-groups`).catch(() => null);
  const groups = res?.ok ? ((await res.json()) as string[]) : TEAM_GROUPS;
  localStorage.setItem(syncGroupsKey(dbName), JSON.stringify(groups));
  return groups;
}

const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_LINEAR_URL ??
  (window.location.port === "5180"
    ? "http://127.0.0.1:8888"
    : `${window.location.origin}${APP_BASE}`);

/* ────────────────────────────── Domain ───────────────────────────── */

const STATUSES: ReadonlyArray<{ key: LinearStatus; label: string; glyph: WorkflowState }> = [
  { key: "in_progress", label: "In Progress", glyph: "progress" },
  { key: "in_review", label: "In Review", glyph: "review" },
  { key: "todo", label: "Todo", glyph: "todo" },
  { key: "backlog", label: "Backlog", glyph: "backlog" },
  { key: "done", label: "Done", glyph: "done" },
];

const statusMeta = (key: LinearStatus) => STATUSES.find((s) => s.key === key) ?? STATUSES[2]!;

const STATUS_OPTIONS: SelectOption<LinearStatus>[] = STATUSES.map((s) => ({
  value: s.key,
  label: s.label,
  icon: <StatusIcon state={s.glyph} />,
}));

const PRIORITY_LABEL: Record<LinearPriority, string> = {
  0: "No priority",
  1: "Urgent",
  2: "High",
  3: "Medium",
  4: "Low",
};

const PRIORITY_OPTIONS: SelectOption<LinearPriority>[] = ([0, 1, 2, 3, 4] as const).map((p) => ({
  value: p,
  label: PRIORITY_LABEL[p],
  icon: <PriorityIcon priority={p} />,
  hint: String(p),
}));

const LABEL_TINTS = ["#eb5757", "#f2994a", "#f2c94c", "#4cb782", "#26b5ce", "#5e6ad2", "#bb87fc", "#e57fbe"];

function labelTint(label: string): string {
  let h = 0;
  for (const ch of label) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
  return LABEL_TINTS[h % LABEL_TINTS.length]!;
}

function timeAgo(ts: number): string {
  const s = Math.max(1, Math.round((Date.now() - ts) / 1000));
  if (s < 60) return "just now";
  const m = Math.round(s / 60);
  if (m < 60) return `${m}m ago`;
  const h = Math.round(m / 60);
  if (h < 24) return `${h}h ago`;
  return `${Math.round(h / 24)}d ago`;
}

type PaletteAction =
  | { type: "create" }
  | { type: "layout"; layout: Layout }
  | { type: "team"; teamId: string }
  | { type: "project"; projectId: string }
  | { type: "issue"; issueId: string };

/* ─────────────────────────────── App ─────────────────────────────── */

export function App() {
  const [userHandle] = useState(() => new URLSearchParams(window.location.search).get("user") ?? "jaap");
  const dbName = `linear-${userHandle}${ROOM_SUFFIX}`;
  const [syncGroups, setSyncGroups] = useState<string[] | null>(() => knownSyncGroups(dbName));
  useEffect(() => {
    if (!syncGroups) void workspaceSyncGroups(dbName).then(setSyncGroups);
  }, [dbName, syncGroups]);
  if (!syncGroups) return <BootScreen label="Syncing workspace" />;
  return <LinearApp userHandle={userHandle} dbName={dbName} syncGroups={syncGroups} />;
}

function LinearApp({ userHandle, dbName, syncGroups }: { userHandle: string; dbName: string; syncGroups: string[] }) {
  const [ready, setReady] = useState(false);
  const { store, dispose } = useMemo(
    () =>
      createBrowserSyncbase({
        models: LINEAR_MODELS,
        lockfile,
        // The engine host (with the commands) runs in this worker, shared by the app's tabs.
        worker: (kind, name) =>
          kind === "shared"
            ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
            : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
        baseUrl: SERVER_URL,
        userId: userHandle,
        syncGroups,
        dbName,
        // The tab keeps every user, team, cycle and project: the Jira workspace (`LINEAR_WORKSPACE`)
        // has 5,000 users. With the default bound of 5,000 rows the first update never ends.
        maxCachedModels: 20_000,
      }),
    [dbName, userHandle, syncGroups],
  );
  // A handle for the console and the browser benchmark (`benchmarks/browser`).
  useEffect(() => {
    (window as unknown as { __syncbase?: unknown }).__syncbase = store;
  }, [store]);

  useEffect(() => {
    let cancelled = false;
    // A replica saved by an earlier visit renders at once; the server catch-up runs behind it.
    // The open view's queries are asked first, as a route loader would (RFC 0004 section 10.4,
    // rule 4): the host answers them from the replica within a few frames, so the first render
    // has the rows and never the list's fallback. A view the replica lacks has to ask the
    // server: the app does not wait for that.
    void store.restoreLocal().then(async (restored) => {
      const local = new Promise<void>((resolve) => setTimeout(resolve, QUERY_PENDING_DELAY_MS));
      // A first visit renders once the bootstrap's rows are in (the teams, the users): the
      // connection to the server opens behind it, as it does behind a saved replica.
      await (restored ? Promise.race([opened, local]) : bootstrapped);
      if (!cancelled) setReady(true);
    });
    void store.connect().then(() => {
      if (!cancelled) setReady(true);
    });
    let stop = () => {};
    const bootstrapped = new Promise<void>((resolve) => {
      stop = autorun(() => {
        if (store.hostSyncStatus?.bootstrapped) resolve();
      });
    });
    // After `connect`, so a first visit's bootstrap is requested first: the server is asked for
    // the view's rows while the bootstrap loads, not after the first render.
    const opened = preloadView(store, viewToOpen()).catch(() => undefined);
    return () => {
      cancelled = true;
      stop();
      dispose();
    };
  }, [store, dispose]);

  if (!ready) {
    return <BootScreen label="Syncing workspace" />;
  }

  return (
    <SyncbaseProvider store={store}>
      <LinearRouter>
        <LinearWorkspace currentHandle={userHandle} dbName={dbName} />
      </LinearRouter>
      <SyncbaseDevTools />
    </SyncbaseProvider>
  );
}

function LinearWorkspace({ currentHandle, dbName }: { currentHandle: string; dbName: string }) {
  const allTeams = useQuery((s) => s.all(Team));
  // How many issues each team has: a count the server answers per team (no issue is loaded for
  // it), `null` until every team's is in. The largest team comes first then. Asked once the
  // open view's own queries are out (an effect runs after the render that subscribes them): the
  // host asks the server a few queries at a time, and twenty counts ahead of the open view's
  // rows held those back on a first visit.
  const [sizesWanted, setSizesWanted] = useState(false);
  useEffect(() => setSizesWanted(true), []);
  const teamSizes = useQuery((s) => {
    if (!sizesWanted) return null;
    const sizes = new Map<string, number>();
    let known = true;
    for (const t of allTeams) {
      const q = teamCountQuery(s, t.id);
      sizes.set(t.id, q.count({ suspend: false }));
      if (s.queryStatus(q) !== "ready") known = false;
    }
    return known ? sizes : null;
  });
  const teams = useMemo(
    () => (teamSizes ? [...allTeams].sort((a, b) => teamSizes.get(b.id)! - teamSizes.get(a.id)! || a.name.localeCompare(b.name)) : allTeams),
    [allTeams, teamSizes],
  );
  const totalIssues = teamSizes ? [...teamSizes.values()].reduce((a, b) => a + b, 0) : null;
  const cycles = useQuery((s) => s.all(Cycle));
  const projects = useQuery((s) => s.all(Project));
  const users = useQuery((s) => s.all(User));

  // The URL is the navigation state: `/team/eng/all?issue=<id>&layout=board`.
  const store = useSyncbase();
  const route = useLinearRoute();
  const { scope, layout, issueId: selectedIssueId, setLayout } = route;

  // A workspace with other teams than the seed's (`LINEAR_WORKSPACE`): sync their groups, and
  // open the first team when the URL names none of them.
  useEffect(() => {
    if (teams.length === 0) return;
    const groups = teams.map((t) => `team:${t.id}`);
    localStorage.setItem(syncGroupsKey(dbName), JSON.stringify(groups));
    if (groups.length !== store.syncGroups.length || groups.some((g) => !store.syncGroups.includes(g))) void store.setSyncGroups(groups);
  }, [teams, store, dbName]);
  // Local-first navigation: once the open view is on screen, the first screen of every team in
  // the sidebar is fetched in the background, two teams at a time, largest first. Its rows and
  // counts join the replica, so a click on a team is answered there, in the click's frame or the
  // next, without the server, and offline. A page per status and team, never a team's issues.
  // The host asks the newest query first, so a click on a team not fetched yet does not wait.
  const teamsRef = useRef(teams);
  teamsRef.current = teams;
  const sidebarSorted = teamSizes !== null && teams.length > 0;
  useEffect(() => {
    if (!sidebarSorted) return;
    let live = true;
    void (async () => {
      await preloadView(store, scope).catch(() => undefined);
      const rest = teamsRef.current.slice(0, BACKGROUND_PRELOAD_TEAMS);
      const next = async (): Promise<void> => {
        const team = rest.shift();
        if (!team || !live) return;
        await preloadView(store, { kind: "team", teamId: team.id, filter: "all" }).catch(() => undefined);
        return next();
      };
      await Promise.all([next(), next()]);
    })();
    return () => {
      live = false;
    };
    // Once per store: `scope` is the view open when the sidebar was ready.
  }, [store, sidebarSorted]);
  const unknownTeam = scope.kind === "team" && teams.length > 0 && !teams.some((t) => t.id === scope.teamId);
  useEffect(() => {
    if (unknownTeam) void route.goTo({ kind: "team", teamId: teams[0]!.id, filter: "all" }, { replace: true });
  }, [unknownTeam]);
  // The app's root opens the view shown last (`viewToOpen`), whose rows the replica holds.
  const knownScopeKey = teams.length > 0 && !unknownTeam ? JSON.stringify(scope) : null;
  useEffect(() => {
    if (knownScopeKey) rememberView(JSON.parse(knownScopeKey) as ViewScope);
  }, [knownScopeKey]);
  const [search, setSearch] = useState("");
  // Each keystroke is a new query; the list renders it as a transition, so the previous
  // results stay until the host answers the new one (RFC 0004 section 10.4).
  const deferredSearch = useDeferredValue(search);
  const searchPending = useQueryPending(search !== deferredSearch ? groupQuery(store, scope, scopeStatuses(scope)[0]!, search, PAGE) : null);
  // The sidebar follows the address in the click's own frame, so a click on "Active" right
  // after a click on a team is that team's, not the previous one's. So do the title and the list
  // when the view's queries are cached (shown before, preloaded on hover or in the background).
  // A view that has to wait for the host is a deferred value: the title and the list stay the
  // previous view's until its rows are in (RFC 0004 section 10.4).
  const scopeKey = JSON.stringify(scope);
  const deferredScopeKey = useDeferredValue(scopeKey);
  const listScopeKey = viewCached(store, scope, deferredSearch) ? scopeKey : deferredScopeKey;
  const listScope = useMemo(() => JSON.parse(listScopeKey) as ViewScope, [listScopeKey]);
  const showPending = useDelayed(listScopeKey !== scopeKey, QUERY_PENDING_DELAY_MS) || searchPending;
  const [createStatus, setCreateStatus] = useState<LinearStatus | null>(null);
  const [showPalette, setShowPalette] = useState(false);

  /** Switch view: its queries start now, and the address changes in the click's own frame. */
  const goTo = (next: ViewScope) => {
    void preloadView(store, next);
    void route.goTo(next);
  };
  const preload = (next: ViewScope) => () => void preloadView(store, next);
  const openIssueRef = useRef(route.openIssue);
  openIssueRef.current = route.openIssue;
  const openIssue = useCallback((id: string | null) => {
    startTransition(() => {
      void openIssueRef.current(id);
    });
  }, []);

  const currentUser = users.find((u) => u.handle === currentHandle) ?? users[0];
  const openCreate = useCallback((status: LinearStatus = "todo") => setCreateStatus(status), []);

  // Linear-style shortcuts: ⌘K palette, C create, B toggle board, Esc close.
  const onShortcut = useEffectEvent((e: KeyboardEvent) => {
    if (e.key === "Escape" && selectedIssueId) void openIssue(null);
    if (e.key.toLowerCase() === "c") {
      e.preventDefault();
      openCreate();
    }
    if (e.key.toLowerCase() === "b") {
      e.preventDefault();
      void setLayout(layout === "list" ? "board" : "list");
    }
  });
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const target = e.target as HTMLElement | null;
      const typing =
        target?.tagName === "INPUT" || target?.tagName === "TEXTAREA" || target?.isContentEditable === true;
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setShowPalette((v) => !v);
        return;
      }
      if (typing || e.metaKey || e.ctrlKey || e.altKey) return;
      if (document.querySelector("[role=dialog]")) return;
      onShortcut(e);
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const sidebar = (
    <>
      <SidebarHeader>
        <Menu>
          <MenuTrigger render={<button type="button" {...stylex.props(s.workspace)} />}>
            <SyncbaseMark size={20} />
            <span {...stylex.props(s.workspaceName)}>Syncbase</span>
            <ChevronDown size={13} {...stylex.props(s.faint)} />
          </MenuTrigger>
          <MenuContent width={220}>
            <MenuGroup>
              <MenuLabel>{currentUser?.name ?? currentHandle}</MenuLabel>
              <MenuItem icon={<SquarePen size={14} />} shortcut="C" onClick={() => openCreate()}>
                New issue
              </MenuItem>
              <MenuItem icon={<Search size={14} />} shortcut="⌘K" onClick={() => setShowPalette(true)}>
                Command menu
              </MenuItem>
            </MenuGroup>
            <MenuSeparator />
            <MenuItem
              icon={<ArrowRight size={14} />}
              onClick={() =>
                window.open(`${window.location.pathname}?user=${currentHandle === "elena" ? "marcus" : "elena"}`, "_blank")
              }
            >
              Open as another user
            </MenuItem>
          </MenuContent>
        </Menu>
        <div {...stylex.props(s.headerActions)}>
          <Tooltip content="Search" shortcut="⌘K">
            <Button variant="ghost" size="sm" iconOnly aria-label="Search" onClick={() => setShowPalette(true)}>
              <Search size={15} strokeWidth={1.75} />
            </Button>
          </Tooltip>
          <Tooltip content="New issue" shortcut="C">
            <Button variant="secondary" size="sm" iconOnly aria-label="New issue" onClick={() => openCreate()}>
              <SquarePen size={14} strokeWidth={1.75} />
            </Button>
          </Tooltip>
        </div>
      </SidebarHeader>

      <SidebarBody>
        <SidebarSection title="Your teams" action={totalIssues !== null && <span {...stylex.props(s.teamSize)}>{totalIssues.toLocaleString("en-US")} issues</span>}>
          {teams.map((team) => {
            const isTeam = scope.kind === "team" && scope.teamId === team.id;
            return (
              <div key={team.id} {...stylex.props(s.teamGroup)}>
                <NavItem
                  icon={<TeamBadge team={team} />}
                  label={team.name}
                  trailing={
                    <>
                      {teamSizes && <span {...stylex.props(s.teamSize)}>{teamSizes.get(team.id)!.toLocaleString("en-US")}</span>}
                      {isTeam ? <ChevronDown size={13} /> : <ChevronRight size={13} />}
                    </>
                  }
                  onPreload={preload({ kind: "team", teamId: team.id, filter: "all" })}
                  onClick={() => goTo({ kind: "team", teamId: team.id, filter: "all" })}
                />
                {isTeam && (
                  <>
                    <NavItem
                      indent={1}
                      icon={<Layers size={14} strokeWidth={1.75} />}
                      label="Issues"
                      active={scope.filter === "all"}
                      onPreload={preload({ kind: "team", teamId: team.id, filter: "all" })}
                      onClick={() => goTo({ kind: "team", teamId: team.id, filter: "all" })}
                    />
                    <NavItem
                      indent={1}
                      icon={<StatusIcon state="progress" size={13} />}
                      label="Active"
                      active={scope.filter === "active"}
                      onPreload={preload({ kind: "team", teamId: team.id, filter: "active" })}
                      onClick={() => goTo({ kind: "team", teamId: team.id, filter: "active" })}
                    />
                    <NavItem
                      indent={1}
                      icon={<StatusIcon state="backlog" size={13} />}
                      label="Backlog"
                      active={scope.filter === "backlog"}
                      onPreload={preload({ kind: "team", teamId: team.id, filter: "backlog" })}
                      onClick={() => goTo({ kind: "team", teamId: team.id, filter: "backlog" })}
                    />
                  </>
                )}
              </div>
            );
          })}
        </SidebarSection>

        <SidebarSection title="Cycles">
          {cycles.map((c) => (
            <NavItem
              key={c.id}
              icon={<RefreshCcw size={14} strokeWidth={1.75} />}
              label={c.name}
              active={scope.kind === "cycle" && scope.cycleId === c.id}
              trailing={c.active ? <Chip tone="accent">Current</Chip> : undefined}
              onPreload={preload({ kind: "cycle", cycleId: c.id })}
              onClick={() => goTo({ kind: "cycle", cycleId: c.id })}
            />
          ))}
        </SidebarSection>

        <SidebarSection title="Projects">
          {projects.map((p) => (
            <NavItem
              key={p.id}
              icon={<Box size={14} strokeWidth={1.75} {...stylex.props(dyn.fg(p.color))} />}
              label={p.name}
              active={scope.kind === "project" && scope.projectId === p.id}
              onPreload={preload({ kind: "project", projectId: p.id })}
              onClick={() => goTo({ kind: "project", projectId: p.id })}
            />
          ))}
        </SidebarSection>
      </SidebarBody>

      <SidebarFooter>
        <SyncStatus />
        <span {...stylex.props(s.grow)} />
        {currentUser && (
          <Tooltip content={`Signed in as @${currentUser.handle}`} side="top">
            <span {...stylex.props(s.inlineFlex)}>
              <Avatar name={currentUser.name} tint={currentUser.color} size={22} />
            </span>
          </Tooltip>
        )}
      </SidebarFooter>
    </>
  );

  return (
    <AppShell sidebar={sidebar}>
      <PanelHeader>
        <SidebarToggle />
        <ScopeTitle scope={listScope} teams={teams} cycles={cycles} projects={projects} />
        <span {...stylex.props(s.grow)} />
        <TextInput
          appearance="field"
          icon={<Search size={13} />}
          placeholder="Filter"
          value={search}
          onChange={(e) => {
            // Ask the host for the new text's view now: its answer is computed while the
            // keystroke paints, not after the deferred render subscribes to it a frame later.
            void preloadView(store, scope, e.target.value);
            setSearch(e.target.value);
          }}
          xstyle={s.filter}
        />
        <SegmentedControl
          label="Layout"
          value={layout}
          onValueChange={(next) => void setLayout(next)}
          options={[
            { value: "list", icon: <List size={14} />, title: "List" },
            { value: "board", icon: <Columns3 size={14} />, title: "Board" },
          ]}
        />
      </PanelHeader>

      <div {...stylex.props(s.stage, selectedIssueId !== null && s.stageWithDetail)}>
        <div aria-busy={showPending} data-search={deferredSearch} {...stylex.props(s.stageMain, showPending && s.stagePending)}>
          <Suspense fallback={<IssuesFallback />}>
            <IssuesView
              scope={listScope}
              layout={layout}
              search={deferredSearch}
              selectedIssueId={selectedIssueId}
              onSelectIssue={openIssue}
              onCreate={openCreate}
            />
          </Suspense>
        </div>
        {selectedIssueId && (
          <IssueDetail
            issueId={selectedIssueId}
            currentUserId={currentUser?.id ?? ""}
            onClose={() => void openIssue(null)}
          />
        )}
      </div>

      <Dialog open={createStatus !== null} onOpenChange={(open) => !open && setCreateStatus(null)}>
        {createStatus !== null && (
          <CreateIssueDialog
            defaultTeamId={scope.kind === "team" ? scope.teamId : (teams[0]?.id ?? TEAM_IDS.eng)}
            defaultStatus={createStatus}
            teams={teams}
            users={users}
            projects={projects}
            onCreated={(id) => {
              setCreateStatus(null);
              void openIssue(id);
            }}
          />
        )}
      </Dialog>

      <Dialog open={showPalette} onOpenChange={setShowPalette}>
        {showPalette && (
          <CommandPalette
            teams={teams}
            projects={projects}
            onRun={(action) => {
              setShowPalette(false);
              if (action.type === "create") openCreate();
              if (action.type === "layout") void setLayout(action.layout);
              if (action.type === "team") goTo({ kind: "team", teamId: action.teamId, filter: "all" });
              if (action.type === "project") goTo({ kind: "project", projectId: action.projectId });
              if (action.type === "issue") void openIssue(action.issueId);
            }}
          />
        )}
      </Dialog>
    </AppShell>
  );
}

/** `value`, but `true` only once it has been true for `ms` (a pending state that is quick never shows). */
function useDelayed(value: boolean, ms: number): boolean {
  const [shown, setShown] = useState(false);
  useEffect(() => {
    if (!value) {
      setShown(false);
      return;
    }
    const t = setTimeout(() => setShown(true), ms);
    return () => clearTimeout(t);
  }, [value, ms]);
  return value && shown;
}

/**
 * The issue list's Suspense fallback: only a first mount with nothing cached shows it (a view
 * switch keeps the previous screen). It says "Loading" only when the host takes longer than a
 * local answer does: rows the replica holds arrive a few frames after the mount, and a text
 * shown for those frames is a flash. It marks itself so benchmarks can count fallback mounts.
 */
function IssuesFallback() {
  useLayoutEffect(() => {
    const w = window as unknown as { __syncbaseFallbacks?: number };
    w.__syncbaseFallbacks = (w.__syncbaseFallbacks ?? 0) + 1;
  }, []);
  return useDelayed(true, QUERY_PENDING_DELAY_MS) ? <EmptyState title="Loading issues…" /> : null;
}

function TeamBadge({ team }: { team: Team }) {
  return <span {...stylex.props(s.teamBadge, dyn.tintBg(team.color))}>{team.name[0]}</span>;
}

/** Connection pill in the sidebar footer; opens engine details. */
function SyncStatus() {
  const store = useSyncbase();
  const { headSeq, pendingCount, persistenceBackend } = useQuery((st) => ({
    headSeq: st.headSeq,
    pendingCount: st.pendingCount,
    persistenceBackend: st.persistenceBackend,
  }));
  const [online, setOnline] = useState(true);
  const toggle = async () => {
    if (online) {
      store.disconnect();
      setOnline(false);
    } else {
      await store.connect();
      setOnline(true);
    }
  };
  return (
    <Popover>
      <PopoverTrigger render={<button type="button" {...stylex.props(s.syncPill)} />}>
        <Dot tint={online ? "#4cb782" : "#f2a65a"} size={7} />
        {online ? "Synced" : "Offline"}
      </PopoverTrigger>
      <PopoverContent side="top" xstyle={s.syncPop}>
        <div {...stylex.props(s.syncTitle)}>{online ? "Connected" : "Working offline"}</div>
        <div {...stylex.props(s.syncDesc)}>
          {online
            ? "Changes stream to the sequencer and fan out to everyone in your teams."
            : "Edits apply optimistically and replay on reconnect."}
        </div>
        <div {...stylex.props(s.kv)}>
          <span>Head sequence</span>
          <span {...stylex.props(s.kvValue)}>#{headSeq}</span>
          <span>Pending mutations</span>
          <span {...stylex.props(s.kvValue)}>{pendingCount}</span>
          <span>Local storage</span>
          <span {...stylex.props(s.kvValue)}>{persistenceBackend}</span>
        </div>
        <Button
          size="sm"
          icon={online ? <WifiOff size={13} /> : <Wifi size={13} />}
          onClick={() => void toggle()}
          xstyle={s.fullWidth}
        >
          {online ? "Go offline" : "Reconnect"}
        </Button>
      </PopoverContent>
    </Popover>
  );
}

function ScopeTitle({
  scope,
  teams,
  cycles,
  projects,
}: {
  scope: ViewScope;
  teams: Team[];
  cycles: Cycle[];
  projects: Project[];
}) {
  let icon: React.ReactNode = null;
  let parent: string | null = null;
  let title = "";
  if (scope.kind === "team") {
    const team = teams.find((t) => t.id === scope.teamId);
    icon = team ? <TeamBadge team={team} /> : null;
    parent = team?.name ?? "Team";
    title = scope.filter === "all" ? "All issues" : scope.filter === "active" ? "Active" : "Backlog";
  } else if (scope.kind === "cycle") {
    const cycle = cycles.find((c) => c.id === scope.cycleId);
    icon = <RefreshCcw size={14} strokeWidth={1.75} />;
    parent = "Cycles";
    title = cycle ? `${cycle.name} · ${cycle.rangeLabel}` : "Cycle";
  } else {
    const project = projects.find((p) => p.id === scope.projectId);
    icon = <Box size={14} strokeWidth={1.75} {...stylex.props(dyn.fg(project?.color ?? "#888"))} />;
    parent = "Projects";
    title = project?.name ?? "Project";
  }
  return (
    <div {...stylex.props(s.crumbs)}>
      <span {...stylex.props(s.crumbIcon)}>{icon}</span>
      <span {...stylex.props(s.crumbParent)}>{parent}</span>
      <ChevronRight size={13} {...stylex.props(s.faint)} />
      <span {...stylex.props(s.crumbTitle)}>{title}</span>
    </div>
  );
}

/* ─────────────────────────── Issue views ─────────────────────────── */

/** Row and group header heights of the list (they match `s.row` and `s.groupHeader`). */
const ROW_H = 40;
const HEADER_H = 36;
/** Rows rendered above and below the viewport. */
const OVERSCAN = 12;
/**
 * Grow a group's page once the viewport is this many rows from its end: three screens of rows,
 * so the next rows are in the replica before a scroll reaches them.
 */
const PREFETCH_ROWS = 60;
/** Rows a group's page grows by at most in one request (a jump down the scrollbar takes several). */
const MAX_STEP_ROWS = 10 * PAGE;
/** Teams whose first screen is fetched in the background after the open view (`LinearWorkspace`). */
const BACKGROUND_PRELOAD_TEAMS = 30;

interface GroupData {
  status: LinearStatus;
  /** Rows the group has: the server's count, or (`counted` false) the matches found so far. */
  total: number;
  items: Issue[];
  /** `total` is the group's count. `false` while a search shows the replica's matches only. */
  counted: boolean;
}

/**
 * The issues of a view, from the host: per status, a count and the first `limit` rows in
 * manual order (`groupQuery`); `limit` grows as the list scrolls. Nothing here filters or
 * sorts in JS, so the tab receives what the screen shows.
 *
 * A search is local first: the host answers its rows at once from the issues the replica holds
 * (RFC 0004 section 6.8), and the server's answer follows. So a search renders as soon as one
 * group has matches, with those and no counts; a group gets its count and its other rows when
 * the server answered both. Until a group has a match or all are answered the read suspends:
 * the list keeps what it shows, and never says "no matches" for a part of the issues.
 */
function useViewGroups(scope: ViewScope, search: string, limits: Partial<Record<LinearStatus, number>>): GroupData[] {
  return useQuery((s) => {
    const statuses = scopeStatuses(scope);
    // A list that grew was answered by the server: its larger page is read as any view's (the
    // rows shown stay until it is in).
    if (!search.trim() || Object.keys(limits).length > 0) {
      return statuses.map((status) => ({
        status,
        total: groupCountQuery(s, scope, status, search).count(),
        items: groupQuery(s, scope, status, search, limits[status] ?? PAGE).all(),
        counted: true,
      }));
    }
    const waiting: Array<{ name: string; query: Parameters<typeof s.preload>[0] }> = [];
    const groups = statuses.map((status) => {
      const rows = groupQuery(s, scope, status, search, PAGE);
      const count = groupCountQuery(s, scope, status, search).limit(0);
      const items = rows.all({ suspend: false });
      const n = count.count({ suspend: false });
      if (s.queryStatus(rows) === "pending") waiting.push({ name: `${status} rows`, query: rows });
      if (s.queryStatus(count) === "pending") waiting.push({ name: status, query: count });
      // The count is in, and so are the rows it counts (as many as the page takes).
      const counted = s.queryStatus(count) !== "pending" && items.length >= Math.min(n, PAGE);
      return { status, total: counted ? n : items.length, items, counted };
    });
    if (waiting.length === 0 || groups.some((g) => g.items.length > 0)) return groups;
    throw firstAnswer(s, `${JSON.stringify(scope)}\u0000${search}\u0000${waiting.map((w) => w.name).join()}`, waiting.map((w) => w.query));
  });
}

/**
 * The list or board of a view. Memoized: a keystroke in the filter re-renders the workspace
 * urgently (the input's value), while the list renders the deferred search as a transition;
 * without the memo the keystroke's own render went through every row (RFC 0004 section 10.8).
 * `scope` is a new object per render of the route hook: compared by value.
 */
const IssuesView = memo(IssuesViewImpl, (a, b) =>
  a.layout === b.layout &&
  a.search === b.search &&
  a.selectedIssueId === b.selectedIssueId &&
  a.onSelectIssue === b.onSelectIssue &&
  a.onCreate === b.onCreate &&
  JSON.stringify(a.scope) === JSON.stringify(b.scope),
);

function IssuesViewImpl({
  scope,
  layout,
  search,
  selectedIssueId,
  onSelectIssue,
  onCreate,
}: {
  scope: ViewScope;
  layout: Layout;
  search: string;
  selectedIssueId: string | null;
  onSelectIssue: (id: string) => void;
  onCreate: (status: LinearStatus) => void;
}) {
  // Pages grow per view; another view or search starts again at one page.
  const viewKey = `${JSON.stringify(scope)}\u0000${search}`;
  const [paging, setPaging] = useState<{ key: string; limits: Partial<Record<LinearStatus, number>> }>({ key: viewKey, limits: {} });
  const limits = paging.key === viewKey ? paging.limits : {};
  const groups = useViewGroups(scope, search, limits);
  const grow = (status: LinearStatus, loaded: number, wanted: number) => {
    // A larger page costs the server only the rows after the ones loaded (the host asks for
    // those, RFC 0004 section 6.8), so a step is a page or two whatever the depth. A jump down
    // the scrollbar asks up to the row the window reaches, `MAX_STEP_ROWS` at a time: one
    // request stays small, and the rows on the way arrive in order. A transition: the rows
    // shown so far stay until it arrives.
    const step = Math.min(Math.max(PAGE, Math.ceil(loaded / 2 / PAGE) * PAGE), 2 * PAGE);
    const next = Math.min(Math.max(loaded + step, Math.ceil(wanted / PAGE) * PAGE), loaded + MAX_STEP_ROWS);
    startTransition(() =>
      setPaging((prev) => {
        const cur = prev.key === viewKey ? prev.limits : {};
        if ((cur[status] ?? PAGE) >= next) return prev;
        return { key: viewKey, limits: { ...cur, [status]: next } };
      }),
    );
  };
  const q = search.trim();

  if (groups.every((g) => g.total === 0)) {
    return (
      <EmptyState
        icon={<Layers size={28} strokeWidth={1.25} />}
        title={q ? "No matching issues" : "No issues here yet"}
        description={q ? `Nothing matches “${search}”.` : "Issues you create sync instantly to every teammate."}
        action={
          !q && (
            <Button size="sm" icon={<Plus size={14} />} onClick={() => onCreate("todo")}>
              New issue
            </Button>
          )
        }
      />
    );
  }

  if (layout === "board") {
    return (
      <div {...stylex.props(s.board)}>
        {groups.map((g) => (
          <BoardColumn
            key={g.status}
            group={g}
            selectedIssueId={selectedIssueId}
            onSelectIssue={onSelectIssue}
            onCreate={onCreate}
            onNeedMore={() => grow(g.status, g.items.length, g.items.length + PAGE)}
          />
        ))}
      </div>
    );
  }

  return (
    <VirtualIssueList
      viewKey={viewKey}
      groups={groups}
      selectedIssueId={selectedIssueId}
      onSelectIssue={onSelectIssue}
      onCreate={onCreate}
      onNeedMore={grow}
    />
  );
}

/**
 * The list view, virtualized: each status group is a section as tall as all its issues (the
 * host's count), with a sticky header; only the rows in and near the viewport are rendered.
 * When the viewport nears the end of a group's loaded rows, the group asks for another page.
 * A row that enters or leaves above the viewport moves the scroll position with it, so the
 * rows on screen stay put.
 */
function VirtualIssueList({
  viewKey,
  groups,
  selectedIssueId,
  onSelectIssue,
  onCreate,
  onNeedMore,
}: {
  viewKey: string;
  groups: GroupData[];
  selectedIssueId: string | null;
  onSelectIssue: (id: string) => void;
  onCreate: (status: LinearStatus) => void;
  onNeedMore: (status: LinearStatus, loaded: number, wanted: number) => void;
}) {
  const viewport = useRef<HTMLDivElement>(null);
  const [scrolled, setWin] = useState({ key: viewKey, top: 0, height: 900 });
  // Another view starts at its top, in the commit that shows it: its first rows, never the
  // placeholders at the previous view's scroll offset (a header without rows).
  const win = scrolled.key === viewKey ? scrolled : { key: viewKey, top: 0, height: scrolled.height };
  const shown = groups.filter((g) => g.total > 0);

  // Section offsets from the counts alone (fixed row heights).
  const sections: Array<{ group: GroupData; top: number }> = [];
  let y = 0;
  for (const group of shown) {
    sections.push({ group, top: y });
    y += HEADER_H + group.total * ROW_H;
  }

  // Keep the first visible row where it is when rows enter or leave above it: only on a render
  // whose rows or counts changed (a render after a scroll keeps the position the user chose).
  const anchor = useRef<{ key: string; id: string; offset: number } | null>(null);
  const lastData = useRef<unknown[]>([]);
  // It reads the scroll position from the last scroll event (`win`), not from the element: a
  // read after this commit's DOM changes would force a layout before the paint.
  useLayoutEffect(() => {
    const el = viewport.current;
    if (!el) return;
    let top = win.top;
    if (scrolled.key !== viewKey) {
      // A write forces a layout: only when the previous view was scrolled.
      if (scrolled.top !== 0) el.scrollTop = 0;
      setWin(win);
    }
    // Unchanged results keep their arrays (the cache's identity rule).
    const data = shown.flatMap((g) => [g.items, g.total]);
    const changed = data.length !== lastData.current.length || data.some((d, i) => d !== lastData.current[i]);
    lastData.current = data;
    const prev = anchor.current;
    if (changed && prev && prev.key === viewKey) {
      for (const sec of sections) {
        const i = sec.group.items.findIndex((it) => it.id === prev.id);
        if (i < 0) continue;
        const rowTop = sec.top + HEADER_H + i * ROW_H;
        const want = rowTop - prev.offset;
        if (Math.abs(top - want) >= 1 && top > 0) {
          el.scrollTop = want;
          top = el.scrollTop;
        }
        break;
      }
    }
    // The new anchor: the first row whose top is at or below the viewport's top.
    let next: { key: string; id: string; offset: number } | null = null;
    for (const sec of sections) {
      const first = Math.max(0, Math.ceil((top - sec.top - HEADER_H) / ROW_H));
      const item = sec.group.items[first];
      if (item && sec.top + HEADER_H + first * ROW_H < top + win.height) {
        next = { key: viewKey, id: item.id, offset: sec.top + HEADER_H + first * ROW_H - top };
        break;
      }
    }
    anchor.current = next;
  });

  const onScroll = () => {
    const el = viewport.current;
    if (el) setWin({ key: viewKey, top: el.scrollTop, height: el.clientHeight });
  };
  useLayoutEffect(onScroll, []);

  // A view's first commit renders the rows in the viewport only; the rows above and below it
  // follow after that frame is painted (a third fewer rows in the click's or the update's render).
  const [overscanKey, setOverscanKey] = useState<string | null>(null);
  const overscan = overscanKey === viewKey ? OVERSCAN : 0;
  useEffect(() => {
    if (overscanKey === viewKey) return;
    let cancelled = false;
    const id = requestAnimationFrame(() =>
      setTimeout(() => {
        if (!cancelled) startTransition(() => setOverscanKey(viewKey));
      }, 0),
    );
    return () => {
      cancelled = true;
      cancelAnimationFrame(id);
    };
  }, [overscanKey, viewKey]);
  const from = win.top - overscan * ROW_H;
  const to = win.top + win.height + overscan * ROW_H;
  // Ask for more rows of every group whose loaded end is near the window.
  useEffect(() => {
    for (const { group, top } of sections) {
      const loaded = group.items.length;
      if (loaded >= group.total) continue;
      const loadedEnd = top + HEADER_H + loaded * ROW_H;
      if (loadedEnd < to + PREFETCH_ROWS * ROW_H && top < to) {
        const wanted = Math.min(group.total, Math.ceil((to - top - HEADER_H) / ROW_H) + PREFETCH_ROWS);
        onNeedMore(group.status, loaded, wanted);
      }
    }
  });

  return (
    <ScrollArea xstyle={s.listScroll} viewportRef={viewport} onScroll={onScroll}>
      <div {...stylex.props(s.listBody)}>
        {sections.map(({ group, top }) => {
          const meta = statusMeta(group.status);
          const first = Math.max(0, Math.floor((from - top - HEADER_H) / ROW_H));
          const last = Math.min(group.total, Math.ceil((to - top - HEADER_H) / ROW_H));
          const rows: React.ReactNode[] = [];
          for (let i = first; i < last; i++) {
            const issue = group.items[i];
            rows.push(
              issue ? (
                <div key={issue.id} {...stylex.props(s.virtualRow, dyn.rowTop(i * ROW_H))}>
                  <IssueRow issue={issue} selected={selectedIssueId === issue.id} onSelect={onSelectIssue} />
                </div>
              ) : (
                <div key={`more-${i}`} aria-hidden {...stylex.props(s.virtualRow, s.rowPlaceholder, dyn.rowTop(i * ROW_H))} />
              ),
            );
          }
          return (
            <section key={group.status} {...stylex.props(dyn.sectionHeight(HEADER_H + group.total * ROW_H))}>
              <header {...stylex.props(s.groupHeader)}>
                <StatusIcon state={meta.glyph} />
                <span {...stylex.props(s.groupLabel)}>{meta.label}</span>
                {group.counted && <span {...stylex.props(s.count)}>{group.total}</span>}
                <span {...stylex.props(s.grow)} />
                <Button variant="ghost" size="sm" iconOnly aria-label={`New ${meta.label} issue`} onClick={() => onCreate(group.status)}>
                  <Plus size={14} />
                </Button>
              </header>
              <div {...stylex.props(s.groupRows)}>{rows}</div>
            </section>
          );
        })}
      </div>
    </ScrollArea>
  );
}

/** A board column: its first page of cards, and another page when its end scrolls into view. */
function BoardColumn({
  group,
  selectedIssueId,
  onSelectIssue,
  onCreate,
  onNeedMore,
}: {
  group: GroupData;
  selectedIssueId: string | null;
  onSelectIssue: (id: string) => void;
  onCreate: (status: LinearStatus) => void;
  onNeedMore: () => void;
}) {
  const meta = statusMeta(group.status);
  const end = useRef<HTMLDivElement>(null);
  const more = group.items.length < group.total;
  const needMore = useEffectEvent(onNeedMore);
  useEffect(() => {
    const el = end.current;
    if (!el || !more) return;
    const io = new IntersectionObserver((entries) => {
      if (entries.some((e) => e.isIntersecting)) needMore();
    }, { rootMargin: "600px" });
    io.observe(el);
    return () => io.disconnect();
  }, [more, group.items.length]);
  return (
    <section {...stylex.props(s.column)}>
      <header {...stylex.props(s.columnHeader)}>
        <StatusIcon state={meta.glyph} />
        <span {...stylex.props(s.groupLabel)}>{meta.label}</span>
        {group.counted && <span {...stylex.props(s.count)}>{group.total}</span>}
        <span {...stylex.props(s.grow)} />
        <Button variant="ghost" size="sm" iconOnly aria-label={`New ${meta.label} issue`} onClick={() => onCreate(group.status)}>
          <Plus size={14} />
        </Button>
      </header>
      <div {...stylex.props(s.columnBody)}>
        {group.items.map((issue) => (
          <BoardCard key={issue.id} issue={issue} selected={selectedIssueId === issue.id} onSelect={onSelectIssue} />
        ))}
        {more && <div ref={end} {...stylex.props(s.columnEnd)} />}
      </div>
    </section>
  );
}

function useIssueActions(issue: Issue) {
  const store = useSyncbase();
  return {
    setStatus: (status: LinearStatus) => void store.runCommand(moveIssueStatus, issue, { status }),
    setPriority: (priority: LinearPriority) => {
      issue.priority = priority;
      void issue.save();
    },
    setAssignee: (assigneeId: string) => {
      issue.assigneeId = assigneeId;
      void issue.save();
    },
  };
}

/**
 * A click that opens a row's issue: not one on the row's own controls, nor one from their popups
 * (React bubbles a portal's events to the row, though the popup is outside its DOM).
 */
function opensIssue(e: ReactMouseEvent<HTMLElement>): boolean {
  const target = e.target as Element;
  return e.currentTarget.contains(target) && target.closest("button, [role=listbox], [role=option]") === null;
}

const IssueRow = memo(function IssueRow({
  issue: row,
  selected,
  onSelect,
}: {
  issue: Issue;
  selected: boolean;
  onSelect: (id: string) => void;
}) {
  // The row tracks its own fields: a change to one issue re-renders its row, not the list.
  const issue = useModel(row);
  const actions = useIssueActions(issue);
  const assignee = issue.assignee;
  return (
    <div
      role="button"
      tabIndex={0}
      data-issue-id={issue.id}
      onClick={(e) => opensIssue(e) && onSelect(issue.id)}
      onKeyDown={(e) => e.key === "Enter" && onSelect(issue.id)}
      {...stylex.props(s.row, selected && s.rowSelected)}
    >
      <Select
        appearance="icon"
        hideLabel
        label="Priority"
        value={issue.priority}
        onValueChange={actions.setPriority}
        options={PRIORITY_OPTIONS}
        width={200}
      />
      <span {...stylex.props(s.identifier, s.hideOnMobile)}>{issue.identifier}</span>
      <Select
        appearance="icon"
        hideLabel
        label="Status"
        value={issue.status}
        onValueChange={actions.setStatus}
        options={STATUS_OPTIONS}
        width={200}
      />
      <span {...stylex.props(s.rowTitle)}>{issue.title}</span>
      <span {...stylex.props(s.rowLabels)}>
        <span {...stylex.props(s.rowLabelsAnchor)} />
        {(issue.labels ?? []).slice(0, 2).map((label) => (
          <Chip key={label} dot={labelTint(label)}>
            {label}
          </Chip>
        ))}
      </span>
      <span {...stylex.props(s.rowMeta)}>
        {issue.estimate > 0 && <span {...stylex.props(s.estimate)}>{issue.estimate}</span>}
        {assignee ? (
          <Avatar name={assignee.name} tint={assignee.color} size={20} />
        ) : (
          <span {...stylex.props(s.avatarEmpty)} />
        )}
      </span>
    </div>
  );
});

const BoardCard = memo(function BoardCard({
  issue: card,
  selected,
  onSelect,
}: {
  issue: Issue;
  selected: boolean;
  onSelect: (id: string) => void;
}) {
  const issue = useModel(card);
  const actions = useIssueActions(issue);
  const assignee = issue.assignee;
  return (
    <div
      role="button"
      tabIndex={0}
      data-issue-id={issue.id}
      onClick={(e) => opensIssue(e) && onSelect(issue.id)}
      onKeyDown={(e) => e.key === "Enter" && onSelect(issue.id)}
      {...stylex.props(s.card, selected && s.cardSelected)}
    >
      <div {...stylex.props(s.cardTop)}>
        <span {...stylex.props(s.identifier)}>{issue.identifier}</span>
        {assignee && <Avatar name={assignee.name} tint={assignee.color} size={18} />}
      </div>
      <div {...stylex.props(s.cardTitle)}>
        <StatusIcon state={statusMeta(issue.status).glyph} />
        <span>{issue.title}</span>
      </div>
      <div {...stylex.props(s.cardFoot)}>
        <Select
          appearance="pill"
          hideLabel
          label="Priority"
          value={issue.priority}
          onValueChange={actions.setPriority}
          options={PRIORITY_OPTIONS}
          width={200}
          xstyle={s.cardPrio}
        />
        {(issue.labels ?? []).slice(0, 2).map((label) => (
          <Chip key={label} dot={labelTint(label)}>
            {label}
          </Chip>
        ))}
        {issue.estimate > 0 && <span {...stylex.props(s.estimate)}>{issue.estimate}</span>}
      </div>
    </div>
  );
});

/* ─────────────────────────── Issue detail ────────────────────────── */

function IssueDetail({
  issueId,
  currentUserId,
  onClose,
}: {
  issueId: string;
  currentUserId: string;
  onClose: () => void;
}) {
  const users = useQuery((st) => st.all(User));
  return (
    <Suspense fallback={<aside {...stylex.props(s.detail)} />}>
      <IssueDetailLoaded issueId={issueId} users={users} currentUserId={currentUserId} onClose={onClose} />
    </Suspense>
  );
}

/** The open issue, read through the cache: an issue not cached yet suspends (a deep link). */
function IssueDetailLoaded({
  issueId,
  users,
  currentUserId,
  onClose,
}: {
  issueId: string;
  users: User[];
  currentUserId: string;
  onClose: () => void;
}) {
  const issue = useModel(Issue, issueId);

  if (!issue) {
    return (
      <aside {...stylex.props(s.detail)}>
        <EmptyState title="Issue not found" />
      </aside>
    );
  }
  return <IssueDetailBody issue={issue} users={users} currentUserId={currentUserId} onClose={onClose} />;
}

function IssueDetailBody({
  issue,
  users,
  currentUserId,
  onClose,
}: {
  issue: Issue;
  users: User[];
  currentUserId: string;
  onClose: () => void;
}) {
  const store = useSyncbase();
  const actions = useIssueActions(issue);
  const assigneeOptions: SelectOption<string>[] = [
    { value: "", label: "Unassigned", icon: <span {...stylex.props(s.avatarEmpty)} /> },
    ...users.map((u) => ({ value: u.id, label: u.name, icon: <Avatar name={u.name} tint={u.color} size={16} /> })),
  ];

  return (
    <aside {...stylex.props(s.detail)}>
      <header {...stylex.props(s.detailHeader)}>
        {issue.team && <TeamBadge team={issue.team} />}
        <span {...stylex.props(s.crumbParent)}>{issue.team?.name}</span>
        <ChevronRight size={13} {...stylex.props(s.faint)} />
        <span {...stylex.props(s.crumbTitle)}>{issue.identifier}</span>
        <span {...stylex.props(s.grow)} />
        <Tooltip content="Close" shortcut="Esc">
          <Button variant="ghost" size="sm" iconOnly aria-label="Close" onClick={onClose}>
            <X size={15} />
          </Button>
        </Tooltip>
      </header>

      <ScrollArea xstyle={s.detailScroll}>
        <div {...stylex.props(s.detailBody)}>
          <TextArea
            rows={1}
            aria-label="Title"
            xstyle={s.detailTitle}
            value={issue.title}
            onChange={(e) => {
              issue.title = e.target.value;
            }}
            onBlur={() => {
              if (issue.isDirty) void issue.save();
            }}
          />

          <div {...stylex.props(s.props)}>
            <Select label="Status" appearance="pill" value={issue.status} onValueChange={actions.setStatus} options={STATUS_OPTIONS} width={200} />
            <Select label="Priority" appearance="pill" value={issue.priority} onValueChange={actions.setPriority} options={PRIORITY_OPTIONS} width={200} />
            <Select label="Assignee" appearance="pill" value={issue.assigneeId} onValueChange={actions.setAssignee} options={assigneeOptions} width={200} />
            <div {...stylex.props(s.stepper)}>
              <button
                type="button"
                aria-label="Decrease estimate"
                {...stylex.props(s.stepperBtn)}
                onClick={() => void store.runCommand(bumpEstimate, issue, { delta: -1 })}
              >
                <Minus size={12} />
              </button>
              <span {...stylex.props(s.stepperValue)}>{issue.estimate} pts</span>
              <button
                type="button"
                aria-label="Increase estimate"
                {...stylex.props(s.stepperBtn)}
                onClick={() => void store.runCommand(bumpEstimate, issue, { delta: 1 })}
              >
                <Plus size={12} />
              </button>
            </div>
            {(issue.labels ?? []).map((label) => (
              <Chip key={label} dot={labelTint(label)} xstyle={s.propChip}>
                {label}
              </Chip>
            ))}
          </div>

          <CollaborativeDescription issue={issue} user={users.find((u) => u.id === currentUserId)} />

          <Suspense fallback={<div {...stylex.props(s.muted)}>Loading activity…</div>}>
            <Activity issue={issue} currentUserId={currentUserId} />
          </Suspense>
        </div>
      </ScrollArea>
    </aside>
  );
}

function CollaborativeDescription({ issue, user }: { issue: Issue; user: User | undefined }) {
  const { doc, version } = useCrdt<Y.Doc>(issue, "description");
  // Cursors and selections are shared on an awareness channel per issue.
  const awareness = useYjsAwareness(`linear-doc:${issue.id}`, doc);
  // `version` changes when the field's state arrives, which can be after the first render.
  useEffect(() => convertLegacyDescription(doc), [doc, version]);
  const editing = useEditingPeers(awareness);

  return (
    <section {...stylex.props(s.description)}>
      {awareness && (
        <RichTextEditor
          doc={doc}
          awareness={awareness}
          user={{ name: user?.name ?? "Someone", color: user?.color ?? "#6366f1" }}
          label="Description"
          placeholder="Add description…"
        />
      )}
      {editing.length > 0 && (
        <div {...stylex.props(s.presence)}>
          {editing.map((userId) => (
            <Avatar key={userId} name={userId} size={16} tint="#4cb782" />
          ))}
          <span>{editing.join(", ")} editing</span>
        </div>
      )}
    </section>
  );
}

function Activity({ issue, currentUserId }: { issue: Issue; currentUserId: string }) {
  const store = useSyncbase();
  const comments = useCollection(issue.comments);
  const [body, setBody] = useState("");

  const submit = async () => {
    const trimmed = body.trim();
    if (!trimmed) return;
    setBody("");
    const comment = store.create(Comment, {
      issueId: issue.id,
      teamId: issue.teamId,
      authorId: currentUserId,
      body: trimmed,
      createdAt: Date.now(),
    });
    await comment.save();
  };

  return (
    <section {...stylex.props(s.activity)}>
      <div {...stylex.props(s.activityTitle)}>Activity</div>
      {comments.map((c) => (
        <div key={c.id} {...stylex.props(s.comment)}>
          <Avatar name={c.author?.name ?? "Teammate"} tint={c.author?.color} size={20} />
          <div {...stylex.props(s.commentMain)}>
            <div {...stylex.props(s.commentMeta)}>
              <span {...stylex.props(s.commentAuthor)}>{c.author?.name ?? "Teammate"}</span>
              <span>{timeAgo(c.createdAt)}</span>
            </div>
            <div {...stylex.props(s.commentBody)}>{c.body}</div>
          </div>
        </div>
      ))}
      {comments.hasMore && (
        <div>
          <Button variant="ghost" size="sm" onClick={() => void comments.loadMore()}>
            Show more comments ({comments.length} of {comments.count})
          </Button>
        </div>
      )}
      <form
        {...stylex.props(s.composer)}
        onSubmit={(e) => {
          e.preventDefault();
          void submit();
        }}
      >
        <TextArea
          rows={2}
          placeholder="Leave a comment…"
          value={body}
          onChange={(e) => setBody(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
              e.preventDefault();
              void submit();
            }
          }}
        />
        <div {...stylex.props(s.composerFoot)}>
          <Button type="submit" size="sm" disabled={!body.trim()}>
            Comment
          </Button>
        </div>
      </form>
    </section>
  );
}

/* ───────────────────────────── Dialogs ───────────────────────────── */

function CreateIssueDialog({
  defaultTeamId,
  defaultStatus,
  teams,
  users,
  projects,
  onCreated,
}: {
  defaultTeamId: string;
  defaultStatus: LinearStatus;
  teams: Team[];
  users: User[];
  projects: Project[];
  onCreated: (id: string) => void;
}) {
  const store = useSyncbase();
  const [title, setTitle] = useState("");
  const [teamId, setTeamId] = useState(defaultTeamId);
  const [status, setStatus] = useState<LinearStatus>(defaultStatus);
  const [priority, setPriority] = useState<LinearPriority>(0);
  const [assigneeId, setAssigneeId] = useState("");
  const [projectId, setProjectId] = useState("");
  const team = teams.find((t) => t.id === teamId);

  const submit = async () => {
    if (!title.trim()) return;
    const num = 110 + Math.floor(Math.random() * 80);
    // New issues go to the top of their team's status group: a key before its first issue.
    const first = store.query(Issue).where("teamId", teamId).where("status", status).orderBy("sortKey").first({ suspend: false });
    const issue = store.create(Issue, {
      identifier: `${team?.key ?? "ISS"}-${num}`,
      title: title.trim(),
      status,
      priority,
      estimate: 0,
      sortKey: fractionalKeyBetween(null, first?.sortKey || null),
      labels: [],
      teamId,
      assigneeId,
      projectId,
    });
    await issue.save();
    onCreated(issue.id);
  };

  return (
    <DialogContent placement="top" width={640}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          void submit();
        }}
        onKeyDown={(e) => {
          if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
            e.preventDefault();
            void submit();
          }
        }}
      >
        <div {...stylex.props(s.createHead)}>
          <Select
            label="Team"
            appearance="pill"
            value={teamId}
            onValueChange={setTeamId}
            options={teams.map((t) => ({ value: t.id, label: t.key, icon: <TeamBadge team={t} /> }))}
            width={200}
          />
          <ChevronRight size={13} {...stylex.props(s.faint)} />
          <DialogTitle xstyle={s.createTitle}>New issue</DialogTitle>
        </div>
        <div {...stylex.props(s.createBody)}>
          <TextInput
            autoFocus
            appearance="title"
            placeholder="Issue title"
            value={title}
            onChange={(e) => setTitle(e.target.value)}
            xstyle={s.createTitleInput}
          />
          <TextArea rows={3} placeholder="Add description…" />
        </div>
        <div {...stylex.props(s.createProps)}>
          <Select label="Status" appearance="pill" value={status} onValueChange={setStatus} options={STATUS_OPTIONS} width={200} />
          <Select label="Priority" appearance="pill" value={priority} onValueChange={setPriority} options={PRIORITY_OPTIONS} width={200} />
          <Select
            label="Assignee"
            appearance="pill"
            value={assigneeId}
            onValueChange={setAssigneeId}
            options={[
              { value: "", label: "Assignee", icon: <span {...stylex.props(s.avatarEmpty)} /> },
              ...users.map((u) => ({ value: u.id, label: u.name, icon: <Avatar name={u.name} tint={u.color} size={16} /> })),
            ]}
            width={200}
          />
          <Select
            label="Project"
            appearance="pill"
            value={projectId}
            onValueChange={setProjectId}
            options={[
              { value: "", label: "Project", icon: <Box size={14} strokeWidth={1.75} /> },
              ...projects.map((p) => ({
                value: p.id,
                label: p.name,
                icon: <Box size={14} strokeWidth={1.75} {...stylex.props(dyn.fg(p.color))} />,
              })),
            ]}
            width={220}
          />
        </div>
        <footer {...stylex.props(s.createFoot)}>
          <span {...stylex.props(s.hint)}>
            <Kbd>⌘</Kbd>
            <Kbd>↵</Kbd> to create
          </span>
          <Button type="submit" variant="primary" disabled={!title.trim()}>
            Create issue
          </Button>
        </footer>
      </form>
    </DialogContent>
  );
}

interface PaletteEntry {
  id: string;
  label: string;
  icon: React.ReactNode;
  shortcut?: string;
  action: PaletteAction;
}

interface PaletteGroup {
  value: string;
  items: PaletteEntry[];
}

function CommandPalette({
  teams,
  projects,
  onRun,
}: {
  teams: Team[];
  projects: Project[];
  onRun: (action: PaletteAction) => void;
}) {
  const issues = useQuery((st) => st.query(Issue).orderBy("sortKey").limit(50).all());
  const groups: PaletteGroup[] = [
    {
      value: "Actions",
      items: [
        { id: "create", label: "Create new issue", icon: <SquarePen size={15} />, shortcut: "C", action: { type: "create" } },
        { id: "list", label: "Show as list", icon: <List size={15} />, shortcut: "B", action: { type: "layout", layout: "list" } },
        { id: "board", label: "Show as board", icon: <Columns3 size={15} />, shortcut: "B", action: { type: "layout", layout: "board" } },
      ],
    },
    {
      value: "Navigate",
      items: [
        ...teams.map((t) => ({
          id: `team-${t.id}`,
          label: `Go to ${t.name}`,
          icon: <TeamBadge team={t} />,
          action: { type: "team" as const, teamId: t.id },
        })),
        ...projects.map((p) => ({
          id: `project-${p.id}`,
          label: `Go to ${p.name}`,
          icon: <Box size={15} strokeWidth={1.75} {...stylex.props(dyn.fg(p.color))} />,
          action: { type: "project" as const, projectId: p.id },
        })),
      ],
    },
    {
      value: "Issues",
      items: issues.map((i) => ({
        id: `issue-${i.id}`,
        label: `${i.identifier} ${i.title}`,
        icon: <StatusIcon state={statusMeta(i.status).glyph} />,
        action: { type: "issue" as const, issueId: i.id },
      })),
    },
  ];

  return (
    <DialogContent placement="top" width={620} aria-label="Command menu">
      <Autocomplete.Root items={groups} inline open autoHighlight="always" itemToStringValue={(item: PaletteEntry) => item.label}>
        <div {...stylex.props(s.paletteInputRow)}>
          <Search size={16} {...stylex.props(s.faint)} />
          <Autocomplete.Input autoFocus placeholder="Type a command or search…" {...stylex.props(s.paletteInput)} />
          <Kbd>Esc</Kbd>
        </div>
        <Autocomplete.Empty {...stylex.props(s.paletteEmpty)}>No results</Autocomplete.Empty>
        <Autocomplete.List {...stylex.props(s.paletteList)}>
          {(group: PaletteGroup) => (
            <Autocomplete.Group key={group.value} items={group.items} {...stylex.props(s.paletteGroup)}>
              <Autocomplete.GroupLabel {...stylex.props(s.paletteGroupLabel)}>{group.value}</Autocomplete.GroupLabel>
              <Autocomplete.Collection>
                {(item: PaletteEntry) => (
                  <Autocomplete.Item
                    key={item.id}
                    value={item}
                    onClick={() => onRun(item.action)}
                    className={stateClass((st: { highlighted: boolean }) => [s.paletteItem, st.highlighted && s.paletteItemActive])}
                  >
                    <span {...stylex.props(s.paletteIcon)}>{item.icon}</span>
                    <span {...stylex.props(s.paletteLabel)}>{item.label}</span>
                    {item.shortcut && <Kbd>{item.shortcut}</Kbd>}
                  </Autocomplete.Item>
                )}
              </Autocomplete.Collection>
            </Autocomplete.Group>
          )}
        </Autocomplete.List>
      </Autocomplete.Root>
    </DialogContent>
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const MOBILE = "@media (max-width: 760px)";
/** Below this width an open issue covers the list instead of squeezing it into a sliver. */
const COMPACT = "@media (max-width: 1080px)";

const dyn = stylex.create({
  fg: (c: string) => ({ color: c }),
  tintBg: (c: string) => ({ backgroundColor: c }),
  rowTop: (px: number) => ({ transform: `translateY(${px}px)` }),
  sectionHeight: (px: number) => ({ height: px }),
});

const s = stylex.create({
  grow: { flexGrow: 1 },
  faint: { color: color.textFaint, flexShrink: 0 },
  muted: { color: color.textMuted, fontSize: text.sm },
  inlineFlex: { display: "inline-flex" },
  fullWidth: { width: "100%" },
  hideOnMobile: { display: { default: "inline-flex", [MOBILE]: "none" } },

  workspace: {
    appearance: "none",
    display: "flex",
    alignItems: "center",
    gap: 8,
    minWidth: 0,
    height: 30,
    marginLeft: -6,
    paddingInline: 6,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.text,
    cursor: "pointer",
    outline: "none",
  },
  workspaceName: { fontSize: text.md, fontWeight: 600, letterSpacing: "-0.01em" },
  headerActions: { display: "flex", alignItems: "center", gap: 4, marginLeft: "auto" },
  teamGroup: { display: "flex", flexDirection: "column", gap: 1 },
  teamSize: { fontVariantNumeric: "tabular-nums", fontWeight: 400 },
  teamBadge: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 16,
    height: 16,
    flexShrink: 0,
    borderRadius: radius.xs,
    color: "#fff",
    fontSize: 9.5,
    fontWeight: 700,
  },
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
    outline: "none",
  },
  syncPop: { width: 260, display: "flex", flexDirection: "column", gap: 10 },
  syncTitle: { fontSize: text.md, fontWeight: 600 },
  syncDesc: { marginTop: -4, color: color.textMuted, fontSize: text.sm, lineHeight: 1.5 },
  kv: {
    display: "grid",
    gridTemplateColumns: "1fr auto",
    rowGap: 6,
    margin: 0,
    paddingBlock: 10,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
    color: color.textMuted,
    fontSize: text.sm,
  },
  kvValue: { color: color.text, textAlign: "right", fontVariantNumeric: "tabular-nums" },

  crumbs: { display: "flex", alignItems: "center", gap: 8, minWidth: 0 },
  crumbIcon: { display: "inline-flex", color: color.textMuted },
  crumbParent: {
    color: color.textMuted,
    fontWeight: 500,
    whiteSpace: "nowrap",
    display: { default: "inline", [MOBILE]: "none" },
  },
  crumbTitle: { color: color.text, fontWeight: 500, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" },
  filter: { width: { default: 180, [MOBILE]: 110 } },

  stage: {
    position: "relative",
    display: "grid",
    gridTemplateColumns: "minmax(0, 1fr)",
    flexGrow: 1,
    minHeight: 0,
  },
  stageMain: { position: "relative", minWidth: 0, minHeight: 0, display: "grid" },
  stagePending: { opacity: 0.6, transitionProperty: "opacity", transitionDuration: "120ms" },
  stageWithDetail: {
    gridTemplateColumns: { default: "minmax(0, 1fr) minmax(400px, 42%)", [COMPACT]: "minmax(0, 1fr)" },
  },
  listScroll: { height: "100%" },
  listBody: { paddingBottom: 24 },
  groupRows: { position: "relative" },
  virtualRow: { position: "absolute", top: 0, left: 0, right: 0 },
  rowPlaceholder: {
    height: ROW_H,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  columnEnd: { height: 1, flexShrink: 0 },

  groupHeader: {
    position: "sticky",
    top: 0,
    zIndex: 1,
    display: "flex",
    alignItems: "center",
    gap: 10,
    height: 36,
    paddingLeft: { default: 22, [MOBILE]: 14 },
    paddingRight: { default: 14, [MOBILE]: 8 },
    backgroundColor: color.sunken,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  groupLabel: { fontSize: text.md, fontWeight: 500, color: color.text },
  count: { color: color.textFaint, fontSize: text.sm, fontVariantNumeric: "tabular-nums" },

  row: {
    display: "flex",
    alignItems: "center",
    gap: { default: 6, [MOBILE]: 4 },
    height: 40,
    paddingLeft: { default: 16, [MOBILE]: 8 },
    paddingRight: { default: 20, [MOBILE]: 12 },
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    cursor: "default",
    outline: "none",
    boxShadow: { default: null, ":focus-visible": `inset 2px 0 0 ${color.accent}` },
  },
  rowSelected: {
    backgroundColor: { default: color.selected, ":hover": color.selected },
    boxShadow: `inset 2px 0 0 ${color.accent}`,
  },
  identifier: {
    // Wide enough for a Jira key of the imported workspace (`HADOOP-12345`, `MCPE-147632`); a
    // longer one is cut with an ellipsis instead of pushing the status out of its column.
    width: "12ch",
    flexShrink: 0,
    overflow: "hidden",
    textOverflow: "ellipsis",
    color: color.textMuted,
    fontSize: text.sm,
    fontVariantNumeric: "tabular-nums",
    whiteSpace: "nowrap",
  },
  rowTitle: {
    flexGrow: 1,
    // The title gives up width first, down to a readable minimum; after that the label chips go.
    flexShrink: 1000,
    minWidth: 120,
    marginLeft: 4,
    overflow: "hidden",
    textOverflow: "ellipsis",
    whiteSpace: "nowrap",
    color: color.text,
    fontWeight: 500,
  },
  rowMeta: { display: "flex", alignItems: "center", gap: 8, flexShrink: 0, marginLeft: 8 },
  // One line of chips, clipped: a chip that does not fit wraps to a second line and is hidden whole.
  // The zero-width first child makes that true for the first chip as well.
  rowLabels: {
    display: { default: "flex", [MOBILE]: "none" },
    flexWrap: "wrap",
    justifyContent: "flex-end",
    columnGap: 8,
    rowGap: 20,
    height: 20,
    overflow: "hidden",
    flexShrink: 1,
    minWidth: 0,
    marginLeft: 12,
  },
  rowLabelsAnchor: { width: 0, height: 20 },
  estimate: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    minWidth: 20,
    height: 20,
    paddingInline: 5,
    borderRadius: radius.xs,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.textMuted,
    fontSize: text.xs,
    fontVariantNumeric: "tabular-nums",
  },
  avatarEmpty: {
    display: "inline-block",
    width: 16,
    height: 16,
    borderRadius: radius.full,
    borderWidth: 1.25,
    borderStyle: "dashed",
    borderColor: color.textFaint,
    flexShrink: 0,
  },

  board: {
    display: "flex",
    gap: 12,
    height: "100%",
    paddingBlock: 12,
    paddingInline: { default: 16, [MOBILE]: 12 },
    overflowX: "auto",
    overflowY: "hidden",
  },
  column: {
    display: "flex",
    flexDirection: "column",
    width: 300,
    flexShrink: 0,
    minHeight: 0,
  },
  columnHeader: { display: "flex", alignItems: "center", gap: 10, height: 34, paddingLeft: 6, paddingRight: 2 },
  columnBody: {
    display: "flex",
    flexDirection: "column",
    gap: 8,
    flexGrow: 1,
    minHeight: 0,
    overflowY: "auto",
    padding: 4,
    margin: -4,
  },
  card: {
    display: "flex",
    flexDirection: "column",
    gap: 8,
    padding: 12,
    borderRadius: radius.lg,
    backgroundColor: color.raised,
    boxShadow: { default: shadow.button, ":hover": `0 0 0 1px ${color.borderStrong}` },
    cursor: "default",
    outline: "none",
    transitionProperty: "box-shadow",
    transitionDuration: "120ms",
  },
  cardSelected: {
    boxShadow: { default: `0 0 0 1px ${color.borderFocus}`, ":hover": `0 0 0 1px ${color.borderFocus}` },
  },
  cardTop: { display: "flex", alignItems: "center", justifyContent: "space-between" },
  cardTitle: {
    display: "flex",
    alignItems: "flex-start",
    gap: 8,
    color: color.text,
    fontWeight: 500,
    lineHeight: 1.45,
  },
  cardFoot: { display: "flex", alignItems: "center", flexWrap: "wrap", gap: 6 },
  cardPrio: { height: 22, width: 24, paddingInline: 0, justifyContent: "center" },

  detail: {
    display: "flex",
    flexDirection: "column",
    minWidth: 0,
    minHeight: 0,
    borderLeftWidth: 1,
    borderLeftStyle: "solid",
    borderLeftColor: color.border,
    backgroundColor: color.panel,
    position: { default: "relative", [COMPACT]: "absolute" },
    inset: { default: null, [COMPACT]: 0 },
    zIndex: { default: null, [COMPACT]: 5 },
  },
  detailHeader: {
    display: "flex",
    alignItems: "center",
    gap: 8,
    height: 44,
    paddingLeft: 20,
    paddingRight: 10,
    flexShrink: 0,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  detailScroll: { flexGrow: 1, minHeight: 0 },
  detailBody: { display: "flex", flexDirection: "column", gap: 18, paddingInline: 20, paddingTop: 20, paddingBottom: 40 },
  detailTitle: {
    fieldSizing: "content",
    fontSize: text.xxl,
    fontWeight: 600,
    letterSpacing: "-0.012em",
    lineHeight: 1.35,
    color: color.text,
  },
  props: { display: "flex", flexWrap: "wrap", alignItems: "center", gap: 6, marginTop: -6 },
  propChip: { height: 26, paddingInline: 9 },
  stepper: {
    display: "inline-flex",
    alignItems: "center",
    height: 26,
    borderRadius: radius.md,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.textSecondary,
    fontSize: text.sm,
    fontWeight: 500,
  },
  stepperBtn: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 24,
    height: 24,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.sm,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.textMuted,
    cursor: "pointer",
  },
  stepperValue: { minWidth: 38, textAlign: "center", fontVariantNumeric: "tabular-nums" },
  description: { display: "flex", flexDirection: "column", gap: 8 },
  presence: { display: "flex", alignItems: "center", gap: 6, color: color.textMuted, fontSize: text.xs },

  activity: {
    display: "flex",
    flexDirection: "column",
    gap: 14,
    paddingTop: 18,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
  },
  activityTitle: { fontSize: text.md, fontWeight: 600 },
  comment: { display: "flex", gap: 10 },
  commentMain: { display: "flex", flexDirection: "column", gap: 3, minWidth: 0 },
  commentMeta: { display: "flex", alignItems: "baseline", gap: 8, color: color.textFaint, fontSize: text.xs },
  commentAuthor: { color: color.text, fontSize: text.sm, fontWeight: 500 },
  commentBody: { color: color.textSecondary, lineHeight: 1.55, whiteSpace: "pre-wrap" },
  composer: {
    display: "flex",
    flexDirection: "column",
    gap: 8,
    padding: 12,
    borderRadius: radius.lg,
    backgroundColor: color.raised,
    boxShadow: shadow.button,
  },
  composerFoot: { display: "flex", justifyContent: "flex-end" },

  createHead: { display: "flex", alignItems: "center", gap: 8, paddingInline: 16, paddingTop: 14 },
  createTitle: { color: color.textSecondary },
  createBody: { display: "flex", flexDirection: "column", gap: 10, paddingInline: 20, paddingTop: 16, paddingBottom: 8 },
  createTitleInput: { fontSize: 18 },
  createProps: { display: "flex", flexWrap: "wrap", gap: 6, paddingInline: 16, paddingBlock: 12 },
  createFoot: {
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
    gap: 12,
    paddingInline: 16,
    paddingBlock: 12,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
  },
  hint: { display: "inline-flex", alignItems: "center", gap: 4, color: color.textFaint, fontSize: text.xs },

  paletteInputRow: {
    display: "flex",
    alignItems: "center",
    gap: 12,
    height: 54,
    paddingInline: 18,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  paletteInput: {
    flexGrow: 1,
    minWidth: 0,
    borderWidth: 0,
    borderStyle: "none",
    backgroundColor: "transparent",
    color: color.text,
    fontFamily: font.sans,
    fontSize: 15,
    outline: "none",
    "::placeholder": { color: color.textFaint },
  },
  paletteList: { maxHeight: "min(400px, 60vh)", overflowY: "auto", padding: 6, outline: "none" },
  paletteGroup: { paddingBottom: 4 },
  paletteGroupLabel: { paddingInline: 12, paddingTop: 8, paddingBottom: 6, color: color.textFaint, fontSize: text.xs, fontWeight: 500 },
  paletteItem: {
    display: "flex",
    alignItems: "center",
    gap: 12,
    height: 40,
    paddingInline: 12,
    borderRadius: radius.md,
    color: color.textSecondary,
    cursor: "default",
    outline: "none",
  },
  paletteItemActive: { backgroundColor: color.active, color: color.text },
  paletteIcon: { display: "inline-flex", width: 16, justifyContent: "center", color: color.textMuted },
  paletteLabel: { flexGrow: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },
  paletteEmpty: {
    padding: { default: 24, ":empty": 0 },
    textAlign: "center",
    color: color.textMuted,
    fontSize: text.sm,
  },
});
