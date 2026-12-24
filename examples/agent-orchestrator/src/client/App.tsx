import * as stylex from "@stylexjs/stylex";
import {
  AppShell,
  Avatar,
  BootScreen,
  Button,
  Chip,
  Collapsible,
  CollapsiblePanel,
  CollapsibleTrigger,
  Dialog,
  DialogContent,
  DialogTitle,
  Dot,
  EmptyState,
  Kbd,
  NavItem,
  PanelHeader,
  Popover,
  PopoverContent,
  PopoverTrigger,
  ScrollArea,
  Select,
  type SelectOption,
  SidebarBody,
  SidebarFooter,
  SidebarHeader,
  SidebarSection,
  SidebarToggle,
  Spinner,
  SyncbaseMark,
  Tabs,
  TextArea,
  Tooltip,
  stateClass,
} from "@syncbase/ui";
import { color, font, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import { type SyncedStore, createBrowserSyncbase } from "@syncbase/client";
import {
  SyncbaseDevTools,
  SyncbaseProvider,
  useAwareness,
  useCrdt,
  useQuery,
  useSyncbase,
} from "@syncbase/react";
import {
  ArrowUp,
  Bot,
  Brain,
  ChevronRight,
  CircleAlert,
  GitBranch,
  Hand,
  PanelRight,
  Plus,
  ShieldAlert,
  Square,
  SquarePen,
  Terminal,
  TriangleAlert,
  Wrench,
} from "lucide-react";
import { Fragment, type ReactNode, Suspense, memo, useEffect, useRef, useState } from "react";
import { BrowserRouter } from "react-router";
import type * as Y from "yjs";
import {
  type AgentDriverId,
  AgentRun,
  AgentStep,
  ApprovalGate,
  ChatMessage,
  type InlineToolCall,
  ORCHESTRATOR_MODELS,
  PROJECT_GROUP,
  PROJECT_ID,
  Project,
  type RunStatus,
  type StepKind,
} from "../shared/models.ts";
import lockfile from "../../syncbase.lock.json";
import { APP_BASE, useOrchestratorRoute } from "./routes.ts";

/** Hosted demo rooms (`/<app>/r/<room>/`) each keep their own local replica. */
const ROOM_SUFFIX = (() => {
  const room = /\/r\/([^/]+)/.exec(window.location.pathname)?.[1];
  return room ? `-${room}` : "";
})();

const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_ORCHESTRATOR_URL ??
  (window.location.port === "5181"
    ? "http://127.0.0.1:8889"
    : `${window.location.origin}${APP_BASE}`);

interface DriverOption {
  id: AgentDriverId;
  label: string;
  protocol: "acp" | "cli-stream" | "local";
  available: boolean;
  command: string;
}

const FALLBACK_DRIVERS: DriverOption[] = [
  { id: "local", label: "Local Tools (built-in)", protocol: "local", available: true, command: "" },
];

const STATUS_LABEL: Record<RunStatus, string> = {
  queued: "Queued",
  running: "Running",
  waiting_approval: "Needs approval",
  done: "Done",
  failed: "Failed",
  cancelled: "Cancelled",
};

const QUICK_PROMPTS = ["Check git status", "Read DESIGN.md", "Run tests", "Spawn a builder worker"];

function driverOptions(drivers: DriverOption[]): SelectOption<AgentDriverId>[] {
  return (drivers.length > 0 ? drivers : FALLBACK_DRIVERS).map((d) => ({
    value: d.id,
    label: d.label,
    disabled: !d.available,
    icon: d.protocol === "local" ? <Terminal size={14} /> : <Bot size={14} />,
    hint: d.available ? undefined : "not installed",
  }));
}

function formatTokens(n: number): string {
  return n >= 10_000 ? `${(n / 1000).toFixed(1)}k` : n.toLocaleString();
}

/* ─────────────────────────────── App ─────────────────────────────── */

export function App() {
  const [operator] = useState(() => new URLSearchParams(window.location.search).get("user") ?? "jaap");
  const [ready, setReady] = useState(false);

  const [{ store, dispose }] = useState(() =>
    createBrowserSyncbase({
      models: ORCHESTRATOR_MODELS,
      lockfile,
      // The engine host (with the commands) runs in this worker, shared by the app's tabs.
      worker: (kind, name) =>
        kind === "shared"
          ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
          : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
      baseUrl: SERVER_URL,
      userId: operator,
      syncGroups: [PROJECT_GROUP],
      dbName: `orchestrator-${operator}${ROOM_SUFFIX}`,
    }),
  );

  useEffect(() => {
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

  if (!ready) return <BootScreen label="Connecting to orchestrator" />;

  return (
    <SyncbaseProvider store={store}>
      <BrowserRouter basename={APP_BASE}>
        <OrchestratorShell operator={operator} />
      </BrowserRouter>
      <SyncbaseDevTools />
    </SyncbaseProvider>
  );
}

function OrchestratorShell({ operator }: { operator: string }) {
  const projects = useQuery((st) => st.all(Project));
  const project = projects[0];
  const pendingGates = useQuery((st) => st.query(ApprovalGate).where("status", "pending").orderBy("createdAt").all());

  const [drivers, setDrivers] = useState<DriverOption[]>([]);
  const [defaultDriver, setDefaultDriver] = useState<AgentDriverId>("local");
  // The URL is the navigation state: `/run/<id>`.
  const { runId: selectedRunId, openRun } = useOrchestratorRoute();
  const selectRun = (id: string) => void openRun(id);
  const [showNew, setShowNew] = useState(false);

  useEffect(() => {
    void fetch(`${SERVER_URL}/api/drivers`)
      .then((r) => r.json())
      .then((d: { drivers: DriverOption[] }) => {
        setDrivers(d.drivers);
        const preferred =
          d.drivers.find((x) => x.id === "claude-acp" && x.available) ??
          d.drivers.find((x) => x.id === "claude-cli" && x.available) ??
          d.drivers.find((x) => x.id === "local");
        if (preferred) setDefaultDriver(preferred.id);
      })
      .catch(() => {});
  }, []);

  const sidebar = (
    <>
      <SidebarHeader>
        <SyncbaseMark size={20} />
        <div {...stylex.props(s.brand)}>
          <span {...stylex.props(s.brandName)}>{project?.name ?? "syncbase"}</span>
          <span {...stylex.props(s.brandBranch)}>
            <GitBranch size={11} />
            {project?.branch ?? "main"}
          </span>
        </div>
        <Tooltip content="New session">
          <Button variant="secondary" size="sm" iconOnly aria-label="New session" onClick={() => setShowNew(true)}>
            <SquarePen size={14} strokeWidth={1.75} />
          </Button>
        </Tooltip>
      </SidebarHeader>
      <SidebarBody>
        {pendingGates.length > 0 && (
          <SidebarSection>
            <NavItem
              icon={<Hand size={15} strokeWidth={1.75} {...stylex.props(s.warnFg)} />}
              label="Needs your approval"
              trailing={<Chip tone="warning">{pendingGates.length}</Chip>}
              onClick={() => selectRun(pendingGates[0]!.runId)}
            />
          </SidebarSection>
        )}
        {project && (
          <Suspense fallback={null}>
            <RunsNav project={project} selectedRunId={selectedRunId} onSelect={selectRun} />
          </Suspense>
        )}
      </SidebarBody>
      <SidebarFooter>
        <ConnectionStatus />
        <span {...stylex.props(s.grow)} />
        <Tooltip content={`Operating as @${operator}`} side="top">
          <span {...stylex.props(s.inlineFlex)}>
            <Avatar name={operator} size={22} />
          </span>
        </Tooltip>
      </SidebarFooter>
    </>
  );

  return (
    <AppShell sidebar={sidebar} sidebarWidth={256}>
      {project ? (
        <Suspense fallback={<EmptyState title="Loading session…" />}>
          <RunWorkspace
            project={project}
            selectedRunId={selectedRunId}
            operator={operator}
            drivers={drivers}
            onSelectRun={selectRun}
            onNewSession={() => setShowNew(true)}
          />
        </Suspense>
      ) : (
        <EmptyState title="No project found" />
      )}

      <Dialog open={showNew} onOpenChange={setShowNew}>
        {showNew && (
          <NewSessionDialog
            drivers={drivers}
            defaultDriver={defaultDriver}
            projectId={project?.id ?? PROJECT_ID}
            onStarted={(runId) => {
              setShowNew(false);
              selectRun(runId);
            }}
          />
        )}
      </Dialog>
    </AppShell>
  );
}

/* ───────────────────────────── Sidebar ───────────────────────────── */

function RunsNav({
  project,
  selectedRunId,
  onSelect,
}: {
  project: Project;
  selectedRunId: string | null;
  onSelect: (id: string) => void;
}) {
  const roots = useQuery((st) => rootRunsQuery(st, project.id).all());
  const fallbackId = roots[0]?.id;

  return (
    <SidebarSection title="Sessions">
      {roots.map((root) => (
        <Fragment key={root.id}>
          <RunNavItem run={root} active={(selectedRunId ?? fallbackId) === root.id} onSelect={() => onSelect(root.id)} />
          {/* The children of a run: an indexed query per root, newest first. */}
          <ChildRunNavItems parentId={root.id} selectedRunId={selectedRunId} onSelect={onSelect} />
        </Fragment>
      ))}
    </SidebarSection>
  );
}

const RunNavItem = memo(function RunNavItem({
  run,
  indent,
  active,
  onSelect,
}: {
  run: AgentRun;
  indent?: boolean;
  active: boolean;
  onSelect: () => void;
}) {
  return (
    <NavItem
      icon={<RunGlyph status={run.status} />}
      label={run.title}
      indent={indent ? 1 : 0}
      active={active}
      trailing={indent ? <span {...stylex.props(s.role)}>{run.role}</span> : undefined}
      onClick={onSelect}
    />
  );
});

/** Run state glyph: dashed ring, live spinner, amber hand, check, cross, slash. */
function RunGlyph({ status, size = 14 }: { status: RunStatus; size?: number }) {
  switch (status) {
    case "running":
      return <Spinner size={size - 2} />;
    case "queued":
      return (
        <svg width={size} height={size} viewBox="0 0 14 14" {...stylex.props(s.glyph, s.fgFaint)}>
          <circle cx="7" cy="7" r="6" fill="none" stroke="currentColor" strokeWidth="1.5" strokeDasharray="1.4 1.75" />
        </svg>
      );
    case "waiting_approval":
      return (
        <svg width={size} height={size} viewBox="0 0 14 14" {...stylex.props(s.glyph, s.warnFg)}>
          <circle cx="7" cy="7" r="6" fill="none" stroke="currentColor" strokeWidth="1.5" />
          <rect x="5" y="4.5" width="1.4" height="5" rx="0.7" fill="currentColor" />
          <rect x="7.6" y="4.5" width="1.4" height="5" rx="0.7" fill="currentColor" />
        </svg>
      );
    case "done":
      return (
        <svg width={size} height={size} viewBox="0 0 14 14" {...stylex.props(s.glyph, s.okFg)}>
          <circle cx="7" cy="7" r="6.75" fill="currentColor" />
          <path d="M4.4 7.2 6.2 9l3.5-3.7" fill="none" stroke="#fff" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
        </svg>
      );
    case "failed":
      return (
        <svg width={size} height={size} viewBox="0 0 14 14" {...stylex.props(s.glyph, s.dangerFg)}>
          <circle cx="7" cy="7" r="6.75" fill="currentColor" />
          <path d="M5 5l4 4M9 5 5 9" stroke="#fff" strokeWidth="1.5" strokeLinecap="round" />
        </svg>
      );
    case "cancelled":
      return (
        <svg width={size} height={size} viewBox="0 0 14 14" {...stylex.props(s.glyph, s.fgFaint)}>
          <circle cx="7" cy="7" r="6" fill="none" stroke="currentColor" strokeWidth="1.5" />
          <path d="M3.2 10.8 10.8 3.2" stroke="currentColor" strokeWidth="1.5" />
        </svg>
      );
  }
}

/** The project's top-level runs, newest first (indexed: projectId, parentRunId, startedAt). */
function rootRunsQuery(st: SyncedStore, projectId: string) {
  return st.query(AgentRun).where("projectId", projectId).where("parentRunId", "").orderBy("startedAt", "desc");
}

/** The runs a run started, newest first. */
function childRunsQuery(st: SyncedStore, parentId: string) {
  return st.query(AgentRun).where("parentRunId", parentId).orderBy("startedAt", "desc");
}

function ChildRunNavItems({ parentId, selectedRunId, onSelect }: { parentId: string; selectedRunId: string | null; onSelect: (id: string) => void }) {
  const children = useQuery((st) => childRunsQuery(st, parentId).all());
  return (
    <>
      {children.map((child) => (
        <RunNavItem key={child.id} run={child} indent active={selectedRunId === child.id} onSelect={() => onSelect(child.id)} />
      ))}
    </>
  );
}

function ConnectionStatus() {
  const { connectionState, headSeq, pendingCount, persistenceBackend } = useQuery((st) => ({
    connectionState: st.connectionState,
    headSeq: st.headSeq,
    pendingCount: st.pendingCount,
    persistenceBackend: st.persistenceBackend,
  }));
  const connected = connectionState === "connected";
  return (
    <Popover>
      <PopoverTrigger render={<button type="button" {...stylex.props(s.syncPill)} />}>
        <Dot tint={connected ? "#4cb782" : "#f2a65a"} size={7} />
        {connected ? "Live" : connectionState}
        {pendingCount > 0 && <span {...stylex.props(s.fgFaint)}>· {pendingCount} pending</span>}
      </PopoverTrigger>
      <PopoverContent side="top" xstyle={s.syncPop}>
        <div {...stylex.props(s.syncTitle)}>Local-first sync</div>
        <div {...stylex.props(s.syncDesc)}>
          Runs, chat, and scratchpads replicate through Syncbase. Every tab sees agent output stream in live.
        </div>
        <div {...stylex.props(s.kv)}>
          <span>Connection</span>
          <span {...stylex.props(s.kvValue)}>{connectionState}</span>
          <span>Head sequence</span>
          <span {...stylex.props(s.kvValue)}>#{headSeq}</span>
          <span>Pending mutations</span>
          <span {...stylex.props(s.kvValue)}>{pendingCount}</span>
          <span>Local storage</span>
          <span {...stylex.props(s.kvValue)}>{persistenceBackend}</span>
        </div>
      </PopoverContent>
    </Popover>
  );
}

/* ───────────────────────────── Workspace ─────────────────────────── */

function RunWorkspace({
  project,
  selectedRunId,
  operator,
  drivers,
  onSelectRun,
  onNewSession,
}: {
  project: Project;
  selectedRunId: string | null;
  operator: string;
  drivers: DriverOption[];
  onSelectRun: (id: string) => void;
  onNewSession: () => void;
}) {
  const selected = useQuery((st) => (selectedRunId ? st.get(AgentRun, selectedRunId) : undefined));
  const newestRoot = useQuery((st) => rootRunsQuery(st, project.id).first());
  const run = selected ?? newestRoot;

  if (!run) {
    return (
      <>
        <PanelHeader>
          <SidebarToggle />
        </PanelHeader>
        <EmptyState
          icon={<Bot size={28} strokeWidth={1.25} />}
          title="No agent sessions yet"
          description="Start a session to have Claude Code, Codex, or the built-in tools work on this repository."
          action={
            <Button variant="primary" size="sm" icon={<Plus size={14} />} onClick={onNewSession}>
              New session
            </Button>
          }
        />
      </>
    );
  }

  return (
    <RunView
      run={run}
      operator={operator}
      drivers={drivers}
      onSelectRun={onSelectRun}
    />
  );
}

function RunView({
  run,
  operator,
  drivers,
  onSelectRun,
}: {
  run: AgentRun;
  operator: string;
  drivers: DriverOption[];
  onSelectRun: (id: string) => void;
}) {
  const childRuns = useQuery((st) => childRunsQuery(st, run.id).all());
  const parentRun = useQuery((st) => (run.parentRunId ? st.get(AgentRun, run.parentRunId) : undefined));
  const [driver, setDriver] = useState<AgentDriverId>(run.driver);
  const [showInspector, setShowInspector] = useState(() => window.innerWidth > 1100);
  const pendingGates = useQuery((st) => st.query(ApprovalGate).where("runId", run.id).where("status", "pending").orderBy("createdAt").all());
  const live = run.status === "running" || run.status === "waiting_approval";

  useEffect(() => setDriver(run.driver), [run.id, run.driver]);

  const cancelRun = () => void fetch(`${SERVER_URL}/api/runs/${run.id}/cancel`, { method: "POST" });

  return (
      <>
        <PanelHeader>
          <SidebarToggle />
          <div {...stylex.props(s.crumbs)}>
            {parentRun && (
              <>
                <button type="button" {...stylex.props(s.crumbLink)} onClick={() => onSelectRun(parentRun.id)}>
                  {parentRun.title}
                </button>
                <ChevronRight size={13} {...stylex.props(s.fgFaint, s.noShrink)} />
              </>
            )}
            <RunGlyph status={run.status} />
            <span {...stylex.props(s.crumbTitle)}>{run.title}</span>
            <Chip xstyle={s.hideOnMobile}>{run.role}</Chip>
          </div>
          <span {...stylex.props(s.grow)} />
          <span {...stylex.props(s.usage)}>
            {formatTokens(run.tokensUsed)} tokens · ${(run.costCents / 100).toFixed(3)}
          </span>
          {live && (
            <Button size="sm" variant="danger" icon={<Square size={11} fill="currentColor" />} onClick={cancelRun}>
              Stop
            </Button>
          )}
          <Tooltip content={showInspector ? "Hide details" : "Show details"}>
            <Button
              variant="ghost"
              size="sm"
              iconOnly
              aria-label="Toggle details"
              aria-pressed={showInspector}
              onClick={() => setShowInspector((v) => !v)}
            >
              <PanelRight size={15} strokeWidth={1.75} />
            </Button>
          </Tooltip>
        </PanelHeader>

        <div {...stylex.props(s.body, showInspector && s.bodyWithInspector)}>
          <div {...stylex.props(s.chatColumn)}>
            <ScrollArea xstyle={s.chatScroll}>
              <div {...stylex.props(s.thread)}>
                <RunIntro run={run} childRuns={childRuns} onSelectRun={onSelectRun} />
                <Suspense fallback={<div {...stylex.props(s.muted)}>Loading conversation…</div>}>
                  <ChatThread run={run} />
                </Suspense>
                {pendingGates.map((gate) => (
                  <ApprovalCard key={gate.id} gate={gate} operator={operator} />
                ))}
              </div>
            </ScrollArea>
            <Composer run={run} operator={operator} driver={driver} drivers={drivers} onDriverChange={setDriver} />
          </div>
          {showInspector && <Inspector run={run} operator={operator} onClose={() => setShowInspector(false)} />}
        </div>
      </>
    );
}

function RunIntro({
  run,
  childRuns,
  onSelectRun,
}: {
  run: AgentRun;
  childRuns: AgentRun[];
  onSelectRun: (id: string) => void;
}) {
  return (
    <header {...stylex.props(s.intro)}>
      <h1 {...stylex.props(s.introTitle)}>{run.title}</h1>
      <div {...stylex.props(s.introMeta)}>
        <span>{STATUS_LABEL[run.status]}</span>
        <span>·</span>
        <span>{run.driver}</span>
        <span>·</span>
        <span>{run.modelName}</span>
        {run.externalSessionId && (
          <>
            <span>·</span>
            <span {...stylex.props(s.mono)}>{run.externalSessionId.slice(0, 8)}</span>
          </>
        )}
      </div>
      {childRuns.length > 0 && (
        <div {...stylex.props(s.workers)}>
          {childRuns.map((c) => (
            <button key={c.id} type="button" {...stylex.props(s.worker)} onClick={() => onSelectRun(c.id)}>
              <RunGlyph status={c.status} />
              <span {...stylex.props(s.workerRole)}>{c.role}</span>
              <span {...stylex.props(s.workerTitle)}>{c.title}</span>
              <ChevronRight size={13} {...stylex.props(s.fgFaint, s.noShrink)} />
            </button>
          ))}
        </div>
      )}
    </header>
  );
}

/** Messages of a chat and steps of a timeline shown at first, and added by "Show earlier". */
const HISTORY_PAGE = 50;

function ChatThread({ run }: { run: AgentRun }) {
  // The newest messages (a query of a partial model reads a page), shown oldest first.
  const [limit, setLimit] = useState(HISTORY_PAGE);
  const page = useQuery((st) => st.query(ChatMessage).where("runId", run.id).orderBy("createdAt", "desc").limit(limit).page());
  const ordered = [...page.items].reverse();
  const newest = ordered.at(-1)?.id;
  const bottomRef = useRef<HTMLDivElement | null>(null);

  // A new message scrolls into view; earlier ones loaded above do not move the view.
  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: "smooth", block: "end" });
  }, [newest]);

  if (ordered.length === 0) {
    return <div {...stylex.props(s.muted)}>Send a message to start working with this agent.</div>;
  }

  return (
    <>
      {page.hasNext && (
        <div>
          <Button variant="ghost" size="sm" onClick={() => setLimit((n) => n + HISTORY_PAGE)}>
            Show earlier messages
          </Button>
        </div>
      )}
      {ordered.map((m) => (
        <Message key={m.id} message={m} />
      ))}
      <div ref={bottomRef} />
    </>
  );
}

const Message = memo(function Message({ message }: { message: ChatMessage }) {
  const { doc } = useCrdt<Y.Doc>(message, "body");
  const body = doc.getText("content").toString();
  const streaming = message.status === "streaming";

  if (message.sender === "user") {
    return (
      <div {...stylex.props(s.userRow)}>
        <div {...stylex.props(s.userBubble)}>{body}</div>
      </div>
    );
  }

  return (
    <article {...stylex.props(s.agentMsg)}>
      <div {...stylex.props(s.agentHead)}>
        <span {...stylex.props(s.agentAvatar)}>
          <Bot size={13} />
        </span>
        <span {...stylex.props(s.agentName)}>{message.authorName || message.sender}</span>
        {streaming && <Spinner size={10} />}
      </div>
      {(message.toolCalls ?? []).length > 0 && (
        <div {...stylex.props(s.tools)}>
          {message.toolCalls.map((tc) => (
            <ToolCall key={tc.id} call={tc} />
          ))}
        </div>
      )}
      <div {...stylex.props(s.prose)}>
        <Markdown source={body} />
        {streaming && <span {...stylex.props(s.caret)} />}
      </div>
    </article>
  );
});

function ToolCall({ call }: { call: InlineToolCall }) {
  return (
    <Collapsible>
      <CollapsibleTrigger
        disabled={!call.output}
        className={stateClass((st: { open: boolean }) => [s.tool, st.open && s.toolOpen])}
      >
        <Wrench size={13} {...stylex.props(s.fgFaint, s.noShrink)} />
        <span {...stylex.props(s.toolName)}>{call.tool}</span>
        <span {...stylex.props(s.toolSummary)}>{call.summary}</span>
        {call.status === "running" ? (
          <Spinner size={11} />
        ) : call.status === "error" ? (
          <CircleAlert size={13} {...stylex.props(s.dangerFg)} />
        ) : null}
        {call.output && <ChevronRight size={13} {...stylex.props(s.fgFaint, s.chevron)} />}
      </CollapsibleTrigger>
      {call.output && (
        <CollapsiblePanel>
          <pre {...stylex.props(s.toolOutput)}>{call.output}</pre>
        </CollapsiblePanel>
      )}
    </Collapsible>
  );
}

/** Minimal, safe Markdown: paragraphs, `- ` lists, `code`, and **bold**. */
function Markdown({ source }: { source: string }) {
  const blocks: ReactNode[] = [];
  let list: string[] = [];
  let para: string[] = [];
  const flush = () => {
    if (para.length) blocks.push(<p key={blocks.length} {...stylex.props(s.p)}>{inline(para.join(" "))}</p>);
    if (list.length)
      blocks.push(
        <ul key={blocks.length} {...stylex.props(s.ul)}>
          {list.map((item, i) => (
            <li key={i}>{inline(item)}</li>
          ))}
        </ul>,
      );
    para = [];
    list = [];
  };
  for (const line of source.split("\n")) {
    const trimmed = line.trim();
    if (!trimmed) flush();
    else if (/^[-*] /.test(trimmed)) {
      if (para.length) flush();
      list.push(trimmed.slice(2));
    } else {
      if (list.length) flush();
      para.push(trimmed);
    }
  }
  flush();
  return <>{blocks}</>;
}

function inline(textValue: string): ReactNode[] {
  return textValue.split(/(\*\*[^*]+\*\*|`[^`]+`)/g).map((part, i) => {
    if (part.startsWith("`") && part.endsWith("`") && part.length > 1)
      return (
        <code key={i} {...stylex.props(s.code)}>
          {part.slice(1, -1)}
        </code>
      );
    if (part.startsWith("**") && part.endsWith("**") && part.length > 3)
      return (
        <strong key={i} {...stylex.props(s.strong)}>
          {inline(part.slice(2, -2))}
        </strong>
      );
    return <Fragment key={i}>{part}</Fragment>;
  });
}

function ApprovalCard({ gate, operator }: { gate: ApprovalGate; operator: string }) {
  const [busy, setBusy] = useState(false);
  const resolve = async (approved: boolean) => {
    setBusy(true);
    try {
      await fetch(`${SERVER_URL}/api/approvals/${gate.id}/resolve`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ approved, userId: operator }),
      });
    } finally {
      setBusy(false);
    }
  };
  return (
    <section {...stylex.props(s.approval)}>
      <div {...stylex.props(s.approvalHead)}>
        <ShieldAlert size={15} {...stylex.props(s.warnFg, s.noShrink)} />
        <span {...stylex.props(s.approvalTitle)}>{gate.title}</span>
      </div>
      <pre {...stylex.props(s.approvalCmd)}>
        <span {...stylex.props(s.fgFaint)}>$ </span>
        {gate.command}
      </pre>
      <div {...stylex.props(s.approvalActions)}>
        <Button size="sm" variant="ghost" disabled={busy} onClick={() => void resolve(false)}>
          Reject
        </Button>
        <Button size="sm" variant="primary" disabled={busy} onClick={() => void resolve(true)}>
          {busy ? "Running…" : "Approve and run"}
        </Button>
      </div>
    </section>
  );
}

function Composer({
  run,
  operator,
  driver,
  drivers,
  onDriverChange,
}: {
  run: AgentRun;
  operator: string;
  driver: AgentDriverId;
  drivers: DriverOption[];
  onDriverChange: (d: AgentDriverId) => void;
}) {
  const [input, setInput] = useState("");
  const [sending, setSending] = useState(false);

  const send = async (override?: string) => {
    const textValue = (override ?? input).trim();
    if (!textValue || sending) return;
    if (!override) setInput("");
    setSending(true);
    try {
      await fetch(`${SERVER_URL}/api/runs/${run.id}/chat`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ text: textValue, projectId: run.projectId, userId: operator, driver }),
      });
    } finally {
      setSending(false);
    }
  };

  return (
    <div {...stylex.props(s.composerWrap)}>
      <div {...stylex.props(s.suggestions)}>
        {QUICK_PROMPTS.map((qp) => (
          <button key={qp} type="button" {...stylex.props(s.suggestion)} onClick={() => void send(qp)}>
            {qp}
          </button>
        ))}
      </div>
      <form
        {...stylex.props(s.composer)}
        onSubmit={(e) => {
          e.preventDefault();
          void send();
        }}
      >
        <TextArea
          rows={2}
          aria-label="Message"
          placeholder="Ask the agent to do something…"
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter" && !e.shiftKey) {
              e.preventDefault();
              void send();
            }
          }}
          xstyle={s.composerInput}
        />
        <div {...stylex.props(s.composerBar)}>
          <Select label="Agent driver" appearance="chip" value={driver} onValueChange={onDriverChange} options={driverOptions(drivers)} width={260} xstyle={s.driverSelect} />
          <span {...stylex.props(s.grow)} />
          <span {...stylex.props(s.hint)}>
            <Kbd>↵</Kbd> send
          </span>
          <Button type="submit" variant="primary" size="sm" iconOnly aria-label="Send" disabled={sending || !input.trim()}>
            <ArrowUp size={15} strokeWidth={2} />
          </Button>
        </div>
      </form>
    </div>
  );
}

/* ───────────────────────────── Inspector ─────────────────────────── */

function Inspector({ run, operator, onClose }: { run: AgentRun; operator: string; onClose: () => void }) {
  const [tab, setTab] = useState<"scratchpad" | "timeline">("scratchpad");
  return (
    <aside {...stylex.props(s.inspector)}>
      <div {...stylex.props(s.inspectorHead)}>
        <Tabs
          value={tab}
          onValueChange={setTab}
          tabs={[
            { value: "scratchpad", label: "Scratchpad" },
            { value: "timeline", label: "Timeline" },
          ]}
        />
        <span {...stylex.props(s.grow)} />
        <Button variant="ghost" size="sm" iconOnly aria-label="Close details" onClick={onClose} xstyle={s.mobileOnly}>
          <PanelRight size={15} />
        </Button>
      </div>
      {tab === "scratchpad" ? (
        <Scratchpad run={run} operator={operator} />
      ) : (
        <Suspense fallback={<div {...stylex.props(s.muted, s.pad)}>Loading steps…</div>}>
          <Timeline run={run} />
        </Suspense>
      )}
    </aside>
  );
}

function Scratchpad({ run, operator }: { run: AgentRun; operator: string }) {
  const store = useSyncbase();
  const { doc } = useCrdt<Y.Doc>(run, "scratchpad");
  const { peers, setAwareness } = useAwareness(`run:${run.id}`);
  const yText = doc.getText("content");
  const value = yText.toString();

  const edit = (next: string) => {
    const cur = yText.toString();
    if (cur === next) return;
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
    setAwareness(new TextEncoder().encode(JSON.stringify({ user: operator })));
  };

  const others = peers.filter((p) => p.clientId !== store.clientId);

  return (
    <div {...stylex.props(s.scratch)}>
      <TextArea
        aria-label="Scratchpad"
        value={value}
        onChange={(e) => edit(e.target.value)}
        placeholder="Shared notes for this run. Everyone watching sees edits live."
        xstyle={s.scratchInput}
      />
      <div {...stylex.props(s.scratchFoot)}>
        {others.length > 0 ? (
          <>
            {others.map((p) => (
              <Avatar key={p.clientId} name={p.userId} size={16} tint="#4cb782" />
            ))}
            <span>{others.map((p) => p.userId).join(", ")} here</span>
          </>
        ) : (
          <span>Synced via Yjs CRDT</span>
        )}
      </div>
    </div>
  );
}

const STEP_ICON: Record<StepKind, ReactNode> = {
  thought: <Brain size={13} />,
  tool: <Wrench size={13} />,
  output: <Terminal size={13} />,
  steer: <ArrowUp size={13} />,
  approval: <ShieldAlert size={13} />,
  error: <TriangleAlert size={13} />,
};

function Timeline({ run }: { run: AgentRun }) {
  // The newest steps, shown oldest first.
  const [limit, setLimit] = useState(HISTORY_PAGE);
  const page = useQuery((st) => st.query(AgentStep).where("runId", run.id).orderBy("createdAt", "desc").limit(limit).page());
  const ordered = [...page.items].reverse();
  if (ordered.length === 0) return <div {...stylex.props(s.muted, s.pad)}>No steps yet.</div>;
  return (
    <ScrollArea xstyle={s.grow}>
      {page.hasNext && (
        <div {...stylex.props(s.pad)}>
          <Button variant="ghost" size="sm" onClick={() => setLimit((n) => n + HISTORY_PAGE)}>
            Show earlier steps
          </Button>
        </div>
      )}
      <ol {...stylex.props(s.timeline)}>
        {ordered.map((step) => (
          <TimelineStep key={step.id} step={step} />
        ))}
      </ol>
    </ScrollArea>
  );
}

function TimelineStep({ step }: { step: AgentStep }) {
  return (
    <li {...stylex.props(s.step)}>
      <span {...stylex.props(s.stepIcon, step.kind === "error" && s.dangerFg, step.kind === "approval" && s.warnFg)}>
        {STEP_ICON[step.kind]}
      </span>
      <div {...stylex.props(s.stepMain)}>
        <div {...stylex.props(s.stepHead)}>
          <span {...stylex.props(s.stepKind)}>{step.toolName || step.kind}</span>
          <span {...stylex.props(s.stepTime)}>
            {new Date(step.createdAt).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}
          </span>
        </div>
        <div {...stylex.props(s.stepSummary)}>{step.summary}</div>
        {step.detail && <pre {...stylex.props(s.stepDetail)}>{step.detail}</pre>}
      </div>
    </li>
  );
}

/* ───────────────────────────── Dialog ────────────────────────────── */

function NewSessionDialog({
  drivers,
  defaultDriver,
  projectId,
  onStarted,
}: {
  drivers: DriverOption[];
  defaultDriver: AgentDriverId;
  projectId: string;
  onStarted: (runId: string) => void;
}) {
  const [prompt, setPrompt] = useState("");
  const [driver, setDriver] = useState<AgentDriverId>(defaultDriver);
  const [busy, setBusy] = useState(false);

  const start = async () => {
    const textValue = prompt.trim() || "Check git status and summarize recent commits";
    setBusy(true);
    try {
      const res = await fetch(`${SERVER_URL}/api/runs/spawn`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ projectId, title: textValue.slice(0, 56), prompt: textValue, driver }),
      });
      const data = (await res.json()) as { runId: string };
      onStarted(data.runId);
    } finally {
      setBusy(false);
    }
  };

  return (
    <DialogContent placement="top" width={600}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          void start();
        }}
      >
        <div {...stylex.props(s.dialogHead)}>
          <DialogTitle>New agent session</DialogTitle>
        </div>
        <div {...stylex.props(s.dialogBody)}>
          <TextArea
            autoFocus
            rows={4}
            placeholder="What should the agent do? e.g. Audit the compaction path and open a fix"
            value={prompt}
            onChange={(e) => setPrompt(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
                e.preventDefault();
                void start();
              }
            }}
            xstyle={s.dialogPrompt}
          />
        </div>
        <footer {...stylex.props(s.dialogFoot)}>
          <Select label="Agent driver" appearance="pill" value={driver} onValueChange={setDriver} options={driverOptions(drivers)} width={260} />
          <span {...stylex.props(s.grow)} />
          <Button type="submit" variant="primary" disabled={busy} shortcut="⌘↵">
            {busy ? "Starting…" : "Start session"}
          </Button>
        </footer>
      </form>
    </DialogContent>
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const MOBILE = "@media (max-width: 760px)";

const blink = stylex.keyframes({
  "0%, 100%": { opacity: 1 },
  "50%": { opacity: 0 },
});

const s = stylex.create({
  grow: { flexGrow: 1, minHeight: 0 },
  noShrink: { flexShrink: 0 },
  inlineFlex: { display: "inline-flex" },
  muted: { color: color.textMuted, fontSize: text.sm },
  pad: { padding: 16 },
  mono: { fontFamily: font.mono, fontSize: text.xs },
  fgFaint: { color: color.textFaint },
  warnFg: { color: color.warning },
  okFg: { color: color.success },
  dangerFg: { color: color.danger },
  glyph: { display: "block", flexShrink: 0 },
  hideOnMobile: { display: { default: "inline-flex", [MOBILE]: "none" } },
  mobileOnly: { display: { default: "none", [MOBILE]: "inline-flex" } },

  brand: { display: "flex", flexDirection: "column", gap: 1, flexGrow: 1, minWidth: 0 },
  brandName: { fontSize: text.md, fontWeight: 600, letterSpacing: "-0.01em" },
  brandBranch: { display: "inline-flex", alignItems: "center", gap: 4, color: color.textFaint, fontFamily: font.mono, fontSize: text.xxs },
  role: { color: color.textFaint, fontSize: text.xxs },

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
    textTransform: "capitalize",
    cursor: "pointer",
    outline: "none",
  },
  syncPop: { width: 270, display: "flex", flexDirection: "column", gap: 10 },
  syncTitle: { fontSize: text.md, fontWeight: 600 },
  syncDesc: { marginTop: -4, color: color.textMuted, fontSize: text.sm, lineHeight: 1.5 },
  kv: {
    display: "grid",
    gridTemplateColumns: "1fr auto",
    rowGap: 6,
    paddingTop: 10,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
    color: color.textMuted,
    fontSize: text.sm,
  },
  kvValue: { color: color.text, textAlign: "right", fontVariantNumeric: "tabular-nums" },

  crumbs: { display: "flex", alignItems: "center", gap: 8, minWidth: 0 },
  crumbLink: {
    appearance: "none",
    borderWidth: 0,
    borderStyle: "none",
    padding: 0,
    backgroundColor: "transparent",
    color: { default: color.textMuted, ":hover": color.text },
    fontWeight: 500,
    whiteSpace: "nowrap",
    overflow: "hidden",
    textOverflow: "ellipsis",
    maxWidth: 220,
    cursor: "pointer",
    display: { default: "inline", [MOBILE]: "none" },
  },
  crumbTitle: { fontWeight: 500, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" },
  usage: {
    color: color.textFaint,
    fontSize: text.sm,
    fontVariantNumeric: "tabular-nums",
    whiteSpace: "nowrap",
    display: { default: "inline", [MOBILE]: "none" },
  },

  body: {
    position: "relative",
    display: "grid",
    gridTemplateColumns: "minmax(0, 1fr)",
    flexGrow: 1,
    minHeight: 0,
  },
  bodyWithInspector: {
    gridTemplateColumns: { default: "minmax(0, 1fr) 340px", [MOBILE]: "minmax(0, 1fr)" },
  },
  chatColumn: { display: "flex", flexDirection: "column", minWidth: 0, minHeight: 0 },
  chatScroll: { flexGrow: 1, minHeight: 0 },
  thread: {
    display: "flex",
    flexDirection: "column",
    gap: 22,
    width: "100%",
    maxWidth: 760,
    marginInline: "auto",
    paddingInline: { default: 28, [MOBILE]: 16 },
    paddingTop: 32,
    paddingBottom: 24,
  },

  intro: {
    display: "flex",
    flexDirection: "column",
    gap: 8,
    paddingBottom: 20,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  introTitle: { margin: 0, fontSize: text.xxl, fontWeight: 600, letterSpacing: "-0.015em", lineHeight: 1.3 },
  introMeta: { display: "flex", flexWrap: "wrap", alignItems: "center", gap: 6, color: color.textMuted, fontSize: text.sm },
  workers: { display: "flex", flexDirection: "column", gap: 1, marginTop: 8 },
  worker: {
    appearance: "none",
    display: "flex",
    alignItems: "center",
    gap: 10,
    height: 34,
    paddingInline: 10,
    marginInline: -10,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.textSecondary,
    textAlign: "left",
    cursor: "pointer",
  },
  workerRole: { width: 64, flexShrink: 0, color: color.textMuted, fontSize: text.sm, textTransform: "capitalize" },
  workerTitle: { flexGrow: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", fontWeight: 500 },

  userRow: { display: "flex", justifyContent: "flex-end" },
  userBubble: {
    maxWidth: "80%",
    paddingBlock: 9,
    paddingInline: 14,
    borderRadius: 14,
    backgroundColor: color.active,
    color: color.text,
    fontSize: text.lg,
    lineHeight: 1.55,
    whiteSpace: "pre-wrap",
  },
  agentMsg: { display: "flex", flexDirection: "column", gap: 10 },
  agentHead: { display: "flex", alignItems: "center", gap: 8 },
  agentAvatar: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 22,
    height: 22,
    borderRadius: radius.md,
    backgroundColor: color.accentSoft,
    color: color.accentFg,
  },
  agentName: { fontSize: text.md, fontWeight: 600 },
  prose: { color: color.textSecondary, fontSize: text.lg, lineHeight: 1.65 },
  p: { margin: 0, marginBottom: 10 },
  ul: { margin: 0, marginBottom: 10, paddingLeft: 20 },
  code: {
    paddingBlock: 1,
    paddingInline: 5,
    borderRadius: radius.xs,
    backgroundColor: color.hover,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.text,
    fontFamily: font.mono,
    fontSize: "0.86em",
  },
  strong: { color: color.text, fontWeight: 600 },
  caret: {
    display: "inline-block",
    width: 7,
    height: 15,
    marginLeft: 2,
    verticalAlign: "text-bottom",
    borderRadius: 1,
    backgroundColor: color.accent,
    animationName: blink,
    animationDuration: "1s",
    animationIterationCount: "infinite",
  },

  tools: { display: "flex", flexDirection: "column", gap: 4 },
  tool: {
    appearance: "none",
    display: "flex",
    alignItems: "center",
    gap: 10,
    width: "100%",
    height: 34,
    paddingInline: 12,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: color.sunken, ":hover:not(:disabled)": color.hover },
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.textSecondary,
    fontSize: text.sm,
    textAlign: "left",
    cursor: { default: "pointer", ":disabled": "default" },
  },
  toolOpen: { borderBottomLeftRadius: 0, borderBottomRightRadius: 0 },
  toolName: { fontFamily: font.mono, fontSize: text.xs, color: color.text },
  toolSummary: { flexGrow: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", color: color.textMuted },
  chevron: { flexShrink: 0, transitionProperty: "transform", transitionDuration: "120ms" },
  toolOutput: {
    margin: 0,
    maxHeight: 260,
    overflow: "auto",
    padding: 12,
    borderBottomLeftRadius: radius.md,
    borderBottomRightRadius: radius.md,
    backgroundColor: color.sunken,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.textMuted,
    fontFamily: font.mono,
    fontSize: text.xs,
    lineHeight: 1.6,
    whiteSpace: "pre-wrap",
  },

  approval: {
    display: "flex",
    flexDirection: "column",
    gap: 10,
    padding: 14,
    borderRadius: radius.lg,
    backgroundColor: color.warningSoft,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
  },
  approvalHead: { display: "flex", alignItems: "center", gap: 8 },
  approvalTitle: { fontWeight: 600 },
  approvalCmd: {
    margin: 0,
    paddingBlock: 9,
    paddingInline: 12,
    borderRadius: radius.md,
    backgroundColor: color.panel,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.text,
    fontFamily: font.mono,
    fontSize: text.xs,
    whiteSpace: "pre-wrap",
    wordBreak: "break-all",
  },
  approvalActions: { display: "flex", justifyContent: "flex-end", gap: 6 },

  composerWrap: {
    display: "flex",
    flexDirection: "column",
    gap: 8,
    width: "100%",
    maxWidth: 760,
    marginInline: "auto",
    paddingInline: { default: 28, [MOBILE]: 12 },
    paddingBottom: { default: 20, [MOBILE]: 12 },
    paddingTop: 4,
  },
  suggestions: { display: "flex", gap: 6, overflowX: "auto", scrollbarWidth: "none" },
  suggestion: {
    appearance: "none",
    flexShrink: 0,
    height: 26,
    paddingInline: 10,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.full,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: { default: color.textMuted, ":hover": color.text },
    fontSize: text.sm,
    cursor: "pointer",
  },
  composer: {
    display: "flex",
    flexDirection: "column",
    gap: 6,
    paddingTop: 12,
    paddingInline: 14,
    paddingBottom: 8,
    borderRadius: radius.xl,
    backgroundColor: color.raised,
    boxShadow: {
      default: shadow.button,
      ":focus-within": `0 0 0 1px ${color.borderFocus}, 0 0 0 4px ${color.accentSoft}`,
    },
    transitionProperty: "box-shadow",
    transitionDuration: "120ms",
  },
  composerInput: { fontSize: text.lg, lineHeight: 1.5 },
  composerBar: { display: "flex", alignItems: "center", gap: 8, marginInline: -6 },
  driverSelect: { color: color.textMuted, fontSize: text.sm, height: 26 },
  hint: {
    display: { default: "inline-flex", [MOBILE]: "none" },
    alignItems: "center",
    gap: 4,
    color: color.textFaint,
    fontSize: text.xs,
  },

  inspector: {
    display: "flex",
    flexDirection: "column",
    minWidth: 0,
    minHeight: 0,
    borderLeftWidth: 1,
    borderLeftStyle: "solid",
    borderLeftColor: color.border,
    backgroundColor: color.panel,
    position: { default: "relative", [MOBILE]: "absolute" },
    inset: { default: null, [MOBILE]: 0 },
    zIndex: { default: null, [MOBILE]: 5 },
  },
  inspectorHead: {
    display: "flex",
    alignItems: "center",
    height: 44,
    paddingInline: 10,
    flexShrink: 0,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  scratch: { display: "flex", flexDirection: "column", flexGrow: 1, minHeight: 0 },
  scratchInput: {
    flexGrow: 1,
    paddingBlock: 14,
    paddingInline: 16,
    fontFamily: font.mono,
    fontSize: text.sm,
    lineHeight: 1.7,
    color: color.textSecondary,
  },
  scratchFoot: {
    display: "flex",
    alignItems: "center",
    gap: 6,
    height: 36,
    paddingInline: 16,
    flexShrink: 0,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
    color: color.textFaint,
    fontSize: text.xs,
  },
  timeline: { listStyle: "none", margin: 0, paddingBlock: 12, paddingInline: 16 },
  step: { position: "relative", display: "flex", gap: 12, paddingBottom: 16 },
  stepIcon: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 24,
    height: 24,
    flexShrink: 0,
    borderRadius: radius.full,
    backgroundColor: color.hover,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.textMuted,
  },
  stepMain: { display: "flex", flexDirection: "column", gap: 3, minWidth: 0, flexGrow: 1, paddingTop: 3 },
  stepHead: { display: "flex", alignItems: "baseline", justifyContent: "space-between", gap: 8 },
  stepKind: { fontFamily: font.mono, fontSize: text.xs, color: color.text },
  stepTime: { color: color.textFaint, fontSize: text.xxs, fontVariantNumeric: "tabular-nums" },
  stepSummary: { color: color.textSecondary, fontSize: text.sm, lineHeight: 1.5 },
  stepDetail: {
    margin: 0,
    marginTop: 4,
    maxHeight: 160,
    overflow: "auto",
    padding: 10,
    borderRadius: radius.md,
    backgroundColor: color.sunken,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.textMuted,
    fontFamily: font.mono,
    fontSize: text.xxs,
    lineHeight: 1.6,
    whiteSpace: "pre-wrap",
  },

  dialogHead: { paddingInline: 20, paddingTop: 18 },
  dialogBody: { paddingInline: 20, paddingTop: 12, paddingBottom: 16 },
  dialogPrompt: { fontSize: text.xl, lineHeight: 1.55 },
  dialogFoot: {
    display: "flex",
    alignItems: "center",
    gap: 8,
    paddingInline: 16,
    paddingBlock: 12,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
  },
});
