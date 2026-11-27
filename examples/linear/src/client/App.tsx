import { Suspense, useEffect, useMemo, useState } from "react";
import type * as Y from "yjs";
import { SyncedStore, WebSocketSyncTransport } from "@syncbase/client";
import {
  SyncbaseProvider,
  observer,
  useAwareness,
  useCollection,
  useCrdt,
  useQuery,
  useSyncbase,
} from "@syncbase/react";
import {
  Comment,
  Cycle,
  Issue,
  LINEAR_COMMANDS,
  LINEAR_MODELS,
  type LinearPriority,
  type LinearStatus,
  Project,
  Team,
  User,
  bumpEstimate,
  moveIssueStatus,
} from "../shared/models.ts";

const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_LINEAR_URL ??
  (window.location.port === "5180"
    ? "http://127.0.0.1:8888"
    : `${window.location.origin}${window.location.pathname.replace(/\/$/, "")}`);

const STATUSES: Array<{ key: LinearStatus; label: string; icon: string; color: string }> = [
  { key: "in_progress", label: "In Progress", icon: "◑", color: "#f59e0b" },
  { key: "in_review", label: "In Review", icon: "◕", color: "#818cf8" },
  { key: "todo", label: "Todo", icon: "○", color: "#9ca3af" },
  { key: "backlog", label: "Backlog", icon: "◌", color: "#6b7280" },
  { key: "done", label: "Done", icon: "●", color: "#5e6ad2" },
];

const PRIORITIES: Record<LinearPriority, { label: string; icon: string; color: string }> = {
  0: { label: "No priority", icon: "···", color: "#6b7280" },
  1: { label: "Urgent", icon: "▲", color: "#ef4444" },
  2: { label: "High", icon: "▆", color: "#f59e0b" },
  3: { label: "Medium", icon: "▄", color: "#eab308" },
  4: { label: "Low", icon: "▂", color: "#6b7280" },
};

type ViewScope =
  | { kind: "team"; teamId: string; filter: "all" | "active" | "backlog" }
  | { kind: "cycle"; cycleId: string }
  | { kind: "project"; projectId: string };

export function App() {
  const [userHandle] = useState(() => new URLSearchParams(window.location.search).get("user") ?? "jaap");
  const [ready, setReady] = useState(false);

  const store = useMemo(() => {
    const transport = new WebSocketSyncTransport({ baseUrl: SERVER_URL, userId: userHandle });
    return new SyncedStore({
      models: LINEAR_MODELS,
      commands: LINEAR_COMMANDS,
      transport,
      userId: userHandle,
      syncGroups: ["team:eng", "team:des", "team:plt"],
      persistence: `linear-${userHandle}`,
    });
  }, [userHandle]);

  useEffect(() => {
    let cancelled = false;
    void store.connect().then(() => {
      if (!cancelled) setReady(true);
    });
    return () => {
      cancelled = true;
      store.disconnect();
    };
  }, [store]);

  if (!ready) {
    return (
      <div className="boot">
        <span className="spinner" />
        <span>Syncing Linear workspace…</span>
      </div>
    );
  }

  return (
    <SyncbaseProvider store={store}>
      <LinearWorkspace currentHandle={userHandle} />
    </SyncbaseProvider>
  );
}

const LinearWorkspace = observer(({ currentHandle }: { currentHandle: string }) => {
  const store = useSyncbase();
  const teams = useQuery((s) => s.all(Team));
  const cycles = useQuery((s) => s.all(Cycle));
  const projects = useQuery((s) => s.all(Project));
  const users = useQuery((s) => s.all(User));

  const [scope, setScope] = useState<ViewScope>({ kind: "team", teamId: "eng", filter: "all" });
  const [layout, setLayout] = useState<"list" | "board">("list");
  const [search, setSearch] = useState("");
  const [selectedIssueId, setSelectedIssueId] = useState<string | null>(null);
  const [showCreate, setShowCreate] = useState(false);
  const [showPalette, setShowPalette] = useState(false);
  const [online, setOnline] = useState(true);

  const currentUser = users.find((u) => u.handle === currentHandle) ?? users[0];

  // Global Linear-style keyboard shortcuts: Cmd/Ctrl+K, C to create, Escape to close.
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const target = e.target as HTMLElement | null;
      const inInput =
        target?.tagName === "INPUT" ||
        target?.tagName === "TEXTAREA" ||
        target?.tagName === "SELECT";
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setShowPalette((v) => !v);
        return;
      }
      if (e.key === "Escape") {
        setShowPalette(false);
        setShowCreate(false);
        return;
      }
      if (!inInput && e.key.toLowerCase() === "c" && !e.metaKey && !e.ctrlKey) {
        e.preventDefault();
        setShowCreate(true);
      }
      if (!inInput && e.key.toLowerCase() === "b" && !e.metaKey && !e.ctrlKey) {
        e.preventDefault();
        setLayout((l) => (l === "list" ? "board" : "list"));
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const toggleOnline = async () => {
    if (online) {
      store.disconnect();
      setOnline(false);
    } else {
      await store.connect();
      setOnline(true);
    }
  };

  return (
    <div className="linear-shell">
      <aside className="sidebar">
        <div className="ws-header">
          <div className="ws-logo">S</div>
          <div className="ws-title">
            <strong>Syncbase</strong>
            <span className="ws-sub">Linear Clone</span>
          </div>
          <button
            type="button"
            className="icon-btn"
            title="New issue (C)"
            onClick={() => setShowCreate(true)}
          >
            ✎
          </button>
        </div>

        <button
          type="button"
          className="cmd-trigger"
          onClick={() => setShowPalette(true)}
        >
          <span>Search or jump…</span>
          <kbd>⌘K</kbd>
        </button>

        <div className="nav-section">
          <div className="nav-heading">Your Teams</div>
          {teams.map((team) => {
            const isSelected = scope.kind === "team" && scope.teamId === team.id;
            return (
              <div key={team.id} className="team-group">
                <button
                  type="button"
                  className={`nav-item ${isSelected && scope.filter === "all" ? "active" : ""}`}
                  onClick={() => {
                    setScope({ kind: "team", teamId: team.id, filter: "all" });
                    setSelectedIssueId(null);
                  }}
                >
                  <span className="team-icon" style={{ color: team.color }}>
                    {team.icon}
                  </span>
                  <span className="nav-label">{team.name}</span>
                  <span className="nav-key">{team.key}</span>
                </button>
                {isSelected && (
                  <div className="sub-nav">
                    <button
                      type="button"
                      className={`sub-item ${scope.filter === "active" ? "active" : ""}`}
                      onClick={() => setScope({ kind: "team", teamId: team.id, filter: "active" })}
                    >
                      Active
                    </button>
                    <button
                      type="button"
                      className={`sub-item ${scope.filter === "backlog" ? "active" : ""}`}
                      onClick={() => setScope({ kind: "team", teamId: team.id, filter: "backlog" })}
                    >
                      Backlog
                    </button>
                  </div>
                )}
              </div>
            );
          })}
        </div>

        <div className="nav-section">
          <div className="nav-heading">Cycles</div>
          {cycles.map((c) => (
            <button
              key={c.id}
              type="button"
              className={`nav-item ${scope.kind === "cycle" && scope.cycleId === c.id ? "active" : ""}`}
              onClick={() => {
                setScope({ kind: "cycle", cycleId: c.id });
                setSelectedIssueId(null);
              }}
            >
              <span className="cycle-dot" data-active={c.active} />
              <span className="nav-label">{c.name}</span>
              <span className="nav-key">{c.active ? "Active" : ""}</span>
            </button>
          ))}
        </div>

        <div className="nav-section">
          <div className="nav-heading">Projects</div>
          {projects.map((p) => (
            <button
              key={p.id}
              type="button"
              className={`nav-item ${scope.kind === "project" && scope.projectId === p.id ? "active" : ""}`}
              onClick={() => {
                setScope({ kind: "project", projectId: p.id });
                setSelectedIssueId(null);
              }}
            >
              <span className="proj-dot" style={{ background: p.color }} />
              <span className="nav-label">{p.name}</span>
            </button>
          ))}
        </div>

        <div className="sidebar-footer">
          <button
            type="button"
            className={`sync-pill ${online ? "online" : "offline"}`}
            onClick={() => void toggleOnline()}
          >
            <span className="dot" />
            {online ? `Synced · #${store.headSeq}` : "Offline · optimistic"}
          </button>
          <span className="user-tag">@{currentUser?.handle ?? currentHandle}</span>
        </div>
      </aside>

      <main className="content">
        <header className="view-bar">
          <ScopeHeader scope={scope} teams={teams} cycles={cycles} projects={projects} />
          <div className="view-controls">
            <input
              className="filter-input"
              placeholder="Filter issues…"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
            <div className="segmented">
              <button
                type="button"
                className={layout === "list" ? "active" : ""}
                onClick={() => setLayout("list")}
              >
                List
              </button>
              <button
                type="button"
                className={layout === "board" ? "active" : ""}
                onClick={() => setLayout("board")}
              >
                Board
              </button>
            </div>
            <button
              type="button"
              className="primary-btn"
              onClick={() => setShowCreate(true)}
            >
              + Issue
            </button>
          </div>
        </header>

        <div className={`workspace-stage ${selectedIssueId ? "with-detail" : ""}`}>
          <Suspense
            fallback={
              <div className="loading-pane">
                Hydrating partial slice from R2 segments…
              </div>
            }
          >
            <IssuesView
              scope={scope}
              layout={layout}
              search={search}
              selectedIssueId={selectedIssueId}
              onSelectIssue={setSelectedIssueId}
            />
          </Suspense>

          {selectedIssueId && (
            <IssueDetailPanel
              issueId={selectedIssueId}
              currentUserId={currentUser?.id ?? "u-jaap"}
              onClose={() => setSelectedIssueId(null)}
            />
          )}
        </div>
      </main>

      {showCreate && (
        <CreateIssueModal
          defaultTeamId={scope.kind === "team" ? scope.teamId : "eng"}
          teams={teams}
          users={users}
          projects={projects}
          onClose={() => setShowCreate(false)}
          onCreated={(id) => {
            setShowCreate(false);
            setSelectedIssueId(id);
          }}
        />
      )}

      {showPalette && (
        <CommandPalette
          teams={teams}
          projects={projects}
          onClose={() => setShowPalette(false)}
          onRun={(action) => {
            setShowPalette(false);
            if (action.type === "create") setShowCreate(true);
            if (action.type === "board") setLayout("board");
            if (action.type === "list") setLayout("list");
            if (action.type === "team") {
              setScope({ kind: "team", teamId: action.teamId, filter: "all" });
              setSelectedIssueId(null);
            }
            if (action.type === "project") {
              setScope({ kind: "project", projectId: action.projectId });
              setSelectedIssueId(null);
            }
          }}
        />
      )}
    </div>
  );
});

function ScopeHeader({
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
  if (scope.kind === "team") {
    const t = teams.find((x) => x.id === scope.teamId);
    return (
      <div className="scope-title">
        <span style={{ color: t?.color }}>{t?.icon}</span>
        <h1>{t?.name ?? "Team"}</h1>
        {scope.filter !== "all" && <span className="scope-chip">{scope.filter}</span>}
      </div>
    );
  }
  if (scope.kind === "cycle") {
    const c = cycles.find((x) => x.id === scope.cycleId);
    return (
      <div className="scope-title">
        <h1>{c?.name ?? "Cycle"}</h1>
        <span className="scope-chip">{c?.rangeLabel}</span>
      </div>
    );
  }
  const p = projects.find((x) => x.id === scope.projectId);
  return (
    <div className="scope-title">
      <span className="proj-dot" style={{ background: p?.color }} />
      <h1>{p?.name ?? "Project"}</h1>
      <span className="scope-chip">{p?.targetDate}</span>
    </div>
  );
}

function IssuesView({
  scope,
  layout,
  search,
  selectedIssueId,
  onSelectIssue,
}: {
  scope: ViewScope;
  layout: "list" | "board";
  search: string;
  selectedIssueId: string | null;
  onSelectIssue: (id: string) => void;
}) {
  const store = useSyncbase();
  const collection =
    scope.kind === "team"
      ? store.where(Issue, "teamId", scope.teamId)
      : scope.kind === "cycle"
        ? store.where(Issue, "cycleId", scope.cycleId)
        : store.where(Issue, "projectId", scope.projectId);

  const rawIssues = useCollection(collection);
  const q = search.trim().toLowerCase();

  const filtered = rawIssues
    .filter((i) => {
      if (scope.kind === "team" && scope.filter === "active") {
        if (i.status === "backlog" || i.status === "done" || i.status === "canceled") return false;
      }
      if (scope.kind === "team" && scope.filter === "backlog" && i.status !== "backlog") {
        return false;
      }
      if (q && !i.title.toLowerCase().includes(q) && !i.identifier.toLowerCase().includes(q)) {
        return false;
      }
      return true;
    })
    .sort((a, b) => a.sortOrder - b.sortOrder);

  if (layout === "board") {
    return (
      <div className="board-view">
        {STATUSES.map((col) => {
          const items = filtered.filter((i) => i.status === col.key);
          return (
            <div key={col.key} className="board-col">
              <div className="board-col-header">
                <span style={{ color: col.color }}>{col.icon}</span>
                <span>{col.label}</span>
                <span className="col-count">{items.length}</span>
              </div>
              <div className="board-col-body">
                {items.map((issue) => (
                  <BoardCard
                    key={issue.id}
                    issue={issue}
                    selected={selectedIssueId === issue.id}
                    onSelect={() => onSelectIssue(issue.id)}
                  />
                ))}
              </div>
            </div>
          );
        })}
      </div>
    );
  }

  return (
    <div className="list-view">
      {STATUSES.map((group) => {
        const items = filtered.filter((i) => i.status === group.key);
        if (items.length === 0) return null;
        return (
          <div key={group.key} className="status-group">
            <div className="group-header">
              <span style={{ color: group.color }}>{group.icon}</span>
              <span>{group.label}</span>
              <span className="col-count">{items.length}</span>
            </div>
            {items.map((issue) => (
              <IssueListRow
                key={issue.id}
                issue={issue}
                selected={selectedIssueId === issue.id}
                onSelect={() => onSelectIssue(issue.id)}
              />
            ))}
          </div>
        );
      })}
      {filtered.length === 0 && <div className="loading-pane">No matching issues</div>}
    </div>
  );
}

const IssueListRow = observer(
  ({ issue, selected, onSelect }: { issue: Issue; selected: boolean; onSelect: () => void }) => {
    const store = useSyncbase();
    const prio = PRIORITIES[issue.priority] ?? PRIORITIES[0];
    const st = STATUSES.find((s) => s.key === issue.status) ?? STATUSES[2]!;
    const assignee = issue.assignee;

    const cycleStatus = async (e: React.MouseEvent) => {
      e.stopPropagation();
      const idx = STATUSES.findIndex((s) => s.key === issue.status);
      const next = STATUSES[(idx + 1) % STATUSES.length]!.key;
      await store.runCommand(moveIssueStatus, issue, { status: next });
    };

    return (
      <div className={`issue-row ${selected ? "selected" : ""}`} onClick={onSelect}>
        <span className="prio-icon" style={{ color: prio.color }} title={prio.label}>
          {prio.icon}
        </span>
        <span className="id-col">{issue.identifier}</span>
        <button
          type="button"
          className="status-icon-btn"
          style={{ color: st.color }}
          title={`Status: ${st.label} (click to advance)`}
          onClick={(e) => void cycleStatus(e)}
        >
          {st.icon}
        </button>
        <span className="title-col">{issue.title}</span>
        <div className="labels-col">
          {(issue.labels ?? []).slice(0, 2).map((lbl) => (
            <span key={lbl} className="label-chip">
              {lbl}
            </span>
          ))}
        </div>
        {issue.estimate > 0 && <span className="est-pill">{issue.estimate}pt</span>}
        {assignee && (
          <span
            className="avatar-dot"
            style={{ background: assignee.color }}
            title={assignee.name}
          >
            {assignee.name[0]}
          </span>
        )}
      </div>
    );
  },
);

const BoardCard = observer(
  ({ issue, selected, onSelect }: { issue: Issue; selected: boolean; onSelect: () => void }) => {
    const store = useSyncbase();
    const prio = PRIORITIES[issue.priority] ?? PRIORITIES[0];
    const assignee = issue.assignee;

    const advance = async (e: React.MouseEvent) => {
      e.stopPropagation();
      const idx = STATUSES.findIndex((s) => s.key === issue.status);
      const next = STATUSES[(idx + 1) % STATUSES.length]!.key;
      await store.runCommand(moveIssueStatus, issue, { status: next });
    };

    return (
      <div className={`board-card ${selected ? "selected" : ""}`} onClick={onSelect}>
        <div className="board-card-top">
          <span className="id-col">{issue.identifier}</span>
          {assignee && (
            <span className="avatar-dot" style={{ background: assignee.color }}>
              {assignee.name[0]}
            </span>
          )}
        </div>
        <div className="board-card-title">{issue.title}</div>
        <div className="board-card-foot">
          <span className="prio-icon" style={{ color: prio.color }}>
            {prio.icon} {prio.label}
          </span>
          <button
            type="button"
            className="mini-move-btn"
            onClick={(e) => void advance(e)}
            title="Move to next column"
          >
            →
          </button>
        </div>
      </div>
    );
  },
);

const IssueDetailPanel = observer(
  ({
    issueId,
    currentUserId,
    onClose,
  }: {
    issueId: string;
    currentUserId: string;
    onClose: () => void;
  }) => {
    const store = useSyncbase();
    const issue = store.get(Issue, issueId);
    const users = useQuery((s) => s.all(User));

    if (!issue) {
      return (
        <aside className="detail-drawer">
          <div className="loading-pane">Issue not found</div>
        </aside>
      );
    }

    return (
      <aside className="detail-drawer">
        <div className="detail-top">
          <span className="id-col">{issue.identifier}</span>
          <button type="button" className="icon-btn" onClick={onClose}>
            ✕
          </button>
        </div>

        <input
          className="detail-title"
          value={issue.title}
          onChange={(e) => {
            issue.title = e.target.value;
          }}
          onBlur={() => {
            if (issue.isDirty) void issue.save();
          }}
        />

        <div className="props-grid">
          <label>
            Status
            <select
              value={issue.status}
              onChange={(e) =>
                void store.runCommand(moveIssueStatus, issue, {
                  status: e.target.value as LinearStatus,
                })
              }
            >
              {STATUSES.map((s) => (
                <option key={s.key} value={s.key}>
                  {s.label}
                </option>
              ))}
            </select>
          </label>
          <label>
            Priority
            <select
              value={issue.priority}
              onChange={(e) => {
                issue.priority = Number(e.target.value) as LinearPriority;
                void issue.save();
              }}
            >
              {([0, 1, 2, 3, 4] as LinearPriority[]).map((p) => (
                <option key={p} value={p}>
                  {PRIORITIES[p].label}
                </option>
              ))}
            </select>
          </label>
          <label>
            Assignee
            <select
              value={issue.assigneeId}
              onChange={(e) => {
                issue.assigneeId = e.target.value;
                void issue.save();
              }}
            >
              <option value="">Unassigned</option>
              {users.map((u) => (
                <option key={u.id} value={u.id}>
                  {u.name}
                </option>
              ))}
            </select>
          </label>
          <label>
            Estimate
            <div className="est-stepper">
              <button
                type="button"
                onClick={() => void store.runCommand(bumpEstimate, issue, { delta: -1 })}
              >
                −
              </button>
              <span>{issue.estimate} pt</span>
              <button
                type="button"
                onClick={() => void store.runCommand(bumpEstimate, issue, { delta: 1 })}
              >
                +
              </button>
            </div>
          </label>
        </div>

        <CollaborativeSpec issue={issue} />

        <Suspense fallback={<div className="loading-pane">Loading comments…</div>}>
          <CommentsSection issue={issue} currentUserId={currentUserId} />
        </Suspense>
      </aside>
    );
  },
);

const CollaborativeSpec = observer(({ issue }: { issue: Issue }) => {
  const store = useSyncbase();
  const { doc } = useCrdt<Y.Doc>(issue, "description");
  const { peers, setAwareness } = useAwareness(`linear-doc:${issue.id}`);
  const yText = doc.getText("content");
  const text = yText.toString();

  const updateText = (next: string) => {
    const cur = yText.toString();
    if (cur === next) return;
    let s = 0;
    while (s < cur.length && s < next.length && cur[s] === next[s]) s++;
    let eOld = cur.length;
    let eNew = next.length;
    while (eOld > s && eNew > s && cur[eOld - 1] === next[eNew - 1]) {
      eOld--;
      eNew--;
    }
    doc.transact(() => {
      if (eOld > s) yText.delete(s, eOld - s);
      if (eNew > s) yText.insert(s, next.slice(s, eNew));
    });
  };

  const otherPeers = peers.filter((p) => p.clientId !== store.clientId);

  return (
    <div className="spec-box">
      <div className="spec-head">
        <span>Description (Yjs CRDT)</span>
        {otherPeers.length > 0 && (
          <span className="presence-chip">
            {otherPeers.map((p) => p.userId).join(", ")} editing
          </span>
        )}
      </div>
      <textarea
        className="spec-editor"
        rows={6}
        value={text}
        onChange={(e) => {
          updateText(e.target.value);
          setAwareness(new TextEncoder().encode(JSON.stringify({ pos: e.target.selectionStart })));
        }}
        placeholder="Add description…"
      />
    </div>
  );
});

function CommentsSection({ issue, currentUserId }: { issue: Issue; currentUserId: string }) {
  const store = useSyncbase();
  const comments = useCollection(issue.comments);
  const [body, setBody] = useState("");

  const addComment = async (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = body.trim();
    if (!trimmed) return;
    setBody("");
    const c = store.create(Comment, {
      issueId: issue.id,
      teamId: issue.teamId,
      authorId: currentUserId,
      body: trimmed,
      createdAt: Date.now(),
    });
    await c.save();
  };

  return (
    <div className="comments-box">
      <div className="spec-head">
        <span>Activity ({comments.length})</span>
      </div>
      <div className="comment-list">
        {comments
          .slice()
          .sort((a, b) => a.createdAt - b.createdAt)
          .map((c) => (
            <div key={c.id} className="comment-item">
              <div className="comment-author">{c.author?.name ?? "Teammate"}</div>
              <div className="comment-body">{c.body}</div>
            </div>
          ))}
      </div>
      <form className="comment-form" onSubmit={(e) => void addComment(e)}>
        <input
          placeholder="Leave a comment…"
          value={body}
          onChange={(e) => setBody(e.target.value)}
        />
        <button type="submit">Post</button>
      </form>
    </div>
  );
}

function CreateIssueModal({
  defaultTeamId,
  teams,
  users,
  projects,
  onClose,
  onCreated,
}: {
  defaultTeamId: string;
  teams: Team[];
  users: User[];
  projects: Project[];
  onClose: () => void;
  onCreated: (id: string) => void;
}) {
  const store = useSyncbase();
  const [title, setTitle] = useState("");
  const [teamId, setTeamId] = useState(defaultTeamId);
  const [priority, setPriority] = useState<LinearPriority>(2);
  const [assigneeId, setAssigneeId] = useState(users[0]?.id ?? "");
  const [projectId, setProjectId] = useState(projects[0]?.id ?? "");

  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!title.trim()) return;
    const team = teams.find((t) => t.id === teamId);
    const num = 110 + Math.floor(Math.random() * 80);
    const issue = store.create(Issue, {
      identifier: `${team?.key ?? "ISS"}-${num}`,
      title: title.trim(),
      status: "todo",
      priority,
      estimate: 3,
      sortOrder: Date.now() % 10000,
      labels: ["new"],
      teamId,
      assigneeId,
      projectId,
    });
    await issue.save();
    onCreated(issue.id);
  };

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <form className="modal" onClick={(e) => e.stopPropagation()} onSubmit={(e) => void submit(e)}>
        <div className="modal-head">
          <strong>New issue</strong>
          <button type="button" className="icon-btn" onClick={onClose}>
            ✕
          </button>
        </div>
        <input
          autoFocus
          className="modal-title-input"
          placeholder="Issue title"
          value={title}
          onChange={(e) => setTitle(e.target.value)}
        />
        <div className="modal-row">
          <select value={teamId} onChange={(e) => setTeamId(e.target.value)}>
            {teams.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name}
              </option>
            ))}
          </select>
          <select
            value={priority}
            onChange={(e) => setPriority(Number(e.target.value) as LinearPriority)}
          >
            {([0, 1, 2, 3, 4] as LinearPriority[]).map((p) => (
              <option key={p} value={p}>
                {PRIORITIES[p].label}
              </option>
            ))}
          </select>
          <select value={assigneeId} onChange={(e) => setAssigneeId(e.target.value)}>
            {users.map((u) => (
              <option key={u.id} value={u.id}>
                {u.name}
              </option>
            ))}
          </select>
          <select value={projectId} onChange={(e) => setProjectId(e.target.value)}>
            <option value="">No project</option>
            {projects.map((p) => (
              <option key={p.id} value={p.id}>
                {p.name}
              </option>
            ))}
          </select>
        </div>
        <div className="modal-foot">
          <button type="submit" className="primary-btn">
            Create issue
          </button>
        </div>
      </form>
    </div>
  );
}

function CommandPalette({
  teams,
  projects,
  onClose,
  onRun,
}: {
  teams: Team[];
  projects: Project[];
  onClose: () => void;
  onRun: (
    action:
      | { type: "create" }
      | { type: "board" }
      | { type: "list" }
      | { type: "team"; teamId: string }
      | { type: "project"; projectId: string },
  ) => void;
}) {
  const [query, setQuery] = useState("");
  const entries = [
    { label: "Create new issue", shortcut: "C", action: { type: "create" as const } },
    { label: "Switch to Kanban board", shortcut: "B", action: { type: "board" as const } },
    { label: "Switch to List view", shortcut: "B", action: { type: "list" as const } },
    ...teams.map((t) => ({
      label: `Go to team: ${t.name}`,
      shortcut: t.key,
      action: { type: "team" as const, teamId: t.id },
    })),
    ...projects.map((p) => ({
      label: `Go to project: ${p.name}`,
      shortcut: "PRJ",
      action: { type: "project" as const, projectId: p.id },
    })),
  ].filter((e) => e.label.toLowerCase().includes(query.toLowerCase()));

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="palette" onClick={(e) => e.stopPropagation()}>
        <input
          autoFocus
          placeholder="Type a command or search…"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
        />
        <div className="palette-list">
          {entries.map((entry, idx) => (
            <button
              key={idx}
              type="button"
              className="palette-item"
              onClick={() => onRun(entry.action)}
            >
              <span>{entry.label}</span>
              <kbd>{entry.shortcut}</kbd>
            </button>
          ))}
        </div>
      </div>
    </div>
  );
}
