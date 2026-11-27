import { Suspense, useEffect, useMemo, useState } from "react";
import type * as Y from "yjs";
import {
  SyncedStore,
  WebSocketSyncTransport,
} from "@syncbase/client";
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
  ISSUES_COMMANDS,
  ISSUES_MODELS,
  Issue,
  type IssueStatus,
  Team,
  upvoteIssue,
} from "../shared/models.ts";

const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_SYNCBASE_URL ??
  (window.location.port === "5179"
    ? "http://127.0.0.1:8787"
    : `${window.location.origin}${window.location.pathname.replace(/\/$/, "")}`);

const STATUS_LABEL: Record<IssueStatus, string> = {
  backlog: "Backlog",
  in_progress: "In Progress",
  done: "Done",
};

const NEXT_STATUS: Record<IssueStatus, IssueStatus> = {
  backlog: "in_progress",
  in_progress: "done",
  done: "backlog",
};

interface EngineStats {
  manifest: { generation: number; headSeq: number; segments: Array<{ id: string; level: number; byteSize: number; rowCount: number }> };
  walSize: number;
  r2RangeReads: number;
  r2FullReads: number;
  r2BytesRead: number;
  sequencerRpcCount: number;
}

function getInitialUser(): { userId: string; syncGroups: string[] } {
  const params = new URLSearchParams(window.location.search);
  const userId = params.get("user") ?? "alice";
  const syncGroups =
    userId === "carol"
      ? ["team:design"]
      : ["team:eng", "team:design", "team:infra"];
  return { userId, syncGroups };
}

export function App() {
  const [{ userId, syncGroups }] = useState(getInitialUser);
  const [ready, setReady] = useState(false);

  const store = useMemo(() => {
    const transport = new WebSocketSyncTransport({ baseUrl: SERVER_URL, userId });
    return new SyncedStore({
      models: ISSUES_MODELS,
      commands: ISSUES_COMMANDS,
      transport,
      userId,
      syncGroups,
      persistence: `issues-${userId}`,
    });
  }, [userId, syncGroups]);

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
      <div className="boot-screen">
        <div className="boot-spinner" />
        <span>Bootstrapping workspace from R2 segments…</span>
      </div>
    );
  }

  return (
    <SyncbaseProvider store={store}>
      <WorkspaceShell userId={userId} />
    </SyncbaseProvider>
  );
}

const WorkspaceShell = observer(({ userId }: { userId: string }) => {
  const store = useSyncbase();
  const teams = useQuery((s) => s.all(Team));
  const [selectedTeamId, setSelectedTeamId] = useState<string>(
    () => (userId === "carol" ? "design" : "eng"),
  );
  const [selectedIssueId, setSelectedIssueId] = useState<string | null>(null);
  const [online, setOnline] = useState(true);
  const [stats, setStats] = useState<EngineStats | null>(null);
  const [compacting, setCompacting] = useState(false);

  const activeTeam =
    teams.find((t) => t.id === selectedTeamId) ?? teams[0];

  const refreshStats = async () => {
    try {
      const res = await fetch(`${SERVER_URL}/api/stats`);
      if (res.ok) setStats((await res.json()) as EngineStats);
    } catch {
      // ignore when offline
    }
  };

  useEffect(() => {
    void refreshStats();
    const timer = setInterval(() => void refreshStats(), 2000);
    return () => clearInterval(timer);
  }, []);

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

  const triggerCompact = async () => {
    setCompacting(true);
    try {
      await fetch(`${SERVER_URL}/api/compact`, { method: "POST" });
      await refreshStats();
    } finally {
      setCompacting(false);
    }
  };

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <span className="brand-dot" />
          <strong>Syncbase</strong>
          <span className="badge-subtle">Rust/WASM + DO + R2</span>
        </div>

        <div className="topbar-controls">
          <div className="user-pill" title="Add ?user=bob or ?user=carol in another tab">
            <span className="avatar">{userId[0]?.toUpperCase()}</span>
            <span>{userId}</span>
          </div>
          <button
            type="button"
            className={`status-btn ${online ? "is-online" : "is-offline"}`}
            onClick={() => void toggleOnline()}
          >
            <span className="dot" />
            {online ? "Online" : "Offline (optimistic)"}
          </button>
          <button
            type="button"
            className="action-btn"
            disabled={compacting || !online}
            onClick={() => void triggerCompact()}
          >
            {compacting ? "Compacting…" : "Flush & Compact"}
          </button>
        </div>
      </header>

      <div className="workspace-body">
        <aside className="sidebar">
          <div className="sidebar-heading">Teams (Sync Groups)</div>
          <nav className="team-list">
            {teams.map((team) => {
              const allowed = store.syncGroups.includes(`team:${team.id}`);
              const active = activeTeam?.id === team.id;
              return (
                <button
                  key={team.id}
                  type="button"
                  className={`team-item ${active ? "active" : ""}`}
                  onClick={() => {
                    setSelectedTeamId(team.id);
                    setSelectedIssueId(null);
                  }}
                >
                  <span className="team-swatch" style={{ background: team.color }} />
                  <span className="team-name">{team.name}</span>
                  <span className="team-key">{allowed ? team.key : "locked"}</span>
                </button>
              );
            })}
          </nav>

          {stats && (
            <div className="inspector-card">
              <div className="sidebar-heading">Engine Telemetry</div>
              <div className="metric-row">
                <span>Head seq</span>
                <code>#{stats.manifest.headSeq}</code>
              </div>
              <div className="metric-row">
                <span>R2 segments</span>
                <code>{stats.manifest.segments.length} (gen {stats.manifest.generation})</code>
              </div>
              <div className="metric-row">
                <span>R2 range reads</span>
                <code>{stats.r2RangeReads}</code>
              </div>
              <div className="metric-row">
                <span>Hot WAL tail</span>
                <code>{stats.walSize} ops</code>
              </div>
              <div className="metric-row">
                <span>Pending local</span>
                <code>{store.engine.pendingMutations().length}</code>
              </div>
            </div>
          )}
        </aside>

        <main className="main-pane">
          {activeTeam ? (
            <Suspense
              fallback={
                <div className="suspense-fallback">
                  Hydrating partial slice <code>team:{activeTeam.id}</code> via R2 range reads…
                </div>
              }
            >
              <TeamIssuesPane
                team={activeTeam}
                selectedIssueId={selectedIssueId}
                onSelectIssue={setSelectedIssueId}
              />
            </Suspense>
          ) : (
            <div className="empty-state">Select a team</div>
          )}
        </main>
      </div>
    </div>
  );
});

function TeamIssuesPane({
  team,
  selectedIssueId,
  onSelectIssue,
}: {
  team: Team;
  selectedIssueId: string | null;
  onSelectIssue: (id: string | null) => void;
}) {
  const store = useSyncbase();
  // Triggers partial load + React Suspense on first open of any team!
  const issues = useCollection(team.issues);
  const [newTitle, setNewTitle] = useState("");

  const activeIssue =
    issues.find((i) => i.id === selectedIssueId) ?? issues[0] ?? null;

  const createIssue = async (e: React.FormEvent) => {
    e.preventDefault();
    const title = newTitle.trim();
    if (!title) return;
    setNewTitle("");
    const num = 100 + issues.length + Math.floor(Math.random() * 90);
    const issue = store.create(Issue, {
      identifier: `${team.key}-${num}`,
      title,
      status: "backlog",
      votes: 1,
      teamId: team.id,
    });
    await issue.save();
    onSelectIssue(issue.id);
  };

  return (
    <div className="split-view">
      <section className="list-column">
        <div className="pane-header">
          <div className="pane-title">
            <span className="team-swatch" style={{ background: team.color }} />
            <h2>{team.name}</h2>
            <span className="count-pill">{issues.length}</span>
          </div>
          <span className="sync-tag">syncGroup: team:{team.id}</span>
        </div>

        <form className="new-issue-form" onSubmit={(e) => void createIssue(e)}>
          <input
            type="text"
            placeholder={`Add issue to ${team.name}… (calls issue.save())`}
            value={newTitle}
            onChange={(e) => setNewTitle(e.target.value)}
          />
          <button type="submit">Create</button>
        </form>

        <div className="issue-list">
          {issues.length === 0 ? (
            <div className="empty-state">
              No issues accessible in <code>team:{team.id}</code>.
            </div>
          ) : (
            issues.map((issue) => (
              <IssueRow
                key={issue.id}
                issue={issue}
                selected={activeIssue?.id === issue.id}
                onSelect={() => onSelectIssue(issue.id)}
              />
            ))
          )}
        </div>
      </section>

      <section className="detail-column">
        {activeIssue ? (
          <IssueDetail issue={activeIssue} onDeleted={() => onSelectIssue(null)} />
        ) : (
          <div className="empty-state">Select an issue to edit its collaborative Yjs doc</div>
        )}
      </section>
    </div>
  );
}

const IssueRow = observer(
  ({
    issue,
    selected,
    onSelect,
  }: {
    issue: Issue;
    selected: boolean;
    onSelect: () => void;
  }) => {
    const store = useSyncbase();
    const cycleStatus = async (e: React.MouseEvent) => {
      e.stopPropagation();
      issue.status = NEXT_STATUS[issue.status] ?? "backlog";
      await issue.save();
    };
    const upvote = async (e: React.MouseEvent) => {
      e.stopPropagation();
      await store.runCommand(upvoteIssue, issue, { delta: 1 });
    };

    return (
      <div
        className={`issue-row ${selected ? "selected" : ""}`}
        onClick={onSelect}
        role="button"
        tabIndex={0}
      >
        <button
          type="button"
          className={`status-pill status-${issue.status}`}
          onClick={(e) => void cycleStatus(e)}
          title="Click to cycle status (LWW patch)"
        >
          {STATUS_LABEL[issue.status]}
        </button>
        <span className="issue-id">{issue.identifier}</span>
        <span className="issue-title">{issue.title}</span>
        <button
          type="button"
          className="vote-btn"
          onClick={(e) => void upvote(e)}
          title="Runs semantic command upvoteIssue(+1)"
        >
          ▲ {issue.votes}
        </button>
      </div>
    );
  },
);

const IssueDetail = observer(
  ({ issue, onDeleted }: { issue: Issue; onDeleted: () => void }) => {
    const store = useSyncbase();
    const { doc } = useCrdt<Y.Doc>(issue, "description");
    const { peers, setAwareness } = useAwareness(`doc:${issue.id}`);
    const yText = doc.getText("content");
    const docText = yText.toString();

    const handleTitleChange = (val: string) => {
      issue.title = val;
    };

    const handleTitleBlur = async () => {
      if (issue.isDirty) await issue.save();
    };

    const handleDescriptionChange = (nextText: string) => {
      const current = yText.toString();
      if (nextText === current) return;
      // Compute minimal prefix/suffix diff to apply cleanly into Y.Text so
      // concurrent edits from other peers merge without clobbering!
      let start = 0;
      while (
        start < current.length &&
        start < nextText.length &&
        current[start] === nextText[start]
      ) {
        start++;
      }
      let endOld = current.length;
      let endNew = nextText.length;
      while (
        endOld > start &&
        endNew > start &&
        current[endOld - 1] === nextText[endNew - 1]
      ) {
        endOld--;
        endNew--;
      }
      doc.transact(() => {
        if (endOld > start) yText.delete(start, endOld - start);
        if (endNew > start) yText.insert(start, nextText.slice(start, endNew));
      });
    };

    const broadcastCursor = (pos: number) => {
      setAwareness(
        new TextEncoder().encode(JSON.stringify({ userId: store.userId, cursor: pos })),
      );
    };

    const otherPeers = peers
      .filter((p) => p.clientId !== store.clientId)
      .map((p) => {
        try {
          return JSON.parse(new TextDecoder().decode(p.payload)) as {
            userId: string;
            cursor: number;
          };
        } catch {
          return { userId: p.userId, cursor: 0 };
        }
      });

    return (
      <div className="detail-card">
        <div className="detail-meta">
          <span className="issue-id">{issue.identifier}</span>
          <span className={`status-pill status-${issue.status}`}>
            {STATUS_LABEL[issue.status]}
          </span>
          <div className="detail-actions">
            <button
              type="button"
              className="vote-btn"
              onClick={() => void store.runCommand(upvoteIssue, issue, { delta: 1 })}
            >
              ▲ {issue.votes} Upvote
            </button>
            <button
              type="button"
              className="delete-btn"
              onClick={async () => {
                await issue.delete();
                onDeleted();
              }}
            >
              Delete
            </button>
          </div>
        </div>

        <input
          className="detail-title-input"
          value={issue.title}
          onChange={(e) => handleTitleChange(e.target.value)}
          onBlur={() => void handleTitleBlur()}
        />

        <div className="crdt-header">
          <span>Collaborative Description (Yjs @crdtField)</span>
          <div className="presence-bar">
            {otherPeers.length === 0 ? (
              <span className="presence-muted">No other editors here</span>
            ) : (
              otherPeers.map((p, i) => (
                <span key={`${p.userId}-${i}`} className="presence-pill">
                  {p.userId} @ char {p.cursor}
                </span>
              ))
            )}
          </div>
        </div>

        <textarea
          className="crdt-editor"
          rows={10}
          value={docText}
          onChange={(e) => {
            handleDescriptionChange(e.target.value);
            broadcastCursor(e.target.selectionStart);
          }}
          onSelect={(e) => broadcastCursor(e.currentTarget.selectionStart)}
          placeholder="Type collaborative notes here (synced via commutative Yjs binary deltas)…"
        />
      </div>
    );
  },
);
