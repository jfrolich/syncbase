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
  type AgentRole,
  AgentRun,
  ApprovalGate,
  ORCHESTRATOR_COMMANDS,
  ORCHESTRATOR_MODELS,
  Project,
  type RunStatus,
} from "../shared/models.ts";

const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_ORCHESTRATOR_URL ??
  "http://127.0.0.1:8889";

const STATUS_META: Record<RunStatus, { label: string; color: string; dot: string }> = {
  queued: { label: "Queued", color: "#94a3b8", dot: "◌" },
  running: { label: "Running", color: "#38bdf8", dot: "◉" },
  waiting_approval: { label: "Needs Approval", color: "#f59e0b", dot: "◷" },
  done: { label: "Done", color: "#22c55e", dot: "✓" },
  failed: { label: "Failed", color: "#ef4444", dot: "✕" },
  cancelled: { label: "Cancelled", color: "#64748b", dot: "⊘" },
};

export function App() {
  const [operator] = useState(
    () => new URLSearchParams(window.location.search).get("user") ?? "jaap",
  );
  const [ready, setReady] = useState(false);

  const store = useMemo(() => {
    const transport = new WebSocketSyncTransport({ baseUrl: SERVER_URL, userId: operator });
    return new SyncedStore({
      models: ORCHESTRATOR_MODELS,
      commands: ORCHESTRATOR_COMMANDS,
      transport,
      userId: operator,
      syncGroups: ["proj:syncbase"],
    });
  }, [operator]);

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
        <span>Connecting to local Syncbase agent orchestrator…</span>
      </div>
    );
  }

  return (
    <SyncbaseProvider store={store}>
      <OrchestratorShell operator={operator} />
    </SyncbaseProvider>
  );
}

const OrchestratorShell = observer(({ operator }: { operator: string }) => {
  const store = useSyncbase();
  const projects = useQuery((s) => s.all(Project));
  const gates = useQuery((s) => s.all(ApprovalGate));
  const activeProject = projects[0];
  const pendingGates = gates.filter((g) => g.status === "pending");

  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [spawnTitle, setSpawnTitle] = useState("");
  const [spawnRole, setSpawnRole] = useState<AgentRole>("orchestrator");
  const [shellPreset, setShellPreset] = useState("git_log");
  const [spawning, setSpawning] = useState(false);

  const spawnRun = async (e: React.FormEvent) => {
    e.preventDefault();
    const title =
      spawnTitle.trim() ||
      (spawnRole === "shell" ? `Local shell: ${shellPreset}` : "Inspect & verify workspace");
    setSpawning(true);
    try {
      const res = await fetch(`${SERVER_URL}/api/runs/spawn`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          projectId: activeProject?.id ?? "syncbase",
          title,
          prompt: title,
          role: spawnRole,
          commandPreset: shellPreset,
        }),
      });
      const data = (await res.json()) as { runId: string };
      setSpawnTitle("");
      setSelectedRunId(data.runId);
    } finally {
      setSpawning(false);
    }
  };

  return (
    <div className="orch-shell">
      <header className="orch-topbar">
        <div className="orch-brand">
          <span className="pulse-dot" />
          <strong>Syncbase Agent Orchestrator</strong>
          <span className="chip">{activeProject?.name ?? "syncbase"} · {activeProject?.branch ?? "main"}</span>
        </div>
        <div className="orch-top-right">
          {pendingGates.length > 0 && (
            <button
              type="button"
              className="gate-alert"
              onClick={() => setSelectedRunId(pendingGates[0]!.runId)}
            >
              ◷ {pendingGates.length} approval{pendingGates.length > 1 ? "s" : ""} waiting
            </button>
          )}
          <span className="chip">seq #{store.headSeq}</span>
          <span className="chip">@{operator}</span>
        </div>
      </header>

      <div className="orch-body">
        <aside className="orch-sidebar">
          <form className="spawn-card" onSubmit={(e) => void spawnRun(e)}>
            <div className="section-label">Launch Local Agent</div>
            <input
              placeholder="Mission prompt or task…"
              value={spawnTitle}
              onChange={(e) => setSpawnTitle(e.target.value)}
            />
            <div className="spawn-row">
              <select
                value={spawnRole}
                onChange={(e) => setSpawnRole(e.target.value as AgentRole)}
              >
                <option value="orchestrator">Multi-agent Mission</option>
                <option value="shell">Local Shell Task</option>
              </select>
              {spawnRole === "shell" && (
                <select value={shellPreset} onChange={(e) => setShellPreset(e.target.value)}>
                  <option value="git_log">git log -8</option>
                  <option value="git_status">git status -sb</option>
                  <option value="test_reactive">bun test reactive</option>
                </select>
              )}
            </div>
            <button type="submit" className="launch-btn" disabled={spawning}>
              {spawning ? "Spawning…" : "Spawn Run"}
            </button>
          </form>

          {activeProject && (
            <Suspense fallback={<div className="muted-box">Hydrating runs from R2…</div>}>
              <RunsTree
                project={activeProject}
                selectedRunId={selectedRunId}
                onSelect={setSelectedRunId}
              />
            </Suspense>
          )}
        </aside>

        <main className="orch-main">
          {activeProject ? (
            <Suspense fallback={<div className="muted-box">Loading run stream…</div>}>
              <RunInspector
                project={activeProject}
                selectedRunId={selectedRunId}
                operator={operator}
                gates={gates}
                onSelectRun={setSelectedRunId}
              />
            </Suspense>
          ) : (
            <div className="muted-box">No project found</div>
          )}
        </main>
      </div>
    </div>
  );
});

function RunsTree({
  project,
  selectedRunId,
  onSelect,
}: {
  project: Project;
  selectedRunId: string | null;
  onSelect: (id: string) => void;
}) {
  const runs = useCollection(project.runs);
  const sorted = [...runs].sort((a, b) => b.startedAt - a.startedAt);
  const roots = sorted.filter((r) => !r.parentRunId);
  const childrenByParent = new Map<string, AgentRun[]>();
  for (const r of sorted) {
    if (r.parentRunId) {
      const list = childrenByParent.get(r.parentRunId) ?? [];
      list.push(r);
      childrenByParent.set(r.parentRunId, list);
    }
  }

  return (
    <div className="runs-tree">
      <div className="section-label">Agent Runs ({runs.length})</div>
      {roots.map((root) => (
        <div key={root.id} className="tree-branch">
          <RunTreeItem
            run={root}
            selected={selectedRunId === root.id || (!selectedRunId && root === roots[0])}
            onSelect={() => onSelect(root.id)}
          />
          {(childrenByParent.get(root.id) ?? []).map((child) => (
            <RunTreeItem
              key={child.id}
              run={child}
              indented
              selected={selectedRunId === child.id}
              onSelect={() => onSelect(child.id)}
            />
          ))}
        </div>
      ))}
    </div>
  );
}

const RunTreeItem = observer(
  ({
    run,
    indented,
    selected,
    onSelect,
  }: {
    run: AgentRun;
    indented?: boolean;
    selected: boolean;
    onSelect: () => void;
  }) => {
    const meta = STATUS_META[run.status] ?? STATUS_META.queued;
    return (
      <button
        type="button"
        className={`run-item ${indented ? "indented" : ""} ${selected ? "selected" : ""}`}
        onClick={onSelect}
      >
        <span className="run-dot" style={{ color: meta.color }}>
          {meta.dot}
        </span>
        <div className="run-item-text">
          <div className="run-item-title">{run.title}</div>
          <div className="run-item-meta">
            <span>{run.role}</span>
            <span>·</span>
            <span>{run.tokensUsed.toLocaleString()} tok</span>
            <span>·</span>
            <span>${(run.costCents / 100).toFixed(3)}</span>
          </div>
        </div>
      </button>
    );
  },
);

function RunInspector({
  project,
  selectedRunId,
  operator,
  gates,
  onSelectRun,
}: {
  project: Project;
  selectedRunId: string | null;
  operator: string;
  gates: ApprovalGate[];
  onSelectRun: (id: string) => void;
}) {
  const runs = useCollection(project.runs);
  const sorted = [...runs].sort((a, b) => b.startedAt - a.startedAt);
  const activeRun =
    runs.find((r) => r.id === selectedRunId) ?? sorted.find((r) => !r.parentRunId) ?? sorted[0];

  if (!activeRun) {
    return <div className="muted-box">Spawn a mission on the left to get started.</div>;
  }

  return (
    <RunDetailView
      run={activeRun}
      operator={operator}
      gates={gates.filter((g) => g.runId === activeRun.id)}
      childRuns={runs.filter((r) => r.parentRunId === activeRun.id)}
      onSelectRun={onSelectRun}
    />
  );
}

const RunDetailView = observer(
  ({
    run,
    operator,
    gates,
    childRuns,
    onSelectRun,
  }: {
    run: AgentRun;
    operator: string;
    gates: ApprovalGate[];
    childRuns: AgentRun[];
    onSelectRun: (id: string) => void;
  }) => {
    const store = useSyncbase();
    const { doc } = useCrdt<Y.Doc>(run, "scratchpad");
    const { peers, setAwareness } = useAwareness(`run:${run.id}`);
    const yText = doc.getText("content");
    const scratchpadText = yText.toString();

    const [steerText, setSteerText] = useState("");
    const [resolvingId, setResolvingId] = useState<string | null>(null);

    const statusMeta = STATUS_META[run.status] ?? STATUS_META.queued;
    const pendingGates = gates.filter((g) => g.status === "pending");

    const resolveGate = async (gateId: string, approved: boolean) => {
      setResolvingId(gateId);
      try {
        await fetch(`${SERVER_URL}/api/approvals/${gateId}/resolve`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ approved, userId: operator }),
        });
      } finally {
        setResolvingId(null);
      }
    };

    const sendSteer = async (e: React.FormEvent) => {
      e.preventDefault();
      const message = steerText.trim();
      if (!message) return;
      setSteerText("");
      await fetch(`${SERVER_URL}/api/runs/${run.id}/steer`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ message, projectId: run.projectId }),
      });
    };

    const cancelRun = async () => {
      await fetch(`${SERVER_URL}/api/runs/${run.id}/cancel`, { method: "POST" });
    };

    const editScratchpad = (next: string) => {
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
      setAwareness(new TextEncoder().encode(JSON.stringify({ user: operator })));
    };

    const otherViewers = peers.filter((p) => p.clientId !== store.clientId);

    return (
      <div className="detail-wrap">
        <div className="detail-header">
          <div>
            <div className="detail-badges">
              <span
                className="status-badge"
                style={{ borderColor: statusMeta.color, color: statusMeta.color }}
              >
                {statusMeta.dot} {statusMeta.label}
              </span>
              <span className="role-badge">{run.role}</span>
              <span className="model-badge">{run.modelName}</span>
            </div>
            <h1>{run.title}</h1>
          </div>
          <div className="detail-metrics">
            <div className="stat-box">
              <span>Tokens</span>
              <strong>{run.tokensUsed.toLocaleString()}</strong>
            </div>
            <div className="stat-box">
              <span>Cost</span>
              <strong>${(run.costCents / 100).toFixed(3)}</strong>
            </div>
            {(run.status === "running" || run.status === "waiting_approval") && (
              <button type="button" className="cancel-btn" onClick={() => void cancelRun()}>
                Cancel
              </button>
            )}
          </div>
        </div>

        {pendingGates.map((gate) => (
          <div key={gate.id} className="approval-card">
            <div>
              <div className="approval-title">◷ Approval Required: {gate.title}</div>
              <code className="approval-cmd">$ {gate.command}</code>
            </div>
            <div className="approval-actions">
              <button
                type="button"
                className="approve-btn"
                disabled={resolvingId === gate.id}
                onClick={() => void resolveGate(gate.id, true)}
              >
                {resolvingId === gate.id ? "Running…" : "Approve & Execute"}
              </button>
              <button
                type="button"
                className="reject-btn"
                disabled={resolvingId === gate.id}
                onClick={() => void resolveGate(gate.id, false)}
              >
                Reject
              </button>
            </div>
          </div>
        ))}

        {childRuns.length > 0 && (
          <div className="children-strip">
            <span className="section-label">Child Workers</span>
            <div className="children-pills">
              {childRuns.map((c) => {
                const cm = STATUS_META[c.status] ?? STATUS_META.queued;
                return (
                  <button
                    key={c.id}
                    type="button"
                    className="child-pill"
                    onClick={() => onSelectRun(c.id)}
                  >
                    <span style={{ color: cm.color }}>{cm.dot}</span>
                    <span>{c.role}: {c.title}</span>
                  </button>
                );
              })}
            </div>
          </div>
        )}

        <div className="detail-grid">
          <section className="panel">
            <div className="panel-head">
              <span>Live Agent Scratchpad (Yjs @crdtField)</span>
              {otherViewers.length > 0 && (
                <span className="viewer-chip">
                  {otherViewers.map((p) => p.userId).join(", ")} watching
                </span>
              )}
            </div>
            <textarea
              className="scratchpad"
              rows={13}
              value={scratchpadText}
              onChange={(e) => editScratchpad(e.target.value)}
            />
            <form className="steer-form" onSubmit={(e) => void sendSteer(e)}>
              <input
                placeholder="Steer this agent mid-run…"
                value={steerText}
                onChange={(e) => setSteerText(e.target.value)}
              />
              <button type="submit">Steer</button>
            </form>
          </section>

          <section className="panel">
            <div className="panel-head">
              <span>Execution Timeline (Partial Sync)</span>
            </div>
            <Suspense fallback={<div className="muted-box">Hydrating steps…</div>}>
              <StepsTimeline run={run} />
            </Suspense>
          </section>
        </div>
      </div>
    );
  },
);

function StepsTimeline({ run }: { run: AgentRun }) {
  const steps = useCollection(run.steps);
  const ordered = [...steps].sort((a, b) => a.createdAt - b.createdAt);

  if (ordered.length === 0) {
    return <div className="muted-box">No tool steps recorded yet.</div>;
  }

  return (
    <div className="steps-list">
      {ordered.map((step) => (
        <div key={step.id} className={`step-row step-${step.kind}`}>
          <div className="step-head">
            <span className="step-kind">{step.toolName || step.kind}</span>
            <span className="step-summary">{step.summary}</span>
          </div>
          {step.detail && <pre className="step-detail">{step.detail}</pre>}
        </div>
      ))}
    </div>
  );
}
