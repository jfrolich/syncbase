import { Suspense, useEffect, useMemo, useRef, useState } from "react";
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
  type AgentDriverId,
  AgentRun,
  ApprovalGate,
  ChatMessage,
  ORCHESTRATOR_COMMANDS,
  ORCHESTRATOR_MODELS,
  Project,
  type RunStatus,
} from "../shared/models.ts";

const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_ORCHESTRATOR_URL ??
  (window.location.port === "5181"
    ? "http://127.0.0.1:8889"
    : `${window.location.origin}${window.location.pathname.replace(/\/$/, "")}`);

interface DriverOption {
  id: AgentDriverId;
  label: string;
  protocol: "acp" | "cli-stream" | "local";
  available: boolean;
  command: string;
}

const STATUS_META: Record<RunStatus, { label: string; color: string; dot: string }> = {
  queued: { label: "Queued", color: "#94a3b8", dot: "◌" },
  running: { label: "Running", color: "#38bdf8", dot: "◉" },
  waiting_approval: { label: "Needs Approval", color: "#f59e0b", dot: "◷" },
  done: { label: "Done", color: "#22c55e", dot: "✓" },
  failed: { label: "Failed", color: "#ef4444", dot: "✕" },
  cancelled: { label: "Cancelled", color: "#64748b", dot: "⊘" },
};

const QUICK_PROMPTS = [
  "Check git status and recent commits",
  "Read DESIGN.md",
  "Run tests",
  "Spawn a builder worker",
];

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
      persistence: `orchestrator-${operator}`,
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

  const [drivers, setDrivers] = useState<DriverOption[]>([]);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [spawnPrompt, setSpawnPrompt] = useState("");
  const [spawnDriver, setSpawnDriver] = useState<AgentDriverId>("claude-acp");
  const [spawning, setSpawning] = useState(false);

  useEffect(() => {
    void fetch(`${SERVER_URL}/api/drivers`)
      .then((r) => r.json())
      .then((d: { drivers: DriverOption[] }) => {
        setDrivers(d.drivers);
        const firstAvailable =
          d.drivers.find((x) => x.id === "claude-acp" && x.available) ??
          d.drivers.find((x) => x.id === "claude-cli" && x.available) ??
          d.drivers.find((x) => x.id === "local");
        if (firstAvailable) setSpawnDriver(firstAvailable.id);
      })
      .catch(() => {});
  }, []);

  const spawnRun = async (e: React.FormEvent) => {
    e.preventDefault();
    const prompt = spawnPrompt.trim() || "Check git status and summarize recent commits";
    setSpawning(true);
    try {
      const res = await fetch(`${SERVER_URL}/api/runs/spawn`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          projectId: activeProject?.id ?? "syncbase",
          title: prompt.slice(0, 56),
          prompt,
          driver: spawnDriver,
        }),
      });
      const data = (await res.json()) as { runId: string };
      setSpawnPrompt("");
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
          <strong>Syncbase Orchestrator</strong>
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
          <span className="chip">
            {store.persistenceBackend} · {store.connectionState}
            {store.pendingCount > 0 ? ` (${store.pendingCount} pending)` : ""}
          </span>
          <span className="chip">seq #{store.headSeq}</span>
          <span className="chip">@{operator}</span>
        </div>
      </header>

      <div className="orch-body">
        <aside className="orch-sidebar">
          <form className="spawn-card" onSubmit={(e) => void spawnRun(e)}>
            <div className="section-label">New Agent Session</div>
            <input
              placeholder="Ask Claude / Codex to do something…"
              value={spawnPrompt}
              onChange={(e) => setSpawnPrompt(e.target.value)}
            />
            <select
              value={spawnDriver}
              onChange={(e) => setSpawnDriver(e.target.value as AgentDriverId)}
            >
              {(drivers.length > 0
                ? drivers
                : [{ id: "local" as AgentDriverId, label: "Local Tools (built-in)", protocol: "local" as const, available: true, command: "" }]
              ).map((d) => (
                <option key={d.id} value={d.id} disabled={!d.available}>
                  {d.available ? "● " : "○ "}
                  {d.label}
                </option>
              ))}
            </select>
            <button type="submit" className="launch-btn" disabled={spawning}>
              {spawning ? "Starting…" : "+ Start Session"}
            </button>
          </form>

          {activeProject && (
            <Suspense fallback={<div className="muted-box">Hydrating sessions…</div>}>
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
            <Suspense fallback={<div className="muted-box">Loading session…</div>}>
              <RunWorkspace
                project={activeProject}
                selectedRunId={selectedRunId}
                operator={operator}
                gates={gates}
                drivers={drivers}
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
      <div className="section-label">Sessions ({runs.length})</div>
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
            <span>{run.driver}</span>
            <span>·</span>
            <span>{run.tokensUsed.toLocaleString()} tok</span>
          </div>
        </div>
      </button>
    );
  },
);

function RunWorkspace({
  project,
  selectedRunId,
  operator,
  gates,
  drivers,
  onSelectRun,
}: {
  project: Project;
  selectedRunId: string | null;
  operator: string;
  gates: ApprovalGate[];
  drivers: DriverOption[];
  onSelectRun: (id: string) => void;
}) {
  const runs = useCollection(project.runs);
  const sorted = [...runs].sort((a, b) => b.startedAt - a.startedAt);
  const activeRun =
    runs.find((r) => r.id === selectedRunId) ?? sorted.find((r) => !r.parentRunId) ?? sorted[0];

  if (!activeRun) {
    return <div className="muted-box">Start a new agent session on the left.</div>;
  }

  return (
    <RunChatLayout
      run={activeRun}
      operator={operator}
      gates={gates.filter((g) => g.runId === activeRun.id)}
      childRuns={runs.filter((r) => r.parentRunId === activeRun.id)}
      drivers={drivers}
      onSelectRun={onSelectRun}
    />
  );
}

const RunChatLayout = observer(
  ({
    run,
    operator,
    gates,
    childRuns,
    drivers,
    onSelectRun,
  }: {
    run: AgentRun;
    operator: string;
    gates: ApprovalGate[];
    childRuns: AgentRun[];
    drivers: DriverOption[];
    onSelectRun: (id: string) => void;
  }) => {
    const [chatInput, setChatInput] = useState("");
    const [sending, setSending] = useState(false);
    const [resolvingId, setResolvingId] = useState<string | null>(null);
    const [activeDriver, setActiveDriver] = useState<AgentDriverId>(run.driver);
    const [inspectorTab, setInspectorTab] = useState<"scratchpad" | "timeline">("scratchpad");

    useEffect(() => {
      setActiveDriver(run.driver);
    }, [run.id, run.driver]);

    const statusMeta = STATUS_META[run.status] ?? STATUS_META.queued;
    const pendingGates = gates.filter((g) => g.status === "pending");

    const sendChat = async (overrideText?: string) => {
      const text = (overrideText ?? chatInput).trim();
      if (!text || sending) return;
      if (!overrideText) setChatInput("");
      setSending(true);
      try {
        await fetch(`${SERVER_URL}/api/runs/${run.id}/chat`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            text,
            projectId: run.projectId,
            userId: operator,
            driver: activeDriver,
          }),
        });
      } finally {
        setSending(false);
      }
    };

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

    const cancelRun = async () => {
      await fetch(`${SERVER_URL}/api/runs/${run.id}/cancel`, { method: "POST" });
    };

    return (
      <div className="workspace-split">
        <div className="chat-column">
          <div className="run-header">
            <div className="run-header-left">
              <div className="detail-badges">
                <span
                  className="status-badge"
                  style={{ borderColor: statusMeta.color, color: statusMeta.color }}
                >
                  {statusMeta.dot} {statusMeta.label}
                </span>
                <span className="role-badge">{run.role}</span>
                {run.externalSessionId && (
                  <span className="model-badge" title="ACP / CLI session id">
                    sid:{run.externalSessionId.slice(0, 8)}
                  </span>
                )}
              </div>
              <h1>{run.title}</h1>
            </div>

            <div className="run-header-right">
              <select
                className="driver-select"
                value={activeDriver}
                onChange={(e) => setActiveDriver(e.target.value as AgentDriverId)}
                title="Agent driver for next chat turn"
              >
                {(drivers.length > 0
                  ? drivers
                  : [{ id: "local" as AgentDriverId, label: "Local Tools (built-in)", protocol: "local" as const, available: true, command: "" }]
                ).map((d) => (
                  <option key={d.id} value={d.id} disabled={!d.available}>
                    {d.label}
                  </option>
                ))}
              </select>
              <span className="usage-pill">
                {run.tokensUsed.toLocaleString()} tok · ${(run.costCents / 100).toFixed(3)}
              </span>
              {(run.status === "running" || run.status === "waiting_approval") && (
                <button type="button" className="cancel-btn" onClick={() => void cancelRun()}>
                  Stop
                </button>
              )}
            </div>
          </div>

          {childRuns.length > 0 && (
            <div className="children-bar">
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
          )}

          <div className="chat-scroll">
            <Suspense fallback={<div className="muted-box">Hydrating chat thread from R2…</div>}>
              <ChatThread run={run} />
            </Suspense>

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
                    {resolvingId === gate.id ? "Executing…" : "Approve & Execute"}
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
          </div>

          <div className="composer-wrap">
            <div className="quick-chips">
              {QUICK_PROMPTS.map((qp) => (
                <button
                  key={qp}
                  type="button"
                  className="quick-chip"
                  onClick={() => void sendChat(qp)}
                >
                  {qp}
                </button>
              ))}
            </div>
            <form
              className="composer"
              onSubmit={(e) => {
                e.preventDefault();
                void sendChat();
              }}
            >
              <textarea
                rows={2}
                placeholder={`Message ${activeDriver}… (Enter to send, Shift+Enter for newline)`}
                value={chatInput}
                onChange={(e) => setChatInput(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && !e.shiftKey) {
                    e.preventDefault();
                    void sendChat();
                  }
                }}
              />
              <button type="submit" className="send-btn" disabled={sending || !chatInput.trim()}>
                {sending ? "…" : "Send"}
              </button>
            </form>
          </div>
        </div>

        <aside className="inspector-column">
          <div className="tab-bar">
            <button
              type="button"
              className={inspectorTab === "scratchpad" ? "active" : ""}
              onClick={() => setInspectorTab("scratchpad")}
            >
              Scratchpad (Yjs)
            </button>
            <button
              type="button"
              className={inspectorTab === "timeline" ? "active" : ""}
              onClick={() => setInspectorTab("timeline")}
            >
              Timeline
            </button>
          </div>
          {inspectorTab === "scratchpad" ? (
            <RunScratchpad run={run} operator={operator} />
          ) : (
            <Suspense fallback={<div className="muted-box">Hydrating steps…</div>}>
              <StepsTimeline run={run} />
            </Suspense>
          )}
        </aside>
      </div>
    );
  },
);

function ChatThread({ run }: { run: AgentRun }) {
  const messages = useCollection(run.messages);
  const bottomRef = useRef<HTMLDivElement | null>(null);
  const ordered = [...messages].sort((a, b) => a.createdAt - b.createdAt);

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [ordered.length]);

  if (ordered.length === 0) {
    return <div className="muted-box">Send a message below to start chatting with this agent.</div>;
  }

  return (
    <div className="chat-list">
      {ordered.map((msg) => (
        <ChatBubble key={msg.id} message={msg} />
      ))}
      <div ref={bottomRef} />
    </div>
  );
}

const ChatBubble = observer(({ message }: { message: ChatMessage }) => {
  const { doc } = useCrdt<Y.Doc>(message, "body");
  const text = doc.getText("content").toString();

  return (
    <div className={`chat-msg sender-${message.sender}`}>
      <div className="chat-msg-head">
        <strong>{message.authorName || message.sender}</strong>
        {message.status === "streaming" && <span className="streaming-pill">streaming…</span>}
      </div>

      {(message.toolCalls ?? []).length > 0 && (
        <div className="tool-calls">
          {message.toolCalls.map((tc) => (
            <details key={tc.id} className={`tool-card tool-${tc.status}`}>
              <summary>
                <span className="tool-badge">{tc.tool}</span>
                <span className="tool-summary">{tc.summary}</span>
                <span className="tool-status">{tc.status}</span>
              </summary>
              {tc.output && <pre className="tool-output">{tc.output}</pre>}
            </details>
          ))}
        </div>
      )}

      <div className="chat-body">
        {text}
        {message.status === "streaming" && <span className="cursor-blink">▍</span>}
      </div>
    </div>
  );
});

const RunScratchpad = observer(({ run, operator }: { run: AgentRun; operator: string }) => {
  const store = useSyncbase();
  const { doc } = useCrdt<Y.Doc>(run, "scratchpad");
  const { peers, setAwareness } = useAwareness(`run:${run.id}`);
  const yText = doc.getText("content");
  const text = yText.toString();

  const edit = (next: string) => {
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

  const otherPeers = peers.filter((p) => p.clientId !== store.clientId);

  return (
    <div className="scratchpad-pane">
      {otherPeers.length > 0 && (
        <div className="viewer-chip">{otherPeers.map((p) => p.userId).join(", ")} watching</div>
      )}
      <textarea
        className="scratchpad"
        value={text}
        onChange={(e) => edit(e.target.value)}
        placeholder="Shared Yjs scratchpad for this run…"
      />
    </div>
  );
});

function StepsTimeline({ run }: { run: AgentRun }) {
  const steps = useCollection(run.steps);
  const ordered = [...steps].sort((a, b) => a.createdAt - b.createdAt);
  if (ordered.length === 0) return <div className="muted-box">No tool steps yet.</div>;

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
