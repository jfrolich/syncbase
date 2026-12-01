/**
 * Hosted stand-in for the orchestrator's local agent drivers.
 *
 * The local example drives real coding agents (Claude Code, Codex) on your
 * machine. A Worker cannot, so this scripted agent plays the same part: it is a
 * plain writer of the sync engine. Every reply, tool call, approval gate and
 * usage count is committed through the room's sequencer and reaches the
 * browsers by the same fan-out as a person's edit.
 *
 * It runs inside the stateless Worker under `waitUntil`: one bounded script per
 * request, no Durable Object timer and nothing that reschedules itself.
 */
import * as Y from "yjs";
import type { MutationOp, RowState, ScalarValue } from "@syncbase/client";
import type { AgentRole, InlineToolCall, RunStatus, StepKind } from "../../agent-orchestrator/src/shared/models.ts";
import { type SequencerClient, toMutations } from "./durable-objects.ts";
import { ORCHESTRATOR_GROUPS, ORCHESTRATOR_PROJECT, SEED_GATE_COMMAND, yjsText } from "./orchestrator-seed.ts";

const GROUPS = ORCHESTRATOR_GROUPS;
const AGENT_USER = "agent:demo";
/** Keeps one streamed reply well inside a Worker invocation's subrequest budget. */
const MAX_STREAM_CHUNKS = 14;
const STREAM_DELAY_MS = 55;

export const HOSTED_DRIVERS = [
  { id: "local", label: "Scripted agent (hosted demo)", protocol: "local", available: true, command: "runs in a Worker" },
];

const CANNED_GIT = `## main...origin/main

Recent commits:
935a06e Use layer statistics to cost limited sorts in the TypeScript query planner
324c8bd Compile the native client and generated UniFFI Swift bindings with SwiftPM
5735534 Replace observer() with read-only tracking snapshot proxies`;

const CANNED_DESIGN = `# syncbase Design

syncbase is a local-first, real-time sync database library combining a custom Rust
segment storage engine with a Linear-style TypeScript client API and a Cloudflare
Durable Objects + R2 server runtime.

- Fan-out DOs hold hibernated WebSockets and filter deltas by sync groups.
- One Sequencer DO per workspace orders writes and flushes L0 segments to R2.
- Clients drop their optimistic overlay, apply the batch, and replay pending writes.`;

const CANNED_TESTS = `bun test v1.4.0

packages/reactive/test/signal.test.ts:
(pass) Signal > notifies subscribers once per batch
(pass) Computed > recomputes lazily and caches
(pass) Reaction > tracks only the reads of its last run

packages/reactive/test/state-machines.test.ts:
(pass) transition priority wins across batch()
(pass) suspense resource settles exactly once

 41 pass
 0 fail
Ran 41 tests across 4 files. [212.00ms]`;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const shortId = (n: number) => crypto.randomUUID().replace(/-/g, "").slice(0, n);
const json = (payload: unknown, status = 200) => Response.json(payload, { status });

function scalar<T>(row: RowState | null, field: string): T | undefined {
  const entry = row?.fields[field];
  return entry && entry.kind === "scalar" ? (entry.value as T) : undefined;
}

class AgentSession {
  constructor(readonly seq: SequencerClient) {}

  async commit(ops: MutationOp[]): Promise<void> {
    if (ops.length === 0) return;
    const res = await this.seq.commitBatch({ userId: AGENT_USER, syncGroups: GROUPS, mutations: toMutations("agent", ops) });
    if (res.rejected.length > 0) throw new Error(`agent write rejected: ${res.rejected[0]!.reason}`);
  }

  /** Commit one op under a fixed client event id. Returns false when that id was already committed. */
  async commitOnce(clientEventId: string, op: MutationOp): Promise<boolean> {
    const res = await this.seq.commitBatch({
      userId: AGENT_USER,
      syncGroups: GROUPS,
      mutations: [{ localSeq: 1, clientEventId, op }],
    });
    if (res.rejected.length > 0) throw new Error(`agent write rejected: ${res.rejected[0]!.reason}`);
    return res.events.some((ev) => ev.clientEventId === clientEventId);
  }

  messageOps(params: {
    id: string;
    runId: string;
    sender: "user" | "assistant" | "system";
    authorName: string;
    status?: "streaming" | "done";
    text?: string;
    toolCalls?: InlineToolCall[];
  }): MutationOp[] {
    const ops: MutationOp[] = [
      {
        op: "put",
        model: "ChatMessage",
        id: params.id,
        fields: {
          runId: params.runId,
          projectId: ORCHESTRATOR_PROJECT,
          sender: params.sender,
          authorName: params.authorName,
          status: params.status ?? "done",
          toolCalls: (params.toolCalls ?? []) as unknown as ScalarValue,
          createdAt: Date.now(),
        },
        syncGroups: GROUPS,
      },
    ];
    if (params.text) {
      ops.push({ op: "crdtUpdate", model: "ChatMessage", id: params.id, field: "body", update: yjsText(params.text), syncGroups: GROUPS });
    }
    return ops;
  }

  statusOp(runId: string, status: RunStatus): MutationOp {
    const finished = status === "done" || status === "failed" || status === "cancelled";
    return {
      op: "patch",
      model: "AgentRun",
      id: runId,
      fields: { status, ...(finished ? { finishedAt: Date.now() } : {}) },
      syncGroups: GROUPS,
    };
  }

  stepOp(runId: string, kind: StepKind, toolName: string, summary: string, detail = ""): MutationOp {
    return {
      op: "put",
      model: "AgentStep",
      id: `step-${shortId(10)}`,
      fields: { runId, projectId: ORCHESTRATOR_PROJECT, kind, toolName, summary, detail, createdAt: Date.now() },
      syncGroups: GROUPS,
    };
  }

  /** A semantic command: concurrent turns add up instead of overwriting each other's totals. */
  usageOp(runId: string, tokens: number, costCents: number): MutationOp {
    return { op: "command", name: "recordUsage", model: "AgentRun", id: runId, payload: { tokens, costCents }, syncGroups: GROUPS };
  }

  toolCallsOp(messageId: string, toolCalls: InlineToolCall[], status?: "streaming" | "done"): MutationOp {
    return {
      op: "patch",
      model: "ChatMessage",
      id: messageId,
      fields: { toolCalls: [...toolCalls] as unknown as ScalarValue, ...(status ? { status } : {}) },
      syncGroups: GROUPS,
    };
  }

  /** Stream text into a message body as Yjs deltas, the way a model streams tokens. */
  async streamText(messageId: string, text: string): Promise<void> {
    const doc = new Y.Doc();
    const ytext = doc.getText("content");
    const size = Math.max(24, Math.ceil(text.length / MAX_STREAM_CHUNKS));
    for (let i = 0; i < text.length; i += size) {
      let update: Uint8Array | null = null;
      const capture = (u: Uint8Array) => {
        update = u;
      };
      doc.on("update", capture);
      ytext.insert(ytext.length, text.slice(i, i + size));
      doc.off("update", capture);
      if (update) {
        await this.commit([{ op: "crdtUpdate", model: "ChatMessage", id: messageId, field: "body", update, syncGroups: GROUPS }]);
      }
      await sleep(STREAM_DELAY_MS);
    }
  }

  /** Append to a run's shared scratchpad, merging with whatever people typed there meanwhile. */
  async scratchpadOp(runId: string, chunk: string): Promise<MutationOp | null> {
    const row = await this.seq.row("AgentRun", runId);
    const entry = row?.fields.scratchpad;
    const doc = new Y.Doc();
    if (entry && entry.kind === "crdt") {
      if (entry.value.checkpoint.length > 0) Y.applyUpdate(doc, entry.value.checkpoint);
      for (const u of entry.value.updates) Y.applyUpdate(doc, u.bytes);
    }
    let update: Uint8Array | null = null;
    doc.on("update", (u: Uint8Array) => {
      update = u;
    });
    const ytext = doc.getText("content");
    ytext.insert(ytext.length, chunk);
    return update ? { op: "crdtUpdate", model: "AgentRun", id: runId, field: "scratchpad", update, syncGroups: GROUPS } : null;
  }
}

/** One scripted conversational turn on `runId`. */
async function runTurn(agent: AgentSession, runId: string, text: string): Promise<void> {
  const lower = text.toLowerCase();
  const messageId = `msg-${shortId(10)}`;
  const toolCalls: InlineToolCall[] = [];

  await agent.commit([
    agent.statusOp(runId, "running"),
    ...agent.messageOps({ id: messageId, runId, sender: "assistant", authorName: "Scripted agent", status: "streaming" }),
  ]);

  const runTool = async (tool: string, summary: string, output: string, stepSummary: string) => {
    const call: InlineToolCall = { id: `tc-${shortId(6)}`, tool, summary, status: "running" };
    toolCalls.push(call);
    await agent.commit([agent.toolCallsOp(messageId, toolCalls)]);
    await sleep(350);
    call.status = "done";
    call.output = output;
    await agent.commit([agent.toolCallsOp(messageId, toolCalls), agent.stepOp(runId, "tool", tool, stepSummary, output)]);
  };

  let shown: string | null = null;
  if (/\b(git|status|commit|branch)/.test(lower)) {
    await runTool("git", "git status -sb && git log --oneline -3", CANNED_GIT, "Inspected git status & recent commits");
    shown = CANNED_GIT;
  }
  if (/\b(design|architecture|read)\b/.test(lower) || /[a-z0-9_./-]+\.(md|ts|tsx|rs|toml|json)\b/.test(lower)) {
    await runTool("read", "Read DESIGN.md", CANNED_DESIGN, "Read DESIGN.md");
    shown ??= CANNED_DESIGN;
  }

  if (/\b(spawn|worker|subagent)/.test(lower)) {
    const childId = `run-${shortId(8)}`;
    const call: InlineToolCall = { id: `tc-${shortId(6)}`, tool: "spawn_worker", summary: `Spawned child worker ${childId}`, status: "done" };
    toolCalls.push(call);
    await agent.commit([
      {
        op: "put",
        model: "AgentRun",
        id: childId,
        fields: {
          title: `Worker: ${text.slice(0, 48)}`,
          prompt: text,
          role: "builder" satisfies AgentRole,
          driver: "local",
          modelName: "scripted-demo",
          externalSessionId: "",
          status: "done",
          projectId: ORCHESTRATOR_PROJECT,
          parentRunId: runId,
          tokensUsed: 320,
          costCents: 0.4,
          startedAt: Date.now(),
          finishedAt: Date.now(),
        },
        syncGroups: GROUPS,
      },
      ...agent.messageOps({
        id: `msg-${shortId(10)}`,
        runId: childId,
        sender: "assistant",
        authorName: "Builder worker",
        text: `Spawned from \`${runId}\`. Ready for follow-up chat.`,
      }),
      agent.toolCallsOp(messageId, toolCalls),
    ]);
    shown ??= `Spawned child worker ${childId}`;
  }

  if (/\b(test|verify)/.test(lower)) {
    const gateId = `gate-${shortId(8)}`;
    toolCalls.push({ id: `tc-${shortId(6)}`, tool: "approval_gate", summary: `Request approval: ${SEED_GATE_COMMAND}`, status: "done" });
    await agent.commit([
      {
        op: "put",
        model: "ApprovalGate",
        id: gateId,
        fields: {
          runId,
          projectId: ORCHESTRATOR_PROJECT,
          title: "Run reactive unit tests",
          command: SEED_GATE_COMMAND,
          status: "pending",
          resolvedBy: "",
          createdAt: Date.now(),
        },
        syncGroups: [],
      },
      agent.toolCallsOp(messageId, toolCalls),
      agent.stepOp(runId, "approval", "bash", `Approval requested: \`${SEED_GATE_COMMAND}\``),
    ]);
    await agent.streamText(
      messageId,
      `Opened an approval gate for \`${SEED_GATE_COMMAND}\`. Approve it and the (simulated) run streams back into this chat.`,
    );
    await agent.commit([
      agent.toolCallsOp(messageId, toolCalls, "done"),
      agent.usageOp(runId, 460, 0.6),
      agent.statusOp(runId, "waiting_approval"),
    ]);
    return;
  }

  const reply = shown
    ? `Here is what the scripted agent returned:\n\n\`\`\`\n${shown.slice(0, 700)}\n\`\`\`\n\nThis hosted demo simulates its tools. Run the example locally to drive Claude Code or Codex over ACP.`
    : `This reply is streamed into a CRDT field by a Worker and synced to every open tab of this room.\n\nTry:\n- **Check git status**\n- **Read DESIGN.md**\n- **Run tests** (opens an approval gate)\n- **Spawn a worker**\n\nThe hosted demo runs a scripted agent. Run the example locally to drive Claude Code or Codex.`;
  await agent.streamText(messageId, reply);
  const scratch = await agent.scratchpadOp(runId, `\n[Chat] ${text.slice(0, 200)}\n`);
  await agent.commit([
    agent.toolCallsOp(messageId, toolCalls, "done"),
    ...(scratch ? [scratch] : []),
    agent.usageOp(runId, 680, 0.9),
    agent.statusOp(runId, "done"),
  ]);
}

/** Continue a run after a person resolved its approval gate. */
async function runApproval(agent: AgentSession, runId: string, approved: boolean, command: string): Promise<void> {
  const parentRunId = scalar<string>(await agent.seq.row("AgentRun", runId), "parentRunId") || null;
  if (!approved) {
    await agent.commit([
      ...agent.messageOps({
        id: `msg-${shortId(10)}`,
        runId,
        sender: "system",
        authorName: "Orchestrator",
        text: `Command \`${command}\` was rejected.`,
      }),
      agent.statusOp(runId, "cancelled"),
      ...(parentRunId ? [agent.statusOp(parentRunId, "cancelled")] : []),
    ]);
    return;
  }

  const messageId = `msg-${shortId(10)}`;
  const toolCalls: InlineToolCall[] = [{ id: `tc-${shortId(6)}`, tool: "bash", summary: command, status: "running" }];
  await agent.commit([
    agent.statusOp(runId, "running"),
    ...(parentRunId ? [agent.statusOp(parentRunId, "running")] : []),
    ...agent.messageOps({ id: messageId, runId, sender: "assistant", authorName: "Builder agent", status: "streaming", toolCalls }),
  ]);
  await sleep(700);
  toolCalls[0]!.status = "done";
  toolCalls[0]!.output = CANNED_TESTS;
  await agent.commit([agent.toolCallsOp(messageId, toolCalls)]);
  await agent.streamText(messageId, `Approved and ran \`${command}\` (simulated in this hosted demo): 41 passed, 0 failed.`);
  const scratch = await agent.scratchpadOp(runId, `\n$ ${command}\n${CANNED_TESTS}\n`);
  await agent.commit([
    agent.toolCallsOp(messageId, toolCalls, "done"),
    ...(scratch ? [scratch] : []),
    agent.stepOp(runId, "output", "bash", "All reactive tests passed", CANNED_TESTS),
    agent.usageOp(runId, 890, 1.2),
    agent.statusOp(runId, "done"),
    ...(parentRunId
      ? [
          ...agent.messageOps({
            id: `msg-${shortId(10)}`,
            runId: parentRunId,
            sender: "assistant",
            authorName: "Orchestrator",
            text: `Builder worker \`${runId}\` completed \`${command}\` (exit 0).`,
          }),
          agent.statusOp(parentRunId, "done"),
        ]
      : []),
  ]);
}

/** A failed script must not leave a run spinning. */
function guarded(agent: AgentSession, runId: string, work: Promise<void>): Promise<void> {
  return work.catch(async (err) => {
    console.error("scripted agent failed", runId, err);
    await agent.commit([agent.statusOp(runId, "failed")]).catch(() => null);
  });
}

/** `/api/*` of the hosted orchestrator. Returns `null` for paths it does not own. */
export async function handleOrchestratorApi(
  request: Request,
  path: string,
  ctx: { seq: SequencerClient; userId: string; waitUntil(p: Promise<unknown>): void },
): Promise<Response | null> {
  const agent = new AgentSession(ctx.seq);
  const parts = path.split("/"); // ["", "api", "runs", "<id>", "chat"]

  if (path === "/api/drivers" && request.method === "GET") {
    return json({ drivers: HOSTED_DRIVERS });
  }
  if (request.method !== "POST") return null;

  if (path === "/api/runs/spawn") {
    const body = (await request.json()) as { title?: string; prompt?: string; role?: AgentRole };
    const prompt = String(body.prompt ?? "").slice(0, 2000);
    if (!prompt.trim()) return json({ error: "prompt is required" }, 400);
    const runId = `run-${shortId(8)}`;
    await agent.commit([
      {
        op: "put",
        model: "AgentRun",
        id: runId,
        fields: {
          title: String(body.title ?? prompt).slice(0, 56),
          prompt,
          role: body.role ?? "orchestrator",
          driver: "local",
          modelName: "scripted-demo",
          externalSessionId: "",
          status: "queued",
          projectId: ORCHESTRATOR_PROJECT,
          parentRunId: "",
          tokensUsed: 0,
          costCents: 0,
          startedAt: Date.now(),
          finishedAt: 0,
        },
        syncGroups: GROUPS,
      },
      ...agent.messageOps({ id: `msg-${shortId(10)}`, runId, sender: "user", authorName: ctx.userId, text: prompt }),
    ]);
    ctx.waitUntil(guarded(agent, runId, runTurn(agent, runId, prompt)));
    return json({ runId });
  }

  if (parts[2] === "runs" && parts[3] && parts[4] === "chat") {
    const runId = parts[3];
    const body = (await request.json()) as { text?: string };
    const text = String(body.text ?? "").slice(0, 2000);
    if (!text.trim()) return json({ error: "text is required" }, 400);
    if (!(await ctx.seq.row("AgentRun", runId))) return json({ error: "unknown run" }, 404);
    const messageId = `msg-${shortId(10)}`;
    await agent.commit(agent.messageOps({ id: messageId, runId, sender: "user", authorName: ctx.userId, text }));
    ctx.waitUntil(guarded(agent, runId, runTurn(agent, runId, text)));
    return json({ ok: true, messageId });
  }

  if (parts[2] === "runs" && parts[3] && parts[4] === "cancel") {
    const runId = parts[3];
    if (!(await ctx.seq.row("AgentRun", runId))) return json({ error: "unknown run" }, 404);
    await agent.commit([
      agent.statusOp(runId, "cancelled"),
      ...agent.messageOps({
        id: `msg-${shortId(10)}`,
        runId,
        sender: "system",
        authorName: "Orchestrator",
        text: `Run cancelled by ${ctx.userId}.`,
      }),
    ]);
    return json({ ok: true });
  }

  if (parts[2] === "approvals" && parts[3] && parts[4] === "resolve") {
    const gateId = parts[3];
    const body = (await request.json()) as { approved?: boolean };
    const approved = body.approved === true;
    const gate = await ctx.seq.row("ApprovalGate", gateId);
    if (!gate) return json({ error: "unknown gate" }, 404);
    if (scalar<string>(gate, "status") !== "pending") return json({ ok: true, gateId, alreadyResolved: true });
    const runId = scalar<string>(gate, "runId") ?? "";
    const command = scalar<string>(gate, "command") ?? SEED_GATE_COMMAND;
    // Two people may click at once. The sequencer deduplicates by client event id, so a fixed id
    // per gate lets exactly one resolution commit; only that one continues the run.
    const won = await agent.commitOnce(`gate-resolve:${gateId}`, {
      op: "patch",
      model: "ApprovalGate",
      id: gateId,
      fields: { status: approved ? "approved" : "rejected", resolvedBy: ctx.userId },
    });
    if (!won) return json({ ok: true, gateId, alreadyResolved: true });
    if (runId) ctx.waitUntil(guarded(agent, runId, runApproval(agent, runId, approved, command)));
    return json({ ok: true, gateId, approved });
  }

  return null;
}
