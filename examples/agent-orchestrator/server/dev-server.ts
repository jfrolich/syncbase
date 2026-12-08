import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import * as Y from "yjs";
import {
  SYNCBASE_BINARY_MIME,
  decodeWire,
  encodeWire,
  type MutationOp,
  resolveSchema,
} from "@syncbase/client";
import {
  type DurableObjectStateLike,
  EdgeSegmentReader,
  type HibernatableWebSocket,
  WorkspaceFanout,
  WorkspaceSequencer,
  answerDeclarativeRead,
  compactWorkspaceR2,
  createWasmSegmentCodec,
} from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type AgentDriverId,
  type AgentRole,
  type ChatMessageStatus,
  type ChatSender,
  type InlineToolCall,
  ORCHESTRATOR_COMMANDS,
  ORCHESTRATOR_MODELS,
  type RunStatus,
  type StepKind,
} from "../src/shared/models.ts";
import lockfile from "../syncbase.lock.json";
import { FileSystemR2Bucket, openDiskSqlite } from "./disk-storage.ts";
import {
  cancelDriverRun,
  detectLocalDrivers,
  runAcpTurn,
  runClaudeCliTurn,
  runCodexCliTurn,
} from "./drivers.ts";

const REPO_ROOT = path.resolve(import.meta.dir, "../../..");
const DIST_DIR = path.resolve(import.meta.dir, "../dist");
const DATA_DIR =
  process.env.ORCHESTRATOR_DATA_DIR ??
  path.join(REPO_ROOT, ".syncbase-data/agent-orchestrator");
const PORT = Number(process.env.PORT ?? process.env.ORCHESTRATOR_PORT ?? 8889);
const schema = resolveSchema({ models: ORCHESTRATOR_MODELS, lockfile }).schema;
const wasm = await loadSyncbaseWasm();
const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
const r2 = new FileSystemR2Bucket(path.join(DATA_DIR, "r2"));
const seqSqlite = openDiskSqlite(path.join(DATA_DIR, "sequencer.sqlite"));
const fanoutSqlite = openDiskSqlite(path.join(DATA_DIR, "fanout.sqlite"));
const reader = new EdgeSegmentReader(r2, codec);
const doState: DurableObjectStateLike = { storage: { sql: fanoutSqlite.sql } };

let fanout!: WorkspaceFanout;
const sequencer = new WorkspaceSequencer({
  workspaceId: "agent-orchestrator",
  schema,
  sql: seqSqlite.sql,
  r2,
  segmentCodec: codec,
  commands: ORCHESTRATOR_COMMANDS,
  flushThresholdEvents: 60,
  fanoutTargets: [
    { broadcastDelta: (batch, hashes) => fanout.broadcastDelta(batch, hashes) },
  ],
});
fanout = new WorkspaceFanout(doState, sequencer);
await sequencer.ensureInitialized();

let opCounter = 1;
const runDocs = new Map<string, Y.Doc>();
const msgDocs = new Map<string, Y.Doc>();
const runMeta = new Map<string, { driver: AgentDriverId; externalSessionId: string; projectId: string }>();
const pendingApprovalResolvers = new Map<string, (approved: boolean) => void>();

async function commitServerOp(op: MutationOp) {
  const id = `srv-${opCounter++}-${crypto.randomUUID().slice(0, 8)}`;
  await sequencer.commitBatch({
    userId: "orchestrator",
    syncGroups: ["proj:syncbase"],
    mutations: [{ localSeq: opCounter, clientEventId: id, op }],
  });
}

async function appendYjsField(
  cache: Map<string, Y.Doc>,
  model: "AgentRun" | "ChatMessage",
  id: string,
  field: string,
  projectId: string,
  chunk: string,
) {
  let doc = cache.get(id);
  if (!doc) {
    doc = new Y.Doc();
    cache.set(id, doc);
  }
  let captured: Uint8Array | null = null;
  const handler = (u: Uint8Array) => {
    captured = u;
  };
  doc.on("update", handler);
  const yText = doc.getText("content");
  yText.insert(yText.length, chunk);
  doc.off("update", handler);
  if (captured) {
    await commitServerOp({
      op: "crdtUpdate",
      model,
      id,
      field,
      update: captured,
      syncGroups: [`proj:${projectId}`],
    });
  }
}

async function appendScratchpad(runId: string, projectId: string, chunk: string) {
  await appendYjsField(runDocs, "AgentRun", runId, "scratchpad", projectId, chunk);
}

async function createChatMessage(params: {
  id?: string;
  runId: string;
  projectId: string;
  sender: ChatSender;
  authorName: string;
  status?: ChatMessageStatus;
  initialText?: string;
  toolCalls?: InlineToolCall[];
  createdAt?: number;
}): Promise<string> {
  const msgId = params.id ?? `msg-${crypto.randomUUID().slice(0, 10)}`;
  await commitServerOp({
    op: "put",
    model: "ChatMessage",
    id: msgId,
    fields: {
      runId: params.runId,
      projectId: params.projectId,
      sender: params.sender,
      authorName: params.authorName,
      status: params.status ?? "done",
      toolCalls: (params.toolCalls ?? []) as unknown as Record<string, unknown>[],
      createdAt: params.createdAt ?? Date.now(),
    },
    syncGroups: [`proj:${params.projectId}`],
  });
  if (params.initialText) {
    await appendYjsField(
      msgDocs,
      "ChatMessage",
      msgId,
      "body",
      params.projectId,
      params.initialText,
    );
  }
  return msgId;
}

async function updateChatMessage(
  msgId: string,
  projectId: string,
  patch: { status?: ChatMessageStatus; toolCalls?: InlineToolCall[] },
) {
  const fields: Record<string, any> = {};
  if (patch.status !== undefined) fields.status = patch.status;
  if (patch.toolCalls !== undefined) fields.toolCalls = patch.toolCalls;
  await commitServerOp({
    op: "patch",
    model: "ChatMessage",
    id: msgId,
    fields,
    syncGroups: [`proj:${projectId}`],
  });
}

async function streamTextToMessage(
  msgId: string,
  projectId: string,
  fullText: string,
  chunkSize = 32,
  delayMs = 10,
) {
  for (let i = 0; i < fullText.length; i += chunkSize) {
    const chunk = fullText.slice(i, i + chunkSize);
    await appendYjsField(msgDocs, "ChatMessage", msgId, "body", projectId, chunk);
    if (delayMs > 0) await Bun.sleep(delayMs);
  }
}

async function addStep(params: {
  runId: string;
  projectId: string;
  kind: StepKind;
  toolName?: string;
  summary: string;
  detail?: string;
}) {
  await commitServerOp({
    op: "put",
    model: "AgentStep",
    id: `step-${crypto.randomUUID().slice(0, 10)}`,
    fields: {
      runId: params.runId,
      projectId: params.projectId,
      kind: params.kind,
      toolName: params.toolName ?? "",
      summary: params.summary,
      detail: params.detail ?? "",
      createdAt: Date.now(),
    },
    syncGroups: [`proj:${params.projectId}`],
  });
}

async function updateRunStatus(runId: string, projectId: string, status: RunStatus) {
  await commitServerOp({
    op: "patch",
    model: "AgentRun",
    id: runId,
    fields: {
      status,
      ...(status === "done" || status === "failed" || status === "cancelled"
        ? { finishedAt: Date.now() }
        : {}),
    },
    syncGroups: [`proj:${projectId}`],
  });
}

async function recordRunUsage(runId: string, projectId: string, tokens: number, costCents: number) {
  await commitServerOp({
    op: "command",
    name: "recordUsage",
    model: "AgentRun",
    id: runId,
    payload: { tokens, costCents },
    syncGroups: [`proj:${projectId}`],
  });
}

async function runSafeLocalCommand(cmd: string[]): Promise<{ exitCode: number; output: string }> {
  const proc = Bun.spawn(cmd, { cwd: REPO_ROOT, stdout: "pipe", stderr: "pipe" });
  const [out, err, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { exitCode, output: `${out}${err ? `\n${err}` : ""}`.trim().slice(0, 3500) };
}

function readSafeRepoFile(relPath: string): string | null {
  const abs = path.resolve(REPO_ROOT, relPath.replace(/^\/+/, ""));
  if (!abs.startsWith(REPO_ROOT) || !existsSync(abs)) return null;
  try {
    return readFileSync(abs, "utf8").slice(0, 2200);
  } catch {
    return null;
  }
}

/**
 * Execute one conversational turn for `runId`, dispatching to:
 * - ACP stdio (`claude-acp`, `codex-acp`, `opencode-acp`)
 * - Direct local CLI streaming (`claude-cli`, `codex-cli`)
 * - Built-in zero-cost local repo tool responder (`local`)
 */
async function handleAgentChatTurn(params: {
  runId: string;
  projectId: string;
  userName: string;
  text: string;
  driverOverride?: AgentDriverId;
}) {
  const { runId, projectId, text } = params;
  const meta = runMeta.get(runId) ?? { driver: "local" as AgentDriverId, externalSessionId: "", projectId };
  const driver: AgentDriverId = params.driverOverride ?? meta.driver;
  meta.driver = driver;
  runMeta.set(runId, meta);

  await updateRunStatus(runId, projectId, "running");

  const toolCalls: InlineToolCall[] = [];
  const driverLabel = detectLocalDrivers().find((d) => d.id === driver)?.label ?? driver;
  const msgId = await createChatMessage({
    runId,
    projectId,
    sender: "assistant",
    authorName: driverLabel,
    status: "streaming",
    toolCalls,
  });

  const upsertTool = async (call: InlineToolCall) => {
    const idx = toolCalls.findIndex((t) => t.id === call.id);
    if (idx >= 0) toolCalls[idx] = { ...toolCalls[idx]!, ...call };
    else toolCalls.push(call);
    await updateChatMessage(msgId, projectId, { toolCalls: [...toolCalls] });
  };

  if (driver !== "local") {
    try {
      const hooks = {
        cwd: REPO_ROOT,
        externalSessionId: meta.externalSessionId || undefined,
        async onSessionId(sid: string) {
          meta.externalSessionId = sid;
          await commitServerOp({
            op: "patch",
            model: "AgentRun",
            id: runId,
            fields: { externalSessionId: sid },
            syncGroups: [`proj:${projectId}`],
          });
        },
        async onTextDelta(delta: string) {
          await appendYjsField(msgDocs, "ChatMessage", msgId, "body", projectId, delta);
        },
        async onThought(thought: string) {
          await appendScratchpad(runId, projectId, thought);
        },
        async onToolCall(call: InlineToolCall) {
          await upsertTool(call);
          await addStep({
            runId,
            projectId,
            kind: call.status === "error" ? "error" : "tool",
            toolName: call.tool,
            summary: call.summary,
            detail: call.output,
          });
        },
        async onUsage(tokens: number, costCents: number) {
          await recordRunUsage(runId, projectId, tokens, costCents);
        },
        async requestApproval(req: { title: string; command: string }) {
          const gateId = `gate-${crypto.randomUUID().slice(0, 8)}`;
          await commitServerOp({
            op: "put",
            model: "ApprovalGate",
            id: gateId,
            fields: {
              runId,
              projectId,
              title: req.title,
              command: req.command,
              status: "pending",
              resolvedBy: "",
              createdAt: Date.now(),
            },
            syncGroups: [],
          });
          await addStep({
            runId,
            projectId,
            kind: "approval",
            toolName: driver,
            summary: `ACP permission requested: ${req.title}`,
            detail: req.command,
          });
          await updateRunStatus(runId, projectId, "waiting_approval");
          const approved = await new Promise<boolean>((resolve) => {
            pendingApprovalResolvers.set(gateId, resolve);
          });
          await updateRunStatus(runId, projectId, "running");
          return approved;
        },
      };

      if (driver === "claude-acp" || driver === "codex-acp" || driver === "opencode-acp") {
        await runAcpTurn(runId, driver, text, hooks);
      } else if (driver === "claude-cli") {
        await runClaudeCliTurn(text, hooks);
      } else if (driver === "codex-cli") {
        await runCodexCliTurn(text, hooks);
      }

      await updateChatMessage(msgId, projectId, { status: "done" });
      await updateRunStatus(runId, projectId, "done");
      return;
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      await appendYjsField(
        msgDocs,
        "ChatMessage",
        msgId,
        "body",
        projectId,
        `\n\n[Driver \`${driver}\` error: ${msg}]`,
      );
      await updateChatMessage(msgId, projectId, { status: "error" });
      await addStep({ runId, projectId, kind: "error", toolName: driver, summary: msg });
      await updateRunStatus(runId, projectId, "failed");
      return;
    }
  }

  // --- Built-in local tool responder (instant, zero API cost) ---
  const lower = text.toLowerCase();
  const outputs: string[] = [];

  if (lower.includes("git") || lower.includes("status") || lower.includes("commit") || lower.includes("branch")) {
    const tId = `tc-${crypto.randomUUID().slice(0, 6)}`;
    await upsertTool({ id: tId, tool: "git", summary: "git status -sb && git log --oneline -5", status: "running" });
    const [st, lg] = await Promise.all([
      runSafeLocalCommand(["git", "status", "-sb"]),
      runSafeLocalCommand(["git", "log", "--oneline", "-5"]),
    ]);
    const out = `${st.output}\n\nRecent commits:\n${lg.output}`;
    await upsertTool({ id: tId, tool: "git", summary: "git status -sb && git log --oneline -5", status: "done", output: out });
    await addStep({ runId, projectId, kind: "tool", toolName: "git", summary: "Inspected git status & recent commits", detail: out });
    outputs.push(out);
  }

  const fileMatch = text.match(/([A-Za-z0-9_./-]+\.(md|ts|tsx|rs|toml|json))/);
  if (fileMatch || lower.includes("design") || lower.includes("architecture")) {
    const targetPath = fileMatch?.[1] ?? "DESIGN.md";
    const tId = `tc-${crypto.randomUUID().slice(0, 6)}`;
    await upsertTool({ id: tId, tool: "read", summary: `Read ${targetPath}`, status: "running" });
    const content = readSafeRepoFile(targetPath);
    if (content !== null) {
      await upsertTool({ id: tId, tool: "read", summary: `Read ${targetPath}`, status: "done", output: content.slice(0, 900) });
      await addStep({ runId, projectId, kind: "tool", toolName: "read", summary: `Read ${targetPath}` });
      outputs.push(`File ${targetPath}:\n${content}`);
    } else {
      await upsertTool({ id: tId, tool: "read", summary: `Read ${targetPath}`, status: "error", output: `Not found: ${targetPath}` });
    }
  }

  if (lower.includes("spawn") || lower.includes("worker") || lower.includes("subagent")) {
    const tId = `tc-${crypto.randomUUID().slice(0, 6)}`;
    const childId = `run-${crypto.randomUUID().slice(0, 8)}`;
    await upsertTool({ id: tId, tool: "spawn_worker", summary: `Spawn child worker ${childId}`, status: "running" });
    await commitServerOp({
      op: "put",
      model: "AgentRun",
      id: childId,
      fields: {
        title: `Worker: ${text.slice(0, 48)}`,
        prompt: text,
        role: "builder",
        driver: "local",
        modelName: "claude-opus-5.5",
        externalSessionId: "",
        status: "running",
        projectId,
        parentRunId: runId,
        tokensUsed: 320,
        costCents: 0.4,
        startedAt: Date.now(),
        finishedAt: 0,
      },
      syncGroups: [`proj:${projectId}`],
    });
    runMeta.set(childId, { driver: "local", externalSessionId: "", projectId });
    const st = await runSafeLocalCommand(["git", "status", "-sb"]);
    await createChatMessage({
      runId: childId,
      projectId,
      sender: "assistant",
      authorName: "Builder Worker",
      initialText: `Spawned from \`${runId}\`.\n\n\`\`\`\n${st.output}\n\`\`\`\nReady for follow-up chat.`,
    });
    await updateRunStatus(childId, projectId, "done");
    await upsertTool({ id: tId, tool: "spawn_worker", summary: `Spawned child worker ${childId}`, status: "done" });
    outputs.push(`Spawned child worker ${childId}`);
  }

  if (lower.includes("test") || lower.includes("verify")) {
    const gateId = `gate-${crypto.randomUUID().slice(0, 8)}`;
    await upsertTool({
      id: `tc-${crypto.randomUUID().slice(0, 6)}`,
      tool: "approval_gate",
      summary: "Request approval: bun test packages/reactive",
      status: "done",
    });
    await commitServerOp({
      op: "put",
      model: "ApprovalGate",
      id: gateId,
      fields: {
        runId,
        projectId,
        title: "Run local reactive unit tests",
        command: "bun test packages/reactive",
        status: "pending",
        resolvedBy: "",
        createdAt: Date.now(),
      },
      syncGroups: [],
    });
    pendingApprovalResolvers.set(gateId, (approved) => {
      void handleApprovalExecution(runId, projectId, approved, ["bun", "test", "packages/reactive"]);
    });
    await streamTextToMessage(
      msgId,
      projectId,
      "Opened an approval gate above for `bun test packages/reactive`. Click **Approve & Execute** to run it locally and stream the output back into this chat.",
    );
    await updateChatMessage(msgId, projectId, { status: "done" });
    await recordRunUsage(runId, projectId, 460, 0.6);
    await updateRunStatus(runId, projectId, "waiting_approval");
    return;
  }

  const reply =
    outputs.length > 0
      ? `Here's what I pulled directly from the local \`syncbase\` repo:\n\n\`\`\`\n${outputs[0]!.slice(0, 760)}\n\`\`\`\n\nSwitch the run driver to **Claude Code (ACP / CLI)**, **Codex (ACP / CLI)**, or **OpenCode (ACP)** above to chat with a real coding agent over ACP/stdio.`
      : `Synced live on \`${runId}\` over Syncbase (Rust WASM + R2 segments + Yjs streaming).\n\nTry:\n- **Check git status** or recent commits\n- **Read DESIGN.md** (or any repo file)\n- **Run tests** (opens a human approval gate)\n- **Spawn a worker** — or switch the driver dropdown to **Claude Code (ACP/CLI)**, **Codex (ACP/CLI)**, or **OpenCode (ACP)** for a live coding agent.`;

  await streamTextToMessage(msgId, projectId, reply);
  await updateChatMessage(msgId, projectId, { status: "done" });
  await appendScratchpad(runId, projectId, `\n[Chat] User: ${text}\n`);
  await recordRunUsage(runId, projectId, 680, 0.9);
  await updateRunStatus(runId, projectId, "done");
}

async function handleApprovalExecution(
  runId: string,
  projectId: string,
  approved: boolean,
  cmd: string[],
  parentRunId?: string,
) {
  if (!approved) {
    await createChatMessage({
      runId,
      projectId,
      sender: "system",
      authorName: "Orchestrator",
      initialText: `Command \`${cmd.join(" ")}\` was rejected.`,
    });
    await updateRunStatus(runId, projectId, "cancelled");
    if (parentRunId) await updateRunStatus(parentRunId, projectId, "cancelled");
    return;
  }

  await updateRunStatus(runId, projectId, "running");
  if (parentRunId) await updateRunStatus(parentRunId, projectId, "running");

  const toolCalls: InlineToolCall[] = [
    { id: `tc-${crypto.randomUUID().slice(0, 6)}`, tool: "bash", summary: cmd.join(" "), status: "running" },
  ];
  const msgId = await createChatMessage({
    runId,
    projectId,
    sender: "assistant",
    authorName: "Builder Agent",
    status: "streaming",
    toolCalls,
  });

  const res = await runSafeLocalCommand(cmd);
  toolCalls[0]!.status = res.exitCode === 0 ? "done" : "error";
  toolCalls[0]!.output = res.output;
  await updateChatMessage(msgId, projectId, { toolCalls: [...toolCalls] });

  await streamTextToMessage(
    msgId,
    projectId,
    res.exitCode === 0
      ? `Approved and ran \`${cmd.join(" ")}\` — passed cleanly (exit 0).`
      : `Ran \`${cmd.join(" ")}\` — exited with code ${res.exitCode}.`,
  );
  await updateChatMessage(msgId, projectId, { status: "done" });
  await appendScratchpad(runId, projectId, `\n$ ${cmd.join(" ")}\n${res.output}\n`);
  await addStep({
    runId,
    projectId,
    kind: res.exitCode === 0 ? "output" : "error",
    toolName: "bash",
    summary: res.exitCode === 0 ? "All reactive tests passed" : `Failed (exit ${res.exitCode})`,
    detail: res.output,
  });
  await recordRunUsage(runId, projectId, 890, 1.2);
  await updateRunStatus(runId, projectId, res.exitCode === 0 ? "done" : "failed");

  if (parentRunId) {
    await createChatMessage({
      runId: parentRunId,
      projectId,
      sender: "assistant",
      authorName: "Orchestrator",
      initialText: `Builder worker \`${runId}\` completed \`${cmd.join(" ")}\` (exit ${res.exitCode}).`,
    });
    await updateRunStatus(parentRunId, projectId, res.exitCode === 0 ? "done" : "failed");
  }
}

// --- Restore persisted runs/docs/gates on restart, or seed demo mission on fresh disk ---
const persistedBoot = await reader.readBootstrap(
  "agent-orchestrator",
  ["proj:syncbase"],
  sequencer.readHotRows(["proj:syncbase"]),
);
if (sequencer.manifest.headSeq > 0) {
  opCounter = sequencer.manifest.headSeq + 1;
  for (const { key, row } of persistedBoot.rows) {
    if (key.model === "AgentRun") {
      const driver =
        row.fields.driver?.kind === "scalar"
          ? (String(row.fields.driver.value) as AgentDriverId)
          : "local";
      const externalSessionId =
        row.fields.externalSessionId?.kind === "scalar"
          ? String(row.fields.externalSessionId.value ?? "")
          : "";
      const projectId =
        row.fields.projectId?.kind === "scalar"
          ? String(row.fields.projectId.value ?? "syncbase")
          : "syncbase";
      runMeta.set(key.id, { driver, externalSessionId, projectId });

      const sp = row.fields.scratchpad;
      if (sp?.kind === "crdt") {
        const doc = new Y.Doc();
        if (sp.value.checkpoint.length > 0) Y.applyUpdate(doc, sp.value.checkpoint);
        for (const u of sp.value.updates) Y.applyUpdate(doc, u.bytes);
        runDocs.set(key.id, doc);
      }
    } else if (key.model === "ChatMessage") {
      const body = row.fields.body;
      if (body?.kind === "crdt") {
        const doc = new Y.Doc();
        if (body.value.checkpoint.length > 0) Y.applyUpdate(doc, body.value.checkpoint);
        for (const u of body.value.updates) Y.applyUpdate(doc, u.bytes);
        msgDocs.set(key.id, doc);
      }
    } else if (
      key.model === "ApprovalGate" &&
      row.fields.status?.kind === "scalar" &&
      row.fields.status.value === "pending"
    ) {
      const runId =
        row.fields.runId?.kind === "scalar" ? String(row.fields.runId.value) : "";
      const projectId =
        row.fields.projectId?.kind === "scalar" ? String(row.fields.projectId.value) : "syncbase";
      const cmdStr =
        row.fields.command?.kind === "scalar" ? String(row.fields.command.value) : "";
      if (runId && cmdStr === "bun test packages/reactive") {
        pendingApprovalResolvers.set(key.id, (approved) => {
          void handleApprovalExecution(runId, projectId, approved, ["bun", "test", "packages/reactive"]);
        });
      }
    }
  }
} else {
  await commitServerOp({
    op: "put",
    model: "Project",
    id: "syncbase",
    fields: { name: "syncbase", repoPath: REPO_ROOT, branch: "main" },
    syncGroups: [],
  });

  const seedParentId = "run-mission-1";
  const seedChildRevId = "run-worker-rev";
  const seedChildBuildId = "run-worker-bld";
  const seedGateId = "gate-seed-1";

  runMeta.set(seedParentId, { driver: "local", externalSessionId: "", projectId: "syncbase" });
  runMeta.set(seedChildRevId, { driver: "local", externalSessionId: "", projectId: "syncbase" });
  runMeta.set(seedChildBuildId, { driver: "local", externalSessionId: "", projectId: "syncbase" });

  await commitServerOp({
    op: "put",
    model: "AgentRun",
    id: seedParentId,
    fields: {
      title: "Verify R2 range-read engine & reactive core",
      prompt: "Audit the segment reader, verify reactive tests, and summarize readiness.",
      role: "orchestrator",
      driver: "local",
      modelName: "claude-opus-5.5",
      externalSessionId: "",
      status: "waiting_approval",
      projectId: "syncbase",
      parentRunId: "",
      tokensUsed: 1840,
      costCents: 2.6,
      startedAt: Date.now() - 45_000,
      finishedAt: 0,
    },
    syncGroups: ["proj:syncbase"],
  });
  await createChatMessage({
    runId: seedParentId,
    projectId: "syncbase",
    sender: "user",
    authorName: "jaap",
    initialText: "Audit the R2 range-read segment engine, verify reactive tests, and summarize readiness.",
    createdAt: Date.now() - 44_000,
  });
  await createChatMessage({
    runId: seedParentId,
    projectId: "syncbase",
    sender: "assistant",
    authorName: "Orchestrator",
    initialText:
      "Decomposed this into two parallel workers:\n- **Reviewer (`run-worker-rev`)** — finished auditing `packages/cf/src/wasm-codec.ts`.\n- **Builder (`run-worker-bld`)** — waiting on approval to run `bun test packages/reactive`.\n\nChat with me here (or switch the run driver to **Claude Code ACP/CLI**, **Codex ACP/CLI**, or **OpenCode ACP**).",
    toolCalls: [
      { id: "seed-tc-1", tool: "spawn_worker", summary: "Spawned Reviewer + Builder child runs", status: "done" },
    ],
    createdAt: Date.now() - 38_000,
  });
  await appendScratchpad(seedParentId, "syncbase", "# Mission Scratchpad\n\n- Reviewer: done\n- Builder: waiting for approval\n");
  await addStep({ runId: seedParentId, projectId: "syncbase", kind: "thought", summary: "Decomposed mission into parallel Reviewer + Builder workers" });

  await commitServerOp({
    op: "put",
    model: "AgentRun",
    id: seedChildRevId,
    fields: {
      title: "Inspect segment reader & git tree",
      prompt: "Check git status and inspect range-read codec exports",
      role: "reviewer",
      driver: "local",
      modelName: "claude-opus-5.5",
      externalSessionId: "",
      status: "done",
      projectId: "syncbase",
      parentRunId: seedParentId,
      tokensUsed: 1120,
      costCents: 1.5,
      startedAt: Date.now() - 40_000,
      finishedAt: Date.now() - 28_000,
    },
    syncGroups: ["proj:syncbase"],
  });
  await createChatMessage({
    runId: seedChildRevId,
    projectId: "syncbase",
    sender: "assistant",
    authorName: "Reviewer",
    initialText: "Audited `packages/cf/src/wasm-codec.ts`: trailer suffix reads (32 B), cached CRC32 footers, and single posting/data block range reads are clean.",
    toolCalls: [{ id: "seed-tc-rev", tool: "read", summary: "Read packages/cf/src/wasm-codec.ts", status: "done" }],
    createdAt: Date.now() - 29_000,
  });
  await appendScratchpad(seedChildRevId, "syncbase", "## Review Summary\nRange-read codec verified cleanly.\n");
  await addStep({ runId: seedChildRevId, projectId: "syncbase", kind: "output", toolName: "read", summary: "Verified wasm-codec.ts range-read implementation" });

  await commitServerOp({
    op: "put",
    model: "AgentRun",
    id: seedChildBuildId,
    fields: {
      title: "Run local reactive test suite",
      prompt: "Execute bun test packages/reactive after human approval",
      role: "builder",
      driver: "local",
      modelName: "claude-opus-5.5",
      externalSessionId: "",
      status: "waiting_approval",
      projectId: "syncbase",
      parentRunId: seedParentId,
      tokensUsed: 640,
      costCents: 0.9,
      startedAt: Date.now() - 35_000,
      finishedAt: 0,
    },
    syncGroups: ["proj:syncbase"],
  });
  await createChatMessage({
    runId: seedChildBuildId,
    projectId: "syncbase",
    sender: "assistant",
    authorName: "Builder",
    initialText: "Ready to execute `bun test packages/reactive` in this local checkout. Approve the gate below to run and stream results back into this chat.",
    toolCalls: [{ id: "seed-tc-bld", tool: "approval_gate", summary: "Waiting for approval: bun test packages/reactive", status: "running" }],
    createdAt: Date.now() - 31_000,
  });
  await appendScratchpad(seedChildBuildId, "syncbase", "Ready to execute `bun test packages/reactive`...\n");
  await addStep({ runId: seedChildBuildId, projectId: "syncbase", kind: "approval", toolName: "bash", summary: "Approval requested: `bun test packages/reactive`" });

  await commitServerOp({
    op: "put",
    model: "ApprovalGate",
    id: seedGateId,
    fields: {
      runId: seedChildBuildId,
      projectId: "syncbase",
      title: "Run local reactive unit tests",
      command: "bun test packages/reactive",
      status: "pending",
      resolvedBy: "",
      createdAt: Date.now() - 30_000,
    },
    syncGroups: [],
  });

  pendingApprovalResolvers.set(seedGateId, (approved) => {
    void handleApprovalExecution(
      seedChildBuildId,
      "syncbase",
      approved,
      ["bun", "test", "packages/reactive"],
      seedParentId,
    );
  });

  await sequencer.flushL0ToR2();
}

interface WsData {
  adapter?: HibernatableWebSocket;
  userId: string;
  syncGroups: string[];
  clientId: string;
}

const INSTANT_MODELS = new Set(["Project", "ApprovalGate"]);

function cors(extra?: Record<string, string>): Record<string, string> {
  return {
    "access-control-allow-origin": "*",
    "access-control-allow-methods": "GET, POST, OPTIONS",
    "access-control-allow-headers": "content-type, authorization, x-user",
    ...extra,
  };
}

function jsonWithBytes(payload: unknown): Response {
  return new Response(
    JSON.stringify(payload, (_k, v) => (v instanceof Uint8Array ? { __u8: Array.from(v) } : v)),
    { headers: cors({ "content-type": "application/json" }) },
  );
}

function respond(req: Request, payload: unknown): Response {
  if ((req.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_MIME)) {
    return new Response(encodeWire(payload), {
      headers: cors({ "content-type": SYNCBASE_BINARY_MIME }),
    });
  }
  return jsonWithBytes(payload);
}

const server = Bun.serve<WsData>({
  hostname: "127.0.0.1",
  port: PORT,
  async fetch(req, srv) {
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: cors() });
    const url = new URL(req.url);
    const userId = url.searchParams.get("user") ?? req.headers.get("x-user") ?? "jaap";
    const syncGroups = ["proj:syncbase"];

    if (url.pathname === "/sync/ws") {
      const clientId = url.searchParams.get("clientId") ?? crypto.randomUUID();
      if (srv.upgrade(req, { data: { userId, syncGroups, clientId } })) return undefined;
      return new Response("Upgrade failed", { status: 400 });
    }
    if (url.pathname === "/sync/bootstrap") {
      const hot = sequencer.readHotRows(syncGroups);
      const boot = await reader.readBootstrap("agent-orchestrator", syncGroups, hot);
      return respond(req, {
        rows: boot.rows.filter((r) => INSTANT_MODELS.has(r.key.model)),
        headSeq: sequencer.manifest.headSeq,
      });
    }
    if ((url.pathname === "/sync/query" || url.pathname === "/sync/aggregate") && req.method === "POST") {
      // What the client's views of partial models are answered with: a page of a collection, a count.
      const r = await answerDeclarativeRead(req, { reader, workspaceId: "agent-orchestrator", schema, syncGroups, tail: (m) => sequencer.readTail(m) });
      if (r.status === 200) return respond(req, r.payload);
      return new Response(JSON.stringify(r.payload), { status: r.status, headers: cors({ "content-type": "application/json" }) });
    }

    if (url.pathname === "/sync/partial") {
      const model = url.searchParams.get("model") ?? "";
      const indexName = url.searchParams.get("index") ?? "";
      const keyValue = url.searchParams.get("value") ?? "";
      return respond(
        req,
        await reader.readPartial({
          workspaceId: "agent-orchestrator",
          model,
          indexName,
          keyValue,
          syncGroups,
          schema,
          tail: (m) => sequencer.readTail(m),
        }),
      );
    }
    if (url.pathname === "/sync/partial-batch" && req.method === "POST") {
      const ct = req.headers.get("content-type") ?? "";
      const body = ct.includes(SYNCBASE_BINARY_MIME)
        ? decodeWire<{ requests: Array<{ model: string; indexName: string; keyValue: string }> }>(
            new Uint8Array(await req.arrayBuffer()),
          )
        : ((await req.json()) as {
            requests?: Array<{ model: string; indexName: string; keyValue: string }>;
          });
      const reqs = Array.isArray(body?.requests) ? body.requests : [];
      const results = await Promise.all(
        reqs.map((r) =>
          reader.readPartial({
            workspaceId: "agent-orchestrator",
            model: r.model,
            indexName: r.indexName,
            keyValue: r.keyValue,
            syncGroups,
            schema,
            tail: (m) => sequencer.readTail(m),
          }),
        ),
      );
      return respond(req, { results });
    }
    if (url.pathname === "/sync/delta") {
      return respond(
        req,
        await sequencer.readDelta(Number(url.searchParams.get("lastSeq") ?? "0"), syncGroups),
      );
    }
    if (url.pathname === "/api/drivers") {
      return jsonWithBytes({ drivers: detectLocalDrivers() });
    }

    if (url.pathname.startsWith("/api/runs/") && url.pathname.endsWith("/chat") && req.method === "POST") {
      const runId = url.pathname.split("/")[3]!;
      const body = (await req.json()) as {
        text: string;
        projectId?: string;
        userId?: string;
        driver?: AgentDriverId;
      };
      const projectId = body.projectId ?? "syncbase";
      const authorName = body.userId ?? userId;
      if (body.driver) {
        await commitServerOp({
          op: "patch",
          model: "AgentRun",
          id: runId,
          fields: { driver: body.driver },
          syncGroups: [`proj:${projectId}`],
        });
      }
      const userMsgId = await createChatMessage({
        runId,
        projectId,
        sender: "user",
        authorName,
        initialText: body.text,
      });
      void handleAgentChatTurn({
        runId,
        projectId,
        userName: authorName,
        text: body.text,
        driverOverride: body.driver,
      });
      return jsonWithBytes({ ok: true, messageId: userMsgId });
    }

    if (url.pathname === "/api/runs/spawn" && req.method === "POST") {
      const body = (await req.json()) as {
        projectId?: string;
        title: string;
        prompt: string;
        role?: AgentRole;
        driver?: AgentDriverId;
      };
      const projectId = body.projectId ?? "syncbase";
      const role: AgentRole = body.role ?? "orchestrator";
      const driver: AgentDriverId = body.driver ?? "local";
      const runId = `run-${crypto.randomUUID().slice(0, 8)}`;
      runMeta.set(runId, { driver, externalSessionId: "", projectId });
      await commitServerOp({
        op: "put",
        model: "AgentRun",
        id: runId,
        fields: {
          title: body.title,
          prompt: body.prompt,
          role,
          driver,
          modelName: driver.startsWith("codex") ? "codex" : driver === "opencode-acp" ? "opencode" : "claude-opus-5.5",
          externalSessionId: "",
          status: "queued",
          projectId,
          parentRunId: "",
          tokensUsed: 0,
          costCents: 0,
          startedAt: Date.now(),
          finishedAt: 0,
        },
        syncGroups: [`proj:${projectId}`],
      });
      await createChatMessage({
        runId,
        projectId,
        sender: "user",
        authorName: userId,
        initialText: body.prompt,
      });
      void handleAgentChatTurn({
        runId,
        projectId,
        userName: userId,
        text: body.prompt,
        driverOverride: driver,
      });
      return jsonWithBytes({ runId });
    }

    if (url.pathname.startsWith("/api/approvals/") && url.pathname.endsWith("/resolve") && req.method === "POST") {
      const gateId = url.pathname.split("/")[3]!;
      const body = (await req.json()) as { approved: boolean; userId?: string };
      await commitServerOp({
        op: "patch",
        model: "ApprovalGate",
        id: gateId,
        fields: {
          status: body.approved ? "approved" : "rejected",
          resolvedBy: body.userId ?? userId,
        },
      });
      const resolver = pendingApprovalResolvers.get(gateId);
      if (resolver) {
        pendingApprovalResolvers.delete(gateId);
        resolver(body.approved);
      }
      return jsonWithBytes({ ok: true, gateId, approved: body.approved });
    }

    if (url.pathname.startsWith("/api/runs/") && url.pathname.endsWith("/cancel") && req.method === "POST") {
      const runId = url.pathname.split("/")[3]!;
      cancelDriverRun(runId);
      await updateRunStatus(runId, "syncbase", "cancelled");
      await createChatMessage({
        runId,
        projectId: "syncbase",
        sender: "system",
        authorName: "Orchestrator",
        initialText: `Run cancelled by ${userId}.`,
      });
      return jsonWithBytes({ ok: true });
    }

    if (url.pathname === "/api/stats") {
      return jsonWithBytes({
        manifest: sequencer.manifest,
        walSize: sequencer.walSize,
        r2RangeReads: r2.rangeReadCount,
        sequencerRpcCount: fanout.sequencerRpcCount,
      });
    }

    if (url.pathname === "/api/compact" && req.method === "POST") {
      await sequencer.flushL0ToR2();
      const compacted = await compactWorkspaceR2({
        workspaceId: "agent-orchestrator",
        schema,
        r2,
        sequencer,
        codec,
      });
      return jsonWithBytes({ compacted, manifest: sequencer.manifest });
    }

    if (existsSync(DIST_DIR)) {
      // Asset URLs in the build are relative, so under a deep link (`/team/eng/issue/x`) they are requested below it.
      const assets = url.pathname.lastIndexOf("/assets/");
      const rel =
        url.pathname === "/" ? "index.html" : url.pathname.slice(Math.max(assets, 0)).replace(/^\/+/, "");
      const filePath = path.resolve(DIST_DIR, rel);
      if (filePath.startsWith(DIST_DIR) && existsSync(filePath)) {
        return new Response(Bun.file(filePath));
      }
      const fallback = path.join(DIST_DIR, "index.html");
      if (existsSync(fallback)) return new Response(Bun.file(fallback));
    }

    return new Response("Syncbase Local Agent Orchestrator Server", { headers: cors() });
  },
  websocket: {
    open(ws) {
      let att: unknown = null;
      const adapter: HibernatableWebSocket = {
        send: (m) => ws.send(m),
        close: (c, r) => ws.close(c, r),
        serializeAttachment: (a) => {
          att = JSON.parse(JSON.stringify(a));
        },
        deserializeAttachment: () => att,
      };
      ws.data.adapter = adapter;
      fanout.acceptClient(adapter, {
        clientId: ws.data.clientId,
        userId: ws.data.userId,
        syncGroups: ws.data.syncGroups,
        subscriptions: [],
      });
    },
    async message(ws, msg) {
      if (ws.data.adapter) {
        const frame = typeof msg === "string" ? msg : new Uint8Array(msg);
        await fanout.onWebSocketMessage(ws.data.adapter, frame);
      }
    },
    close(ws) {
      if (ws.data.adapter) fanout.onWebSocketClose(ws.data.adapter);
    },
  },
});

console.log(`[syncbase-agent-orchestrator] listening on http://127.0.0.1:${server.port} (ACP + Claude/Codex + Syncbase)`);
