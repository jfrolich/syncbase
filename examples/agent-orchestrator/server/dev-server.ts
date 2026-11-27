import { Database } from "bun:sqlite";
import path from "node:path";
import * as Y from "yjs";
import { buildSchemaDescriptor, type MutationOp } from "@syncbase/client";
import {
  type DurableObjectStateLike,
  EdgeSegmentReader,
  type HibernatableWebSocket,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
} from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type AgentRole,
  ORCHESTRATOR_COMMANDS,
  ORCHESTRATOR_MODELS,
  type RunStatus,
  type StepKind,
} from "../src/shared/models.ts";

function createSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
  };
}

const REPO_ROOT = path.resolve(import.meta.dir, "../../..");
const PORT = Number(process.env.ORCHESTRATOR_PORT ?? 8889);
const schema = buildSchemaDescriptor(ORCHESTRATOR_MODELS);
const wasm = await loadSyncbaseWasm();
const codec = createWasmSegmentCodec(wasm, { blockSize: 1024 });
const r2 = new MemoryR2Bucket();
const reader = new EdgeSegmentReader(r2, codec);
const doState: DurableObjectStateLike = { storage: { sql: createSqlite() } };

let fanout!: WorkspaceFanout;
const sequencer = new WorkspaceSequencer({
  workspaceId: "agent-orchestrator",
  schema,
  sql: createSqlite(),
  r2,
  segmentCodec: codec,
  commands: ORCHESTRATOR_COMMANDS,
  flushThresholdEvents: 40,
  fanoutTargets: [
    { broadcastDelta: (batch, hashes) => fanout.broadcastDelta(batch, hashes) },
  ],
});
fanout = new WorkspaceFanout(doState, sequencer);

let opCounter = 1;
const runDocs = new Map<string, Y.Doc>();
const cancelledRuns = new Set<string>();
const pendingApprovalResolvers = new Map<string, (approved: boolean) => void>();

async function commitServerOp(op: MutationOp) {
  const id = `srv-${opCounter++}-${crypto.randomUUID().slice(0, 8)}`;
  await sequencer.commitBatch({
    userId: "orchestrator",
    syncGroups: ["proj:syncbase"],
    mutations: [{ localSeq: opCounter, clientEventId: id, op }],
  });
}

async function appendScratchpad(runId: string, projectId: string, chunk: string) {
  let doc = runDocs.get(runId);
  if (!doc) {
    doc = new Y.Doc();
    runDocs.set(runId, doc);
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
      model: "AgentRun",
      id: runId,
      field: "scratchpad",
      update: captured,
      syncGroups: [`proj:${projectId}`],
    });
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

/** Run a safe local allowlisted command in the repo and capture stdout+stderr. */
async function runSafeLocalCommand(cmd: string[]): Promise<{ exitCode: number; output: string }> {
  const proc = Bun.spawn(cmd, {
    cwd: REPO_ROOT,
    stdout: "pipe",
    stderr: "pipe",
  });
  const [out, err, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  const combined = `${out}${err ? `\n${err}` : ""}`.trim();
  return { exitCode, output: combined.slice(0, 4000) };
}

/**
 * Local multi-agent orchestrator execution pipeline:
 * 1. Parent Orchestrator inspects repo state (`git status -sb`, `git log -5`)
 * 2. Spawns two child runs (`builder` + `reviewer`) in parallel
 * 3. Builder requests human ApprovalGate before executing `bun test packages/reactive`
 * 4. On human approval, executes the real local test command and finishes the mission!
 */
async function executeMission(params: {
  runId: string;
  projectId: string;
  title: string;
  prompt: string;
  role: AgentRole;
  commandPreset?: string;
}) {
  const { runId, projectId, prompt, role } = params;
  await updateRunStatus(runId, projectId, "running");

  if (role === "shell") {
    const presetMap: Record<string, string[]> = {
      git_status: ["git", "status", "-sb"],
      git_log: ["git", "log", "--oneline", "-8"],
      test_reactive: ["bun", "test", "packages/reactive"],
      test_all: ["bun", "test", "packages/"],
    };
    const cmd = presetMap[params.commandPreset ?? "git_log"] ?? ["git", "log", "--oneline", "-8"];
    const cmdStr = cmd.join(" ");
    await addStep({ runId, projectId, kind: "tool", toolName: "bash", summary: `Run \`${cmdStr}\`` });
    await appendScratchpad(runId, projectId, `$ ${cmdStr}\n`);
    const res = await runSafeLocalCommand(cmd);
    await appendScratchpad(runId, projectId, `${res.output}\n\n[exit ${res.exitCode}]\n`);
    await addStep({
      runId,
      projectId,
      kind: res.exitCode === 0 ? "output" : "error",
      toolName: "bash",
      summary: res.exitCode === 0 ? "Command completed cleanly" : `Exited with code ${res.exitCode}`,
      detail: res.output,
    });
    await recordRunUsage(runId, projectId, 420, 0.3);
    await updateRunStatus(runId, projectId, res.exitCode === 0 ? "done" : "failed");
    return;
  }

  // Orchestrator mission: inspect repo, fan out child Builder + Reviewer runs, pause on ApprovalGate!
  await addStep({
    runId,
    projectId,
    kind: "thought",
    summary: "Planning local execution graph & inspecting git state",
    detail: prompt,
  });
  await appendScratchpad(runId, projectId, `# Mission: ${params.title}\n\nPrompt: ${prompt}\n\n`);

  const gitRes = await runSafeLocalCommand(["git", "log", "--oneline", "-4"]);
  await addStep({
    runId,
    projectId,
    kind: "tool",
    toolName: "git",
    summary: "Read recent commits (`git log --oneline -4`)",
    detail: gitRes.output,
  });
  await appendScratchpad(runId, projectId, `## Repo Snapshot\n\`\`\`\n${gitRes.output}\n\`\`\`\n\n`);
  await recordRunUsage(runId, projectId, 1250, 1.8);

  if (cancelledRuns.has(runId)) return;

  // Spawn child Reviewer (read-only analysis) and child Builder (requests ApprovalGate to run tests)
  const reviewerId = `run-${crypto.randomUUID().slice(0, 8)}`;
  const builderId = `run-${crypto.randomUUID().slice(0, 8)}`;

  await commitServerOp({
    op: "put",
    model: "AgentRun",
    id: reviewerId,
    fields: {
      title: `Review workspace tree for "${params.title}"`,
      prompt: `Inspect package layout for: ${prompt}`,
      role: "reviewer",
      modelName: "claude-opus-5.5",
      status: "running",
      projectId,
      parentRunId: runId,
      tokensUsed: 0,
      costCents: 0,
      startedAt: Date.now(),
      finishedAt: 0,
    },
    syncGroups: [`proj:${projectId}`],
  });

  await commitServerOp({
    op: "put",
    model: "AgentRun",
    id: builderId,
    fields: {
      title: `Verify test suite for "${params.title}"`,
      prompt: `Run local verification tests for: ${prompt}`,
      role: "builder",
      modelName: "claude-opus-5.5",
      status: "running",
      projectId,
      parentRunId: runId,
      tokensUsed: 0,
      costCents: 0,
      startedAt: Date.now(),
      finishedAt: 0,
    },
    syncGroups: [`proj:${projectId}`],
  });

  await addStep({
    runId,
    projectId,
    kind: "tool",
    toolName: "spawn_worker",
    summary: "Spawned child Reviewer + Builder runs",
    detail: `reviewer=${reviewerId}, builder=${builderId}`,
  });

  // Reviewer runs immediately (read-only git status).
  const statusRes = await runSafeLocalCommand(["git", "status", "-sb"]);
  await addStep({
    runId: reviewerId,
    projectId,
    kind: "tool",
    toolName: "git",
    summary: "Checked working tree (`git status -sb`)",
    detail: statusRes.output,
  });
  await appendScratchpad(
    reviewerId,
    projectId,
    `## Reviewer Findings\n\`\`\`\n${statusRes.output}\n\`\`\`\nTree inspected cleanly.\n`,
  );
  await recordRunUsage(reviewerId, projectId, 980, 1.4);
  await updateRunStatus(reviewerId, projectId, "done");

  if (cancelledRuns.has(runId) || cancelledRuns.has(builderId)) return;

  // Builder pauses on a real human-in-the-loop ApprovalGate before running `bun test packages/reactive`!
  const gateId = `gate-${crypto.randomUUID().slice(0, 8)}`;
  await commitServerOp({
    op: "put",
    model: "ApprovalGate",
    id: gateId,
    fields: {
      runId: builderId,
      projectId,
      title: "Run local reactive unit tests",
      command: "bun test packages/reactive",
      status: "pending",
      resolvedBy: "",
      createdAt: Date.now(),
    },
    syncGroups: [],
  });
  await addStep({
    runId: builderId,
    projectId,
    kind: "approval",
    toolName: "bash",
    summary: "Waiting for human approval: `bun test packages/reactive`",
  });
  await appendScratchpad(
    builderId,
    projectId,
    `Paused on human approval gate (${gateId}) before executing \`bun test packages/reactive\`...\n`,
  );
  await updateRunStatus(builderId, projectId, "waiting_approval");
  await updateRunStatus(runId, projectId, "waiting_approval");

  const approved = await new Promise<boolean>((resolve) => {
    pendingApprovalResolvers.set(gateId, resolve);
  });

  if (!approved || cancelledRuns.has(runId) || cancelledRuns.has(builderId)) {
    await appendScratchpad(builderId, projectId, "\nGate rejected or run cancelled.\n");
    await updateRunStatus(builderId, projectId, "cancelled");
    await updateRunStatus(runId, projectId, "cancelled");
    return;
  }

  await updateRunStatus(builderId, projectId, "running");
  await updateRunStatus(runId, projectId, "running");
  await appendScratchpad(builderId, projectId, "\nApproved! Running `bun test packages/reactive`...\n\n");

  const testRes = await runSafeLocalCommand(["bun", "test", "packages/reactive"]);
  await appendScratchpad(builderId, projectId, `\`\`\`\n${testRes.output}\n\`\`\`\n`);
  await addStep({
    runId: builderId,
    projectId,
    kind: testRes.exitCode === 0 ? "output" : "error",
    toolName: "bash",
    summary: testRes.exitCode === 0 ? "Tests passed cleanly" : `Tests failed (exit ${testRes.exitCode})`,
    detail: testRes.output,
  });
  await recordRunUsage(builderId, projectId, 1640, 2.3);
  await updateRunStatus(builderId, projectId, testRes.exitCode === 0 ? "done" : "failed");

  await appendScratchpad(
    runId,
    projectId,
    `## Summary\n- Reviewer (${reviewerId}): done\n- Builder (${builderId}): ${testRes.exitCode === 0 ? "tests passed" : "failed"}\n`,
  );
  await recordRunUsage(runId, projectId, 520, 0.7);
  await updateRunStatus(runId, projectId, testRes.exitCode === 0 ? "done" : "failed");
}

// Seed initial workspace + one active mission paused on an ApprovalGate so the UI is immediately rich & interactive!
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

await commitServerOp({
  op: "put",
  model: "AgentRun",
  id: seedParentId,
  fields: {
    title: "Verify R2 range-read engine & reactive core",
    prompt: "Audit the segment reader, verify reactive tests, and summarize readiness.",
    role: "orchestrator",
    modelName: "claude-opus-5.5",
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
await appendScratchpad(
  seedParentId,
  "syncbase",
  "# Mission: Verify R2 range-read engine & reactive core\n\n- Spawned Reviewer (`run-worker-rev`) — completed cleanly\n- Spawned Builder (`run-worker-bld`) — waiting on your approval to execute `bun test packages/reactive`\n\nYou can also edit this shared Yjs scratchpad or send a steering note below.\n",
);
await addStep({
  runId: seedParentId,
  projectId: "syncbase",
  kind: "thought",
  summary: "Decomposed mission into parallel Reviewer + Builder workers",
});

await commitServerOp({
  op: "put",
  model: "AgentRun",
  id: seedChildRevId,
  fields: {
    title: "Inspect segment reader & git tree",
    prompt: "Check git status and inspect range-read codec exports",
    role: "reviewer",
    modelName: "claude-opus-5.5",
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
await appendScratchpad(
  seedChildRevId,
  "syncbase",
  "## Review Summary\n- `packages/cf/src/wasm-codec.ts` performs 32-byte trailer suffix read + cached CRC32 footer + single posting/data block range reads.\n- No blocking issues found.\n",
);
await addStep({
  runId: seedChildRevId,
  projectId: "syncbase",
  kind: "output",
  toolName: "read",
  summary: "Verified wasm-codec.ts range-read implementation",
});

await commitServerOp({
  op: "put",
  model: "AgentRun",
  id: seedChildBuildId,
  fields: {
    title: "Run local reactive test suite",
    prompt: "Execute bun test packages/reactive after human approval",
    role: "builder",
    modelName: "claude-opus-5.5",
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
await appendScratchpad(
  seedChildBuildId,
  "syncbase",
  "Ready to execute `bun test packages/reactive` in local checkout.\nWaiting for approval gate `gate-seed-1`...\n",
);
await addStep({
  runId: seedChildBuildId,
  projectId: "syncbase",
  kind: "approval",
  toolName: "bash",
  summary: "Approval requested: `bun test packages/reactive`",
});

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

// Wire resolver for the seeded gate so clicking Approve actually executes `bun test packages/reactive`!
pendingApprovalResolvers.set(seedGateId, (approved) => {
  void (async () => {
    if (!approved) {
      await updateRunStatus(seedChildBuildId, "syncbase", "cancelled");
      await updateRunStatus(seedParentId, "syncbase", "cancelled");
      return;
    }
    await updateRunStatus(seedChildBuildId, "syncbase", "running");
    await updateRunStatus(seedParentId, "syncbase", "running");
    const res = await runSafeLocalCommand(["bun", "test", "packages/reactive"]);
    await appendScratchpad(seedChildBuildId, "syncbase", `\n$ bun test packages/reactive\n${res.output}\n`);
    await addStep({
      runId: seedChildBuildId,
      projectId: "syncbase",
      kind: res.exitCode === 0 ? "output" : "error",
      toolName: "bash",
      summary: res.exitCode === 0 ? "All reactive tests passed" : `Failed (exit ${res.exitCode})`,
      detail: res.output,
    });
    await recordRunUsage(seedChildBuildId, "syncbase", 890, 1.2);
    await updateRunStatus(seedChildBuildId, "syncbase", res.exitCode === 0 ? "done" : "failed");
    await appendScratchpad(seedParentId, "syncbase", `\nBuilder completed (exit ${res.exitCode}). Mission complete.\n`);
    await updateRunStatus(seedParentId, "syncbase", res.exitCode === 0 ? "done" : "failed");
  })();
});

await sequencer.flushL0ToR2();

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

const server = Bun.serve<WsData>({
  hostname: "127.0.0.1",
  port: PORT,
  async fetch(req, srv) {
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: cors() });
    const url = new URL(req.url);
    const userId = url.searchParams.get("user") ?? req.headers.get("x-user") ?? "operator";
    const syncGroups = ["proj:syncbase"];

    if (url.pathname === "/sync/ws") {
      const clientId = url.searchParams.get("clientId") ?? crypto.randomUUID();
      if (srv.upgrade(req, { data: { userId, syncGroups, clientId } })) return undefined;
      return new Response("Upgrade failed", { status: 400 });
    }
    if (url.pathname === "/sync/bootstrap") {
      const hot = sequencer.readHotRows(syncGroups);
      const boot = await reader.readBootstrap("agent-orchestrator", syncGroups, hot);
      return jsonWithBytes({
        rows: boot.rows.filter((r) => INSTANT_MODELS.has(r.key.model)),
        headSeq: sequencer.manifest.headSeq,
      });
    }
    if (url.pathname === "/sync/partial") {
      const model = url.searchParams.get("model") ?? "";
      const indexName = url.searchParams.get("index") ?? "";
      const keyValue = url.searchParams.get("value") ?? "";
      const hot = sequencer.readHotRows(syncGroups, model);
      return jsonWithBytes(
        await reader.readPartial({
          workspaceId: "agent-orchestrator",
          model,
          indexName,
          keyValue,
          syncGroups,
          hotRows: hot,
        }),
      );
    }
    if (url.pathname === "/sync/delta") {
      return jsonWithBytes(await sequencer.readDelta(Number(url.searchParams.get("lastSeq") ?? "0"), syncGroups));
    }

    // --- Local Agent Orchestrator control endpoints ---

    if (url.pathname === "/api/runs/spawn" && req.method === "POST") {
      const body = (await req.json()) as {
        projectId?: string;
        title: string;
        prompt: string;
        role?: AgentRole;
        commandPreset?: string;
      };
      const projectId = body.projectId ?? "syncbase";
      const role: AgentRole = body.role ?? "orchestrator";
      const runId = `run-${crypto.randomUUID().slice(0, 8)}`;
      await commitServerOp({
        op: "put",
        model: "AgentRun",
        id: runId,
        fields: {
          title: body.title,
          prompt: body.prompt,
          role,
          modelName: role === "shell" ? "local-shell" : "claude-opus-5.5",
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
      void executeMission({
        runId,
        projectId,
        title: body.title,
        prompt: body.prompt,
        role,
        commandPreset: body.commandPreset,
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

    if (url.pathname.startsWith("/api/runs/") && url.pathname.endsWith("/steer") && req.method === "POST") {
      const runId = url.pathname.split("/")[3]!;
      const body = (await req.json()) as { message: string; projectId?: string };
      const projectId = body.projectId ?? "syncbase";
      await addStep({
        runId,
        projectId,
        kind: "steer",
        summary: `Human steer: ${body.message}`,
      });
      await appendScratchpad(runId, projectId, `\n> [Steer from ${userId}]: ${body.message}\n`);
      return jsonWithBytes({ ok: true });
    }

    if (url.pathname.startsWith("/api/runs/") && url.pathname.endsWith("/cancel") && req.method === "POST") {
      const runId = url.pathname.split("/")[3]!;
      cancelledRuns.add(runId);
      await updateRunStatus(runId, "syncbase", "cancelled");
      await addStep({ runId, projectId: "syncbase", kind: "error", summary: `Cancelled by ${userId}` });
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
      if (ws.data.adapter) await fanout.onWebSocketMessage(ws.data.adapter, String(msg));
    },
    close(ws) {
      if (ws.data.adapter) fanout.onWebSocketClose(ws.data.adapter);
    },
  },
});

console.log(`[syncbase-agent-orchestrator] listening on http://127.0.0.1:${server.port} (repo: ${REPO_ROOT})`);
