import * as Y from "yjs";
import { type MutationOp, type PendingMutation, stableId } from "@syncbase/client";
import { PROJECT_GROUP, PROJECT_ID } from "../../agent-orchestrator/src/shared/models.ts";

export const ORCHESTRATOR_GROUPS = [PROJECT_GROUP];
/** The command the seeded approval gate asks for; the hosted agent only simulates it. */
export const SEED_GATE_COMMAND = "bun test packages/reactive";

export function yjsText(text: string): Uint8Array {
  const doc = new Y.Doc();
  doc.getText("content").insert(0, text);
  return Y.encodeStateAsUpdate(doc);
}

/**
 * Seed mission for a hosted orchestrator room: one orchestrator run with a
 * finished reviewer worker and a builder worker waiting on a human approval.
 */
export function orchestratorSeedMutations(now = Date.now()): PendingMutation[] {
  const groups = ORCHESTRATOR_GROUPS;
  const ops: MutationOp[] = [];

  const run = (id: string, fields: Record<string, string | number>) =>
    ops.push({
      op: "put",
      model: "AgentRun",
      id,
      fields: {
        driver: "local",
        modelName: "scripted-demo",
        externalSessionId: "",
        projectId: PROJECT_ID,
        parentRunId: "",
        finishedAt: 0,
        ...fields,
      },
      syncGroups: groups,
    });
  const message = (
    id: string,
    runId: string,
    sender: "user" | "assistant",
    authorName: string,
    text: string,
    ageMs: number,
    toolCalls: unknown[] = [],
  ) => {
    ops.push({
      op: "put",
      model: "ChatMessage",
      id,
      fields: {
        runId,
        projectId: PROJECT_ID,
        sender,
        authorName,
        status: "done",
        toolCalls: toolCalls as never,
        createdAt: now - ageMs,
      },
      syncGroups: groups,
    });
    ops.push({ op: "crdtUpdate", model: "ChatMessage", id, field: "body", update: yjsText(text), syncGroups: groups });
  };
  const step = (id: string, runId: string, kind: string, toolName: string, summary: string, ageMs: number) =>
    ops.push({
      op: "put",
      model: "AgentStep",
      id,
      fields: { runId, projectId: PROJECT_ID, kind, toolName, summary, detail: "", createdAt: now - ageMs },
      syncGroups: groups,
    });
  const scratchpad = (runId: string, text: string) =>
    ops.push({ op: "crdtUpdate", model: "AgentRun", id: runId, field: "scratchpad", update: yjsText(text), syncGroups: groups });

  ops.push({
    op: "put",
    model: "Project",
    id: PROJECT_ID,
    fields: { name: "syncbase", repoPath: "hosted demo", branch: "main" },
    syncGroups: [],
  });

  run(stableId("run-mission-1"), {
    title: "Verify R2 range-read engine & reactive core",
    prompt: "Audit the segment reader, verify reactive tests, and summarize readiness.",
    role: "orchestrator",
    status: "waiting_approval",
    tokensUsed: 1840,
    costCents: 2.6,
    startedAt: now - 45_000,
  });
  message(
    stableId("msg-seed-1"),
    stableId("run-mission-1"),
    "user",
    "jaap",
    "Audit the R2 range-read segment engine, verify reactive tests, and summarize readiness.",
    44_000,
  );
  message(
    stableId("msg-seed-2"),
    stableId("run-mission-1"),
    "assistant",
    "Orchestrator",
    "Decomposed this into two parallel workers:\n- **Reviewer** finished auditing `packages/cf/src/wasm-codec.ts`.\n- **Builder** is waiting on approval to run `bun test packages/reactive`.\n\nThis hosted demo runs a scripted agent, so every reply, tool call and approval you see is written through the sync engine by a Worker. Open this page in a second tab to watch it stream in both.",
    38_000,
    [{ id: "seed-tc-1", tool: "spawn_worker", summary: "Spawned Reviewer + Builder child runs", status: "done" }],
  );
  scratchpad(stableId("run-mission-1"), "# Mission Scratchpad\n\n- Reviewer: done\n- Builder: waiting for approval\n");
  step(stableId("step-seed-1"), stableId("run-mission-1"), "thought", "", "Decomposed mission into parallel Reviewer + Builder workers", 37_000);

  run(stableId("run-worker-rev"), {
    title: "Inspect segment reader & git tree",
    prompt: "Check git status and inspect range-read codec exports",
    role: "reviewer",
    status: "done",
    parentRunId: stableId("run-mission-1"),
    tokensUsed: 1120,
    costCents: 1.5,
    startedAt: now - 40_000,
    finishedAt: now - 28_000,
  });
  message(
    stableId("msg-seed-3"),
    stableId("run-worker-rev"),
    "assistant",
    "Reviewer",
    "Audited `packages/cf/src/wasm-codec.ts`: trailer suffix reads (32 B), cached CRC32 footers, and single posting/data block range reads are clean.",
    29_000,
    [{ id: "seed-tc-rev", tool: "read", summary: "Read packages/cf/src/wasm-codec.ts", status: "done" }],
  );
  scratchpad(stableId("run-worker-rev"), "## Review Summary\nRange-read codec verified cleanly.\n");
  step(stableId("step-seed-2"), stableId("run-worker-rev"), "output", "read", "Verified wasm-codec.ts range-read implementation", 28_000);

  run(stableId("run-worker-bld"), {
    title: "Run reactive test suite",
    prompt: "Execute bun test packages/reactive after human approval",
    role: "builder",
    status: "waiting_approval",
    parentRunId: stableId("run-mission-1"),
    tokensUsed: 640,
    costCents: 0.9,
    startedAt: now - 35_000,
  });
  message(
    stableId("msg-seed-4"),
    stableId("run-worker-bld"),
    "assistant",
    "Builder",
    "Ready to run `bun test packages/reactive`. Approve the gate to continue; the result streams back into this chat.",
    31_000,
    [{ id: "seed-tc-bld", tool: "approval_gate", summary: `Waiting for approval: ${SEED_GATE_COMMAND}`, status: "running" }],
  );
  scratchpad(stableId("run-worker-bld"), `Ready to execute \`${SEED_GATE_COMMAND}\`...\n`);
  step(stableId("step-seed-3"), stableId("run-worker-bld"), "approval", "bash", `Approval requested: \`${SEED_GATE_COMMAND}\``, 30_000);

  ops.push({
    op: "put",
    model: "ApprovalGate",
    id: stableId("gate-seed-1"),
    fields: {
      runId: stableId("run-worker-bld"),
      projectId: PROJECT_ID,
      title: "Run reactive unit tests",
      command: SEED_GATE_COMMAND,
      status: "pending",
      resolvedBy: "",
      createdAt: now - 30_000,
    },
    syncGroups: [],
  });

  return ops.map((op, i) => ({ localSeq: i + 1, clientEventId: `seed-orch-${i + 1}`, op }));
}
