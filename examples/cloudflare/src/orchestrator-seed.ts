import * as Y from "yjs";
import type { MutationOp, PendingMutation } from "@syncbase/client";

export const ORCHESTRATOR_PROJECT = "syncbase";
export const ORCHESTRATOR_GROUPS = [`proj:${ORCHESTRATOR_PROJECT}`];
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
        projectId: ORCHESTRATOR_PROJECT,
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
        projectId: ORCHESTRATOR_PROJECT,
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
      fields: { runId, projectId: ORCHESTRATOR_PROJECT, kind, toolName, summary, detail: "", createdAt: now - ageMs },
      syncGroups: groups,
    });
  const scratchpad = (runId: string, text: string) =>
    ops.push({ op: "crdtUpdate", model: "AgentRun", id: runId, field: "scratchpad", update: yjsText(text), syncGroups: groups });

  ops.push({
    op: "put",
    model: "Project",
    id: ORCHESTRATOR_PROJECT,
    fields: { name: "syncbase", repoPath: "hosted demo", branch: "main" },
    syncGroups: [],
  });

  run("run-mission-1", {
    title: "Verify R2 range-read engine & reactive core",
    prompt: "Audit the segment reader, verify reactive tests, and summarize readiness.",
    role: "orchestrator",
    status: "waiting_approval",
    tokensUsed: 1840,
    costCents: 2.6,
    startedAt: now - 45_000,
  });
  message(
    "msg-seed-1",
    "run-mission-1",
    "user",
    "jaap",
    "Audit the R2 range-read segment engine, verify reactive tests, and summarize readiness.",
    44_000,
  );
  message(
    "msg-seed-2",
    "run-mission-1",
    "assistant",
    "Orchestrator",
    "Decomposed this into two parallel workers:\n- **Reviewer (`run-worker-rev`)** finished auditing `packages/cf/src/wasm-codec.ts`.\n- **Builder (`run-worker-bld`)** is waiting on approval to run `bun test packages/reactive`.\n\nThis hosted demo runs a scripted agent, so every reply, tool call and approval you see is written through the sync engine by a Worker. Open this page in a second tab to watch it stream in both.",
    38_000,
    [{ id: "seed-tc-1", tool: "spawn_worker", summary: "Spawned Reviewer + Builder child runs", status: "done" }],
  );
  scratchpad("run-mission-1", "# Mission Scratchpad\n\n- Reviewer: done\n- Builder: waiting for approval\n");
  step("step-seed-1", "run-mission-1", "thought", "", "Decomposed mission into parallel Reviewer + Builder workers", 37_000);

  run("run-worker-rev", {
    title: "Inspect segment reader & git tree",
    prompt: "Check git status and inspect range-read codec exports",
    role: "reviewer",
    status: "done",
    parentRunId: "run-mission-1",
    tokensUsed: 1120,
    costCents: 1.5,
    startedAt: now - 40_000,
    finishedAt: now - 28_000,
  });
  message(
    "msg-seed-3",
    "run-worker-rev",
    "assistant",
    "Reviewer",
    "Audited `packages/cf/src/wasm-codec.ts`: trailer suffix reads (32 B), cached CRC32 footers, and single posting/data block range reads are clean.",
    29_000,
    [{ id: "seed-tc-rev", tool: "read", summary: "Read packages/cf/src/wasm-codec.ts", status: "done" }],
  );
  scratchpad("run-worker-rev", "## Review Summary\nRange-read codec verified cleanly.\n");
  step("step-seed-2", "run-worker-rev", "output", "read", "Verified wasm-codec.ts range-read implementation", 28_000);

  run("run-worker-bld", {
    title: "Run reactive test suite",
    prompt: "Execute bun test packages/reactive after human approval",
    role: "builder",
    status: "waiting_approval",
    parentRunId: "run-mission-1",
    tokensUsed: 640,
    costCents: 0.9,
    startedAt: now - 35_000,
  });
  message(
    "msg-seed-4",
    "run-worker-bld",
    "assistant",
    "Builder",
    "Ready to run `bun test packages/reactive`. Approve the gate to continue; the result streams back into this chat.",
    31_000,
    [{ id: "seed-tc-bld", tool: "approval_gate", summary: `Waiting for approval: ${SEED_GATE_COMMAND}`, status: "running" }],
  );
  scratchpad("run-worker-bld", `Ready to execute \`${SEED_GATE_COMMAND}\`...\n`);
  step("step-seed-3", "run-worker-bld", "approval", "bash", `Approval requested: \`${SEED_GATE_COMMAND}\``, 30_000);

  ops.push({
    op: "put",
    model: "ApprovalGate",
    id: "gate-seed-1",
    fields: {
      runId: "run-worker-bld",
      projectId: ORCHESTRATOR_PROJECT,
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
