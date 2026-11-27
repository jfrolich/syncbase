import { describe, expect, test } from "bun:test";
import { SyncedStore } from "@syncbase/client";
import {
  AgentRun,
  AgentStep,
  ApprovalGate,
  ORCHESTRATOR_COMMANDS,
  ORCHESTRATOR_MODELS,
  Project,
  recordUsage,
} from "../src/shared/models.ts";

describe("examples/agent-orchestrator models & semantic usage accounting", () => {
  test("project -> runs -> steps relations, ApprovalGate, Yjs scratchpad, and recordUsage command", async () => {
    const store = new SyncedStore({
      models: ORCHESTRATOR_MODELS,
      commands: ORCHESTRATOR_COMMANDS,
    });

    const project = store.create(Project, { name: "syncbase", repoPath: "/repo" }, { id: "p1" });
    await project.save();

    const run = store.create(
      AgentRun,
      {
        title: "Run tests",
        prompt: "Verify reactive suite",
        role: "builder",
        status: "running",
        projectId: project.id,
      },
      { id: "r1" },
    );
    await run.save();

    expect(project.runs.items).toEqual([run]);

    await store.runCommand(recordUsage, run, { tokens: 1000, costCents: 1.25 });
    await store.runCommand(recordUsage, run, { tokens: 500, costCents: 0.75 });
    expect(run.tokensUsed).toBe(1500);
    expect(run.costCents).toBe(2);

    run.scratchpad.doc.getText("content").insert(0, "All tests passed.\n");
    expect(run.scratchpad.doc.getText("content").toString()).toBe("All tests passed.\n");

    const step = store.create(AgentStep, {
      runId: run.id,
      projectId: project.id,
      kind: "tool",
      toolName: "bash",
      summary: "bun test packages/reactive",
    });
    await step.save();
    expect(run.steps.items).toEqual([step]);

    const gate = store.create(ApprovalGate, {
      runId: run.id,
      projectId: project.id,
      title: "Run tests",
      command: "bun test packages/reactive",
      status: "pending",
    });
    await gate.save();
    gate.status = "approved";
    await gate.save();
    expect(store.get(ApprovalGate, gate.id)?.status).toBe("approved");
  });
});
