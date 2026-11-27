import { describe, expect, test } from "bun:test";
import { SyncedStore } from "@syncbase/client";
import {
  AgentRun,
  AgentStep,
  ApprovalGate,
  ChatMessage,
  ORCHESTRATOR_COMMANDS,
  ORCHESTRATOR_MODELS,
  Project,
  recordUsage,
} from "../src/shared/models.ts";
import { AcpStdioClient } from "../server/acp-client.ts";

describe("examples/agent-orchestrator models, streaming chat & ACP client", () => {
  test("project -> runs -> messages/steps relations, streaming Yjs ChatMessage, ApprovalGate, and recordUsage", async () => {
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
        driver: "claude-acp",
        status: "running",
        projectId: project.id,
      },
      { id: "r1" },
    );
    await run.save();

    expect(project.runs.items).toEqual([run]);

    const msg = store.create(ChatMessage, {
      runId: run.id,
      projectId: project.id,
      sender: "assistant",
      authorName: "Claude Code (ACP)",
      status: "streaming",
      toolCalls: [{ id: "t1", tool: "git", summary: "git status -sb", status: "done" }],
    });
    await msg.save();
    msg.body.doc.getText("content").insert(0, "Branch is clean ");
    msg.body.doc.getText("content").insert(16, "on main.");
    msg.status = "done";
    await msg.save();

    expect(run.messages.items.length).toBe(1);
    expect(msg.body.doc.getText("content").toString()).toBe("Branch is clean on main.");

    await store.runCommand(recordUsage, run, { tokens: 1000, costCents: 1.25 });
    await store.runCommand(recordUsage, run, { tokens: 500, costCents: 0.75 });
    expect(run.tokensUsed).toBe(1500);
    expect(run.costCents).toBe(2);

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

  test("AcpStdioClient completes JSON-RPC 2.0 initialize, session/new, streaming session/update, and session/request_permission", async () => {
    // Minimal mock ACP JSON-RPC 2.0 stdio agent executed as a child Bun process.
    const mockAcpAgent = `
      const rl = require("readline").createInterface({ input: process.stdin });
      let permResolver = null;
      rl.on("line", (line) => {
        const msg = JSON.parse(line);
        if (msg.method === "initialize") {
          console.log(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: 1, agentInfo: { name: "mock-acp" } } }));
        } else if (msg.method === "session/new") {
          console.log(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { sessionId: "acp-sess-1" } }));
        } else if (msg.method === "session/prompt") {
          console.log(JSON.stringify({ jsonrpc: "2.0", method: "session/update", params: { sessionId: "acp-sess-1", update: { sessionUpdate: "tool_call", toolCallId: "tc1", kind: "bash", title: "Run tests", status: "in_progress" } } }));
          // Send bidirectional permission request to host!
          console.log(JSON.stringify({ jsonrpc: "2.0", id: 99, method: "session/request_permission", params: { sessionId: "acp-sess-1", toolCall: { toolCallId: "tc1", title: "Run tests", kind: "bash" }, options: [{ optionId: "allow", name: "Allow once", kind: "allow_once" }, { optionId: "deny", name: "Reject", kind: "reject_once" }] } }));
          permResolver = (outcome) => {
            console.log(JSON.stringify({ jsonrpc: "2.0", method: "session/update", params: { sessionId: "acp-sess-1", update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Approved: " + outcome.optionId } } } }));
            console.log(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } }));
          };
        } else if (msg.id === 99 && permResolver) {
          permResolver(msg.result.outcome);
        }
      });
    `;

    const chunks: string[] = [];
    const toolEvents: string[] = [];
    const permPrompts: string[] = [];

    const client = AcpStdioClient.spawn([process.execPath, "-e", mockAcpAgent], {
      cwd: process.cwd(),
      callbacks: {
        onUpdate(_sid, u) {
          if (u.sessionUpdate === "agent_message_chunk" && u.content?.text) {
            chunks.push(u.content.text);
          }
          if (u.sessionUpdate === "tool_call" && u.title) {
            toolEvents.push(u.title);
          }
        },
        async onPermissionRequest(req) {
          permPrompts.push(req.toolCall?.title ?? "");
          return { outcome: "selected", optionId: "allow" };
        },
      },
    });

    try {
      const init = await client.initialize();
      expect(init.protocolVersion).toBe(1);
      const { sessionId } = await client.newSession(process.cwd());
      expect(sessionId).toBe("acp-sess-1");
      const done = await client.prompt(sessionId, "Run tests");
      expect(done.stopReason).toBe("end_turn");
      expect(toolEvents).toEqual(["Run tests"]);
      expect(permPrompts).toEqual(["Run tests"]);
      expect(chunks.join("")).toBe("Approved: allow");
    } finally {
      client.close();
    }
  });
});
