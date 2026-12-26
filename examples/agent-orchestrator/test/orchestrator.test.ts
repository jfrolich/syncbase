import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import * as Y from "yjs";
import { type RustWasmModule, SyncedStore, createInProcessHost, resolveSchema } from "@syncbase/client";
import { EdgeSegmentReader, WorkspaceSequencer, createWasmSegmentCodec } from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";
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
import lockfile from "../syncbase.lock.json";
import { AcpStdioClient } from "../server/acp-client.ts";
import { FileSystemR2Bucket, openDiskSqlite } from "../server/disk-storage.ts";
import { rid } from "../../../packages/client/test/rid.ts";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

describe("examples/agent-orchestrator models, streaming chat & ACP client", () => {
  test("project -> runs -> messages/steps relations, streaming Yjs ChatMessage, ApprovalGate, and recordUsage", async () => {
    // The app's setup without a server: the engine host (with the commands) and a tab on it.
    const host = createInProcessHost({ models: ORCHESTRATOR_MODELS, lockfile, commands: ORCHESTRATOR_COMMANDS, wasm, opfsOptions: { getOpfsRoot: async () => null } });
    const store = new SyncedStore({ userId: "u", models: ORCHESTRATOR_MODELS, lockfile, host });
    /** A query's rows reach the tab (relations read through the host's queries). */
    const load = async (q: Parameters<typeof store.preload>[0]) => {
      await store.preload(q);
      for (let i = 0; i < 3; i++) {
        await host.settled();
        await store.settled();
      }
    };

    const project = store.create(Project, { name: "syncbase", repoPath: "/repo" }, { id: rid("p1") });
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
      { id: rid("r1") },
    );
    await run.save();
    await project.runs.load();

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
    await run.messages.load();

    expect(run.messages.items.length).toBe(1);
    expect(msg.body.doc.getText("content").toString()).toBe("Branch is clean on main.");

    await store.runCommand(recordUsage, run, { tokens: 1000, costCents: 1.25 });
    await store.runCommand(recordUsage, run, { tokens: 500, costCents: 0.75 });
    await project.runs.load();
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
    await run.steps.load();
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
    await load(store.query(ApprovalGate).where("runId", run.id));
    expect(store.get(ApprovalGate, gate.id)?.status).toBe("approved");
    // The host's engine holds every write: a fresh query of the gates sees the approval.
    expect(store.query(ApprovalGate).where("runId", run.id).all().map((g) => g.status)).toEqual(["approved"]);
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

  test("disk-backed SQLite + FileSystemR2Bucket persists flushed segments and hot WAL across server restarts", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-orch-disk-"));
    try {
      const { schema } = resolveSchema({ models: ORCHESTRATOR_MODELS, lockfile });
      const wasm = await loadSyncbaseWasm();
      const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });

      // Boot 1: write run + Yjs ChatMessage, flush L0 to disk R2, then write an un-flushed hot WAL usage update
      const r2A = new FileSystemR2Bucket(path.join(tmpDir, "r2"));
      const dbA = openDiskSqlite(path.join(tmpDir, "seq.sqlite"));
      const seqA = new WorkspaceSequencer({
        workspaceId: "orch-disk-test",
        schema,
        sql: dbA.sql,
        r2: r2A,
        segmentCodec: codec,
        commands: ORCHESTRATOR_COMMANDS,
      });
      await seqA.ensureInitialized();
      const ydoc = new Y.Doc();
      ydoc.getText("content").insert(0, "Persisted chat body");
      const yUpdate = Y.encodeStateAsUpdate(ydoc);

      await seqA.commitBatch({
        userId: "jaap",
        syncGroups: [`proj:${rid("p1")}`],
        mutations: [
          {
            localSeq: 1,
            clientEventId: "e1",
            op: {
              op: "put",
              model: "AgentRun",
              id: rid("r-disk"),
              fields: { title: "Disk run", projectId: rid("p1"), tokensUsed: 100, costCents: 0.5 },
              syncGroups: [`proj:${rid("p1")}`],
            },
          },
          {
            localSeq: 2,
            clientEventId: "e2",
            op: {
              op: "put",
              model: "ChatMessage",
              id: rid("m-disk"),
              fields: { runId: rid("r-disk"), projectId: rid("p1"), sender: "assistant", authorName: "Claude" },
              syncGroups: [`proj:${rid("p1")}`],
            },
          },
          {
            localSeq: 3,
            clientEventId: "e3",
            op: {
              op: "crdtUpdate",
              model: "ChatMessage",
              id: rid("m-disk"),
              field: "body",
              update: yUpdate,
              syncGroups: [`proj:${rid("p1")}`],
            },
          },
        ],
      });
      await seqA.flushL0ToR2();

      // Commit one more semantic recordUsage into hot WAL (NOT flushed)
      await seqA.commitBatch({
        userId: "jaap",
        syncGroups: [`proj:${rid("p1")}`],
        mutations: [
          {
            localSeq: 4,
            clientEventId: "e4",
            op: {
              op: "command",
              name: "recordUsage",
              model: "AgentRun",
              id: rid("r-disk"),
              payload: { tokens: 250, costCents: 1.5 },
              syncGroups: [`proj:${rid("p1")}`],
            },
          },
        ],
      });
      dbA.close();

      // Boot 2: fresh Sequencer + EdgeSegmentReader on the SAME directory
      const r2B = new FileSystemR2Bucket(path.join(tmpDir, "r2"));
      const dbB = openDiskSqlite(path.join(tmpDir, "seq.sqlite"));
      const seqB = new WorkspaceSequencer({
        workspaceId: "orch-disk-test",
        schema,
        sql: dbB.sql,
        r2: r2B,
        segmentCodec: codec,
        commands: ORCHESTRATOR_COMMANDS,
      });
      await seqB.ensureInitialized();
      expect(seqB.manifest.headSeq).toBe(4);

      // Apply another semantic recordUsage AFTER restart to verify flushed R2 state was hydrated into Sequencer!
      await seqB.commitBatch({
        userId: "jaap",
        syncGroups: [`proj:${rid("p1")}`],
        mutations: [
          {
            localSeq: 5,
            clientEventId: "e5",
            op: {
              op: "command",
              name: "recordUsage",
              model: "AgentRun",
              id: rid("r-disk"),
              payload: { tokens: 50, costCents: 0.25 },
              syncGroups: [`proj:${rid("p1")}`],
            },
          },
        ],
      });

      const readerB = new EdgeSegmentReader(r2B, codec);
      const runs = await readerB.readPartial({
        workspaceId: "orch-disk-test",
        model: "AgentRun",
        indexName: "projectId",
        keyValue: rid("p1"),
        syncGroups: [`proj:${rid("p1")}`],
        schema,
        tail: (m) => seqB.readTail(m),
      });
      expect(runs.rows.length).toBe(1);
      expect(runs.rows[0]!.row.fields.tokensUsed?.kind === "scalar" && runs.rows[0]!.row.fields.tokensUsed.value).toBe(400);
      expect(r2B.rangeReadCount).toBeGreaterThan(0);

      const msgs = await readerB.readPartial({
        workspaceId: "orch-disk-test",
        model: "ChatMessage",
        indexName: "runId",
        keyValue: rid("r-disk"),
        syncGroups: [`proj:${rid("p1")}`],
        schema,
        tail: (m) => seqB.readTail(m),
      });
      expect(msgs.rows.length).toBe(1);
      const bodyField = msgs.rows[0]!.row.fields.body;
      expect(bodyField?.kind).toBe("crdt");
      if (bodyField?.kind === "crdt") {
        const restoredDoc = new Y.Doc();
        for (const u of bodyField.value.updates) Y.applyUpdate(restoredDoc, u.bytes);
        expect(restoredDoc.getText("content").toString()).toBe("Persisted chat body");
      }
      dbB.close();
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
