import type { AgentDriverId, InlineToolCall } from "../src/shared/models.ts";
import { type AcpPermissionRequest, AcpStdioClient } from "./acp-client.ts";

export interface DriverInfo {
  id: AgentDriverId;
  label: string;
  protocol: "acp" | "cli-stream" | "local";
  available: boolean;
  command: string;
}

export interface DriverRunHooks {
  cwd: string;
  externalSessionId?: string;
  onSessionId(sessionId: string): void | Promise<void>;
  onTextDelta(delta: string): void | Promise<void>;
  onThought?(text: string): void | Promise<void>;
  onToolCall(call: InlineToolCall): void | Promise<void>;
  onUsage?(tokens: number, costCents: number): void | Promise<void>;
  requestApproval(params: {
    title: string;
    command: string;
  }): Promise<boolean>;
}

const activeAcpSessions = new Map<
  string,
  { client: AcpStdioClient; sessionId: string }
>();

/** Detect available local agent binaries and ACP adapters on this host. */
export function detectLocalDrivers(): DriverInfo[] {
  const hasClaude = Boolean(Bun.which("claude"));
  const hasCodex = Boolean(Bun.which("codex"));
  const hasOpenCode = Boolean(Bun.which("opencode"));
  const hasClaudeAcpBin = Boolean(
    Bun.which("claude-code-acp") || Bun.which("claude-agent-acp") || process.env.SYNCBASE_CLAUDE_ACP_CMD,
  );
  const hasCodexAcpBin = Boolean(
    Bun.which("codex-acp") || process.env.SYNCBASE_CODEX_ACP_CMD,
  );
  const hasNpx = Boolean(Bun.which("npx"));

  return [
    {
      id: "claude-acp",
      label: "Claude Code (ACP)",
      protocol: "acp",
      available: hasClaudeAcpBin || (hasClaude && hasNpx),
      command:
        process.env.SYNCBASE_CLAUDE_ACP_CMD ??
        (Bun.which("claude-agent-acp")
          ? "claude-agent-acp"
          : Bun.which("claude-code-acp")
            ? "claude-code-acp"
            : "npx -y @zed-industries/claude-code-acp"),
    },
    {
      id: "codex-acp",
      label: "Codex (ACP)",
      protocol: "acp",
      available: hasCodexAcpBin || (hasCodex && hasNpx),
      command:
        process.env.SYNCBASE_CODEX_ACP_CMD ??
        (Bun.which("codex-acp") ? "codex-acp" : "npx -y @zed-industries/codex-acp"),
    },
    {
      id: "opencode-acp",
      label: "OpenCode (ACP)",
      protocol: "acp",
      available: hasOpenCode,
      command: "opencode acp",
    },
    {
      id: "claude-cli",
      label: "Claude Code (CLI stream-json)",
      protocol: "cli-stream",
      available: hasClaude,
      command: "claude -p --output-format stream-json",
    },
    {
      id: "codex-cli",
      label: "Codex (CLI exec --json)",
      protocol: "cli-stream",
      available: hasCodex,
      command: "codex exec --json",
    },
    {
      id: "local",
      label: "Local Tools (built-in)",
      protocol: "local",
      available: true,
      command: "built-in repo tools",
    },
  ];
}

export function cancelDriverRun(runId: string): void {
  const active = activeAcpSessions.get(runId);
  if (active) {
    active.client.cancel(active.sessionId);
    active.client.close();
    activeAcpSessions.delete(runId);
  }
}

/**
 * Execute one conversational turn over ACP (JSON-RPC 2.0 stdio), reusing the
 * spawned ACP process + session across turns for the same `runId`!
 */
export async function runAcpTurn(
  runId: string,
  driver: "claude-acp" | "codex-acp" | "opencode-acp",
  prompt: string,
  hooks: DriverRunHooks,
): Promise<void> {
  const info = detectLocalDrivers().find((d) => d.id === driver);
  const cmd = (info?.command ?? "opencode acp").split(/\s+/).filter(Boolean);

  let sessionEntry = activeAcpSessions.get(runId);
  if (!sessionEntry) {
    const client = AcpStdioClient.spawn(cmd, {
      cwd: hooks.cwd,
      callbacks: {
        async onUpdate(_sid, update) {
          if (update.sessionUpdate === "agent_message_chunk" && update.content?.text) {
            await hooks.onTextDelta(update.content.text);
          } else if (update.sessionUpdate === "agent_thought_chunk" && update.content?.text) {
            await hooks.onThought?.(update.content.text);
          } else if (
            update.sessionUpdate === "tool_call" ||
            update.sessionUpdate === "tool_call_update"
          ) {
            await hooks.onToolCall({
              id: update.toolCallId ?? `acp-${Date.now()}`,
              tool: update.kind ?? "acp_tool",
              summary: update.title ?? update.sessionUpdate,
              status:
                update.status === "completed"
                  ? "done"
                  : update.status === "failed"
                    ? "error"
                    : "running",
              output:
                update.rawOutput !== undefined
                  ? typeof update.rawOutput === "string"
                    ? update.rawOutput.slice(0, 1200)
                    : JSON.stringify(update.rawOutput).slice(0, 1200)
                  : undefined,
            });
          }
        },
        async onPermissionRequest(req: AcpPermissionRequest) {
          const title = req.toolCall?.title ?? "ACP agent requested permission";
          const command =
            req.toolCall?.rawInput !== undefined
              ? JSON.stringify(req.toolCall.rawInput).slice(0, 240)
              : req.toolCall?.kind ?? "tool execution";
          const approved = await hooks.requestApproval({ title, command });
          if (!approved) {
            const rejectOpt = req.options.find((o) => o.kind?.startsWith("reject"));
            return rejectOpt
              ? { outcome: "selected", optionId: rejectOpt.optionId }
              : { outcome: "cancelled" };
          }
          const allowOpt =
            req.options.find((o) => o.kind === "allow_once") ??
            req.options.find((o) => o.kind?.startsWith("allow")) ??
            req.options[0];
          return allowOpt
            ? { outcome: "selected", optionId: allowOpt.optionId }
            : { outcome: "cancelled" };
        },
      },
    });
    await client.initialize();
    const { sessionId } = await client.newSession(hooks.cwd);
    sessionEntry = { client, sessionId };
    activeAcpSessions.set(runId, sessionEntry);
    await hooks.onSessionId(sessionId);
  }

  await sessionEntry.client.prompt(sessionEntry.sessionId, prompt);
}

/**
 * Execute one conversational turn via the locally installed `claude` CLI
 * (`--print --output-format stream-json --verbose --include-partial-messages`),
 * resuming the same Claude session across turns.
 */
export async function runClaudeCliTurn(
  prompt: string,
  hooks: DriverRunHooks,
): Promise<void> {
  const args = [
    "claude",
    "-p",
    prompt,
    "--output-format",
    "stream-json",
    "--verbose",
    "--include-partial-messages",
  ];
  if (hooks.externalSessionId) {
    args.push("--resume", hooks.externalSessionId);
  }

  const proc = Bun.spawn(args, {
    cwd: hooks.cwd,
    stdout: "pipe",
    stderr: "pipe",
  });

  const reader = proc.stdout.getReader();
  const decoder = new TextDecoder();
  let buf = "";
  let streamedAnyDelta = false;
  let lastResultError = "";

  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    buf += decoder.decode(value, { stream: true });
    const lines = buf.split("\n");
    buf = lines.pop() ?? "";
    for (const raw of lines) {
      const line = raw.trim();
      if (!line) continue;
      let ev: any;
      try {
        ev = JSON.parse(line);
      } catch {
        continue;
      }
      if (ev.session_id) {
        await hooks.onSessionId(String(ev.session_id));
      }
      if (ev.type === "stream_event" && ev.event?.type === "content_block_delta") {
        const text = ev.event.delta?.text;
        if (typeof text === "string" && text.length > 0) {
          streamedAnyDelta = true;
          await hooks.onTextDelta(text);
        }
      } else if (ev.type === "assistant" && Array.isArray(ev.message?.content)) {
        for (const block of ev.message.content) {
          if (block.type === "tool_use") {
            await hooks.onToolCall({
              id: String(block.id ?? crypto.randomUUID()),
              tool: String(block.name ?? "tool"),
              summary: JSON.stringify(block.input ?? {}).slice(0, 140),
              status: "running",
            });
          } else if (block.type === "text" && !streamedAnyDelta && typeof block.text === "string") {
            await hooks.onTextDelta(block.text);
          }
        }
      } else if (ev.type === "result") {
        if (ev.is_error && typeof ev.result === "string") {
          lastResultError = ev.result;
        }
        const tokens = Number(ev.usage?.input_tokens ?? 0) + Number(ev.usage?.output_tokens ?? 0);
        const costCents = Number(ev.total_cost_usd ?? 0) * 100;
        if (tokens > 0 || costCents > 0) {
          await hooks.onUsage?.(tokens, costCents);
        }
      }
    }
  }

  const exitCode = await proc.exited;
  if (exitCode !== 0) {
    const errText = (await new Response(proc.stderr).text()).trim() || lastResultError;
    throw new Error(`claude CLI exited with code ${exitCode}${errText ? `: ${errText.slice(0, 400)}` : ""}`);
  }
}

/**
 * Execute one conversational turn via the locally installed `codex` CLI
 * (`codex exec --json` / `codex exec resume <thread_id> --json`).
 */
export async function runCodexCliTurn(
  prompt: string,
  hooks: DriverRunHooks,
): Promise<void> {
  const args = hooks.externalSessionId
    ? ["codex", "exec", "resume", hooks.externalSessionId, "--json", prompt]
    : ["codex", "exec", "--json", "--skip-git-repo-check", prompt];

  const proc = Bun.spawn(args, {
    cwd: hooks.cwd,
    stdout: "pipe",
    stderr: "pipe",
  });

  const reader = proc.stdout.getReader();
  const decoder = new TextDecoder();
  let buf = "";

  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    buf += decoder.decode(value, { stream: true });
    const lines = buf.split("\n");
    buf = lines.pop() ?? "";
    for (const raw of lines) {
      const line = raw.trim();
      if (!line) continue;
      let ev: any;
      try {
        ev = JSON.parse(line);
      } catch {
        continue;
      }
      if (ev.type === "thread.started" && ev.thread_id) {
        await hooks.onSessionId(String(ev.thread_id));
      } else if (ev.type === "item.completed" && ev.item) {
        if (ev.item.type === "agent_message" && typeof ev.item.text === "string") {
          await hooks.onTextDelta(ev.item.text);
        } else if (ev.item.type === "command_execution") {
          await hooks.onToolCall({
            id: String(ev.item.id ?? crypto.randomUUID()),
            tool: "bash",
            summary: String(ev.item.command ?? "shell command"),
            status: ev.item.exit_code === 0 ? "done" : "error",
            output: String(ev.item.aggregated_output ?? "").slice(0, 1000),
          });
        }
      } else if (ev.type === "turn.completed" && ev.usage) {
        const tokens =
          Number(ev.usage.input_tokens ?? 0) + Number(ev.usage.output_tokens ?? 0);
        if (tokens > 0) await hooks.onUsage?.(tokens, tokens * 0.0005);
      }
    }
  }

  const exitCode = await proc.exited;
  if (exitCode !== 0) {
    const errText = await new Response(proc.stderr).text();
    throw new Error(`codex CLI exited with code ${exitCode}: ${errText.slice(0, 400)}`);
  }
}
