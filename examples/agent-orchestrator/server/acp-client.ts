/**
 * Minimal, standards-compliant ACP (Agent Client Protocol) JSON-RPC 2.0 client
 * over newline-delimited stdio.
 *
 * Drives any ACP-compatible local agent (`opencode acp`, `claude-code-acp`,
 * `codex-acp`, or a custom `SYNCBASE_ACP_CMD`):
 * - `initialize` -> `session/new` -> `session/prompt` / `session/cancel`
 * - Streams `session/update` chunks (`agent_message_chunk`, `agent_thought_chunk`,
 *   `tool_call`, `tool_call_update`) directly into Syncbase callbacks
 * - Bridges bidirectional `session/request_permission` requests straight into
 *   Syncbase human-in-the-loop `ApprovalGate`s!
 */

export interface AcpPermissionOption {
  optionId: string;
  name: string;
  kind?: "allow_once" | "allow_always" | "reject_once" | "reject_always" | string;
}

export interface AcpPermissionRequest {
  sessionId: string;
  toolCall?: {
    toolCallId?: string;
    title?: string;
    kind?: string;
    rawInput?: unknown;
  };
  options: AcpPermissionOption[];
}

export interface AcpUpdateEvent {
  sessionUpdate: string;
  content?: { type?: string; text?: string };
  toolCallId?: string;
  title?: string;
  kind?: string;
  status?: string;
  rawOutput?: unknown;
}

export interface AcpClientCallbacks {
  onUpdate(sessionId: string, update: AcpUpdateEvent): void | Promise<void>;
  onPermissionRequest(req: AcpPermissionRequest): Promise<
    { outcome: "selected"; optionId: string } | { outcome: "cancelled" }
  >;
  onStderr?(text: string): void;
}

interface JsonRpcMessage {
  jsonrpc: "2.0";
  id?: number | string;
  method?: string;
  params?: any;
  result?: any;
  error?: { code: number; message: string; data?: unknown };
}

export class AcpStdioClient {
  private readonly _proc: ReturnType<typeof Bun.spawn>;
  private readonly _callbacks: AcpClientCallbacks;
  private readonly _pending = new Map<
    number,
    { resolve: (v: any) => void; reject: (e: Error) => void }
  >();
  private _nextId = 1;
  private _closed = false;

  private constructor(
    proc: ReturnType<typeof Bun.spawn>,
    callbacks: AcpClientCallbacks,
  ) {
    this._proc = proc;
    this._callbacks = callbacks;
    this.pumpStdout();
    this.pumpStderr();
  }

  static spawn(
    cmd: string[],
    options: { cwd: string; env?: Record<string, string | undefined>; callbacks: AcpClientCallbacks },
  ): AcpStdioClient {
    const proc = Bun.spawn(cmd, {
      cwd: options.cwd,
      env: { ...process.env, ...options.env },
      stdin: "pipe",
      stdout: "pipe",
      stderr: "pipe",
    });
    return new AcpStdioClient(proc, options.callbacks);
  }

  async initialize(): Promise<Record<string, unknown>> {
    return this.request("initialize", {
      protocolVersion: 1,
      clientCapabilities: {
        fs: { readTextFile: false, writeTextFile: false },
        terminal: false,
      },
      clientInfo: {
        name: "syncbase-agent-orchestrator",
        version: "0.1.0",
      },
    });
  }

  async newSession(cwd: string): Promise<{ sessionId: string }> {
    return this.request("session/new", {
      cwd,
      mcpServers: [],
    });
  }

  async prompt(sessionId: string, text: string): Promise<{ stopReason?: string }> {
    return this.request("session/prompt", {
      sessionId,
      prompt: [{ type: "text", text }],
    });
  }

  cancel(sessionId: string): void {
    this.notify("session/cancel", { sessionId });
  }

  close(): void {
    if (this._closed) return;
    this._closed = true;
    for (const [, p] of this._pending) {
      p.reject(new Error("ACP process closed"));
    }
    this._pending.clear();
    try {
      this._proc.kill();
    } catch {
      // already exited
    }
  }

  private request<T = any>(method: string, params: unknown): Promise<T> {
    const id = this._nextId++;
    const msg: JsonRpcMessage = { jsonrpc: "2.0", id, method, params };
    return new Promise<T>((resolve, reject) => {
      this._pending.set(id, { resolve, reject });
      this.writeLine(msg);
    });
  }

  private notify(method: string, params: unknown): void {
    this.writeLine({ jsonrpc: "2.0", method, params });
  }

  private writeLine(msg: JsonRpcMessage): void {
    if (this._closed) return;
    const stdin = this._proc.stdin;
    if (stdin && typeof stdin !== "number") {
      stdin.write(`${JSON.stringify(msg)}\n`);
    }
  }

  private pumpStdout(): void {
    const stdout = this._proc.stdout;
    if (!stdout || typeof stdout === "number") return;
    void (async () => {
      const reader = stdout.getReader();
      const decoder = new TextDecoder();
      let buf = "";
      try {
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          const lines = buf.split("\n");
          buf = lines.pop() ?? "";
          for (const rawLine of lines) {
            const line = rawLine.trim();
            if (!line) continue;
            this.handleIncomingLine(line);
          }
        }
      } catch {
        // stream closed
      } finally {
        this.close();
      }
    })();
  }

  private pumpStderr(): void {
    const stderr = this._proc.stderr;
    if (!stderr || typeof stderr === "number") return;
    void (async () => {
      const reader = stderr.getReader();
      const decoder = new TextDecoder();
      try {
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          this._callbacks.onStderr?.(decoder.decode(value, { stream: true }));
        }
      } catch {
        // ignore
      }
    })();
  }

  private handleIncomingLine(line: string): void {
    let msg: JsonRpcMessage;
    try {
      msg = JSON.parse(line) as JsonRpcMessage;
    } catch {
      return;
    }

    // 1. Response to one of our outgoing requests
    if (msg.id !== undefined && msg.method === undefined) {
      const idNum = Number(msg.id);
      const pending = this._pending.get(idNum);
      if (pending) {
        this._pending.delete(idNum);
        if (msg.error) {
          pending.reject(new Error(`ACP error ${msg.error.code}: ${msg.error.message}`));
        } else {
          pending.resolve(msg.result);
        }
      }
      return;
    }

    // 2. Notification from agent: `session/update`
    if (msg.method === "session/update" && msg.params) {
      const sessionId = String(msg.params.sessionId ?? "");
      const update = msg.params.update as AcpUpdateEvent | undefined;
      if (update) {
        void this._callbacks.onUpdate(sessionId, update);
      }
      return;
    }

    // 3. Bidirectional request from agent: `session/request_permission`
    if (msg.method === "session/request_permission" && msg.id !== undefined) {
      const reqId = msg.id;
      const req = msg.params as AcpPermissionRequest;
      void this._callbacks
        .onPermissionRequest(req)
        .then((outcome) => {
          this.writeLine({ jsonrpc: "2.0", id: reqId, result: { outcome } });
        })
        .catch(() => {
          this.writeLine({
            jsonrpc: "2.0",
            id: reqId,
            result: { outcome: { outcome: "cancelled" } },
          });
        });
      return;
    }

    // Respond gracefully to any unsupported agent->client requests so the agent doesn't hang.
    if (msg.method && msg.id !== undefined) {
      this.writeLine({
        jsonrpc: "2.0",
        id: msg.id,
        error: { code: -32601, message: `Method not implemented: ${msg.method}` },
      });
    }
  }
}
