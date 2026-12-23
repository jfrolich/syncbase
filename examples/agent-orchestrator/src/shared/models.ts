import * as Y from "yjs";
import {
  type CrdtFieldController,
  Model,
  type ReactiveCollection,
  crdtField,
  createYjsCodec,
  defineCommand,
  field,
  hasMany,
  model,
  stableId,
} from "@syncbase/client";

export const yjsCodec = createYjsCodec(Y);

export type RunStatus =
  | "queued"
  | "running"
  | "waiting_approval"
  | "done"
  | "failed"
  | "cancelled";

export type AgentRole = "orchestrator" | "planner" | "builder" | "reviewer" | "shell";

export type AgentDriverId =
  | "claude-acp"
  | "codex-acp"
  | "opencode-acp"
  | "claude-cli"
  | "codex-cli"
  | "local";

export type StepKind = "thought" | "tool" | "output" | "steer" | "approval" | "error";

export type ApprovalStatus = "pending" | "approved" | "rejected";

export type ChatSender = "user" | "assistant" | "system";

export type ChatMessageStatus = "streaming" | "done" | "error";

export interface InlineToolCall {
  id: string;
  tool: string;
  summary: string;
  status: "running" | "done" | "error";
  output?: string;
}

/** The project the demo opens, and the sync group its runs live in. */
export const PROJECT_ID = stableId("syncbase");
export const PROJECT_GROUP = `proj:${PROJECT_ID}`;

@model({ name: "Project" })
export class Project extends Model {
  @field() accessor name = "";
  @field() accessor repoPath = "";
  @field() accessor branch = "main";
  @hasMany(() => AgentRun, { foreignKey: "projectId" }) accessor runs!: ReactiveCollection<AgentRun>;
}

@model({
  name: "AgentRun",
  loadStrategy: "partial",
  syncGroups: (r: AgentRun) => (r.projectId ? [`proj:${r.projectId}`] : []),
})
export class AgentRun extends Model {
  @field() accessor title = "";
  @field() accessor prompt = "";
  @field<AgentRole>({ default: () => "orchestrator" }) accessor role: AgentRole = "orchestrator";
  @field<AgentDriverId>({ default: () => "local" }) accessor driver: AgentDriverId = "local";
  @field() accessor modelName = "claude-opus-5.5";
  @field() accessor externalSessionId = "";
  @field<RunStatus>({ default: () => "queued" }) accessor status: RunStatus = "queued";
  @field({ indexed: true }) accessor projectId = "";
  @field({ indexed: true }) accessor parentRunId = "";
  @field({ default: () => 0 }) accessor tokensUsed = 0;
  @field({ default: () => 0 }) accessor costCents = 0;
  @field({ indexed: true, default: () => Date.now() }) accessor startedAt = Date.now();
  @field({ default: () => 0 }) accessor finishedAt = 0;

  @hasMany(() => ChatMessage, { foreignKey: "runId" }) accessor messages!: ReactiveCollection<ChatMessage>;
  @hasMany(() => AgentStep, { foreignKey: "runId" }) accessor steps!: ReactiveCollection<AgentStep>;
  @crdtField(yjsCodec) accessor scratchpad!: CrdtFieldController<Y.Doc>;
}

@model({
  name: "ChatMessage",
  loadStrategy: "partial",
  syncGroups: (m: ChatMessage) => (m.projectId ? [`proj:${m.projectId}`] : []),
})
export class ChatMessage extends Model {
  @field({ indexed: true }) accessor runId = "";
  @field({ indexed: true }) accessor projectId = "";
  @field<ChatSender>({ default: () => "user" }) accessor sender: ChatSender = "user";
  @field() accessor authorName = "";
  @field<ChatMessageStatus>({ default: () => "done" }) accessor status: ChatMessageStatus = "done";
  @field<InlineToolCall[]>({ default: () => [] }) accessor toolCalls: InlineToolCall[] = [];
  @field({ indexed: true, default: () => Date.now() }) accessor createdAt = Date.now();

  /** Streaming message body synced via commutative Yjs binary deltas. */
  @crdtField(yjsCodec) accessor body!: CrdtFieldController<Y.Doc>;
}

@model({
  name: "AgentStep",
  loadStrategy: "partial",
  syncGroups: (s: AgentStep) => (s.projectId ? [`proj:${s.projectId}`] : []),
})
export class AgentStep extends Model {
  @field({ indexed: true }) accessor runId = "";
  @field({ indexed: true }) accessor projectId = "";
  @field<StepKind>({ default: () => "thought" }) accessor kind: StepKind = "thought";
  @field() accessor toolName = "";
  @field() accessor summary = "";
  @field() accessor detail = "";
  @field({ indexed: true, default: () => Date.now() }) accessor createdAt = Date.now();
}

@model({ name: "ApprovalGate" })
export class ApprovalGate extends Model {
  @field({ indexed: true }) accessor runId = "";
  @field({ indexed: true }) accessor projectId = "";
  @field() accessor title = "";
  @field() accessor command = "";
  @field<ApprovalStatus>({ indexed: true, default: () => "pending" }) accessor status: ApprovalStatus = "pending";
  @field() accessor resolvedBy = "";
  @field({ indexed: true, default: () => Date.now() }) accessor createdAt = Date.now();
}

/**
 * Semantic command that atomically adds token & cost usage to an AgentRun so
 * concurrent child/tool steps never clobber each other's counters.
 */
export const recordUsage = defineCommand<{ tokens: number; costCents: number }>({
  name: "recordUsage",
  model: "AgentRun",
  apply: ({ model: modelName, id, current, payload }) => {
    const prevTokens =
      current?.fields.tokensUsed?.kind === "scalar" ? Number(current.fields.tokensUsed.value ?? 0) : 0;
    const prevCost =
      current?.fields.costCents?.kind === "scalar" ? Number(current.fields.costCents.value ?? 0) : 0;
    return [
      {
        op: "patch",
        model: modelName,
        id,
        fields: {
          tokensUsed: prevTokens + payload.tokens,
          costCents: Math.round((prevCost + payload.costCents) * 100) / 100,
        },
      },
    ];
  },
});

export const ORCHESTRATOR_MODELS = [Project, AgentRun, ChatMessage, AgentStep, ApprovalGate];
export const ORCHESTRATOR_COMMANDS = [recordUsage];
