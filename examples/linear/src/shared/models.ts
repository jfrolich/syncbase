import * as Y from "yjs";
import {
  type CrdtFieldController,
  Model,
  type ReactiveCollection,
  belongsTo,
  crdtField,
  createYjsCodec,
  defineCommand,
  field,
  hasMany,
  model,
} from "@syncbase/client";

export const yjsCodec = createYjsCodec(Y);

export type LinearStatus =
  | "triage"
  | "backlog"
  | "todo"
  | "in_progress"
  | "in_review"
  | "done"
  | "canceled";

export type LinearPriority = 0 | 1 | 2 | 3 | 4; // 0 None, 1 Urgent, 2 High, 3 Medium, 4 Low

@model({ name: "User", loadStrategy: "instant" })
export class User extends Model {
  @field() accessor name = "";
  @field() accessor handle = "";
  @field() accessor color = "#6366f1";
}

@model({ name: "Team", loadStrategy: "instant" })
export class Team extends Model {
  @field() accessor name = "";
  @field() accessor key = "";
  @field() accessor icon = "◆";
  @field() accessor color = "#5e6ad2";
  @hasMany(() => Issue, { foreignKey: "teamId" }) accessor issues!: ReactiveCollection<Issue>;
}

@model({ name: "Cycle", loadStrategy: "instant" })
export class Cycle extends Model {
  @field() accessor name = "";
  @field({ indexed: true }) accessor teamId = "";
  @field() accessor rangeLabel = "";
  @field({ type: "boolean", default: () => false }) accessor active = false;
  @hasMany(() => Issue, { foreignKey: "cycleId" }) accessor issues!: ReactiveCollection<Issue>;
}

@model({ name: "Project", loadStrategy: "instant" })
export class Project extends Model {
  @field() accessor name = "";
  @field() accessor status = "In Progress";
  @field() accessor color = "#26b5ce";
  @field() accessor targetDate = "";
  @hasMany(() => Issue, { foreignKey: "projectId" }) accessor issues!: ReactiveCollection<Issue>;
}

@model({
  name: "Issue",
  loadStrategy: "partial",
  syncGroups: (i: Issue) => (i.teamId ? [`team:${i.teamId}`] : []),
  // The views ask for issues of a team / cycle / project in one status, in sortOrder: each
  // pair has its index, so a view's queries and counts are answered from postings.
  indexes: [
    { name: "team_status", fields: ["teamId", "status"] },
    { name: "cycle_status", fields: ["cycleId", "status"] },
    { name: "project_status", fields: ["projectId", "status"] },
  ],
})
export class Issue extends Model {
  @field({ indexed: true }) accessor identifier = "";
  @field({ fullText: true }) accessor title = "";
  @field<LinearStatus>({ indexed: true, default: () => "todo" }) accessor status: LinearStatus = "todo";
  @field<LinearPriority>({ type: "number", default: () => 0 }) accessor priority: LinearPriority = 0;
  @field({ type: "number", default: () => 0 }) accessor estimate = 0;
  @field({ type: "number", indexed: true, default: () => 1000 }) accessor sortOrder = 1000;
  @field<string[]>({ type: "json", default: () => [] }) accessor labels: string[] = [];
  @field({ indexed: true }) accessor teamId = "";
  @field({ indexed: true }) accessor assigneeId = "";
  @field({ indexed: true }) accessor cycleId = "";
  @field({ indexed: true }) accessor projectId = "";

  @belongsTo(() => Team, { foreignKey: "teamId", load: "eager" }) accessor team!: Team | undefined;
  @belongsTo(() => User, { foreignKey: "assigneeId", load: "eager" }) accessor assignee!: User | undefined;
  @belongsTo(() => Cycle, { foreignKey: "cycleId", load: "eager" }) accessor cycle!: Cycle | undefined;
  @belongsTo(() => Project, { foreignKey: "projectId", load: "eager" }) accessor project!: Project | undefined;
  @hasMany(() => Comment, { foreignKey: "issueId" }) accessor comments!: ReactiveCollection<Comment>;
  @crdtField(yjsCodec) accessor description!: CrdtFieldController<Y.Doc>;
}

@model({
  name: "Comment",
  loadStrategy: "partial",
  syncGroups: (c: Comment) => (c.teamId ? [`team:${c.teamId}`] : []),
})
export class Comment extends Model {
  @field({ indexed: true }) accessor issueId = "";
  @field({ indexed: true }) accessor teamId = "";
  @field({ indexed: true }) accessor authorId = "";
  @field() accessor body = "";
  @field({ type: "number", default: () => Date.now() }) accessor createdAt = Date.now();
  @belongsTo(() => User, { foreignKey: "authorId", load: "eager" }) accessor author!: User | undefined;
}

export const moveIssueStatus = defineCommand<{ status: LinearStatus; sortOrder?: number }>({
  name: "moveIssueStatus",
  model: "Issue",
  apply: ({ model: modelName, id, current, payload }) => {
    const prevOrder =
      current?.fields.sortOrder?.kind === "scalar" ? Number(current.fields.sortOrder.value ?? 1000) : 1000;
    return [
      {
        op: "patch",
        model: modelName,
        id,
        fields: {
          status: payload.status,
          sortOrder: payload.sortOrder ?? prevOrder,
        },
      },
    ];
  },
});

export const bumpEstimate = defineCommand<{ delta: number }>({
  name: "bumpEstimate",
  model: "Issue",
  apply: ({ model: modelName, id, current, payload }) => {
    const prev =
      current?.fields.estimate?.kind === "scalar" ? Number(current.fields.estimate.value ?? 0) : 0;
    const next = Math.max(0, Math.min(21, prev + payload.delta));
    return [{ op: "patch", model: modelName, id, fields: { estimate: next } }];
  },
});

export const LINEAR_MODELS = [User, Team, Cycle, Project, Issue, Comment];
export const LINEAR_COMMANDS = [moveIssueStatus, bumpEstimate];
