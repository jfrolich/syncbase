import * as Y from "yjs";
import {
  type CommandDefinition,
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
  stableId,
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

/** The seeded teams. */
export const TEAM_IDS = { eng: stableId("eng"), des: stableId("des"), plt: stableId("plt") } as const;
export const TEAM_GROUPS = Object.values(TEAM_IDS).map((id) => `team:${id}`);

@model({ name: "User" })
export class User extends Model {
  @field() accessor name = "";
  @field() accessor handle = "";
  @field() accessor color = "#6366f1";
}

@model({ name: "Team" })
export class Team extends Model {
  @field() accessor name = "";
  @field() accessor key = "";
  @field() accessor icon = "◆";
  @field() accessor color = "#5e6ad2";
  @hasMany(() => Issue, { foreignKey: "teamId" }) accessor issues!: ReactiveCollection<Issue>;
}

@model({ name: "Cycle" })
export class Cycle extends Model {
  @field() accessor name = "";
  @field({ indexed: true }) accessor teamId = "";
  @field() accessor rangeLabel = "";
  @field({ default: () => false }) accessor active = false;
  @hasMany(() => Issue, { foreignKey: "cycleId" }) accessor issues!: ReactiveCollection<Issue>;
}

@model({ name: "Project" })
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
  // The views ask for issues of a team / cycle / project in one status, in sortKey order. Each
  // has a compound index ending in `sortKey`: its ordered list answers a group's page with
  // a range read (RFC 0004 Phase 3b), and counts come from the `teamId` and `status` postings.
  indexes: [
    { name: "team_status_order", fields: ["teamId", "status", "sortKey"] },
    { name: "cycle_status_order", fields: ["cycleId", "status", "sortKey"] },
    { name: "project_status_order", fields: ["projectId", "status", "sortKey"] },
  ],
})
export class Issue extends Model {
  @field({ indexed: true }) accessor identifier = "";
  @field({ fullText: true }) accessor title = "";
  @field<LinearStatus>({ indexed: true, default: () => "todo" }) accessor status: LinearStatus = "todo";
  @field<LinearPriority>({ default: () => 0 }) accessor priority: LinearPriority = 0;
  @field({ default: () => 0 }) accessor estimate = 0;
  /** Manual order: a fractional index (`fractionalKeyBetween`), so a move writes only this issue. */
  @field({ indexed: true }) accessor sortKey = "";
  @field<string[]>({ default: () => [] }) accessor labels: string[] = [];
  @field({ indexed: true }) accessor teamId = "";
  @field({ indexed: true }) accessor assigneeId = "";
  @field({ indexed: true }) accessor cycleId = "";
  @field({ indexed: true }) accessor projectId = "";

  @belongsTo(() => Team, { foreignKey: "teamId", load: "eager" }) accessor team!: Team | undefined;
  @belongsTo(() => User, { foreignKey: "assigneeId", load: "eager" }) accessor assignee!: User | undefined;
  @belongsTo(() => Cycle, { foreignKey: "cycleId", load: "eager" }) accessor cycle!: Cycle | undefined;
  @belongsTo(() => Project, { foreignKey: "projectId", load: "eager" }) accessor project!: Project | undefined;
  /** Oldest first, ten at a time (`loadMore()`): an issue never downloads all its comments at once. */
  @hasMany(() => Comment, { foreignKey: "issueId", orderBy: "createdAt", pageSize: 10 }) accessor comments!: ReactiveCollection<Comment>;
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
  @field({ default: () => Date.now() }) accessor createdAt = Date.now();
  @belongsTo(() => User, { foreignKey: "authorId", load: "eager" }) accessor author!: User | undefined;
}

const moveStatus: CommandDefinition<{ status: LinearStatus; sortKey?: string }>["apply"] = ({ model: modelName, id, payload }) => {
  return [
    {
      op: "patch",
      model: modelName,
      id,
      fields: {
        status: payload.status,
        ...(payload.sortKey !== undefined ? { sortKey: payload.sortKey } : {}),
      },
    },
  ];
};

export const moveIssueStatus = defineCommand<{ status: LinearStatus; sortKey?: string }>({
  name: "moveIssueStatus",
  model: "Issue",
  apply: moveStatus,
  // The tab shows the new status in the click's frame; the host moves the row between groups.
  preview: moveStatus,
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
