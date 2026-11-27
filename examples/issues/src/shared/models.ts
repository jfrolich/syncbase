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

export type IssueStatus = "backlog" | "in_progress" | "done";

@model({ name: "Team", loadStrategy: "instant" })
export class Team extends Model {
  @field() accessor name = "";
  @field() accessor key = "";
  @field() accessor color = "#6366f1";
  @hasMany(() => Issue, { foreignKey: "teamId" }) accessor issues!: ReactiveCollection<Issue>;
}

@model({
  name: "Issue",
  loadStrategy: "partial",
  syncGroups: (issue: Issue) => (issue.teamId ? [`team:${issue.teamId}`] : []),
})
export class Issue extends Model {
  @field() accessor identifier = "";
  @field() accessor title = "";
  @field<IssueStatus>({ default: () => "backlog" }) accessor status: IssueStatus = "backlog";
  @field({ type: "number", default: () => 0 }) accessor votes = 0;
  @field({ indexed: true }) accessor teamId = "";
  @belongsTo(() => Team, { foreignKey: "teamId" }) accessor team!: Team | undefined;
  @crdtField(yjsCodec) accessor description!: CrdtFieldController<Y.Doc>;
}

/**
 * Semantic command that increments an issue's vote count cleanly even across
 * concurrent offline edits (replay re-executes `+delta` on top of server state).
 */
export const upvoteIssue = defineCommand<{ delta: number }>({
  name: "upvoteIssue",
  model: "Issue",
  apply: ({ model: modelName, id, current, payload }) => {
    const prevEntry = current?.fields.votes;
    const prev = prevEntry && prevEntry.kind === "scalar" ? Number(prevEntry.value ?? 0) : 0;
    return [
      {
        op: "patch",
        model: modelName,
        id,
        fields: { votes: prev + payload.delta },
      },
    ];
  },
});

export const ISSUES_MODELS = [Team, Issue];
export const ISSUES_COMMANDS = [upvoteIssue];
