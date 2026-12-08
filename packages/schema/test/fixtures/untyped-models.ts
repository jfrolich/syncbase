// Models as an app with a lockfile writes them: no field names its `type`.
import { Model, type ReactiveCollection, belongsTo, field, hasMany, model } from "@syncbase/client";

export const schemaVersion = 3;

@model({ name: "Project", loadStrategy: "instant" })
export class Project extends Model {
  @field() accessor name = "";
  @hasMany(() => Run, { foreignKey: "projectId" }) accessor runs!: ReactiveCollection<Run>;
}

@model({ name: "Run", loadStrategy: "instant", syncGroups: (r: Run) => [`proj:${r.projectId}`] })
export class Run extends Model {
  @field({ indexed: true }) accessor projectId = "";
  @belongsTo(() => Project) accessor project: Project | undefined;
  @field() accessor status: "queued" | "running" | "done" = "queued";
  @field({ indexed: true }) accessor tokensUsed = 0;
  @field() accessor cancelled = false;
  @field() accessor tags: string[] = [];
}

export const MODELS = [Project, Run];
