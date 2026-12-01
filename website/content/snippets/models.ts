import { Model, model, field, hasMany, crdtField, createYjsCodec } from "@syncbase/client";
import * as Y from "yjs";

@model({ name: "Run", loadStrategy: "partial", syncGroups: (r) => [`proj:${r.projectId}`] })
export class Run extends Model {
  @field({ indexed: true }) accessor projectId = "";
  @field() accessor status: "queued" | "running" | "done" = "queued";
  @field({ type: "number" }) accessor tokensUsed = 0;
  @hasMany(() => Step, { foreignKey: "runId" }) accessor steps!: ReactiveCollection<Step>;

  // Streamed by the agent, edited by the human — merged, never overwritten.
  @crdtField(createYjsCodec(Y)) accessor plan!: CrdtFieldController<Y.Doc>;
}
