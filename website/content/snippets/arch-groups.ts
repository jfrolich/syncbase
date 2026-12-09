// Loaded whole when the app starts. That is the default, so there is nothing to set.
@model({ name: "Team" })
export class Team extends Model {
  @field() accessor name = "";
}

// A big table: "partial" loads it one page at a time, as screens ask for it.
// A device receives an issue only if its token holds one of these groups.
@model({
  name: "Issue",
  loadStrategy: "partial",
  syncGroups: (i: Issue) => [`team:${i.teamId}`, `proj:${i.projectId}`],
})
export class Issue extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field({ indexed: true }) accessor projectId = "";
  @field({ fullText: true }) accessor title = "";
  @field({ enumValues: ["todo", "doing", "done"] }) accessor status = "todo";
}
