// A small table every screen needs: loaded whole when the app starts.
@model({ name: "Team", loadStrategy: "instant" })
export class Team extends Model {
  @field() accessor name = "";
}

// A big table: loaded one page at a time, as screens ask for it.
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
