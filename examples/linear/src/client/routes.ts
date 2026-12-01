import { generatePath, useMatch, useNavigate, useSearchParams } from "react-router";

/** The app's URLs, relative to wherever it is mounted. The open issue and the layout live in the query string. */
export const ROUTES = {
  team: "/team/:teamId/:filter",
  cycle: "/cycle/:cycleId",
  project: "/project/:projectId",
} as const;

/**
 * Path prefix the app is mounted under: everything before its first route segment.
 * `""` on its own dev server, `/linear` behind the examples launcher, `/linear/r/<room>` when hosted.
 */
export const APP_BASE = window.location.pathname.replace(/\/(team|cycle|project)\/.*$/, "").replace(/\/+$/, "");

const TEAM_FILTERS = ["all", "active", "backlog"] as const;
export type TeamFilter = (typeof TEAM_FILTERS)[number];

export type ViewScope =
  | { kind: "team"; teamId: string; filter: TeamFilter }
  | { kind: "cycle"; cycleId: string }
  | { kind: "project"; projectId: string };

export type Layout = "list" | "board";

const DEFAULT_SCOPE: ViewScope = { kind: "team", teamId: "eng", filter: "all" };

function scopePath(scope: ViewScope): string {
  if (scope.kind === "team") return generatePath(ROUTES.team, { teamId: scope.teamId, filter: scope.filter });
  if (scope.kind === "cycle") return generatePath(ROUTES.cycle, { cycleId: scope.cycleId });
  return generatePath(ROUTES.project, { projectId: scope.projectId });
}

/** Current view from the URL, and navigation that keeps unrelated query parameters (`?user=`). */
export function useLinearRoute() {
  const team = useMatch(ROUTES.team);
  const cycle = useMatch(ROUTES.cycle);
  const project = useMatch(ROUTES.project);
  const navigate = useNavigate();
  const [params, setParams] = useSearchParams();

  const filter = TEAM_FILTERS.find((f) => f === team?.params.filter) ?? "all";
  const scope: ViewScope = team?.params.teamId
    ? { kind: "team", teamId: team.params.teamId, filter }
    : cycle?.params.cycleId
      ? { kind: "cycle", cycleId: cycle.params.cycleId }
      : project?.params.projectId
        ? { kind: "project", projectId: project.params.projectId }
        : DEFAULT_SCOPE;
  const layout: Layout = params.get("layout") === "board" ? "board" : "list";

  return {
    scope,
    layout,
    issueId: params.get("issue"),
    /** Switch view; this closes the open issue. */
    goTo: (next: ViewScope) => {
      const search = new URLSearchParams(params);
      search.delete("issue");
      return navigate({ pathname: scopePath(next), search: search.toString() });
    },
    /** Open an issue beside the current view (Back closes it); `null` closes it. */
    openIssue: (id: string | null) =>
      setParams((prev) => {
        if (id) prev.set("issue", id);
        else prev.delete("issue");
        return prev;
      }),
    setLayout: (next: Layout) =>
      setParams(
        (prev) => {
          if (next === "board") prev.set("layout", "board");
          else prev.delete("layout");
          return prev;
        },
        { replace: true },
      ),
  };
}
