import { type ReactNode, createElement, useLayoutEffect, useMemo, useState } from "react";
import { Router, UNSAFE_createBrowserHistory, generatePath, matchPath, useLocation, useNavigate, useSearchParams } from "react-router";
import { TEAM_IDS } from "../shared/models.ts";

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

const DEFAULT_SCOPE: ViewScope = { kind: "team", teamId: TEAM_IDS.eng, filter: "all" };

function scopePath(scope: ViewScope): string {
  if (scope.kind === "team") return generatePath(ROUTES.team, { teamId: scope.teamId, filter: scope.filter });
  if (scope.kind === "cycle") return generatePath(ROUTES.cycle, { cycleId: scope.cycleId });
  return generatePath(ROUTES.project, { projectId: scope.projectId });
}

/** The view a path (below `APP_BASE`) names; `null` when it names none (the app's root). */
function scopeOfPath(pathname: string): ViewScope | null {
  const team = matchPath(ROUTES.team, pathname);
  if (team?.params.teamId) {
    const filter = TEAM_FILTERS.find((f) => f === team.params.filter) ?? "all";
    return { kind: "team", teamId: team.params.teamId, filter };
  }
  const cycle = matchPath(ROUTES.cycle, pathname);
  if (cycle?.params.cycleId) return { kind: "cycle", cycleId: cycle.params.cycleId };
  const project = matchPath(ROUTES.project, pathname);
  if (project?.params.projectId) return { kind: "project", projectId: project.params.projectId };
  return null;
}

/** Where this browser keeps the view it showed last, per mount point (a hosted room has its own). */
const LAST_VIEW_KEY = `linear:last-view:${APP_BASE}`;

/** Remember the view on screen: the app's root opens it on the next visit (`viewToOpen`). */
export function rememberView(scope: ViewScope): void {
  localStorage.setItem(LAST_VIEW_KEY, scopePath(scope));
}

/**
 * The view to open, known before the router is mounted (`LinearApp` asks for its rows first):
 * the one the address names, else the one shown last, which the address then names too, else
 * the default view.
 */
export function viewToOpen(): ViewScope {
  const named = scopeOfPath(window.location.pathname.slice(APP_BASE.length) || "/");
  if (named) return named;
  const last = localStorage.getItem(LAST_VIEW_KEY);
  const scope = last ? scopeOfPath(last) : null;
  if (!scope) return DEFAULT_SCOPE;
  window.history.replaceState(window.history.state, "", `${APP_BASE}${last}${window.location.search}`);
  return scope;
}

/**
 * The app's router (React Router's `BrowserRouter`). Every navigation renders at once: the
 * address and the sidebar follow a click, Back or Forward in its own frame, so the next click
 * lands on what the address names. Only the title and the issue list wait for a view that is
 * not cached: they stay the previous view's until the next view's rows are in (`LinearWorkspace`).
 */
export function LinearRouter({ children }: { children: ReactNode }) {
  const history = useMemo(() => UNSAFE_createBrowserHistory({ v5Compat: true }), []);
  const [state, setState] = useState({ action: history.action, location: history.location });
  useLayoutEffect(() => history.listen(({ action, location }) => setState({ action, location })), [history]);
  return createElement(Router, { basename: APP_BASE, location: state.location, navigationType: state.action, navigator: history }, children);
}

/** Current view from the URL, and navigation that keeps unrelated query parameters (`?user=`). */
export function useLinearRoute() {
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const [params, setParams] = useSearchParams();

  const scope = scopeOfPath(pathname) ?? DEFAULT_SCOPE;
  const layout: Layout = params.get("layout") === "board" ? "board" : "list";

  return {
    scope,
    layout,
    issueId: params.get("issue"),
    /** Switch view; this closes the open issue. */
    goTo: (next: ViewScope, options?: { replace?: boolean }) => {
      const search = new URLSearchParams(params);
      search.delete("issue");
      return navigate({ pathname: scopePath(next), search: search.toString() }, options);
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
