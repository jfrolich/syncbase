import { generatePath, useLocation, useMatch, useNavigate } from "react-router";

/** The app's URLs, relative to wherever it is mounted. */
export const ROUTES = {
  run: "/run/:runId",
} as const;

/**
 * Path prefix the app is mounted under: everything before its first route segment.
 * `""` on its own dev server, `/orchestrator` behind the examples launcher, `/orchestrator/r/<room>` when hosted.
 */
export const APP_BASE = window.location.pathname.replace(/\/run\/.*$/, "").replace(/\/+$/, "");

/** Selected run from the URL (`null` shows the latest mission), and navigation that keeps the query string. */
export function useOrchestratorRoute() {
  const runMatch = useMatch(ROUTES.run);
  const navigate = useNavigate();
  const { search } = useLocation();
  return {
    runId: runMatch?.params.runId ?? null,
    openRun: (id: string) => navigate({ pathname: generatePath(ROUTES.run, { runId: id }), search }),
  };
}
