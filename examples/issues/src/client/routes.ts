import { generatePath, useLocation, useMatch, useNavigate } from "react-router";

/** The app's URLs, relative to wherever it is mounted. */
export const ROUTES = {
  team: "/team/:teamId",
  issue: "/team/:teamId/issue/:issueId",
} as const;

/**
 * Path prefix the app is mounted under: everything before its first route segment.
 * `""` on its own dev server, `/issues` behind the examples launcher, `/issues/r/<room>` when hosted.
 */
export const APP_BASE = window.location.pathname.replace(/\/team\/.*$/, "").replace(/\/+$/, "");

/** Current team and issue from the URL, and navigation that keeps the query string (`?user=`). */
export function useIssuesRoute(defaultTeamId: string) {
  const issueMatch = useMatch(ROUTES.issue);
  const teamMatch = useMatch(ROUTES.team);
  const navigate = useNavigate();
  const { search } = useLocation();

  const teamId = issueMatch?.params.teamId ?? teamMatch?.params.teamId ?? defaultTeamId;
  const issueId = issueMatch?.params.issueId ?? null;

  return {
    teamId,
    issueId,
    openTeam: (id: string) => navigate({ pathname: generatePath(ROUTES.team, { teamId: id }), search }),
    /** `null` closes the issue and returns to its team. */
    openIssue: (id: string | null) =>
      navigate({
        pathname: id
          ? generatePath(ROUTES.issue, { teamId, issueId: id })
          : generatePath(ROUTES.team, { teamId }),
        search,
      }),
  };
}
