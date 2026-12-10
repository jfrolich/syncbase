import { useMatch, useNavigate } from "react-router";

/**
 * Path prefix the app is mounted under: everything before its first route segment.
 * `""` on its own dev server, `/docs` behind the examples launcher, `/docs/r/<room>` when hosted.
 */
export const APP_BASE = window.location.pathname.replace(/\/page\/.*$/, "").replace(/\/+$/, "");

/** Hosted demo rooms (`/docs/r/<room>/`) each keep their own local replica. */
export const ROOM_SUFFIX = (() => {
  const room = /\/r\/([^/]+)/.exec(window.location.pathname)?.[1];
  return room ? `-${room}` : "";
})();

/** The open page from the URL (`/page/:pageId`), and navigation that keeps `?user=`. */
export function usePageRoute() {
  const match = useMatch("/page/:pageId");
  const navigate = useNavigate();
  return {
    pageId: match?.params.pageId ?? null,
    openPage: (id: string, options?: { replace?: boolean }) => navigate({ pathname: `/page/${id}`, search: window.location.search }, options),
  };
}

/** The same URL for another person: the app reloads as them, with their own replica. */
export function urlForUser(handle: string): string {
  const url = new URL(window.location.href);
  url.searchParams.set("user", handle);
  return url.toString();
}
