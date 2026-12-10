import type { Department, RowStatus } from "../shared/models.ts";
import { DEPARTMENTS, STATUSES } from "../shared/plan.ts";

/**
 * Path prefix the app is mounted under. The sheet has a single screen, so it is the whole path:
 * `""` on its own dev server, `/spreadsheet` behind the examples launcher, `/spreadsheet/r/<room>` when hosted.
 */
export const APP_BASE = window.location.pathname.replace(/\/index\.html$/, "").replace(/\/+$/, "");

/** Hosted demo rooms (`/<app>/r/<room>/`) each keep their own local replica. */
export const ROOM_SUFFIX = (() => {
  const room = /\/r\/([^/]+)/.exec(window.location.pathname)?.[1];
  return room ? `-${room}` : "";
})();

export const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_SPREADSHEET_URL ??
  (window.location.port === "5184" ? "http://127.0.0.1:8894" : `${window.location.origin}${APP_BASE}`);

/** Who this tab is: `?user=<handle>`. */
export function currentUser(): string {
  return new URLSearchParams(window.location.search).get("user") ?? "jaap";
}

/** This sheet as another user (the user switcher reloads into it, or opens it in a new tab). */
export function userUrl(handle: string): string {
  const params = new URLSearchParams(window.location.search);
  params.set("user", handle);
  return `${APP_BASE}/?${params}`;
}

/** The department and status filters live in the query string, so a link or reload keeps them. */
export function filterFromUrl(): { department: Department | null; status: RowStatus | null } {
  const params = new URLSearchParams(window.location.search);
  const dept = params.get("dept");
  const status = params.get("status");
  return {
    department: DEPARTMENTS.find((d) => d.key === dept)?.key ?? null,
    status: STATUSES.find((s) => s === status) ?? null,
  };
}

export function writeFilterToUrl(filter: { department: Department | null; status: RowStatus | null }): void {
  const params = new URLSearchParams(window.location.search);
  if (filter.department) params.set("dept", filter.department);
  else params.delete("dept");
  if (filter.status) params.set("status", filter.status);
  else params.delete("status");
  window.history.replaceState(null, "", `${window.location.pathname}?${params}`);
}
