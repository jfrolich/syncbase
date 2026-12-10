/**
 * Path prefix the app is mounted under. The canvas has no routes of its own, so it is the whole
 * path: `""` on its own dev server, `/canvas` behind the examples launcher, `/canvas/r/<room>`
 * when hosted.
 */
export const APP_BASE = window.location.pathname.replace(/\/index\.html$/, "").replace(/\/+$/, "");

/** Hosted demo rooms (`/<app>/r/<room>/`) each keep their own local replica. */
export const ROOM_SUFFIX = (() => {
  const room = /\/r\/([^/]+)/.exec(window.location.pathname)?.[1];
  return room ? `-${room}` : "";
})();

export const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_CANVAS_URL ??
  (window.location.port === "5182" ? "http://127.0.0.1:8892" : `${window.location.origin}${APP_BASE}`);

export interface Person {
  handle: string;
  name: string;
  color: string;
}

/** Demo people for the user switcher. Any other `?user=` handle works too and gets a color from its name. */
export const PEOPLE: readonly Person[] = [
  { handle: "ada", name: "Ada Lovelace", color: "#7c5cff" },
  { handle: "ben", name: "Ben Okafor", color: "#0ea5a4" },
  { handle: "chloe", name: "Chloe Martin", color: "#f0517a" },
  { handle: "dev", name: "Dev Patel", color: "#f59e0b" },
];

const EXTRA_COLORS = ["#3b82f6", "#22c55e", "#e11d48", "#a855f7", "#14b8a6", "#f97316"];

export function personFor(handle: string): Person {
  const known = PEOPLE.find((p) => p.handle === handle);
  if (known) return known;
  let h = 0;
  for (const ch of handle) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
  return { handle, name: handle.charAt(0).toUpperCase() + handle.slice(1), color: EXTRA_COLORS[h % EXTRA_COLORS.length]! };
}

/** The acting user: `?user=<handle>`. */
export const CURRENT_HANDLE = new URLSearchParams(window.location.search).get("user") ?? PEOPLE[0]!.handle;

/** The board's URL as another user (keeps the room and every other query parameter). */
export function urlAs(handle: string): string {
  const params = new URLSearchParams(window.location.search);
  params.set("user", handle);
  return `${window.location.pathname}?${params.toString()}`;
}
