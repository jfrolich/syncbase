/**
 * Demo rooms: a workspace that expires on its own. An app either gives every visitor a room
 * of their own, or puts everyone in one shared room per week (`ExampleApp.sharedRoom`).
 *
 * A room id carries its creation day (`20261201-k3f9x2ab`), so the stateless
 * Worker can reject expired or malformed rooms without waking a Durable Object.
 */

export const ROOM_TTL_DAYS = 7;
const DAY_MS = 86_400_000;
const ROOM_RE = /^(\d{4})(\d{2})(\d{2})-[a-z0-9]{6,20}$/;

export const APP_SLUGS = ["linear", "orchestrator", "canvas", "docs", "spreadsheet"] as const;
export type AppSlug = (typeof APP_SLUGS)[number];

export function isAppSlug(value: string): value is AppSlug {
  return (APP_SLUGS as readonly string[]).includes(value);
}

export function newRoomId(now = Date.now(), random = crypto.getRandomValues(new Uint8Array(10))): string {
  const d = new Date(now);
  const day = `${d.getUTCFullYear()}${String(d.getUTCMonth() + 1).padStart(2, "0")}${String(d.getUTCDate()).padStart(2, "0")}`;
  let suffix = "";
  for (const byte of random) suffix += (byte % 36).toString(36);
  return `${day}-${suffix}`;
}

const SHARED_SUFFIX = "shared";

/**
 * The room everyone lands in for an app with one shared workspace. Its day is the Monday of the
 * current UTC week, so the workspace starts over every Monday and the previous one expires like
 * any other room.
 */
export function sharedRoomId(now = Date.now()): string {
  const d = new Date(now);
  const sinceMonday = (d.getUTCDay() + 6) % 7;
  const monday = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() - sinceMonday));
  const day = `${monday.getUTCFullYear()}${String(monday.getUTCMonth() + 1).padStart(2, "0")}${String(monday.getUTCDate()).padStart(2, "0")}`;
  return `${day}-${SHARED_SUFFIX}`;
}

export function isSharedRoom(room: string): boolean {
  return room.endsWith(`-${SHARED_SUFFIX}`);
}

/** UTC midnight of the day the room was created, or `null` for a malformed id. */
export function roomCreatedAt(room: string): number | null {
  const m = ROOM_RE.exec(room);
  if (!m) return null;
  const [year, month, day] = [Number(m[1]), Number(m[2]), Number(m[3])];
  const ms = Date.UTC(year, month - 1, day);
  const back = new Date(ms);
  if (back.getUTCFullYear() !== year || back.getUTCMonth() !== month - 1 || back.getUTCDate() !== day) {
    return null;
  }
  return ms;
}

/** When the room's data is deleted: the end of its creation day plus the TTL. */
export function roomExpiresAt(room: string): number | null {
  const created = roomCreatedAt(room);
  return created === null ? null : created + (ROOM_TTL_DAYS + 1) * DAY_MS;
}

export type RoomState = "ok" | "expired" | "invalid";

export function roomState(room: string, now = Date.now()): RoomState {
  const created = roomCreatedAt(room);
  if (created === null) return "invalid";
  // A room cannot be created in the future (one day of slack for clock skew).
  if (created > now + DAY_MS) return "invalid";
  return now >= created + (ROOM_TTL_DAYS + 1) * DAY_MS ? "expired" : "ok";
}

export type Route =
  | { kind: "landing" }
  | { kind: "app"; app: AppSlug }
  | { kind: "room"; app: AppSlug; room: string; rest: string }
  | { kind: "unknown" };

/**
 * `/`                              -> landing
 * `/linear`, `/linear/`            -> app (redirects to a room)
 * `/linear/r/<room>/<rest>`        -> room (`rest` is "" or starts with "/")
 */
export function parseRoute(pathname: string): Route {
  if (pathname === "/" || pathname === "") return { kind: "landing" };
  const parts = pathname.split("/");
  const app = parts[1] ?? "";
  if (!isAppSlug(app)) return { kind: "unknown" };
  if (parts.length === 2 || (parts.length === 3 && parts[2] === "")) return { kind: "app", app };
  if (parts[2] !== "r" || !parts[3]) return { kind: "unknown" };
  const rest = parts.length > 4 ? `/${parts.slice(4).join("/")}` : "";
  return { kind: "room", app, room: parts[3], rest };
}

/** Durable Object name and R2 prefix for one room of one app. */
export function roomIdentity(app: AppSlug, room: string): string {
  return `${app}:${room}`;
}

export function parseRoomIdentity(identity: string): { app: AppSlug; room: string } | null {
  const i = identity.indexOf(":");
  if (i <= 0) return null;
  const app = identity.slice(0, i);
  const room = identity.slice(i + 1);
  if (!isAppSlug(app) || roomCreatedAt(room) === null) return null;
  return { app, room };
}

export function workspaceId(app: AppSlug, room: string): string {
  return `ex-${app}-${room}`;
}

/** Display names come from `?user=`; keep them short and boring. */
export function sanitizeUser(raw: string | null | undefined): string | null {
  if (!raw) return null;
  const cleaned = raw.replace(/[^A-Za-z0-9_.-]/g, "").slice(0, 32);
  return cleaned.length > 0 ? cleaned : null;
}
