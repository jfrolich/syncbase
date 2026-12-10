/**
 * One Worker hosts all three syncbase example apps at the edge.
 *
 *   /                               landing page (static asset)
 *   /<app>/                         redirect to a fresh demo room
 *   /<app>/r/<room>/                the app's HTML shell (static asset)
 *   /<app>/assets/*                 hashed build output, served without invoking this Worker
 *   /<app>/r/<room>/sync/*          the sync protocol for that room
 *   /<app>/r/<room>/api/*           demo extras (engine stats, compaction, the scripted agent)
 *
 * This Worker is stateless. A room's state lives in two Durable Objects (see
 * `durable-objects.ts`) and in immutable segments in R2. A pinned workspace has a third, which
 * answers its reads (`reader.ts`).
 */
import { SYNCBASE_BINARY_MIME } from "@syncbase/client";
import { handleOrchestratorApi } from "./agent.ts";
import { APPS, type ExampleApp } from "./apps.ts";
import type { Env, ExecutionContextLike } from "./cf-types.ts";
import { ROOM_HEADER, roomStub, sequencerClient } from "./durable-objects.ts";
import { SyncHost, isSyncRead, r2Reads, roomGroups, syncRequest } from "./reader.ts";
import {
  APP_SLUGS,
  newRoomId,
  ROOM_TTL_DAYS,
  parseRoute,
  pinnedRoom,
  sharedPinnedRoom,
  roomIdentity,
  roomState,
  sanitizeUser,
  sharedRoomId,
} from "./rooms.ts";

export { RoomFanoutDO, RoomSequencerDO } from "./durable-objects.ts";
export { RangeLoaderDO, RoomReaderDO } from "./reader.ts";

/** The sync protocol as this isolate answers it (a pinned workspace's reads go to its reader object). */
const syncHost = new SyncHost({ name: "worker", edgeCacheCalls: 600 });

/**
 * The room `/<app>/` opens for an app with one shared workspace: its pinned workspace where the
 * bucket holds it, else the week's shared room (local development, a deployment without the upload).
 */
async function sharedRoomOf(env: Env, app: ExampleApp): Promise<string> {
  const pinned = sharedPinnedRoom(app.slug);
  if (!pinned) return sharedRoomId();
  try {
    await roomGroups(env, app, pinned, app.defaultUser);
    return pinned;
  } catch {
    return sharedRoomId();
  }
}

async function handleRoomApi(
  request: Request,
  env: Env,
  ctx: ExecutionContextLike,
  app: ExampleApp,
  room: string,
  path: string,
): Promise<Response> {
  const url = new URL(request.url);
  const identity = roomIdentity(app.slug, room);
  const userId = sanitizeUser(url.searchParams.get("user") ?? request.headers.get("x-user")) ?? app.defaultUser;
  const seq = sequencerClient(env, identity);

  if (path === "/api/sync-groups" && request.method === "GET") {
    // What the Linear app asks on a first visit: its sync groups are the workspace's teams.
    return Response.json(await roomGroups(env, app, room, userId), { headers: { "cache-control": "no-store" } });
  }

  if (path === "/api/stats" && request.method === "GET") {
    const stats = await seq.stats();
    return Response.json(
      { ...stats, r2Keys: [], r2RangeReads: r2Reads.range, r2FullReads: r2Reads.full, r2BytesRead: r2Reads.bytes, sequencerRpcCount: 0 },
      { headers: { "cache-control": "no-store" } },
    );
  }
  if (path === "/api/debug" && request.method === "GET") {
    // Call counters of both Durable Objects, used by the end-to-end test to prove nothing chatters.
    const fanout = roomStub(env.FANOUT, identity);
    const fanoutStats = await fanout.fetch("https://fanout/stats", { headers: { [ROOM_HEADER]: identity } });
    return Response.json(
      { sequencer: await seq.stats(), fanout: await fanoutStats.json() },
      { headers: { "cache-control": "no-store" } },
    );
  }
  if (path === "/api/test-expire" && request.method === "POST" && env.TEST_HOOKS === "1") {
    const stub = roomStub(env.SEQUENCER, identity);
    return stub.fetch("https://sequencer/expire-now", { method: "POST", headers: { [ROOM_HEADER]: identity } });
  }
  if (path === "/api/test-older-format" && request.method === "POST" && env.TEST_HOOKS === "1") {
    const stub = roomStub(env.SEQUENCER, identity);
    return stub.fetch("https://sequencer/older-format-now", { method: "POST", headers: { [ROOM_HEADER]: identity } });
  }
  // Drops every socket of the room, as a restart or a network blip would; clients reconnect.
  if (path === "/api/test-drop-sockets" && request.method === "POST" && env.TEST_HOOKS === "1") {
    const stub = roomStub(env.FANOUT, identity);
    return stub.fetch("https://fanout/drop-sockets", { method: "POST", headers: { [ROOM_HEADER]: identity } });
  }
  if (path === "/api/compact" && request.method === "POST") {
    return Response.json(await seq.compact());
  }
  if (app.slug === "orchestrator" && path.startsWith("/api/")) {
    const res = await handleOrchestratorApi(request, path, { seq, userId, waitUntil: (p) => ctx.waitUntil(p) });
    if (res) return res;
  }
  if (path.startsWith("/sync/")) {
    const inner = syncRequest(request, path, identity, userId);
    // A pinned workspace's reads are answered by its one reader object, next to the bucket.
    if (isSyncRead(path) && pinnedRoom(app.slug, room)?.location) return roomStub(env.READER, identity).fetch(inner);
    return syncHost.fetch(inner, env);
  }
  return new Response("Not Found", { status: 404 });
}

/**
 * The Linear app's page with its workspace's sync groups in it (`window.__linearSyncGroups`): a
 * first visit starts its engine with them, without asking `/api/sync-groups` first.
 */
async function withSyncGroups(shell: Response, env: Env, room: string, url: URL): Promise<Response> {
  if (!shell.ok) return shell;
  const app = APPS.linear;
  const userId = sanitizeUser(url.searchParams.get("user")) ?? app.defaultUser;
  let groups: string[];
  try {
    groups = await roomGroups(env, app, room, userId);
  } catch {
    // The page asks for them itself.
    return shell;
  }
  // `<` escaped: a group's name cannot end the script element.
  const script = `<script>window.__linearSyncGroups=${JSON.stringify(groups).replaceAll("<", "\\u003c")}</script>`;
  const html = (await shell.text()).replace("</head>", `${script}</head>`);
  const headers = new Headers(shell.headers);
  headers.delete("content-length");
  headers.delete("etag");
  return new Response(html, { status: shell.status, headers });
}

/**
 * The sync protocol's binary answers, gzipped for a client that takes it. Cloudflare compresses
 * JSON and text by itself but not a content type it does not know, and a bootstrap of the Jira
 * workspace is 1.4 MB of rows as sent, 0.2 MB gzipped. The runtime does the compression: it
 * encodes a body as its `content-encoding` header says.
 */
function compressed(request: Request, res: Response): Response {
  if (res.status !== 200 || res.headers.has("content-encoding")) return res;
  if (!(res.headers.get("content-type") ?? "").includes(SYNCBASE_BINARY_MIME)) return res;
  if (!/\bgzip\b/.test(request.headers.get("accept-encoding") ?? "")) return res;
  const headers = new Headers(res.headers);
  headers.set("content-encoding", "gzip");
  headers.delete("content-length");
  return new Response(res.body, { status: res.status, headers });
}

async function serveAsset(env: Env, request: Request, assetPath: string, extra: Record<string, string>): Promise<Response> {
  const res = await env.ASSETS.fetch(new Request(new URL(assetPath, request.url), { method: "GET" }));
  const headers = new Headers(res.headers);
  for (const [k, v] of Object.entries(extra)) headers.set(k, v);
  return new Response(request.method === "HEAD" ? null : res.body, { status: res.status, headers });
}

const roomCookieName = (app: string) => `sb_room_${app}`;

/** The room this browser last opened for `app`, if it still exists. */
function lastRoom(request: Request, app: string): string | null {
  const match = (request.headers.get("cookie") ?? "").match(new RegExp(`(?:^|;\\s*)${roomCookieName(app)}=([a-z0-9-]+)`));
  return match && roomState(match[1]!) === "ok" ? match[1]! : null;
}

function roomCookie(url: URL, app: string, room: string): string {
  const maxAge = (ROOM_TTL_DAYS + 1) * 86_400;
  const secure = url.protocol === "https:" ? "; Secure" : "";
  return `${roomCookieName(app)}=${room}; Path=/${app}/; Max-Age=${maxAge}; SameSite=Lax; HttpOnly${secure}`;
}

function redirect(location: string, status = 302): Response {
  return new Response(null, { status, headers: { location, "cache-control": "no-store" } });
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContextLike): Promise<Response> {
    const url = new URL(request.url);
    const route = parseRoute(url.pathname);
    const isRead = request.method === "GET" || request.method === "HEAD";

    if (route.kind === "landing" && isRead) {
      return serveAsset(env, request, "/index.html", { "cache-control": "public, max-age=300" });
    }
    if (url.pathname === "/favicon.ico" && isRead) {
      return serveAsset(env, request, "/favicon.svg", { "cache-control": "public, max-age=86400" });
    }
    if (route.kind === "app" && isRead) {
      // `?new` starts a fresh private room. Otherwise an app with one shared workspace opens that,
      // and the others return a visitor to their own room (and its local replica).
      const params = new URLSearchParams(url.search);
      const wantsNew = params.has("new");
      params.delete("new");
      const search = params.size > 0 ? `?${params}` : "";
      const usual = APPS[route.app].sharedRoom ? await sharedRoomOf(env, APPS[route.app]) : lastRoom(request, route.app);
      return redirect(`/${route.app}/r/${(wantsNew ? null : usual) ?? newRoomId()}/${search}`);
    }
    if (route.kind === "room") {
      const isApi = route.rest.startsWith("/sync/") || route.rest.startsWith("/api/");
      const pinned = pinnedRoom(route.app, route.room) !== null;
      const state = pinned ? "ok" : roomState(route.room);
      if (state === "invalid") return new Response("Unknown room", { status: 404 });
      if (state === "expired") {
        // Demo rooms are deleted after a week: a visit starts a fresh one, a stale tab's API calls stop.
        return isApi ? new Response("Room expired", { status: 410 }) : redirect(`/${route.app}/${url.search}`);
      }
      if (isApi) {
        try {
          return compressed(request, await handleRoomApi(request, env, ctx, APPS[route.app], route.room, route.rest));
        } catch (err) {
          console.error("room api failed", route.app, route.rest, err);
          return new Response("Sync backend error", { status: 502 });
        }
      }
      if (!isRead) return new Response("Method Not Allowed", { status: 405 });
      if (route.rest === "") return redirect(`${url.pathname}/${url.search}`, 301);
      const shell = await serveAsset(env, request, `/${route.app}/app.html`, {
        "cache-control": "no-cache",
        "x-robots-tag": "noindex",
        // Nothing to remember when everyone shares one workspace.
        ...(APPS[route.app].sharedRoom || pinned ? {} : { "set-cookie": roomCookie(url, route.app, route.room) }),
      });
      return pinned && route.app === "linear" ? withSyncGroups(shell, env, route.room, url) : shell;
    }
    return new Response(`Not Found. Examples: ${APP_SLUGS.map((s) => `/${s}/`).join(", ")}`, { status: 404 });
  },
};
