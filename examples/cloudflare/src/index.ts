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
 * `durable-objects.ts`) and in immutable segments in R2.
 */
import { SYNCBASE_BINARY_MIME } from "@syncbase/client";
import {
  EdgeSegmentReader,
  type R2BucketLike,
  createEdgeCachedR2,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  headSeqWithHotRows,
} from "@syncbase/cf";
import { handleOrchestratorApi } from "./agent.ts";
import { APPS, type ExampleApp } from "./apps.ts";
import type { Env, ExecutionContextLike } from "./cf-types.ts";
import { ROOM_HEADER, getWasm, sequencerClient, wireResponse } from "./durable-objects.ts";
import {
  APP_SLUGS,
  type AppSlug,
  newRoomId,
  ROOM_TTL_DAYS,
  parseRoomIdentity,
  parseRoute,
  roomIdentity,
  roomState,
  sanitizeUser,
  sharedRoomId,
  workspaceId,
} from "./rooms.ts";

export { RoomFanoutDO, RoomSequencerDO } from "./durable-objects.ts";

const USER_HEADER = "x-sb-user";

/** R2 reads made by this isolate, shown in the Issues example's engine panel. */
const r2Reads = { range: 0, full: 0, bytes: 0 };

function countingR2(bucket: R2BucketLike): R2BucketLike {
  return {
    async get(key, options) {
      const obj = await bucket.get(key, options);
      if (obj) {
        if (options?.range) r2Reads.range++;
        else r2Reads.full++;
        const { offset, length, suffix } = options?.range ?? {};
        r2Reads.bytes += suffix ?? length ?? Math.max(0, obj.size - (offset ?? 0));
      }
      return obj;
    },
    put: (key, value, options) => bucket.put(key, value, options),
    delete: (key) => bucket.delete(key),
  };
}

let codec: ReturnType<typeof createWasmSegmentCodec> | null = null;
function getCodec() {
  // Created on first use: instantiating WASM in global scope would count against Worker startup time.
  codec ??= createWasmSegmentCodec(getWasm(), { blockSize: 1024 });
  return codec;
}

/** The room a request was routed to; both headers are set by this Worker, never taken from the client. */
function requestRoom(request: Request): { app: ExampleApp; room: string; identity: string; userId: string } | null {
  const identity = request.headers.get(ROOM_HEADER);
  const parsed = identity ? parseRoomIdentity(identity) : null;
  if (!identity || !parsed) return null;
  const app = APPS[parsed.app];
  return { app, room: parsed.room, identity, userId: request.headers.get(USER_HEADER) ?? app.defaultUser };
}

const syncWorkers = new Map<AppSlug, ReturnType<typeof createSyncbaseWorker<Env>>>();

function syncWorkerFor(app: ExampleApp) {
  let worker = syncWorkers.get(app.slug);
  if (!worker) {
    worker = createSyncbaseWorker<Env>({
      schema: app.schema,
      segmentCodec: getCodec(),
      async authenticate(request) {
        const ctx = requestRoom(request);
        if (!ctx) return null;
        // Demo authorization: the name in `?user=` picks the sync groups. A real app verifies a JWT here.
        return {
          workspaceId: workspaceId(ctx.app.slug, ctx.room),
          userId: ctx.userId,
          syncGroups: ctx.app.groupsFor(ctx.userId),
        };
      },
      getR2: (env) => countingR2(env.SEGMENTS),
      getSequencer: (env, ws) => sequencerClient(env, identityByWorkspace.get(ws) ?? ""),
      async upgradeToFanout(request, env, auth) {
        const ctx = requestRoom(request);
        if (!ctx) return new Response("Unknown room", { status: 400 });
        const headers = new Headers(request.headers);
        headers.set(USER_HEADER, auth.userId);
        headers.set("x-sb-groups", auth.syncGroups.join(","));
        const stub = env.FANOUT.get(env.FANOUT.idFromName(ctx.identity));
        return stub.fetch(new Request(request, { headers }));
      },
    });
    syncWorkers.set(app.slug, worker);
  }
  return worker;
}

/** `createSyncbaseWorker` hands `getSequencer` a workspace id; map it back to the room it came from. */
const identityByWorkspace = new Map<string, string>();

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
  const ws = workspaceId(app.slug, room);
  if (identityByWorkspace.size > 5_000) identityByWorkspace.clear();
  identityByWorkspace.set(ws, identity);
  const userId = sanitizeUser(url.searchParams.get("user") ?? request.headers.get("x-user")) ?? app.defaultUser;
  const seq = sequencerClient(env, identity);

  if (path === "/sync/bootstrap" && request.method === "GET") {
    // Bootstrap carries only `instant` models; `partial` models load per indexed slice on first read.
    const groups = app.groupsFor(userId);
    const hotRows = await seq.readHotRows(groups);
    const reader = new EdgeSegmentReader(createEdgeCachedR2(countingR2(env.SEGMENTS)), getCodec());
    const boot = await reader.readBootstrap(ws, groups, hotRows);
    const payload = {
      rows: boot.rows.filter((r) => app.instantModels.has(r.key.model)),
      headSeq: headSeqWithHotRows(boot.headSeq, hotRows),
      schemaVersion: boot.schemaVersion,
    };
    if ((request.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_MIME)) return wireResponse(payload);
    return jsonWithBytes(payload);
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
    const fanout = env.FANOUT.get(env.FANOUT.idFromName(identity));
    const fanoutStats = await fanout.fetch("https://fanout/stats", { headers: { [ROOM_HEADER]: identity } });
    return Response.json(
      { sequencer: await seq.stats(), fanout: await fanoutStats.json() },
      { headers: { "cache-control": "no-store" } },
    );
  }
  if (path === "/api/test-expire" && request.method === "POST" && env.TEST_HOOKS === "1") {
    const stub = env.SEQUENCER.get(env.SEQUENCER.idFromName(identity));
    return stub.fetch("https://sequencer/expire-now", { method: "POST", headers: { [ROOM_HEADER]: identity } });
  }
  if (path === "/api/test-older-format" && request.method === "POST" && env.TEST_HOOKS === "1") {
    const stub = env.SEQUENCER.get(env.SEQUENCER.idFromName(identity));
    return stub.fetch("https://sequencer/older-format-now", { method: "POST", headers: { [ROOM_HEADER]: identity } });
  }
  // Drops every socket of the room, as a restart or a network blip would; clients reconnect.
  if (path === "/api/test-drop-sockets" && request.method === "POST" && env.TEST_HOOKS === "1") {
    const stub = env.FANOUT.get(env.FANOUT.idFromName(identity));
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
    const inner = new URL(path + url.search, "https://sync.internal");
    const headers = new Headers(request.headers);
    headers.set(ROOM_HEADER, identity);
    headers.set(USER_HEADER, userId);
    return syncWorkerFor(app).fetch(new Request(inner, new Request(request, { headers })), env);
  }
  return new Response("Not Found", { status: 404 });
}

function jsonWithBytes(payload: unknown): Response {
  return new Response(
    JSON.stringify(payload, (_k, v) => (v instanceof Uint8Array ? { __u8: Array.from(v) } : v)),
    { headers: { "content-type": "application/json" } },
  );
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
      const usual = APPS[route.app].sharedRoom ? sharedRoomId() : lastRoom(request, route.app);
      return redirect(`/${route.app}/r/${(wantsNew ? null : usual) ?? newRoomId()}/${search}`);
    }
    if (route.kind === "room") {
      const isApi = route.rest.startsWith("/sync/") || route.rest.startsWith("/api/");
      const state = roomState(route.room);
      if (state === "invalid") return new Response("Unknown room", { status: 404 });
      if (state === "expired") {
        // Demo rooms are deleted after a week: a visit starts a fresh one, a stale tab's API calls stop.
        return isApi ? new Response("Room expired", { status: 410 }) : redirect(`/${route.app}/${url.search}`);
      }
      if (isApi) {
        try {
          return await handleRoomApi(request, env, ctx, APPS[route.app], route.room, route.rest);
        } catch (err) {
          console.error("room api failed", route.app, route.rest, err);
          return new Response("Sync backend error", { status: 502 });
        }
      }
      if (!isRead) return new Response("Method Not Allowed", { status: 405 });
      if (route.rest === "") return redirect(`${url.pathname}/${url.search}`, 301);
      return serveAsset(env, request, `/${route.app}/app.html`, {
        "cache-control": "no-cache",
        "x-robots-tag": "noindex",
        // Nothing to remember when everyone shares one workspace.
        ...(APPS[route.app].sharedRoom ? {} : { "set-cookie": roomCookie(url, route.app, route.room) }),
      });
    }
    return new Response(`Not Found. Examples: ${APP_SLUGS.map((s) => `/${s}/`).join(", ")}`, { status: 404 });
  },
};
