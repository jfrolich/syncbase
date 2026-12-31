import { createSyncbaseWorker, responseJson } from "@syncbase/cf";
import { decodeWire, encodeWire, SYNCBASE_BINARY_MIME } from "@syncbase/client";
import { z } from "zod";
import hostingGuide from "../../hosting.md";
import guide from "../../integration.md";
import { generateOpenApiSpec } from "../shared/codegen.ts";
import { CONTROL_WORKSPACE_ID } from "../shared/control-schema.ts";
import { label, workspaceId } from "../shared/schema.ts";
import type { LogEntry, Overview, QueryResult, QuerySpec, Scope, ServerBatch, Snapshot } from "../shared/types.ts";
import { digest, mint, mintRequest, verifyToken } from "./auth.ts";
import { controlConfig } from "./control-sync.ts";
import { exportRows, importRows } from "./explorer.ts";
import type { Client } from "./fanout.ts";
import { deleteObject, getObject, listObjects, putObject, signObjectUrl, verifySignedToken } from "./files.ts";
import { forget, hosted } from "./hosted.ts";
import { putFile } from "./hosting.ts";
import { ApiFailure, check, credentials, found, id, ok, permit, requireAuth, respond } from "./http.ts";
import { queryPartition, resolver } from "./partitions.ts";
import { engineConfig, migrations, root, sequencer, shardName, type Context, type DirectoryEntry, type EngineConfig, type Env, type Identity, type Principal, type Runtime } from "./platform.ts";
import { reader } from "./router.ts";
import { collectWorkspaceRows, deleteSnapshotPayload, importSnapshotRows, readSnapshotPayload, writeSnapshotPayload } from "./snapshots.ts";
import { indexCaches, metrics, segmentCodec, storage, timed, type Metrics } from "./storage.ts";
export { AccountDO } from "./account.ts";
export { ProjectDO } from "./project.ts";
export { SequencerDO } from "./sequencer.ts";
export { FanoutDO } from "./fanout.ts";
export { ReaderDO } from "./reader.ts";
export { AppDO, AppLogs, AppObjects, HostnameDO } from "./hosted.ts";

interface Cached {
  runtime: Runtime; until: number; workspaces: Map<string, DirectoryEntry>; sessions: Set<string>;
}
const cache = new Map<string, Cached>();
async function configuration(env: Env, key: string, fresh: boolean, version: number) {
  let item = cache.get(key);
  if (!item || item.until <= Date.now() || fresh || version > item.runtime.project.configVersion) {
    const until = Date.now() + 2000;
    const runtime = found(await env.PROJECT.getByName(key).runtime());
    item = { runtime, until, workspaces: new Map(), sessions: new Set() };
    if (cache.size >= 128) cache.delete(cache.keys().next().value!);
    cache.set(key, item);
  }
  return item;
}
const json = async (request: Request) => JSON.parse(await request.text() || "{}");
const bearer = (r: Request) => r.headers.get("authorization")?.match(/^Bearer (\S+)$/i)?.[1];
async function account(request: Request, env: Env, email?: string) {
  const token = bearer(request) ?? request.headers.get("cookie")?.match(/(?:^|;\s*)__Host-sb=([^;]+)/)?.[1] ?? "";
  const accountId = email ? await digest(email) : token.match(/^(?:sb_pat_([a-f0-9]{64})_|([a-f0-9]{64})\.)/)?.slice(1).find(Boolean);
  requireAuth(accountId);
  const stub = env.ACCOUNT.getByName(accountId);
  return { stub, hash: await digest(token), accountId };
}
async function platform(request: Request, env: Env, url: URL) {
  const { method } = request;
  const body = await json(request);
  if (url.pathname.startsWith("/api/auth/")) {
    if (url.pathname === "/api/auth/config" && method === "GET") {
      return Response.json({ registrationEnabled: env.ALLOW_REGISTRATION === "true" });
    }
    const [, , , action, key] = url.pathname.split("/");
    check(/^\/api\/auth\/(register|login|logout|me|sessions|pats)$/.test(url.pathname) ||
      (method === "DELETE" && /^\/api\/auth\/(sessions|pats)\/[a-f0-9]{32}$/.test(url.pathname)), 404, "Not found");
    if (action === "register") check(env.ALLOW_REGISTRATION === "true", 403, "Registration is currently closed");
    const email = action === "register" || action === "login" ? credentials.parse(body).email : undefined;
    const { stub, hash } = await account(request, env, email);
    return stub.handle(`${method} ${action}`, body, hash, key ?? url.searchParams.get("id") ?? body?.id);
  }
  const { stub, accountId, hash } = await account(request, env);
  const principal = await stub.authenticate(hash);
  requireAuth(principal);
  if (method === "GET") {
    permit(principal.scopes.includes("projects:read"));
    const projects = await Promise.all((await stub.projects()).map(async key => (await env.PROJECT.getByName(key).runtime())?.project));
    return Response.json({ projects: projects.filter(Boolean) });
  }
  check(method === "POST", 405, "Method not allowed");
  permit(principal.scopes.includes("projects:write"));
  const key = id();
  const result = await env.PROJECT.getByName(key).create(key, accountId, label.parse(body?.name));
  await stub.link(key, true);
  return Response.json(result);
}

/** What it holds goes on to Durable Objects, and a call to one takes 32 MB: up to four times as much for some text. */
const MAX_WRITE_BYTES = 8 << 20;

async function data(request: Request, env: Env, c: EngineConfig, identity: Identity, groups: string[], action: string, io: Metrics) {
  const url = new URL(request.url);
  const hint = url.searchParams.get("shard") ?? groups[0] ?? identity.userId;
  const name = shardName(c, hint);
  const shard = env.FANOUT.getByName(name);
  const single = c.partitions.strategy === "single";
  check(action !== "mutate" || Number(request.headers.get("content-length")) <= MAX_WRITE_BYTES, 413, "One request holds at most 8 MB of writes: send them in several");
  if (action.startsWith("rows/") && request.method === "GET") {
    const [, model, key] = action.split("/");
    check(model && Object.hasOwn(c.schema.models, model) && key);
    const rowId = decodeURIComponent(key);
    const lookup = JSON.stringify([model, rowId]);
    const dynamic = c.partitions.strategy === "syncGroup" || (c.partitions.strategy === "field" && c.partitions.fields[model]);
    const pid = dynamic ? found(await env.FANOUT.getByName(shardName(c, lookup)).locate(lookup)) :
      resolver(c.partitions).resolveOp({ op: "delete", model, id: rowId }, []);
    const row = found(await sequencer(env, c, pid).row(c, pid, model, rowId));
    return new Response(responseJson({ row }), { headers: { "content-type": "application/json" } });
  }
  let target: string | undefined;
  let named = url.searchParams.has("syncGroups");
  if (!single && c.partitions.strategy !== "hash" && request.method === "POST" && ["query", "aggregate", "explain"].includes(action)) {
    const copy = request.clone();
    const body = request.headers.get("content-type")?.includes(SYNCBASE_BINARY_MIME) ?
      decodeWire<QuerySpec & { spec?: QuerySpec; syncGroups?: string[] }>(new Uint8Array(await copy.arrayBuffer())) : await json(copy);
    const spec = typeof body?.model === "string" ? body : body?.spec;
    if (spec && Object.hasOwn(c.schema.models, spec.model)) target = queryPartition(c.partitions, spec);
    named ||= body?.syncGroups !== undefined;
  }
  const ids = single ? [""] : target ? [target] : ["mutate", "import", "stream"].includes(action) ? [] : await timed(io, "fanout", shard.partitions());
  if (!ids.length) ids.push("core");
  // A trusted caller that names no group reads all of them. An answer names those of every
  // partition, also when it reads one: a client takes a shorter list for a loss of access.
  if (identity.trusted && !named && !["mutate", "import", "stream", "migration-status"].includes(action) && !action.startsWith("rows/")) {
    const every = target ? new Set([target, ...await timed(io, "fanout", shard.partitions())]) : new Set(ids);
    const all = await timed(io, "sequencer", Promise.all([...every].map(pid => sequencer(env, c, pid).groups())));
    groups = [...new Set(all.flat())];
  }
  const auth = { workspaceId: root(c), userId: identity.userId, syncGroups: groups, allSyncGroups: identity.trusted };
  const upgrade = async () => {
    check(request.headers.get("upgrade")?.toLowerCase() === "websocket", 426, "WebSocket upgrade required");
    await shard.configure(c);
    const client: Client = { ...auth, workspaceId: c.workspaceId, identity, inspector: action === "stream", connectedAt: Date.now(),
      readOnly: c.workspaceId === CONTROL_WORKSPACE_ID,
      clientId: url.searchParams.get("clientId")?.slice(0, 80) || id(), shard: name.split(":").at(-1)! };
    return shard.fetch(new Request("https://realtime/socket", { headers: { upgrade: "websocket", "x-connection": encodeURIComponent(JSON.stringify(client)) } }));
  };
  if (action === "stream") return upgrade();
  if (c.warmReader && ["bootstrap", "partial", "partial-batch", "query", "aggregate", "explain"].includes(action)) {
    url.pathname = `/sync/${action}`;
    const fwdHeaders = new Headers(request.headers);
    fwdHeaders.set("x-reader-config", encodeURIComponent(JSON.stringify(c)));
    fwdHeaders.set("x-reader-auth", encodeURIComponent(JSON.stringify(auth)));
    fwdHeaders.set("x-reader-identity", encodeURIComponent(JSON.stringify(identity)));
    fwdHeaders.set("x-reader-ids", encodeURIComponent(JSON.stringify(ids)));
    fwdHeaders.set("x-reader-hint", encodeURIComponent(hint));
    const start = Date.now();
    const res = await env.READER.getByName(root(c)).fetch(new Request(url, { method: request.method, headers: fwdHeaders, body: request.method === "GET" ? undefined : request.body }));
    const rawIo = res.headers.get("x-reader-io");
    if (rawIo) {
      const rio = JSON.parse(rawIo) as Partial<Metrics>;
      io.edge_cache += Math.max(0, Date.now() - start - (rio.segment_read ?? 0) - (rio.sequencer ?? 0) - (rio.fanout ?? 0));
      io.segment_read += rio.segment_read ?? 0;
      io.sequencer += rio.sequencer ?? 0;
      io.fanout += rio.fanout ?? 0;
      io.segmentReads += rio.segmentReads ?? 0;
      io.cacheHits += rio.cacheHits ?? 0;
      io.cacheLookups += rio.cacheLookups ?? 0;
    }
    const cleanHeaders = new Headers(res.headers);
    cleanHeaders.delete("x-reader-io");
    cleanHeaders.set("x-syncbase-read-tier", "warm");
    return new Response(res.body, { status: res.status, headers: cleanHeaders });
  }
  const seq = reader(env, c, ids, io);
  const sync = createSyncbaseWorker({
    schema: c.schema, schemaVersion: c.schemaVersion, migrations: migrations(c.schemaVersion), authenticate: async () => auth,
    getR2: () => storage(env.SEGMENTS, c, io), keyPrefixMode: "hashed", edgeCacheCallsPerRequest: 0,
    indexCaches, segmentCodec: segmentCodec(), hotReadSource: "fanout-preferred",
    resolvePartitions: single ? undefined : () => ids, getSequencer: () => seq,
    getFanout: () => ({
      submitMutations: entry => timed(io, "fanout", shard.submit(c, identity, entry)),
      readHotRows: (groups, model) => timed(io, "fanout", shard.hot(groups, model)),
      readDelta: (after, groups, opts) => timed(io, "fanout", shard.delta(after, groups, {
        ...opts, partitionSeqs: single ? undefined : Object.fromEntries(ids.map(pid => [pid, opts?.partitionSeqs?.[pid] ?? (opts?.partitionSeqs ? 0 : after)])),
      })),
    }),
    upgradeToFanout: upgrade,
  });
  if (action === "export" && request.method === "GET") return exportRows(request, Object.keys(c.schema.models), req => sync.fetch(req, env));
  if (action === "import" && request.method === "POST") return importRows(request, req => sync.fetch(req, env));
  url.pathname = `/sync/${action}`;
  const result = await sync.fetch(new Request(url, request), env);
  if (result.status < 400 || result.headers.get("content-type")?.includes(SYNCBASE_BINARY_MIME)) return result;
  const error = await result.text();
  if (/cloudflare|durable\s*objects?|\bworkers?\b|\br2\b/i.test(error)) {
    throw new ApiFailure(result.status, result.status >= 500 ? "Sync Engine unavailable" : "Invalid sync request");
  }
  if (!result.headers.get("content-type")?.includes("application/json")) throw new ApiFailure(result.status, error);
  return new Response(error, result);
}

// An empty group list still grants public rows. A non-member must never reach the engine.
async function emptyPreview(request: Request, action: string, schemaVersion: number) {
  const reply = (body: unknown) => request.headers.get("accept")?.includes(SYNCBASE_BINARY_MIME)
    ? new Response(encodeWire(body), { headers: { "content-type": SYNCBASE_BINARY_MIME } })
    : Response.json(body);
  switch (action) {
    case "bootstrap": return reply({ rows: [], headSeq: 0, schemaVersion, syncGroups: [] });
    case "query": return reply({ hits: [], hasNext: false, total: 0, headSeq: 0, syncGroups: [] });
    case "aggregate": return reply({ groups: [], totalGroups: 0, hasNext: false, headSeq: 0, syncGroups: [] });
    case "partial": return reply({ rows: [], firstSeq: 0, schemaVersion, syncGroups: [] });
    case "delta": return reply({ events: [], rejected: [], headSeq: 0, syncGroups: [] });
    case "partial-batch": case "mutate": {
      const body = request.headers.get("content-type")?.includes(SYNCBASE_BINARY_MIME)
        ? decodeWire(new Uint8Array(await request.arrayBuffer())) : await json(request);
      if (action === "partial-batch") {
        check(Array.isArray(body?.requests));
        return reply({ results: body.requests.map(() => ({ rows: [], firstSeq: 0, schemaVersion, syncGroups: [] })) });
      }
      check(Array.isArray(body?.mutations));
      const rejected = body.mutations.map(({ clientEventId }: { clientEventId: string }) =>
        ({ clientEventId, reason: "Forbidden: no active workspace membership" }));
      return reply({ events: [], rejected, headSeq: 0 });
    }
    default: throw new ApiFailure(403, "No active workspace membership");
  }
}

async function project(request: Request, env: Env, ctx: Context, url: URL) {
  const path = url.pathname;
  const match = path.match(/^\/(?:api|v1)\/projects\/([a-f0-9]{32})(?:\/(.*))?$/);
  const sdk = path.match(/^\/p\/([^/]+)\/sync\/([^/]+)$/);
  const sync = sdk?.[2] ?? path.match(/^\/sync\/([^/]+)$/)?.[1];
  const app = path.match(/^\/v1\/auth\/(signup|login|refresh|logout)$/)?.[1];
  const route = match?.[2] ?? (path === "/v1/tokens" ? "tokens" : "");
  const controlAction = route.match(/^control\/sync\/([^/]+)$/)?.[1];
  const dashboard = route.match(/^workspaces\/([^/]+)(?:\/as\/([^/]+))?\/sync\/([^/]+)$/);
  check(match || sync || app || route, 404, "Not found");
  check(!route.startsWith("public/"), 404, "Not found");
  const syncAction = sync ?? dashboard?.[3];
  if (syncAction) check(["bootstrap", "partial", "partial-batch", "query", "aggregate", "explain", "delta", "mutate", "ws", "migration-status"].includes(syncAction), 404, "Not found");
  if (match && path.startsWith("/v1/")) check(route === "provision" || route === "tokens" || route === "openapi.json", 404, "Not found");
  const params = url.searchParams;
  const token = bearer(request) ?? (sync === "ws" ? params.get("token") : null);
  const apiKey = token?.startsWith("sb_sec_") || token?.startsWith("sb_pub_") ? token : sdk?.[1] ?? request.headers.get("x-syncbase-key") ?? params.get("key");
  const projectId = match?.[1] ?? apiKey?.match(/^sb_(?:pub|sec)_([a-f0-9]{32})_/)?.[1];
  requireAuth(projectId);
  const control = env.PROJECT.getByName(projectId);
  const cached = await configuration(env, projectId, !sync || sync === "ws", Number(request.headers.get("x-syncbase-config-version")));
  const r = cached.runtime;
  const keyDigest = apiKey && await digest(apiKey);
  const key = r.keys.find(k => k.digest === keyDigest);
  const method = request.method;
  const started = Date.now();
  const io = metrics();
  let category: LogEntry["category"] = "auth";
  let ws: string | undefined, userId: string | undefined;
  const result = await respond(async () => {
    if (app) {
      requireAuth(key?.kind === "publishable");
      return control.handle(method, `public/${app}`, await json(request), {});
    }
    let principal: Principal;
    let identity: Identity = { trusted: true, roles: [], userId: "server", expiresAt: Date.now() + 3600000 };
    let groups: string[] = [];
    if (sync && key?.kind === "publishable") {
      const claims = token && await verifyToken(token, r);
      requireAuth(claims);
      ws = claims.workspaceId;
      if (claims.sid && !cached.sessions.has(claims.sid)) {
        requireAuth(await control.validSession(claims.sid, claims.sub, ws));
        cached.sessions.add(claims.sid);
      }
      identity = { userId: claims.sub, roles: claims.roles ?? [], sessionId: claims.sid, expiresAt: claims.exp * 1000 };
      groups = claims.syncGroups;
      principal = { scopes: ["data:read", "data:write"] };
    } else if (apiKey) {
      requireAuth(key && key.kind !== "publishable");
      principal = { scopes: key.scopes, keyId: key.id };
    } else {
      requireAuth(!sync && path.startsWith("/api/"));
      const { stub, hash } = await account(request, env);
      const developer = await stub.authenticate(hash);
      requireAuth(developer);
      permit(developer.accountId === await control.owner());
      principal = developer;
    }
    userId = principal.accountId ?? identity.userId;
    const need = (scope: Scope) => permit(principal.scopes.includes(scope));
    if (controlAction) {
      need("projects:read");
      permit(controlAction !== "mutate");
      check(["ws", "bootstrap", "delta", "query", "aggregate", "explain", "migration-status"].includes(controlAction), 404, "Not found");
      await control.syncControl();
      const reader: Identity = {
        userId: "reader", sessionId: found(principal.sessionId ?? principal.keyId), roles: [],
        expiresAt: Math.min(principal.expiresAt ?? Infinity, identity.expiresAt),
      };
      return data(request, env, controlConfig(projectId), reader, [], controlAction, io);
    }
    if (route === "tokens" && method === "POST") {
      need("tokens:mint");
      const input = mintRequest.parse(await json(request));
      permit(!r.project.paused && (await control.workspace(input.workspaceId))?.paused === false);
      return Response.json(await mint(r, input));
    }
    if (route === "openapi.json" && method === "GET") {
      need("projects:read");
      category = "admin";
      return Response.json(generateOpenApiSpec(r.schema, r.project, url.origin));
    }
    const upload = method === "PUT" && route.match(/^hosting\/files\/([^/]+)$/)?.[1];
    if (upload) {
      need("projects:write");
      category = "admin";
      return putFile(env, projectId, upload, request);
    }
    const storageMatch = route.match(/^workspaces\/([^/]+)\/storage\/([^/]+)\/(objects|sign)(?:\/(.+))?$/);
    if (storageMatch) {
      ws = workspaceId.parse(storageMatch[1]);
      const bucketName = decodeURIComponent(storageMatch[2]!);
      const storageOp = storageMatch[3]!;
      const rawKey = storageMatch[4] ? storageMatch[4].split("/").map(decodeURIComponent).join("/") : undefined;
      const entry = cached.workspaces.get(ws) ?? found(await control.workspace(ws));
      cached.workspaces.set(ws, entry);
      permit(!r.project.paused && !entry.paused);
      const bucket = found(await control.getBucket(bucketName));
      category = "storage";
      if (storageOp === "objects" && !rawKey && method === "GET") {
        need("data:read");
        return Response.json(await listObjects(env.SEGMENTS, projectId, ws, bucket.name, {
          prefix: params.get("prefix") ?? undefined,
          cursor: params.get("cursor") ?? undefined,
        }));
      }
      if (storageOp === "objects" && rawKey && method === "GET") {
        need("data:read");
        return getObject(env.SEGMENTS, projectId, ws, bucket.name, rawKey, { download: params.get("download") === "1" });
      }
      if (storageOp === "objects" && rawKey && method === "PUT") {
        need("data:write");
        const object = await putObject(env.SEGMENTS, projectId, ws, bucket, rawKey, request);
        return Response.json({ object });
      }
      if (storageOp === "objects" && rawKey && method === "DELETE") {
        need("data:write");
        await deleteObject(env.SEGMENTS, projectId, ws, bucket.name, rawKey);
        return ok();
      }
      if (storageOp === "sign" && rawKey && method === "POST") {
        need("data:read");
        const input = z.object({ expiresInSeconds: z.coerce.number().int().optional() }).parse(await json(request));
        return Response.json(await signObjectUrl(url.origin, projectId, ws, bucket.name, rawKey, r.signingSecret, input.expiresInSeconds));
      }
      throw new ApiFailure(404, "Not found");
    }
    const cloneMatch = route.match(/^workspaces\/([^/]+)\/clone$/);
    if (cloneMatch && method === "POST") {
      need("projects:write");
      need("data:read");
      need("data:write");
      permit(!r.project.paused);
      ws = workspaceId.parse(cloneMatch[1]);
      const source = found(await control.workspace(ws));
      permit(!source.paused);
      const input = z.strictObject({ targetId: workspaceId, targetName: label.optional() }).parse(await json(request));
      check(input.targetId !== ws && !(await control.workspace(input.targetId)), 409, "Workspace ID already used");
      category = "admin";
      const rows = await collectWorkspaceRows(
        Object.keys(r.schema.models),
        req => data(req, env, engineConfig(r, source), identity, [], "query", io),
        url.origin,
      );
      const target = await control.ensureWorkspace(input.targetId, input.targetName ?? input.targetId);
      const { imported } = await importSnapshotRows(
        rows,
        req => data(req, env, engineConfig(r, target), identity, [], "mutate", io),
        url.origin,
      );
      const { generation: _gen, ...publicWs } = target;
      return Response.json({ workspace: publicWs, copiedRows: imported });
    }
    const snapMatch = route.match(/^workspaces\/([^/]+)\/snapshots(?:\/([a-f0-9]{32})(?:\/(restore))?)?$/);
    if (snapMatch) {
      ws = workspaceId.parse(snapMatch[1]);
      const [, , snapId, snapAction] = snapMatch;
      const source = found(await control.workspace(ws));
      category = "admin";
      if (!snapId && method === "GET") {
        need("projects:read");
        return Response.json({ snapshots: await control.listSnapshots(ws) });
      }
      if (!snapId && method === "POST") {
        need("projects:write");
        need("data:read");
        permit(!r.project.paused && !source.paused);
        const input = z.object({ label: z.string().trim().max(120).optional() }).parse(await json(request));
        const rows = await collectWorkspaceRows(
          Object.keys(r.schema.models),
          req => data(req, env, engineConfig(r, source), identity, [], "query", io),
          url.origin,
        );
        const newSnapId = id();
        const { sizeBytes } = await writeSnapshotPayload(env.SEGMENTS, projectId, ws, newSnapId, {
          schemaVersion: r.schemaVersion,
          rows,
        });
        const snapshot: Snapshot = {
          id: newSnapId,
          workspaceId: ws,
          label: input.label || `Snapshot ${new Date().toISOString().slice(0, 16).replace("T", " ")}`,
          createdAt: Date.now(),
          schemaVersion: r.schemaVersion,
          rows: rows.length,
          sizeBytes,
        };
        await control.saveSnapshot(snapshot);
        return Response.json({ snapshot });
      }
      if (snapId && !snapAction && method === "DELETE") {
        need("projects:write");
        const snap = found(await control.getSnapshot(snapId));
        check(snap.workspaceId === ws, 404, "Not found");
        await control.removeSnapshot(snapId);
        await deleteSnapshotPayload(env.SEGMENTS, projectId, ws, snapId);
        return ok();
      }
      if (snapId && snapAction === "restore" && method === "POST") {
        need("projects:write");
        need("data:write");
        permit(!r.project.paused);
        const snap = found(await control.getSnapshot(snapId));
        check(snap.workspaceId === ws, 404, "Not found");
        const input = z.object({
          targetWorkspaceId: workspaceId.optional(),
          targetWorkspaceName: label.optional(),
        }).parse(await json(request));
        const dest = input.targetWorkspaceId
          ? await control.ensureWorkspace(input.targetWorkspaceId, input.targetWorkspaceName ?? input.targetWorkspaceId)
          : source;
        permit(!dest.paused);
        const payload = await readSnapshotPayload(env.SEGMENTS, projectId, ws, snapId);
        const { imported } = await importSnapshotRows(
          payload.rows,
          req => data(req, env, engineConfig(r, dest), identity, [], "mutate", io),
          url.origin,
        );
        return Response.json({ workspaceId: dest.id, restoredRows: imported });
      }
      throw new ApiFailure(404, "Not found");
    }
    const explorer = route.match(/^workspaces\/([^/]+)\/(query|aggregate|explain|mutate|export|import|migration-status|rows\/[^/]+\/[^/]+)$/);
    const action = syncAction ?? explorer?.[2] ?? (route === "realtime/stream" ? "stream" : null);
    if (action) {
      if (!sync) permit(!!match);
      if (action === "ws" || (dashboard && action === "mutate")) { need("data:read"); need("data:write"); }
      else need(["mutate", "import"].includes(action) ? "data:write" : "data:read");
      permit(!r.project.paused);
      ws ??= workspaceId.parse(dashboard?.[1] ?? explorer?.[1] ?? request.headers.get("x-workspace-id") ?? params.get("workspaceId") ?? "default");
      const entry = cached.workspaces.get(ws) ?? found(await control.workspace(ws));
      cached.workspaces.set(ws, entry);
      permit(!entry.paused);
      category = ["query", "aggregate", "explain"].includes(action) ? "query" : "sync";
      let reqForData = request;
      if (dashboard?.[2]) {
        const endUser = found(await control.endUser(decodeURIComponent(dashboard[2])));
        const membership = endUser.memberships.find(m => m.workspaceId === ws);
        if (endUser.disabled || !membership) return emptyPreview(request, action, r.schemaVersion);
        identity = { userId: endUser.id, roles: membership.roles, expiresAt: Date.now() + 3600_000 };
        groups = membership.syncGroups;
      }
      if (explorer && action === "query" && method === "POST") {
        const body = await json(request) as Record<string, unknown>;
        const asUserId = typeof body?.asUserId === "string" ? body.asUserId.trim() : "";
        if (asUserId) {
          const endUser = found(await control.endUser(asUserId));
          const m = endUser.memberships.find(x => x.workspaceId === ws);
          if (endUser.disabled || !m) {
            return Response.json({ hits: [], hasNext: false, total: 0 } satisfies QueryResult);
          }
          identity = { userId: endUser.id, roles: m.roles, expiresAt: Date.now() + 60_000 };
          groups = m.syncGroups;
          const { asUserId: _ignored, ...cleanSpec } = body;
          reqForData = new Request(request.url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(cleanSpec) });
        } else {
          reqForData = new Request(request.url, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
        }
      }
      return await data(reqForData, env, engineConfig(r, entry), identity, groups, action, io);
    }
    if (route === "overview" && method === "GET") {
      need("projects:read");
      category = "admin";
      const ovRes = await control.handle(method, route, {}, Object.fromEntries(params));
      if (!ovRes.ok) return ovRes;
      const ov = await ovRes.json() as Overview;
      const modelNames = Object.keys(r.schema.models);
      if (modelNames.length && !r.project.paused) {
        const wsList = (await control.allWorkspaces()).filter(w => !w.paused).slice(0, 10);
        const counts: Record<string, number> = Object.fromEntries(modelNames.map(m => [m, 0]));
        await Promise.all(wsList.flatMap(w => modelNames.map(async model => {
          try {
            const qReq = new Request(new URL("/sync/query", url.origin), {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({ model, limit: 1, includeTotal: true }),
            });
            const qRes = await data(qReq, env, engineConfig(r, w), identity, [], "query", io);
            if (qRes.ok) {
              const q = await qRes.json() as QueryResult;
              counts[model] = (counts[model] ?? 0) + (q.total ?? q.hits.length);
            }
          } catch {
            // Skip workspace if unavailable during overview count
          }
        })));
        ov.modelCounts = counts;
      }
      return Response.json(ov);
    }
    if (route.startsWith("keys") || route === "auth/signing-secret/rotate" || !route && method === "DELETE") permit(principal.sessionId || key?.kind === "secret");
    if (route.startsWith("auth/users") && method !== "GET") need("tokens:mint");
    need(method === "GET" || route === "policies/simulate" ? "projects:read" : "projects:write");
    category = route.startsWith("auth/") ? "auth" : "admin";
    return control.handle(method, route, await json(request), Object.fromEntries(params));
  });
  if (!sync && !controlAction && method !== "GET") {
    cache.delete(projectId);
    forget(projectId);
  }
  // Recording also projects the completed operation. Replica reads must never produce their own deltas.
  if (!controlAction && route !== "logs" && !(method === "DELETE" && !route)) ctx.waitUntil(control.record({
    workspaceId: ws, userId, category, level: result.status >= 500 ? "error" : result.status >= 400 ? "warn" : "info",
    status: result.status, durationMs: Date.now() - started, message: `${method} ${sync && /^[a-z-]+$/.test(sync) ? sync : category}`,
    cacheHits: io.cacheHits, cacheLookups: io.cacheLookups, segmentReads: io.segmentReads,
  }, key?.id));
  if (result.status === 101) return result;
  const headers = new Headers(result.headers);
  if (!headers.has("x-syncbase-config-version")) headers.set("x-syncbase-config-version", String(r.project.configVersion));
  headers.set("server-timing", (["edge_cache", "segment_read", "sequencer", "fanout"] as const).map(k => `${k};dur=${io[k]}`).join(", "));
  return new Response(result.body, { headers, status: result.status });
}

export default {
  async fetch(request: Request, env: Env, ctx: Context): Promise<Response> {
    const url = new URL(request.url);
    const app = await hosted(request, env, ctx, url).catch(error => {
      console.error({ category: "app", message: "Hosted app failed", cause: String(error) });
      return new Response("This app is not available at the moment. Try again.", { status: 503 });
    });
    if (app) return app;
    const path = url.pathname;
    if (path === "/hosting.md") return new Response(hostingGuide, { headers: { "content-type": "text/markdown; charset=utf-8" } });
    if (path === "/integration.md") return new Response(guide, { headers: { "content-type": "text/markdown; charset=utf-8" } });
    if (!/^\/(api|sync|v1|p)\//.test(path) && path !== "/projects") {
      if (env.ASSETS) {
        const asset = await env.ASSETS.fetch(request);
        if (asset.status !== 404) return asset;
        const shell = await env.ASSETS.fetch(new Request(new URL("/index.html", url)));
        if (shell.ok) return shell;
      }
      return new Response("Syncbase Cloud API. See /integration.md");
    }
    const cors = !path.startsWith("/api/") && path !== "/projects";
    const result = await respond(async () => {
      if (cors && request.method === "OPTIONS") return new Response(null, { status: 204 });
      const origin = request.headers.get("origin");
      if (!cors && origin && origin !== url.origin) throw new ApiFailure(403, "Origin not allowed");
      if (/^\/(api|v1)\/auth\/(register|login|signup|refresh)$/.test(path)) {
        const limit = await env.AUTH_LIMIT.limit({ key: request.headers.get("cf-connecting-ip") ?? "local" });
        check(limit.success, 429, "Too many attempts");
      }
      if (path.startsWith("/v1/storage/signed/") && request.method === "GET") {
        const token = path.slice("/v1/storage/signed/".length);
        const verified = await verifySignedToken(token, async pid => {
          const item = await configuration(env, pid, false, 0);
          const secrets = [item.runtime.signingSecret];
          if (item.runtime.previous && item.runtime.previous.until > Date.now()) secrets.push(item.runtime.previous.secret);
          return secrets;
        });
        const item = await configuration(env, verified.projectId, false, 0);
        const control = env.PROJECT.getByName(verified.projectId);
        const wsEntry = found(await control.workspace(verified.workspaceId));
        permit(!item.runtime.project.paused && !wsEntry.paused);
        found(await control.getBucket(verified.bucketName));
        return getObject(env.SEGMENTS, verified.projectId, verified.workspaceId, verified.bucketName, verified.key, {
          download: url.searchParams.get("download") === "1",
        });
      }
      const pubStorage = path.match(/^\/v1\/storage\/public\/([a-f0-9]{32})\/([^/]+)\/([^/]+)\/(.+)$/);
      if (pubStorage && request.method === "GET") {
        const [, pid, wsRaw, bucketRaw, keyRaw] = pubStorage;
        const wsName = workspaceId.parse(decodeURIComponent(wsRaw!));
        const bucketName = decodeURIComponent(bucketRaw!);
        const objectKey = keyRaw!.split("/").map(decodeURIComponent).join("/");
        const item = await configuration(env, pid!, false, 0);
        const control = env.PROJECT.getByName(pid!);
        const wsEntry = found(await control.workspace(wsName));
        permit(!item.runtime.project.paused && !wsEntry.paused);
        const bucket = found(await control.getBucket(bucketName));
        permit(bucket.public);
        return getObject(env.SEGMENTS, pid!, wsName, bucket.name, objectKey, {
          download: url.searchParams.get("download") === "1",
        });
      }
      if (path.startsWith("/api/auth/") || path === "/api/projects" || path === "/projects") return platform(request, env, url);
      return project(request, env, ctx, url);
    });
    if (result.status === 101) return result;
    const headers = new Headers(result.headers);
    headers.set("cache-control", "no-store");
    if (cors) {
      headers.set("access-control-allow-origin", "*");
      headers.set("access-control-expose-headers", "Server-Timing, X-Syncbase-Config-Version");
      headers.set("access-control-allow-methods", "GET, POST, OPTIONS");
      headers.set("access-control-allow-headers", "Authorization, Content-Type, X-Syncbase-Key, X-Syncbase-Schema-Version, X-Syncbase-Config-Version, X-Workspace-Id, X-User");
    }
    return new Response(result.body, { headers, status: result.status });
  },
};
