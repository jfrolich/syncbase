/**
 * Real servers for the native clients' end-to-end tests (`scripts/test-kotlin.sh`,
 * `scripts/test-swift.sh`): run with a command, it runs that with `SYNCBASE_TEST_SERVER` set, and exits as the command does.
 *
 * `POST /new/standalone` and `POST /new/partitioned` (a row is in the partition its field
 * `home` names, `p1` or `p2`) start an empty workspace: `{ id, url, schemaJson }`. `POST /:id/cut`
 * closes its sockets, `/:id/flush` moves the log to segments (a client behind it must bootstrap
 * again), `/:id/revoke?user=&group=` takes a group away, `/:id/groups?user=&groups=` sets the
 * groups a user has from the next request on, without telling the ones connected; with `&once=`
 * only for the next request whose path ends so. `/:id/disconnect?user=` ends a user's connections;
 * with `&refuse=1` the server refuses the user from then on.
 *
 * A standalone workspace has a scope for each `Chat`, with its `Line` rows, and `Note` rows that load in parts. The command `ask`
 * on a line starts a job that streams `He`, `Hell` and commits `Hello` once `/:id/finish` is
 * called. `/:id/close?user=&scope=` ends a user's access to a scope. The token `until:<ms>` is
 * valid until then. `/:id/reset` starts the server again with an empty workspace.
 */
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Model, buildSchemaDescriptor, defineCommand, field, model } from "@syncbase/client";
import {
  type AuthenticatedUser, type BeforeWriteHook, type HibernatableWebSocket, MemoryObjectStore, type PartitionResolver, PartitionedWorkspaceSequencer,
  WorkspaceFanout, WorkspaceSequencer, createSyncbaseWorker, defineOutboxHandler, defineServerCommand, objectStoreAsR2Bucket,
  namedUser,
} from "@syncbase/runtime";
import { createStandaloneSyncbaseServer, openDiskSqlite } from "@syncbase/node";

@model({ name: "Task", loadStrategy: "instant" })
class Task extends Model {
  @field() accessor title = "";
  @field() accessor home = "";
  @field({ type: "number" }) accessor votes = 0;
}

@model({ name: "Card", loadStrategy: "partial" })
class Card extends Model {
  @field() accessor title = "";
  @field() accessor home = "";
  @field({ indexed: true }) accessor list = "";
}

@model({ name: "Chat", loadStrategy: "instant" })
class Chat extends Model {
  @field() accessor title = "";
}

@model({ name: "Line", scope: { kind: "chat", parent: "Chat", foreignKey: "chatId" } })
class Line extends Model {
  @field({ indexed: true }) accessor chatId = "";
  @field() accessor text = "";
}

@model({ name: "Note", scope: { kind: "chat", parent: "Chat", foreignKey: "chatId", load: "partial" } })
class Note extends Model {
  @field({ indexed: true }) accessor chatId = "";
  @field() accessor text = "";
  @field({ type: "number", indexed: true }) accessor at = 0;
}

const models = [Task, Card, Chat, Line, Note];
const schema = buildSchemaDescriptor(models);
const GROUPS = ["team:a", "team:b"];
const commands = [defineCommand<number>({
  name: "vote", model: "Task",
  apply: ({ id, current, payload }) => [{ op: "patch", model: "Task", id, fields: { votes: Number(current?.fields.votes?.value ?? 0) + payload } }],
})];
const beforeWrite: BeforeWriteHook = ({ op }) =>
  "fields" in op && op.fields.title === "forbidden" ? { ok: false, reason: "forbidden title" } : { ok: true };
const PARTITIONS = ["p1", "p2"];
const resolver: PartitionResolver = {
  resolveOp(op) {
    if (op.op === "put" && op.fields.home) return String(op.fields.home);
    throw new Error("no home");
  },
  partitionsForUser: () => PARTITIONS,
};
/** The groups of each user, when not both teams. */
type Members = Map<string, string[]> & { once?: { user: string; path: string; groups: string[] }; refused?: string };
/** `outsider` is unknown, and so is a name that did not arrive as the client has it. */
const NAMES = /^([\w-]+|zoë\+1 100%)$/;
const authenticator = (members: Members) => (req: Request): AuthenticatedUser | null => {
  const query = new URL(req.url).searchParams;
  const userId = namedUser(req);
  const until = (query.get("token") ?? req.headers.get("authorization") ?? "").split("until:")[1];
  const expiresAt = until ? Number(until) : undefined;
  if (!userId || !NAMES.test(userId) || userId === "outsider" || userId === members.refused || (expiresAt && expiresAt <= Date.now())) return null;
  const once = members.once?.user === userId && new URL(req.url).pathname.endsWith(members.once.path) ? members.once.groups : undefined;
  if (once) members.once = undefined;
  return { workspaceId: "ws", userId, syncGroups: once ?? members.get(userId) ?? GROUPS, expiresAt };
};

interface Workspace { url: string; members: Members; fanout(): WorkspaceFanout; flush(): Promise<unknown>; close(): void;
  finish?(): void; reset?(): Promise<void>; closeScope?(user: string, scope: string): void }

async function standalone(): Promise<Workspace> {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-native-"));
  const members: Members = new Map();
  const { promise: finished, resolve: finish } = Promise.withResolvers<void>();
  const ask = defineServerCommand<Record<string, never>>({
    name: "ask", model: "Line",
    execute: ({ model, id, current }) => ({
      mutations: [{ op: "patch", model, id, fields: { text: "" } }],
      outbox: [{ id: `${id}:${current!.updatedSeq}`, topic: "answer", payload: { id } }],
    }),
  });
  const answer = defineOutboxHandler<{ id: string }>({
    topic: "answer",
    async run(job, ctx) {
      const { id } = job.payload;
      for (const text of ["He", "Hell"]) await ctx.stream("Line", id, "text", text);
      await finished;
      await ctx.commitAndAck({ mutations: [{ op: "patch", model: "Line", id, fields: { text: "Hello" } }] });
    },
  });
  const closed = new Set<string>();
  const open = (port = 0) => createStandaloneSyncbaseServer({ workspaceId: "ws", models, commands, serverCommands: [ask], outbox: { handlers: [answer] }, beforeWrite, dataDir, port,
    authorizeScope: (auth, key) => closed.has(`${auth.userId} ${key}`) ? { allowed: false } : { allowed: true, acl: { aclSeq: 1, syncGroups: ["team:a"] } },
    authenticate: authenticator(members), schemaVersion: 2, minClientSchemaVersion: 2, flushThresholdEvents: 1_000_000 });
  let server = await open();
  const close = () => { server.close(); rmSync(dataDir, { recursive: true, force: true }); };
  return { url: server.url, members, fanout: () => server.fanout, flush: () => server.sequencer.flushL0ToR2(), finish, close,
    async reset() {
      const { port } = server;
      close();
      server = await open(port);
    },
    closeScope(user, scope) {
      closed.add(`${user} ${scope}`);
      server.getScope(scope, { aclSeq: 1, syncGroups: ["team:a"] }).fanout.disconnectUser(user);
    } };
}

async function partitioned(): Promise<Workspace> {
  const objectStore = new MemoryObjectStore();
  const members: Members = new Map();
  const authenticate = authenticator(members);
  const parts: Map<string, WorkspaceSequencer> = new Map(PARTITIONS.map(partitionId => [partitionId, new WorkspaceSequencer({ workspaceId: "ws", partitionId, schema,
    sql: openDiskSqlite(":memory:").sql, objectStore, commands, beforeWrite, flushThresholdEvents: 1_000_000,
    fanoutTargets: [{ broadcastDelta: batch => fanout.broadcastDelta(batch) }] })]));
  await Promise.all([...parts.values()].map(p => p.ensureInitialized()));
  const sequencer = new PartitionedWorkspaceSequencer({ workspaceId: "ws", resolver, getPartition: pid => parts.get(pid)! });
  const fanout = new WorkspaceFanout({}, sequencer, { schema });
  const worker = createSyncbaseWorker<null>({ schema, authenticate: async req => authenticate(req), getR2: () => objectStoreAsR2Bucket(objectStore),
    getSequencer: () => sequencer, resolvePartitions: () => PARTITIONS,
    upgradeToFanout: async () => new Response(null, { status: 400 }) });
  interface Socket { auth: AuthenticatedUser; clientId: string; adapter?: HibernatableWebSocket }
  const server = Bun.serve<Socket>({
    hostname: "127.0.0.1", port: 0,
    fetch(req, srv) {
      const url = new URL(req.url);
      const auth = url.pathname === "/sync/ws" && authenticate(req);
      if (!auth) return worker.fetch(req, null);
      const asked = url.searchParams.get("syncGroups")?.split(",");
      const syncGroups = auth.syncGroups.filter(g => !asked || asked.includes(g));
      if (srv.upgrade(req, { data: { auth: { ...auth, syncGroups }, clientId: url.searchParams.get("clientId")! } })) return;
      return new Response(null, { status: 400 });
    },
    websocket: {
      open(ws) {
        let attachment: unknown = null;
        ws.data.adapter = { send: m => void ws.send(m), close: (code, reason) => ws.close(code, reason),
          serializeAttachment: a => { attachment = structuredClone(a); }, deserializeAttachment: () => attachment };
        fanout.acceptClient(ws.data.adapter, { clientId: ws.data.clientId, userId: ws.data.auth.userId, syncGroups: ws.data.auth.syncGroups, subscriptions: [] });
      },
      message: (ws, m) => fanout.onWebSocketMessage(ws.data.adapter!, typeof m === "string" ? m : new Uint8Array(m)),
      close: ws => fanout.onWebSocketClose(ws.data.adapter!),
    },
  });
  return { url: `http://127.0.0.1:${server.port}`, members, fanout: () => fanout,
    flush: () => Promise.all([...parts.values()].map(p => p.flushL0ToR2())),
    close() { fanout.dispose(); void server.stop(true); } };
}

const workspaces: Workspace[] = [];
const control = Bun.serve({
  hostname: "127.0.0.1", port: 0,
  async fetch(req) {
    const url = new URL(req.url);
    const [, id, action] = url.pathname.split("/");
    if (id === "new") {
      const workspace = action === "partitioned" ? await partitioned() : await standalone();
      return Response.json({ id: workspaces.push(workspace) - 1, url: workspace.url, schemaJson: JSON.stringify(schema) });
    }
    const workspace = workspaces[Number(id)]!;
    if (action === "cut") workspace.fanout().closeAllSockets();
    else if (action === "flush") await workspace.flush();
    else if (action === "revoke") await workspace.fanout().revokeSyncGroups(url.searchParams.get("user")!, [url.searchParams.get("group")!]);
    else if (action === "disconnect") {
      const user = url.searchParams.get("user")!;
      if (url.searchParams.has("refuse")) workspace.members.refused = user;
      workspace.fanout().disconnectUser(user);
    }
    else if (action === "groups") {
      const user = url.searchParams.get("user")!, groups = url.searchParams.get("groups")!.split(",").filter(Boolean), path = url.searchParams.get("once");
      if (path) workspace.members.once = { user, path, groups };
      else workspace.members.set(user, groups);
    }
    else if (action === "finish") workspace.finish!();
    else if (action === "reset") await workspace.reset!();
    else if (action === "close") workspace.closeScope!(url.searchParams.get("user")!, url.searchParams.get("scope")!);
    else return new Response(null, { status: 404 });
    return Response.json({});
  },
});

const child = Bun.spawn(process.argv.slice(2), { stdio: ["inherit", "inherit", "inherit"],
  env: { ...process.env, SYNCBASE_TEST_SERVER: `http://127.0.0.1:${control.port}` } });
const code = await child.exited;
for (const workspace of workspaces) workspace.close();
process.exit(code);
