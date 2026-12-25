/**
 * Real servers for the native clients' end-to-end tests (`scripts/test-kotlin.sh`,
 * `scripts/test-swift.sh`): run with a command, it runs that with `SYNCBASE_TEST_SERVER` set, and exits as the command does.
 *
 * `POST /new/standalone` and `POST /new/partitioned` (a row is in the partition its field
 * `home` names, `p1` or `p2`) start an empty workspace: `{ id, url, schemaJson }`. `POST /:id/cut`
 * closes its sockets, `/:id/flush` moves the log to segments (a client behind it must bootstrap
 * again), `/:id/revoke?user=&group=` takes a group away, `/:id/groups?user=&groups=` sets the
 * groups a user has from the next request on, without telling the ones connected; with `&once=`
 * only for the next request whose path ends so.
 */
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { Model, buildSchemaDescriptor, defineCommand, field, model } from "@syncbase/client";
import {
  type AuthenticatedUser, type BeforeWriteHook, type HibernatableWebSocket, MemoryObjectStore, type PartitionResolver, PartitionedWorkspaceSequencer,
  WorkspaceFanout, WorkspaceSequencer, createSyncbaseWorker, objectStoreAsR2Bucket,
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

const schema = buildSchemaDescriptor([Task, Card]);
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
type Members = Map<string, string[]> & { once?: { user: string; path: string; groups: string[] } };
/** `outsider` is unknown. */
const authenticator = (members: Members) => (req: Request): AuthenticatedUser | null => {
  const userId = new URL(req.url).searchParams.get("user") ?? req.headers.get("x-user");
  if (!userId || userId === "outsider") return null;
  const once = members.once?.user === userId && new URL(req.url).pathname.endsWith(members.once.path) ? members.once.groups : undefined;
  if (once) members.once = undefined;
  return { workspaceId: "ws", userId, syncGroups: once ?? members.get(userId) ?? GROUPS };
};

interface Workspace { url: string; members: Members; fanout(): WorkspaceFanout; flush(): Promise<unknown>; close(): void }

async function standalone(): Promise<Workspace> {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-native-"));
  const members: Members = new Map();
  const server = await createStandaloneSyncbaseServer({ workspaceId: "ws", models: [Task, Card], commands, beforeWrite, dataDir,
    authenticate: authenticator(members), schemaVersion: 2, minClientSchemaVersion: 2, flushThresholdEvents: 1_000_000 });
  return { url: server.url, members, fanout: () => server.fanout, flush: () => server.sequencer.flushL0ToR2(),
    close() { server.close(); rmSync(dataDir, { recursive: true, force: true }); } };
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
    else if (action === "groups") {
      const user = url.searchParams.get("user")!, groups = url.searchParams.get("groups")!.split(",").filter(Boolean), path = url.searchParams.get("once");
      if (path) workspace.members.once = { user, path, groups };
      else workspace.members.set(user, groups);
    }
    else return new Response(null, { status: 404 });
    return Response.json({});
  },
});

const child = Bun.spawn(process.argv.slice(2), { stdio: ["inherit", "inherit", "inherit"],
  env: { ...process.env, SYNCBASE_TEST_SERVER: `http://127.0.0.1:${control.port}` } });
const code = await child.exited;
for (const workspace of workspaces) workspace.close();
process.exit(code);
