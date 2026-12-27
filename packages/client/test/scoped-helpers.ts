import { loadSyncbaseWasm } from "@syncbase/wasm";
import { Model, SyncedStore, buildSchemaDescriptor, createInProcessHost, defineCommand, field, model,
  type RustWasmModule, type StreamRelayFrame } from "../src/index.ts";
import { ScriptedServer, memoryOpfs } from "./scripted-server.ts";
import { rid } from "./rid.ts";

@model({ name: "Session" })
export class Session extends Model {
  @field() accessor title = "";
}
@model({ name: "Message", scope: { kind: "session", parent: "Session", foreignKey: "sessionId" } })
export class Message extends Model {
  @field({ indexed: true }) accessor sessionId = "";
  @field() accessor text = "";
}
export const say = defineCommand<string>({
  name: "say", model: "Message",
  apply: ({ model, id, payload }) => [{ op: "patch", model, id, fields: { text: payload } }],
});
const models = [Session, Message];
export const schema = buildSchemaDescriptor(models);
export const wasm = await loadSyncbaseWasm() as unknown as RustWasmModule;
export const key = "session:a";
export const row = { model: "Message", id: rid("m") };

export async function setup(root = memoryOpfs(), limit = 2, schemaVersion = 1, existingScope?: ScriptedServer, workspaceSeq = 10, groups = ["g"]) {
  const workspace = new ScriptedServer(wasm, schema);
  // Every setup is the same server, unless the test gives it another room.
  workspace.dataId = existingScope?.dataId ?? "workspace";
  workspace.seq = workspaceSeq - 1;
  workspace.commit([{ op: { op: "put", model: "Session", id: "a", fields: { title: "ten" }, syncGroups: [] } }]);
  const scope = existingScope ?? new ScriptedServer(wasm, schema, [say]);
  if (!existingScope) scope.dataId = "room";
  if (!existingScope) scope.seq = 899;
  if (!existingScope) scope.commit([{ op: { op: "put", ...row, fields: { sessionId: "a", text: "initial" }, syncGroups: [] } }]);
  const socket = scope.transport();
  const transport = workspace.transport();
  const offline = new ScriptedServer(wasm, schema);
  offline.down = true;
  let relay: ((frame: StreamRelayFrame) => void) | undefined;
  const stream = (streamSeq: number, value: string, baseSeq = 900, attempt = 1) =>
    relay?.({ ...row, scopeKey: key, field: "text", value, baseSeq, attempt, streamSeq });
  const scoped = Object.assign(socket, { onStreamRelay(listener: typeof relay) { relay = listener; return () => { relay = undefined; }; } });
  socket.fetchBootstrap = async groups => {
    socket.calls.bootstrap++;
    return { rows: scope.rows(groups as string[]), headSeq: scope.seq };
  };
  const dbName = "scopes";
  const host = createInProcessHost({ schema, wasm, transport, dbName, commands: [say], scopeDetachMs: 0, maxCachedScopes: limit, schemaVersion,
    migrations: [{ fromVersion: 1, toVersion: 2, up: row => row, upOp: op => op }],
    createScopeTransport: (_, k) => k === key ? scoped : offline.transport(), opfsOptions: { getOpfsRoot: async () => root, idleFlushMs: 0 } });
  const tab = () => new SyncedStore({ userId: "u", models, schemaVersion, host: { connect: host.connect, dbName, upstream: true }, syncGroups: groups });
  const store = tab();
  const settle = async () => { await host.settled(); await store.settled(); };
  await store.connect();
  await settle();
  const wait = async (state: string) => {
    for (let i = 0; i < 30; i++) {
      await settle();
      if (store.scopeStatus(key).state === state) return;
      await Bun.sleep(0);
    }
    throw new Error(`expected ${state}, got ${JSON.stringify(store.scopeStatus(key))}`);
  };
  return { workspace, scope, socket, store, host, tab, stream, settle, transport, wait };
}
