import { loadSyncbaseWasm } from "@syncbase/wasm";
import { Model, SyncedStore, buildSchemaDescriptor, createInProcessHost, field, model,
  type RustWasmModule, type StreamRelayFrame } from "../src/index.ts";
import { ScriptedServer, memoryOpfs } from "./scripted-server.ts";

@model({ name: "Session" })
export class Session extends Model {
  @field() accessor title = "";
}
@model({ name: "Message", scope: { kind: "session", parent: "Session", foreignKey: "sessionId" } })
export class Message extends Model {
  @field({ indexed: true }) accessor sessionId = "";
  @field() accessor text = "";
}
const models = [Session, Message];
const schema = buildSchemaDescriptor(models);
const wasm = await loadSyncbaseWasm() as unknown as RustWasmModule;
export const key = "session:a";
export const row = { model: "Message", id: "m" };

export async function setup(root = memoryOpfs(), limit = 2, schemaVersion = 1, existingScope?: ScriptedServer) {
  const workspace = new ScriptedServer(wasm, schema);
  workspace.seq = 9;
  workspace.commit([{ op: { op: "put", model: "Session", id: "a", fields: { title: "ten" }, syncGroups: [] } }]);
  const scope = existingScope ?? new ScriptedServer(wasm, schema);
  if (!existingScope) scope.seq = 899;
  if (!existingScope) scope.commit([{ fieldStreamFence: { text: { streamId: 1, state: "open" } }, op: { op: "put", ...row, fields: { sessionId: "a", text: "initial" }, syncGroups: [] } }]);
  const socket = scope.transport();
  const transport = workspace.transport();
  const offline = new ScriptedServer(wasm, schema);
  offline.down = true;
  let relay: ((frame: StreamRelayFrame) => void) | undefined;
  const stream = (streamSeq: number, value: string, streamId = 1) => relay?.({ ...row, scopeKey: key, field: "text", value, streamId,
    streamSeq, userId: "u", clientId: "c", timestampMs: 1 });
  const scoped = Object.assign(socket, { onStreamRelay(listener: typeof relay) { relay = listener; return () => { relay = undefined; }; } });
  socket.fetchBootstrap = async groups => {
    socket.calls.bootstrap++;
    const rows = scope.rows(groups);
    for (const r of rows) r.row.updatedSeq = scope.seq;
    return { rows, headSeq: scope.seq };
  };
  const dbName = "scopes";
  const host = createInProcessHost({ schema, wasm, transport, dbName, scopeDetachMs: 0, maxCachedScopes: limit, schemaVersion,
    migrations: [{ fromVersion: 1, toVersion: 2, up: row => row, upOp: op => op }],
    createScopeTransport: (_, k) => k === key ? scoped : offline.transport(), opfsOptions: { getOpfsRoot: async () => root, idleFlushMs: 0 } });
  const tab = () => new SyncedStore({ models, schemaVersion, host: { connect: host.connect, dbName, upstream: true }, syncGroups: ["g"] });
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
