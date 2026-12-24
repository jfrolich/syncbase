import { DurableObject } from "cloudflare:workers";
import { createCloudflareSyncbase, createJwtAuthenticator, defineSyncbaseApp, type CloudflareBindings } from "@syncbase/cf";
import { Model, field, model } from "@syncbase/client";
import { initSyncbaseWasmSync } from "@syncbase/wasm";
import wasmModule from "@syncbase/wasm/syncbase_wasm_bg.wasm";

@model({ name: "Item", loadStrategy: "partial", syncGroupTemplates: ["team:{teamId}"] })
export class Item extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field({ fullText: true }) accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
}

interface Env extends CloudflareBindings { JWT_SECRET: string }
const app = defineSyncbaseApp({ models: [Item] });
const host = createCloudflareSyncbase<Env>(app, {
  DurableObject,
  wasm: initSyncbaseWasmSync(wasmModule),
  authenticate: createJwtAuthenticator({ getSecret: env => env.JWT_SECRET }),
  getFileSigningSecret: env => env.JWT_SECRET,
});
export const { SequencerDO, FanoutDO, ScopedRoomDO } = host;
export default { fetch: host.fetch, scheduled: host.scheduled };
