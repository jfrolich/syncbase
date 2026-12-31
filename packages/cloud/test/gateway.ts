import { Miniflare, convertV4MiniflareOptions, type V4FetchHandler } from "miniflare";
import { ENGINE_WASM, rustEngine, onRust } from "../../../scripts/rust-engine.ts";

export async function gateway(outboundService?: V4FetchHandler, bindings?: Record<string, string>, port = 0) {
  const dir = `${import.meta.dir}/..`;
  const config = await Bun.file(`${dir}/wrangler.jsonc`).json();
  const build = await Bun.build({
    entrypoints: [`${dir}/src/server/worker.ts`], format: "esm", target: "browser", loader: { ".md": "text" },
    external: ["cloudflare:workers", "@syncbase/wasm/syncbase_wasm_bg.wasm"], plugins: onRust ? [rustEngine] : [],
  });
  if (!build.success) throw new AggregateError(build.logs);
  return new Miniflare(convertV4MiniflareOptions({
    port,
    compatibilityDate: config.compatibility_date,
    compatibilityFlags: config.compatibility_flags,
    outboundService,
    bindings: { ALLOW_REGISTRATION: "true", HOSTING_DOMAIN: "apps.localhost", ...bindings },
    workerLoaders: Object.fromEntries(config.worker_loaders.map((l: { binding: string }) => [l.binding, {}])),
    durableObjects: Object.fromEntries(config.durable_objects.bindings.map((b: { name: string; class_name: string }) => [b.name, { className: b.class_name, useSQLite: true }])),
    r2Buckets: ["SEGMENTS"], ratelimits: { AUTH_LIMIT: { namespace_id: "1001", simple: { limit: 30, period: 60 } } },
    modules: [
      { type: "ESModule", path: "cloud.mjs", contents: await build.outputs[0]!.text() },
      { type: "CompiledWasm", path: "@syncbase/wasm/syncbase_wasm_bg.wasm", contents: await Bun.file(ENGINE_WASM).bytes() },
    ],
  }));
}
