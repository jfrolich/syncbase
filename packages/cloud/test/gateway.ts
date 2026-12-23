import { Miniflare, convertV4MiniflareOptions, type V4FetchHandler } from "miniflare";
import { ENGINE_WASM, bloodEngine, onBlood } from "../../../scripts/blood-engine.ts";

export async function gateway(outboundService?: V4FetchHandler, bindings?: Record<string, string>) {
  const dir = `${import.meta.dir}/..`;
  const config = await Bun.file(`${dir}/wrangler.jsonc`).json();
  const build = await Bun.build({
    entrypoints: [`${dir}/src/server/worker.ts`], format: "esm", target: "browser", loader: { ".md": "text" },
    external: ["cloudflare:workers"], plugins: [...(onBlood ? [bloodEngine] : []), { name: "wasm", setup(b) {
      b.onResolve({ filter: /\.wasm$/ }, () => ({ path: "./syncbase.wasm", external: true }));
    } }],
  });
  if (!build.success) throw new AggregateError(build.logs);
  return new Miniflare(convertV4MiniflareOptions({
    compatibilityDate: config.compatibility_date,
    outboundService,
    bindings: { ALLOW_REGISTRATION: "true", ...bindings },
    durableObjects: Object.fromEntries(config.durable_objects.bindings.map((b: { name: string; class_name: string }) => [b.name, { className: b.class_name, useSQLite: true }])),
    r2Buckets: ["SEGMENTS"], ratelimits: { AUTH_LIMIT: { namespace_id: "1001", simple: { limit: 30, period: 60 } } },
    modules: [
      { type: "ESModule", path: "cloud.mjs", contents: await build.outputs[0]!.text() },
      { type: "CompiledWasm", path: "syncbase.wasm", contents: await Bun.file(ENGINE_WASM).bytes() },
    ],
  }));
}
