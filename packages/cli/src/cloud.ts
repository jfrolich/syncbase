/** `syncbase deploy`, `secrets` and `domains`: an app hosted on Syncbase Cloud. */

import { existsSync, readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { parseFlags } from "./shared.ts";

export const CLOUD_USAGE = [
  "Usage: syncbase deploy [--config syncbase.json]",
  "       syncbase secrets [set <NAME> | import <file.env> | remove <NAME>]",
  "       syncbase domains [add <host> | verify <host> | remove <host>]",
  "",
  "Hosts an app on Syncbase Cloud: a folder of files, server code or both.",
  "`secrets set` reads the value from standard input. Without a verb, `secrets` and `domains` list.",
  "",
  "syncbase.json:",
  '  "url"      address of the Syncbase Cloud (or SYNCBASE_URL)',
  '  "name"     the app is at https://<name>.<hosting domain>; the project ID when left out',
  '  "site"     folder with the files to serve',
  '  "spa"      true: paths without a file get index.html',
  '  "immutable" paths in the site whose names change with their content, such as ["assets/"]',
  '  "server"   {"main": "src/server.ts", "objects": {"ROOM": "Room"}, "compatibilityDate": "2026-12-07"}',
  "",
  "SYNCBASE_SECRET_KEY holds the project's secret key, or a key with `projects:write` and `projects:read`.",
].join("\n");

interface CloudConfig {
  url?: string; name?: string; site?: string; spa?: boolean; immutable?: string[];
  server?: { main: string; objects?: Record<string, string>; compatibilityDate: string; compatibilityFlags?: string[] };
}
interface HostingView {
  name: string | null; url: string; secrets: string[];
  domains: { host: string; verified: boolean; records: { type: string; name: string; value: string }[] }[];
}
type Domain = HostingView["domains"][number];
class CloudError extends Error {}

function connect(config: CloudConfig) {
  const url = process.env.SYNCBASE_URL ?? config.url, key = process.env.SYNCBASE_SECRET_KEY;
  const project = /^sb_sec_([a-f0-9]{32})_/.exec(key ?? "")?.[1];
  if (!url) throw new CloudError('Say where the Syncbase Cloud is: "url" in syncbase.json, or SYNCBASE_URL.');
  if (!project) throw new CloudError("Set SYNCBASE_SECRET_KEY to a secret key of the project (sb_sec_…).");
  return async <T>(method: string, at: string, body?: unknown): Promise<T> => {
    const raw = body instanceof Uint8Array;
    const res = await fetch(new URL(`/api/projects/${project}/hosting${at}`, url), {
      method, headers: { authorization: `Bearer ${key}`, ...(!raw && { "content-type": "application/json" }) },
      body: raw ? body as Uint8Array<ArrayBuffer> : body === undefined ? undefined : JSON.stringify(body),
    });
    const answer = await res.json().catch(() => ({})) as T & { error?: string };
    if (!res.ok) throw new CloudError(answer.error ?? `Syncbase Cloud answered ${res.status}`);
    return answer;
  };
}
type Call = ReturnType<typeof connect>;

/** Hidden files stay out, except the folder that is meant to be public. */
const published = (file: string) => file.split(path.sep).every(part => !part.startsWith(".") || part === ".well-known");

async function bundle(main: string): Promise<Uint8Array> {
  const built = await Bun.build({
    entrypoints: [main], format: "esm", target: "browser", external: ["cloudflare:*", "node:*"],
    loader: { ".md": "text", ".txt": "text", ".sql": "text", ".html": "text" }, throw: false,
  });
  if (!built.success) throw new CloudError(`The server doesn't build:\n${built.logs.map(String).join("\n")}`);
  if (built.outputs.length > 1) throw new CloudError("The server has to build to one file. Import only code and text (.md, .txt, .sql, .html).");
  return new Uint8Array(await built.outputs[0]!.arrayBuffer());
}

async function deploy(call: Call, config: CloudConfig, root: string): Promise<number> {
  const blobs = new Map<string, () => Promise<Uint8Array>>();
  const add = (bytes: Uint8Array, again: () => Promise<Uint8Array>) => {
    const hash = new Bun.CryptoHasher("sha256").update(bytes).digest("hex");
    blobs.set(hash, again);
    return hash;
  };
  const files: Record<string, { hash: string; type: string; immutable?: boolean }> = {};
  if (config.site) {
    const dir = path.resolve(root, config.site);
    if (!existsSync(dir)) throw new CloudError(`There is no folder ${config.site}.`);
    for (const entry of readdirSync(dir, { recursive: true, withFileTypes: true })) {
      const file = path.join(entry.parentPath, entry.name), at = path.relative(dir, file);
      if (!entry.isFile() || !published(at)) continue;
      const read = () => Bun.file(file).bytes(), name = at.split(path.sep).join("/");
      files[name] = { hash: add(await read(), read), type: Bun.file(file).type,
        ...(config.immutable?.some(prefix => name.startsWith(prefix)) && { immutable: true }) };
    }
  }
  let server: object | undefined;
  if (config.server) {
    const { main, ...rest } = config.server, code = await bundle(path.resolve(root, main));
    server = { ...rest, main: "server.js", modules: { "server.js": add(code, async () => code) } };
  }
  const input = { files, spa: config.spa, server };
  const send = () => call<{ missing?: string[]; url: string }>("POST", "/deployments", input);
  let answer = await send(), uploaded = 0;
  if (answer.missing) {
    const missing = [...answer.missing];
    uploaded = missing.length;
    // A few at a time: a site can have thousands.
    await Promise.all(Array.from({ length: 8 }, async () => {
      for (let hash = missing.pop(); hash; hash = missing.pop()) await call("PUT", `/files/${hash}`, await blobs.get(hash)!());
    }));
    answer = await send();
    if (answer.missing) throw new CloudError("Another deployment is going on. Try again.");
  }
  let { url } = answer;
  if (config.name && (await call<HostingView>("GET", "")).name !== config.name) ({ url } = await call<HostingView>("PATCH", "", { name: config.name }));
  console.log(`Deployed ${Object.keys(files).length} files${server ? " and the server" : ""} (${uploaded} uploaded) to ${url}`);
  return 0;
}

async function secrets(call: Call, [verb, what]: string[]): Promise<number> {
  if (!verb) {
    for (const name of (await call<HostingView>("GET", "")).secrets) console.log(name);
    return 0;
  }
  let patch: Record<string, string | null>;
  if (verb === "set" && what) patch = { [what]: (await Bun.stdin.text()).replace(/\r?\n$/, "") };
  else if (verb === "remove" && what) patch = { [what]: null };
  else if (verb === "import" && what) {
    patch = Object.fromEntries(readFileSync(what, "utf8").split(/\r?\n/).filter(line => /^\s*[^#\s]/.test(line)).map(line => {
      const [, name, value] = /^\s*(?:export\s+)?([\w]+)\s*=\s*(.*?)\s*$/.exec(line) ?? [];
      if (!name) throw new CloudError(`${what} has a line that isn't NAME=value.`);
      return [name, value!.replace(/^(["'])(.*)\1$/, "$2")];
    }));
  } else throw new CloudError(CLOUD_USAGE);
  const now = await call<{ secrets: string[] }>("PATCH", "/secrets", patch);
  console.log(`The app has ${now.secrets.join(", ") || "no secrets"}.`);
  return 0;
}

const show = (d: Domain) => [`${d.host}  ${d.verified ? "connected" : "waiting for its DNS records:"}`,
  ...(d.verified ? [] : d.records.map(r => `  ${r.type.padEnd(5)} ${r.name}  ${r.value}`))].join("\n");
async function domains(call: Call, [verb, host]: string[]): Promise<number> {
  if (!verb) for (const d of (await call<HostingView>("GET", "")).domains) console.log(show(d));
  else if (verb === "add" && host) console.log(show((await call<{ domain: Domain }>("POST", "/domains", { host })).domain));
  else if (verb === "verify" && host) console.log(show((await call<{ domain: Domain }>("POST", `/domains/${encodeURIComponent(host)}/verify`, {})).domain));
  else if (verb === "remove" && host) await call("DELETE", `/domains/${encodeURIComponent(host)}`);
  else throw new CloudError(CLOUD_USAGE);
  return 0;
}

export async function runCloudCommand(cmd: "deploy" | "secrets" | "domains", args: string[]): Promise<number> {
  if (args.includes("--help") || args.includes("-h")) {
    console.log(CLOUD_USAGE);
    return 0;
  }
  try {
    const flags = parseFlags(args), file = path.resolve(flags.config ?? "syncbase.json");
    if (cmd === "deploy" && !existsSync(file)) throw new CloudError(`There is no ${path.basename(file)} here.\n\n${CLOUD_USAGE}`);
    const config = existsSync(file) ? await Bun.file(file).json() as CloudConfig : {}, call = connect(config);
    if (cmd === "deploy") return await deploy(call, config, path.dirname(file));
    const words = args.filter((arg, i) => !arg.startsWith("--") && args[i - 1] !== "--config");
    return await (cmd === "secrets" ? secrets : domains)(call, words);
  } catch (error) {
    if (!(error instanceof CloudError)) throw error;
    console.error(error.message);
    return 1;
  }
}
