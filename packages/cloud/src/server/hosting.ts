import { z } from "zod";
import type { Deployment, Hosting, HostedDomain } from "../shared/types.ts";
import { HOST_DIR } from "./app-host.ts";
import { ApiFailure, check, found, id, ok } from "./http.ts";
import type { Env, Records } from "./platform.ts";

/** How a project's app is made up. Saved once under the deployment's ID and never changed. */
export interface Manifest {
  files: Record<string, { hash: string; type: string; immutable?: boolean }>;
  spa: boolean;
  server?: {
    main: string; modules: Record<string, string>; objects: Record<string, string>;
    compatibilityDate: string; compatibilityFlags: string[];
  };
}
/** What serves an app needs to know of its project. `release` goes up with everything that changes the app. */
export interface Live { projectId: string; release: number; paused: boolean; deployment?: string; secrets: Record<string, string>; secretsVersion: number }
interface State extends Omit<Live, "projectId" | "paused"> { name?: string }

const KEEP = 20, MAX_FILE_BYTES = 25 << 20, MAX_SERVER_BYTES = 10 << 20;
const hash = z.string().regex(/^[a-f0-9]{64}$/, "must be a SHA-256 in hex");
const identifier = z.string().regex(/^[A-Za-z_$][\w$]{0,63}$/);
const variable = z.string().regex(/^(?!__)[A-Za-z_]\w{0,63}$/, "must be a name such as API_KEY");
const path = z.string().max(512).refine(p => p.length > 0 && !/[\x00-\x1f\x7f\\]/.test(p) && p.split("/").every(s => s && s !== "." && s !== ".."), "must be a path such as assets/app.js");
const manifest = z.strictObject({
  files: z.record(path, z.strictObject({ hash, type: z.string().min(1).max(200), immutable: z.boolean().optional() })).default({}),
  spa: z.boolean().default(false),
  server: z.strictObject({
    main: path, modules: z.record(path, hash), objects: z.record(variable, identifier).default({}),
    compatibilityDate: z.iso.date(), compatibilityFlags: z.array(z.string().min(1).max(64)).max(16).default([]),
  }).optional(),
}).superRefine((m, ctx) => {
  const wrong = (message: string) => ctx.addIssue({ code: "custom", message });
  if (!m.server && !Object.keys(m.files).length) wrong("A deployment needs files, a server or both");
  if (Object.keys(m.files).length > 5000) wrong("A deployment holds at most 5,000 files");
  if (!m.server) return;
  const names = Object.keys(m.server.modules);
  if (!Object.hasOwn(m.server.modules, m.server.main) || !/\.m?js$/.test(m.server.main)) wrong("server.main must be one of server.modules, and JavaScript");
  if (names.length > 500) wrong("A server holds at most 500 modules");
  for (const name of names) if (name.startsWith(HOST_DIR) || !moduleKind(name)) wrong(`A server can't hold the module ${name}: it takes .js, .mjs, .json, .txt and .wasm`);
});
export const moduleKind = (name: string) => ({ js: "js", mjs: "js", json: "json", txt: "text", wasm: "wasm" } as const)[name.slice(name.lastIndexOf(".") + 1)];
const RESERVED = new Set(["www", "api", "app", "console", "dashboard", "admin", "cloud", "docs", "status", "mail", "cname"]);
const siteName = z.string().regex(/^[a-z][a-z0-9-]{1,38}[a-z0-9]$/, "A name has 3 to 40 lowercase letters, digits and dashes").refine(n => !RESERVED.has(n), "This name is reserved");
const hostname = z.string().trim().toLowerCase().max(253).regex(/^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]([a-z0-9-]{0,61}[a-z0-9])?$/, "Give a hostname such as www.example.com");
function parse<T>(schema: z.ZodType<T>, value: unknown): T {
  const parsed = schema.safeParse(value), issue = parsed.error?.issues[0];
  if (issue) throw new ApiFailure(400, [issue.path.join("."), issue.message].filter(Boolean).join(": "));
  return parsed.data!;
}

export const blobKey = (projectId: string, sha: string) => `p/${projectId}/app/files/${sha}`;
export const manifestKey = (projectId: string, deployment: string) => `p/${projectId}/app/deployments/${deployment}.json`;
export const hostingOn = (env: Env) => !!(env.LOADER && env.HOSTING_DOMAIN);

/** Saves a file under its hash, after checking that this is its hash. */
export async function putFile(env: Env, projectId: string, sha: string, request: Request) {
  check(hostingOn(env), 501, "Hosting is not set up on this Syncbase Cloud");
  parse(hash, sha);
  check(Number(request.headers.get("content-length")) <= MAX_FILE_BYTES, 413, "A file holds at most 25 MB");
  const body = await request.arrayBuffer();
  check(body.byteLength <= MAX_FILE_BYTES, 413, "A file holds at most 25 MB");
  const actual = [...new Uint8Array(await crypto.subtle.digest("SHA-256", body))].map(b => b.toString(16).padStart(2, "0")).join("");
  check(actual === sha, 400, "The file doesn't have this hash");
  await env.SEGMENTS.put(blobKey(projectId, sha), body);
  await env.PROJECT.getByName(projectId).uploaded(sha, body.byteLength);
  return ok();
}

/** The part of a project that is its hosted app: deployments, secrets, its name and its domains. */
export class HostingStore {
  private sweeping: Promise<unknown> = Promise.resolve();
  constructor(private db: Records, private env: Env, private projectId: () => string,
    /** Loads the code of a deployment that isn't live yet, and throws what it throws. */
    private start: (live: Live) => Promise<unknown>) {}
  private state(): State { return this.db.get<State>("hosting") ?? { release: 0, secrets: {}, secretsVersion: 0 }; }
  private change(patch: Partial<State>) {
    const before = this.state();
    this.db.set("hosting", { ...before, ...patch, release: before.release + 1 });
  }
  live(paused: boolean): Live {
    const { name: _, ...state } = this.state();
    return { ...state, projectId: this.projectId(), paused };
  }
  uploaded(sha: string, bytes: number) { this.db.set(`file:${sha}`, bytes); }
  adopt(binding: string, key: string) { this.db.set(`object:${JSON.stringify([binding, key])}`, [binding, key]); }
  private deployments() { return this.db.list<Deployment>("deployment:").sort((a, b) => b.createdAt - a.createdAt); }
  private domains() { return this.db.list<HostedDomain>("domain:"); }
  private url(host: string) { return `${host.endsWith("localhost") ? "http" : "https"}://${host}`; }
  private view(): Hosting {
    const { name, deployment, secrets } = this.state(), base = this.env.HOSTING_DOMAIN!;
    return {
      name: name ?? null, url: this.url(`${name ?? this.projectId()}.${base}`), deployment: deployment ?? null,
      deployments: this.deployments(), secrets: Object.keys(secrets).sort(),
      domains: this.domains().map(d => ({ ...d, records: this.records(d.host) })),
    };
  }
  /** What the owner of a domain has to put in its DNS: one record that says it is theirs, one that sends visitors here. */
  private records(host: string) {
    return [{ type: "TXT" as const, name: `_syncbase.${host}`, value: `syncbase-project=${this.projectId()}` },
      { type: "CNAME" as const, name: host, value: `cname.${this.env.HOSTING_DOMAIN}` }];
  }

  private async deploy(input: unknown) {
    const m = parse(manifest, input);
    await this.sweeping;
    const { secrets, secretsVersion, release } = this.state(), modules = Object.values(m.server?.modules ?? {});
    const hashes = [...new Set([...Object.values(m.files).map(f => f.hash), ...modules])];
    const sizes = new Map(hashes.map(h => [h, this.db.get<number>(`file:${h}`)]));
    const missing = hashes.filter(h => sizes.get(h) === undefined);
    if (missing.length) return Response.json({ missing });
    const size = (list: string[]) => list.reduce((n, h) => n + sizes.get(h)!, 0);
    check(size(modules) <= MAX_SERVER_BYTES, 413, "A server holds at most 10 MB of code");
    const clash = Object.keys(m.server?.objects ?? {}).find(name => Object.hasOwn(secrets, name));
    check(!clash, 400, `${clash} is both an object and a secret`);
    const deployment: Deployment = {
      id: id(), createdAt: Date.now(), files: Object.keys(m.files).length, server: !!m.server,
      objects: Object.keys(m.server?.objects ?? {}), sizeBytes: size([...Object.values(m.files).map(f => f.hash), ...modules]),
    };
    await this.env.SEGMENTS.put(manifestKey(this.projectId(), deployment.id), JSON.stringify(m));
    if (m.server) {
      try { await this.start({ projectId: this.projectId(), release: release + 1, paused: false, deployment: deployment.id, secrets, secretsVersion }); }
      catch (error) {
        await this.env.SEGMENTS.delete(manifestKey(this.projectId(), deployment.id));
        throw new ApiFailure(400, `The server doesn't start: ${error instanceof Error ? error.message : String(error)}`);
      }
    }
    this.db.set(`deployment:${deployment.id}`, deployment);
    this.change({ deployment: deployment.id });
    this.sweeping = this.sweep().catch(error => console.error({ category: "app", message: "Old deployments were not removed", cause: String(error) }));
    await this.sweeping;
    return Response.json({ deployment, url: this.view().url });
  }
  /** Keeps the newest deployments and the live one, and the files those use. */
  private async sweep() {
    const live = this.state().deployment, all = this.deployments();
    const old = all.slice(KEEP).filter(d => d.id !== live);
    if (!old.length) return;
    const hashes = async (list: Deployment[]) => new Set((await Promise.all(list.map(async d => {
      const m = JSON.parse(new TextDecoder().decode(await found(await this.env.SEGMENTS.get(manifestKey(this.projectId(), d.id))).arrayBuffer())) as Manifest;
      return [...Object.values(m.files).map(f => f.hash), ...Object.values(m.server?.modules ?? {})];
    }))).flat());
    const [gone, kept] = await Promise.all([hashes(old), hashes(all.filter(d => !old.includes(d)))]);
    const files = [...gone].filter(h => !kept.has(h));
    // First what says that they are there, so a deployment that needs one again asks for it.
    for (const h of files) this.db.remove(`file:${h}`);
    for (const d of old) this.db.remove(`deployment:${d.id}`);
    const keys = [...files.map(h => blobKey(this.projectId(), h)), ...old.map(d => manifestKey(this.projectId(), d.id))];
    for (let i = 0; i < keys.length; i += 1000) await this.env.SEGMENTS.delete(keys.slice(i, i + 1000));
  }

  private async verify(domain: HostedDomain) {
    const [txt] = this.records(domain.host);
    const res = await fetch(`https://cloudflare-dns.com/dns-query?${new URLSearchParams({ name: txt!.name, type: "TXT" })}`, { headers: { accept: "application/dns-json" } });
    check(res.ok, 503, "The DNS of this domain couldn't be read. Try again");
    const { Answer = [] } = await res.json() as { Answer?: { data: string }[] };
    // Long values come in several quoted parts.
    check(Answer.some(a => a.data.replace(/^"|"$/g, "").replaceAll('" "', "") === txt!.value), 409,
      `There is no TXT record ${txt!.name} with ${txt!.value} yet. A new one can take a few minutes to show`);
    await this.certificate(domain.host, true);
    // Its DNS says whose it is, also when another project had it before.
    const before = await this.env.HOSTNAME.getByName(domain.host).claim(this.projectId(), true);
    if (before && before !== this.projectId()) await this.env.PROJECT.getByName(before).lostDomain(domain.host);
    this.db.set(`domain:${domain.host}`, { ...domain, verified: true });
  }
  lost(host: string) {
    const domain = this.db.get<HostedDomain>(`domain:${host}`);
    if (domain) this.db.set(`domain:${host}`, { ...domain, verified: false });
  }
  /** Has the zone in front of this Cloud take the domain, with a certificate. Without a zone the operator routes domains. */
  private async certificate(host: string, wanted: boolean) {
    const { HOSTING_ZONE_ID: zone, HOSTING_ZONE_TOKEN: token } = this.env;
    if (!zone || !token) return;
    const call = async (path: string, method = "GET", body?: unknown) => {
      const res = await fetch(`https://api.cloudflare.com/client/v4/zones/${zone}/custom_hostnames${path}`, {
        method, headers: { authorization: `Bearer ${token}`, "content-type": "application/json" }, body: body ? JSON.stringify(body) : undefined });
      const answer = await res.json() as { success: boolean; result: { id: string; hostname: string }[]; errors?: { message: string }[] };
      if (!res.ok) console.error({ category: "app", message: "Custom hostname failed", cause: JSON.stringify(answer.errors) });
      check(res.ok, 503, "The domain couldn't be connected. Try again");
      return answer.result;
    };
    const known = (await call(`?hostname=${encodeURIComponent(host)}`)).find(h => h.hostname === host);
    if (wanted && !known) await call("", "POST", { hostname: host, ssl: { method: "http", type: "dv" } });
    if (!wanted && known) await call(`/${known.id}`, "DELETE");
  }

  async handle(method: string, path: string, body: unknown) {
    check(hostingOn(this.env), 501, "Hosting is not set up on this Syncbase Cloud");
    const [part, raw, action] = path.split("/"), key = raw && decodeURIComponent(raw), at = `${method} ${[part, key && ":key", action].filter(Boolean).join("/")}`;
    const base = this.env.HOSTING_DOMAIN!;
    if (at === "GET ") return Response.json(this.view());
    if (at === "PATCH ") {
      const { name } = parse(z.strictObject({ name: siteName.nullable() }), body), before = this.state().name;
      if (name && name !== before) {
        const owner = await this.env.HOSTNAME.getByName(`${name}.${base}`).claim(this.projectId(), false);
        check(!owner || owner === this.projectId(), 409, "Another project has this name");
      }
      this.change({ name: name ?? undefined });
      if (before && before !== name) await this.env.HOSTNAME.getByName(`${before}.${base}`).release(this.projectId());
      return Response.json(this.view());
    }
    if (at === "POST deployments") return this.deploy(body);
    if (at === "POST deployments/:key/activate") {
      const deployment = found(this.db.get<Deployment>(`deployment:${key}`));
      this.change({ deployment: deployment.id });
      return Response.json({ deployment, url: this.view().url });
    }
    if (at === "PATCH secrets") {
      const patch = parse(z.record(variable, z.string().max(8192).nullable()), body), { secrets, secretsVersion } = this.state();
      const objects = new Set(this.deployments().find(d => d.id === this.state().deployment)?.objects);
      const clash = Object.keys(patch).find(name => objects.has(name));
      check(!clash, 400, `${clash} is already an object of the server`);
      const next = Object.fromEntries(Object.entries({ ...secrets, ...patch }).filter((e): e is [string, string] => e[1] !== null));
      check(Object.keys(next).length <= 100, 400, "A project holds at most 100 secrets");
      this.change({ secrets: next, secretsVersion: secretsVersion + 1 });
      return Response.json({ secrets: Object.keys(next).sort() });
    }
    if (at === "POST domains") {
      const { host } = parse(z.strictObject({ host: hostname }), body);
      check(host !== base && !host.endsWith(`.${base}`), 400, "Give the project a name for an address on this domain");
      check(this.domains().length < 20 || this.db.get(`domain:${host}`), 400, "A project holds at most 20 domains");
      if (!this.db.get(`domain:${host}`)) this.db.set(`domain:${host}`, { host, verified: false, createdAt: Date.now() } satisfies HostedDomain);
      return Response.json({ domain: this.view().domains.find(d => d.host === host) });
    }
    if (key && part === "domains") {
      const domain = found(this.db.get<HostedDomain>(`domain:${key}`));
      if (at === "POST domains/:key/verify") {
        await this.verify(domain);
        return Response.json({ domain: this.view().domains.find(d => d.host === key) });
      }
      if (at === "DELETE domains/:key") {
        // Only what is ours: it may have gone to another project since.
        if (await this.env.HOSTNAME.getByName(domain.host).release(this.projectId())) await this.certificate(domain.host, false);
        this.db.remove(`domain:${key}`);
        return ok();
      }
    }
    throw new ApiFailure(404, "Not found");
  }

  /** The project is going: its addresses are free again, and what its objects and deployments kept is deleted. */
  async erase() {
    const { name } = this.state(), projectId = this.projectId();
    if (name) await this.env.HOSTNAME.getByName(`${name}.${this.env.HOSTING_DOMAIN}`).release(projectId);
    for (const { host } of this.domains()) if (await this.env.HOSTNAME.getByName(host).release(projectId)) await this.certificate(host, false);
    const objects = this.db.list<[string, string]>("object:");
    for (let i = 0; i < objects.length; i += 100) {
      await Promise.all(objects.slice(i, i + 100).map(([binding, key]) => this.env.APP.getByName(JSON.stringify([projectId, binding, key])).erase()));
    }
    for (;;) {
      const page = await this.env.SEGMENTS.list({ prefix: `p/${projectId}/app/`, limit: 1000 });
      if (page.objects.length) await this.env.SEGMENTS.delete(page.objects.map(o => o.key));
      if (!page.truncated) break;
    }
  }
}
