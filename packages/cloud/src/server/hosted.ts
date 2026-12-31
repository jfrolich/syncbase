import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { HOST_DIR, hostModules } from "./app-host.ts";
import { blobKey, hostingOn, manifestKey, moduleKind, type Live, type Manifest } from "./hosting.ts";
import { check, found } from "./http.ts";
import { Records, type AppStub, type Context, type Env, type Exports } from "./platform.ts";

/** Keeps an answer for a while. An older one is better than none when asking again fails. */
class Kept<T> {
  private entries = new Map<string, { value?: T; until: number; asking?: Promise<T> }>();
  constructor(private ms: number, private max: number) {}
  async get(key: string, ask: () => Promise<T>, good: (value: T) => boolean = () => true): Promise<T> {
    const e = this.entries.get(key) ?? { until: 0 };
    if (e.value !== undefined && e.until > Date.now() && good(e.value)) return e.value;
    if (!this.entries.has(key)) {
      if (this.entries.size >= this.max) this.entries.delete(this.entries.keys().next().value!);
      this.entries.set(key, e);
    }
    try {
      e.value = await ask();
      e.until = Date.now() + this.ms;
    } catch (error) {
      if (e.value === undefined) throw error;
    }
    return e.value;
  }
  drop(key: string) { this.entries.delete(key); }
}
const hosts = new Kept<string | null>(30_000, 5000), lives = new Kept<Live | null>(2000, 1000), manifests = new Kept<Manifest>(Infinity, 50);
export const forget = (projectId: string) => lives.drop(projectId);

const liveOf = (env: Env, projectId: string, atLeast = 0) =>
  lives.get(projectId, () => env.PROJECT.getByName(projectId).hosted(), l => !l || l.release >= atLeast);
const read = async (env: Env, key: string) => found(await env.SEGMENTS.get(key));
const manifestOf = (env: Env, live: Live) => manifests.get(`${live.projectId}/${live.deployment}`, async () =>
  JSON.parse(new TextDecoder().decode(await (await read(env, manifestKey(live.projectId, live.deployment!))).arrayBuffer())) as Manifest);

/** The customer's code in an isolate of its own. It sees its secrets and its objects, and nothing of ours or of another project. */
export function load(env: Env, exports: Exports, live: Live) {
  const { projectId, deployment, secrets, secretsVersion, release } = live;
  // The same ID always has the same content: a deployment never changes, and new secrets count as a new version.
  return env.LOADER!.get(`${projectId}:${deployment}:${secretsVersion}`, async () => {
    const { server } = await manifestOf(env, live);
    const { main, modules, objects, compatibilityDate, compatibilityFlags } = found(server);
    const own = await Promise.all(Object.entries(modules).map(async ([name, hash]) => {
      const bytes = await (await read(env, blobKey(projectId, hash))).arrayBuffer(), kind = moduleKind(name)!;
      return [name, { [kind]: kind === "wasm" ? bytes : kind === "json" ? JSON.parse(new TextDecoder().decode(bytes)) : new TextDecoder().decode(bytes) }];
    }));
    return {
      compatibilityDate,
      // Its requests go out like anyone's, so one to a hosted address arrives there, also when it is its own.
      compatibilityFlags: [...new Set([...compatibilityFlags, "global_fetch_strictly_public"])],
      mainModule: `${HOST_DIR}main.js`,
      modules: { ...Object.fromEntries(own), ...hostModules(main, objects) },
      env: { ...secrets, __syncbase: { remote: exports.AppObjects({ props: { projectId, release } }), objects: Object.keys(objects) } },
      tails: [exports.AppLogs({ props: { projectId } })],
      limits: { cpuMs: 30_000 },
    };
  });
}
export const start = (env: Env, exports: Exports, live: Live) => load(env, exports, live).getEntrypoint("SyncbaseCheck").ok();

/** What a customer's code reaches its objects through. The props say whose it is, and it can't see or change those. */
export class AppObjects extends WorkerEntrypoint<{ projectId: string; release: number }> {
  private object(binding: string, key: string) { return this.env.APP.getByName(JSON.stringify([this.ctx.props.projectId, binding, key])); }
  call(binding: string, key: string, method: string, args: unknown[]) { return this.object(binding, key).call(this.ctx.props.release, method, args); }
  wake(binding: string, key: string, at: number) { return this.object(binding, key).wake(at); }
  fetch(request: Request) {
    const [binding, key] = JSON.parse(decodeURIComponent(request.headers.get("x-syncbase-object")!)) as [string, string];
    const headers = new Headers(request.headers);
    headers.set("x-syncbase-object", String(this.ctx.props.release));
    return this.object(binding, key).fetch(new Request(request, { headers }));
  }
}

/** What a customer's code logged, and what it threw. */
export class AppLogs extends WorkerEntrypoint<{ projectId: string }> {
  async tail(events: { logs: { level: string; message: unknown }[]; exceptions: { name: string; message: string }[]; event?: unknown }[]) {
    const text = (v: unknown) => (Array.isArray(v) ? v : [v]).map(p => typeof p === "string" ? p : JSON.stringify(p)).join(" ").slice(0, 2000);
    const lines = events.flatMap(e => [
      ...e.logs.map(l => ({ level: l.level === "error" ? "error" as const : l.level === "warn" ? "warn" as const : "info" as const, message: text(l.message) })),
      ...e.exceptions.map(x => ({ level: "error" as const, message: `${x.name}: ${x.message}`.slice(0, 2000) })),
    ]);
    if (lines.length) await this.env.PROJECT.getByName(this.ctx.props.projectId).appLogs(lines.slice(0, 50));
  }
}

/** Whose a hostname is. */
export class HostnameDO extends DurableObject {
  private db = new Records(this.ctx);
  owner() { return this.db.get<string>("project") ?? null; }
  /** Answers who had it. `force`: take it over from them. */
  claim(projectId: string, force: boolean) {
    const before = this.owner();
    if (!before || force) this.db.set("project", projectId);
    return before;
  }
  release(projectId: string) {
    if (this.owner() !== projectId) return false;
    this.db.remove("project");
    return true;
  }
}

const MINUTE = 60_000;
/** Holds one object of a customer's code, and does for it what the runtime doesn't there: waking it for its alarm,
 * trying that again, and starting it anew on a new version. The object has a database of its own inside this one's. */
export class AppDO extends DurableObject {
  private db = new Records(this.ctx);
  private release = 0;
  private busy = 0;
  private idle?: () => void;
  private turning?: Promise<void>;
  private watched = 0;
  private tries = 0;
  private me?: Promise<[projectId: string, binding: string, key: string]>;

  private whoami() {
    return this.me ??= (async () => {
      const saved = this.db.get<[string, string, string]>("me");
      if (saved) return saved;
      const me = JSON.parse(this.ctx.id.name!) as [string, string, string];
      // The project knows its objects, so that it can delete them.
      await this.env.PROJECT.getByName(me[0]).adopt(me[1], me[2]);
      this.db.set("me", me);
      return me;
    })().catch(error => { this.me = undefined; throw error; });
  }
  private async run<T>(atLeast: number, use: (app: AppStub) => Promise<T> | T): Promise<T> {
    const [projectId, binding, key] = await this.whoami(), live = await liveOf(this.env, projectId, atLeast);
    check(live?.deployment && !live.paused, 503, "This app is not available");
    while (this.turning) await this.turning;
    if (this.release && live.release > this.release) await (this.turning = this.restart().finally(() => { this.turning = undefined; }));
    this.release = Math.max(this.release, live.release);
    await this.watch();
    this.busy++;
    try {
      return await use(this.ctx.facets.get("app", async () => {
        check((await manifestOf(this.env, live)).server?.objects[binding], 503, `The app has no object ${binding} any more`);
        return { class: load(this.env, this.ctx.exports, live).getDurableObjectClass(`object_${binding}`), id: key };
      }));
    } finally { if (!--this.busy) this.idle?.(); }
  }
  /** A new version starts once what the old one was asked is done, or after five seconds. */
  private async restart() {
    if (this.busy) await Promise.race([new Promise<void>(done => { this.idle = done; }), new Promise(done => setTimeout(done, 5000))]);
    this.idle = undefined;
    this.ctx.facets.abort("app", new Error("The app was updated"));
  }
  /** While the object is in use we look at its alarm within a minute, so that one is never lost, whatever stops halfway. */
  private async watch() {
    const now = Date.now();
    if (now < this.watched) return;
    this.watched = now + 45_000;
    await this.wake(now + MINUTE);
  }
  async wake(at: number) {
    const known = await this.ctx.storage.getAlarm();
    if (known === null || known > at) await this.ctx.storage.setAlarm(Math.max(at, Date.now()));
  }
  async alarm() {
    const [projectId] = await this.whoami(), live = await liveOf(this.env, projectId);
    if (!live) return;
    if (live.paused) return this.wake(Date.now() + 5 * MINUTE);
    let next: number | null;
    try {
      next = await this.run(0, app => app.__syncbase_wake!(this.tries)) as number | null;
      this.tries = 0;
    } catch { next = Date.now() + Math.min(2000 * 2 ** this.tries++, 60 * MINUTE); } // What it threw is in the app's logs.
    if (next !== null) await this.wake(next);
  }

  call(release: number, method: string, args: unknown[]) { return this.run(release, app => app[method]!(...args)); }
  fetch(request: Request) {
    const headers = new Headers(request.headers), release = Number(headers.get("x-syncbase-object"));
    headers.delete("x-syncbase-object");
    return this.run(release, app => app.fetch(new Request(request, { headers })));
  }
  async erase() {
    this.ctx.facets.delete("app");
    await this.ctx.storage.deleteAlarm();
    await this.ctx.storage.deleteAll();
    this.db = new Records(this.ctx);
    this.me = undefined;
  }
}

/** The file for a path as a visitor writes it: `/about` is about.html or about/index.html. */
export function fileFor(files: Manifest["files"], pathname: string): { file?: string; redirect?: string } {
  let path: string;
  try { path = decodeURIComponent(pathname).slice(1); } catch { return {}; }
  const has = (p: string) => Object.hasOwn(files, p);
  if (path === "" || path.endsWith("/")) return has(`${path}index.html`) ? { file: `${path}index.html` } : {};
  if (has(path)) return { file: path };
  if (has(`${path}.html`)) return { file: `${path}.html` };
  // With the slash, or the links on that page would lead one folder up.
  return has(`${path}/index.html`) ? { redirect: `${pathname}/` } : {};
}

async function file(request: Request, env: Env, ctx: Context, live: Live, m: Manifest, name: string, status = 200): Promise<Response> {
  const { hash, type, immutable } = m.files[name]!, etag = `"${hash.slice(0, 32)}"`;
  const headers = new Headers({
    etag, "content-type": type, "x-content-type-options": "nosniff", "accept-ranges": "bytes",
    "cache-control": immutable ? "public, max-age=31536000, immutable" : "public, max-age=0, must-revalidate",
  });
  if (status === 200 && request.headers.get("if-none-match")?.split(/,\s*/).some(t => t.replace(/^W\//, "") === etag)) return new Response(null, { status: 304, headers });
  const key = blobKey(live.projectId, hash);
  const [, from, to] = /^bytes=(\d*)-(\d*)$/.exec(status === 200 && request.headers.get("range") || "") ?? [];
  if ((from || to) && (request.headers.get("if-range") ?? etag) === etag) {
    const { size } = found(await env.SEGMENTS.head(key)) as { size: number };
    const start = from ? Number(from) : Math.max(0, size - Number(to)), end = from && to ? Math.min(Number(to), size - 1) : size - 1;
    if (start > end) return new Response(null, { status: 416, headers: { "content-range": `bytes */${size}` } });
    headers.set("content-range", `bytes ${start}-${end}/${size}`);
    headers.set("content-length", String(end - start + 1));
    const part = request.method === "HEAD" ? null : found(await env.SEGMENTS.get(key, { range: { offset: start, length: end - start + 1 } }));
    return new Response(part && await part.arrayBuffer(), { status: 206, headers });
  }
  const cache = (globalThis as { caches?: { default?: Cache } }).caches?.default, at = `https://files.syncbase.invalid/${key}`;
  let body = await cache?.match(at);
  if (!body) {
    const bytes = await (await read(env, key)).arrayBuffer();
    body = new Response(bytes, { headers: { "content-length": String(bytes.byteLength), "cache-control": "public, max-age=31536000, immutable" } });
    if (cache) ctx.waitUntil(cache.put(at, body.clone()));
  }
  headers.set("content-length", body.headers.get("content-length")!);
  return new Response(request.method === "HEAD" ? null : body.body, { status, headers });
}

const plain = (status: number, text: string) => new Response(text, { status, headers: { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" } });
/** Answers for a hosted app, when the request is for the address of one. */
export async function hosted(request: Request, env: Env, ctx: Context, url: URL): Promise<Response | null> {
  if (!hostingOn(env)) return null;
  const base = env.HOSTING_DOMAIN!, host = url.hostname, name = host.endsWith(`.${base}`) ? host.slice(0, -base.length - 1) : null;
  const projectId = name && /^[a-f0-9]{32}$/.test(name) ? name : await hosts.get(host, () => env.HOSTNAME.getByName(host).owner());
  if (!projectId) return name ? plain(404, "There is no app at this address.") : null;
  if (url.protocol === "http:" && !base.endsWith("localhost")) return Response.redirect(`https:${url.href.slice(5)}`, 301);
  const live = await liveOf(env, projectId);
  if (!live?.deployment) return plain(404, "There is no app at this address.");
  if (live.paused) return plain(503, "This app is paused.");
  const m = await manifestOf(env, live), reads = request.method === "GET" || request.method === "HEAD";
  if (reads) {
    const { file: found, redirect } = fileFor(m.files, url.pathname);
    if (found) return file(request, env, ctx, live, m, found);
    if (redirect) return new Response(null, { status: 307, headers: { location: redirect + url.search } });
  }
  if (m.server) {
    try { return await load(env, ctx.exports, live).getEntrypoint().fetch(request); }
    catch (error) {
      // The app's own logs have it too, from where it was thrown.
      console.warn({ category: "app", projectId, message: "Hosted app threw", cause: String(error) });
      return plain(500, "This app ran into a problem.");
    }
  }
  if (!reads) return plain(405, "This address only has files.");
  if (m.spa && m.files["index.html"]) return file(request, env, ctx, live, m, "index.html");
  return m.files["404.html"] ? file(request, env, ctx, live, m, "404.html", 404) : plain(404, "Not found");
}
