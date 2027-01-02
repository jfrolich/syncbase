import { afterAll, beforeAll, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { Response as GatewayResponse } from "miniflare";
import type { Deployment, Hosting, LogEntry } from "../src/shared/types.ts";
import { runCli } from "../../cli/src/index.ts";
import { gateway } from "./gateway.ts";

let server: Awaited<ReturnType<typeof gateway>>, origin: string, port: string;
let cookie: string;
const txt = new Map<string, string>(), zone: string[] = [];
interface Project { id: string; key: Record<string, string> }
let one: Project, two: Project;

const code = (version: string) => `
import { DurableObject } from "cloudflare:workers";
import add from "./add.wasm";
import words from "./words.txt";
export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS said (text TEXT)");
  }
  say(text) { this.ctx.storage.sql.exec("INSERT INTO said VALUES (?)", text); return this.all(); }
  all() { return this.ctx.storage.sql.exec("SELECT text FROM said").toArray().map(r => r.text); }
  who() { return { name: this.ctx.id.name, id: String(this.ctx.id), secret: this.env.SECRET, version: ${JSON.stringify(version)} }; }
  async later(ms, fail = 0) { this.fail = fail; await this.ctx.storage.setAlarm(Date.now() + ms); return this.ctx.storage.getAlarm(); }
  async undo() { await this.ctx.storage.deleteAlarm(); return this.ctx.storage.getAlarm(); }
  async alarm(info) {
    if (this.fail-- > 0) throw new Error("not yet");
    this.say("alarm " + info.retryCount + " " + await this.ctx.storage.getAlarm());
  }
  each(callback) { return callback(this.all().length); }
  async slow() { await new Promise(done => setTimeout(done, 700)); return "done by ${version}"; }
  text() { return new Response("streamed").body; }
  fetch(request) {
    if (request.headers.get("upgrade") !== "websocket") return new Response(new URL(request.url).pathname + " " + request.headers.has("x-syncbase-object"));
    const pair = new WebSocketPair();
    this.ctx.acceptWebSocket(pair[1]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }
  webSocketMessage(ws, message) { ws.send("heard " + message); }
}
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url), room = env.ROOM.getByName(url.searchParams.get("room") ?? "a"), args = JSON.parse(url.searchParams.get("args") ?? "[]");
    if (url.pathname === "/env") return Response.json({ env: Object.keys(env), wasm: add instanceof WebAssembly.Module, words });
    if (url.pathname === "/throw") { console.log("about to", { throw: true }); throw new Error("secret detail"); }
    if (url.pathname === "/out") return fetch(url.searchParams.get("to"));
    if (url.pathname === "/callback") return Response.json(await room.each(async n => n + 100));
    if (url.pathname === "/stream") return new Response(await room.text());
    if (url.pathname === "/ids") { const id = env.ROOM.newUniqueId(), same = env.ROOM.idFromString(id.toString()); return Response.json([await env.ROOM.get(id).say("x"), await env.ROOM.get(same).all()]); }
    if (url.pathname === "/ws" || url.pathname === "/object") return room.fetch(request);
    return Response.json(await room[url.pathname.slice(1)](...args) ?? null);
  },
};`;
const WASM = new Uint8Array([0, 0x61, 0x73, 0x6d, 1, 0, 0, 0]);
const sha = (data: string | Uint8Array) => createHash("sha256").update(data).digest("hex");

async function call(p: Project, path: string, body?: unknown, method = body === undefined ? "GET" : "POST") {
  const res = await fetch(`${origin}/api/projects/${p.id}/hosting${path}`, { method, headers: { ...p.key, "content-type": "application/json" }, body: JSON.stringify(body) });
  return { status: res.status, ...await res.json() as any };
}
async function deploy(p: Project, files: Record<string, [string, string]>, js?: string, extra = {}): Promise<{ status: number; error?: string; deployment: Deployment }> {
  const blobs = new Map<string, string | Uint8Array<ArrayBuffer>>();
  const keep = (data: string | Uint8Array<ArrayBuffer>) => { blobs.set(sha(data), data); return sha(data); };
  const input = {
    files: Object.fromEntries(Object.entries(files).map(([name, [type, text]]) => [name, { hash: keep(text), type }])),
    ...js && { server: { main: "worker.js", modules: { "worker.js": keep(js), "add.wasm": keep(WASM), "words.txt": keep("some words") }, objects: { ROOM: "Room" }, compatibilityDate: "2026-12-07" } }, ...extra,
  };
  const first = await call(p, "/deployments", input);
  if (!first.missing) return first;
  for (const hash of first.missing) {
    const res = await fetch(`${origin}/api/projects/${p.id}/hosting/files/${hash}`, { method: "PUT", headers: p.key, body: blobs.get(hash) });
    expect(res.status).toBe(200);
  }
  return call(p, "/deployments", input);
}
/** As a browser at that address asks it. */
const visit = (host: string, path = "/", init: RequestInit = {}) =>
  fetch(origin + path, { redirect: "manual", ...init, headers: { ...init.headers as Record<string, string>, host: host.includes(".") ? host : `${host}.apps.localhost` } });
const ask = async (p: Project, path: string) => (await visit(p.id, path)).json() as Promise<any>;
async function until(done: () => Promise<boolean>, ms = 10_000) {
  for (const end = Date.now() + ms; !await done();) {
    if (Date.now() > end) throw new Error("Timed out");
    await Bun.sleep(50);
  }
}

beforeAll(async () => {
  server = await gateway(async req => {
    const url = new URL(req.url);
    if (url.hostname === "cloudflare-dns.com") return GatewayResponse.json({ Answer: txt.has(url.searchParams.get("name")!) ? [{ data: `"${txt.get(url.searchParams.get("name")!)}"` }] : [] });
    if (url.hostname === "api.cloudflare.com") { zone.push(`${req.method} ${url.pathname.split("/").slice(5).join("/")}`); return GatewayResponse.json({ success: true, result: [] }); }
    return new GatewayResponse(`outside ${url.href}`);
  }, { HOSTING_ZONE_ID: "zone", HOSTING_ZONE_TOKEN: "token" });
  ({ origin, port } = await server.ready);
  const res = await fetch(origin + "/api/auth/register", { method: "POST", body: JSON.stringify({ email: "owner@example.org", password: crypto.randomUUID() }) });
  cookie = res.headers.get("set-cookie")!.split(";")[0]!;
  const create = async (name: string) => {
    const made = await (await fetch(origin + "/projects", { method: "POST", headers: { cookie }, body: JSON.stringify({ name }) })).json() as any;
    return { id: made.project.id, key: { authorization: `Bearer ${made.secretKey}` } };
  };
  [one, two] = [await create("One"), await create("Two")];
}, 20_000);
afterAll(async () => { await server.dispose(); });

test("a site is served from its files, with pages, a 404 page and parts of a file", async () => {
  expect((await visit(two.id)).status).toBe(404);
  const { deployment } = await deploy(two, {
    "index.html": ["text/html;charset=utf-8", "<h1>Home</h1>"], "about.html": ["text/html;charset=utf-8", "About"], "docs/index.html": ["text/html;charset=utf-8", "Docs"],
    "404.html": ["text/html;charset=utf-8", "Lost"], "clip.mp4": ["video/mp4", "0123456789"],
  });
  expect(deployment).toMatchObject({ files: 5, server: false });
  const home = await visit(two.id);
  expect([home.status, home.headers.get("content-type"), await home.text()]).toEqual([200, "text/html;charset=utf-8", "<h1>Home</h1>"]);
  expect((await visit(two.id, "/", { headers: { "if-none-match": home.headers.get("etag")! } })).status).toBe(304);
  expect(await (await visit(two.id, "/about")).text()).toBe("About");
  const docs = await visit(two.id, "/docs?a=1");
  expect([docs.status, docs.headers.get("location")]).toEqual([307, "/docs/?a=1"]);
  const lost = await visit(two.id, "/nothing");
  expect([lost.status, await lost.text()]).toEqual([404, "Lost"]);
  // Safari plays no video without these. The second time it comes from the cache.
  for (const range of ["bytes=2-4", "bytes=2-4"]) {
    const part = await visit(two.id, "/clip.mp4", { headers: { range } });
    expect([part.status, part.headers.get("content-range"), await part.text()]).toEqual([206, "bytes 2-4/10", "234"]);
  }
  expect(await (await visit(two.id, "/clip.mp4", { headers: { range: "bytes=-3" } })).text()).toBe("789");
  expect(await (await visit(two.id, "/clip.mp4")).text()).toBe("0123456789");
  expect((await visit(two.id, "/clip.mp4", { method: "HEAD" })).headers.get("content-length")).toBe("10");
  // The console and its API are not at the address of an app.
  expect((await visit(two.id, "/api/auth/config")).status).toBe(404);
});

test("server code runs with its secrets and objects, and sees nothing of the platform", async () => {
  await call(one, "/secrets", { SECRET: "s3cret", OTHER: "x" }, "PATCH");
  expect((await call(one, "/secrets", { OTHER: null }, "PATCH")).secrets).toEqual(["SECRET"]);
  expect((await deploy(one, { "index.html": ["text/html", "Landing"] }, code("v1"))).deployment).toMatchObject({ server: true, objects: ["ROOM"] });
  expect(await (await visit(one.id)).text()).toBe("Landing");
  expect(await ask(one, "/env")).toEqual({ env: ["SECRET", "ROOM"], wasm: true, words: "some words" });
  expect(await ask(one, '/say?args=["hi"]')).toEqual(["hi"]);
  expect(await ask(one, "/all?room=b")).toEqual([]);
  expect(await ask(one, "/who")).toEqual({ name: "a", id: "n:a", secret: "s3cret", version: "v1" });
  expect(await ask(one, "/callback")).toBe(101);
  expect(await ask(one, "/ids")).toEqual([["x"], ["x"]]);
  expect(await (await visit(one.id, "/stream")).text()).toBe("streamed");
  expect(await (await visit(one.id, "/object")).text()).toBe("/object false");
  expect(await (await visit(one.id, "/out?to=https://example.org/x")).text()).toBe("outside https://example.org/x");
  const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`, { headers: { host: `${one.id}.apps.localhost` } } as any);
  expect(await new Promise(done => { ws.onopen = () => ws.send("hello"); ws.onmessage = e => done(e.data); })).toBe("heard hello");
  ws.close();
});

test("an object's alarm runs, runs again when it fails, and can be taken back", async () => {
  const at = Date.now();
  expect(await ask(one, "/later?room=soon&args=[100]")).toBeGreaterThan(at);
  await until(async () => (await ask(one, "/all?room=soon")).length === 1);
  // The first try, and no alarm is set while it runs.
  expect(await ask(one, "/all?room=soon")).toEqual(["alarm 0 null"]);
  await ask(one, "/later?room=fails&args=[0,1]");
  await until(async () => (await ask(one, "/all?room=fails")).length === 1);
  expect(await ask(one, "/all?room=fails")).toEqual(["alarm 1 null"]);
  await ask(one, "/later?room=undone&args=[300]");
  expect(await ask(one, "/undo?room=undone")).toBeNull();
  await Bun.sleep(500);
  expect(await ask(one, "/all?room=undone")).toEqual([]);
}, 20_000);

test("what the code logs and throws is in the project's logs, and not in the answer", async () => {
  const res = await visit(one.id, "/throw");
  expect([res.status, await res.text()]).toEqual([500, "This app ran into a problem."]);
  const lines = async () => (await (await fetch(`${origin}/api/projects/${one.id}/logs?category=app`, { headers: one.key })).json() as { logs: LogEntry[] }).logs.map(l => `${l.level} ${l.message}`);
  await until(async () => (await lines()).includes("error Error: secret detail"));
  expect(await lines()).toContain('info about to {"throw":true}');
});

test("code that doesn't start is refused, and the app stays as it was", async () => {
  const refused = async (js: string) => { const r = await deploy(one, {}, js); return [r.status, r.error]; };
  expect(await refused("export default {")).toEqual([400, expect.stringMatching(/^The server doesn't start: [^]*SyntaxError/)]);
  expect(await refused("export default {}; throw new Error('no config')")).toEqual([400, expect.stringContaining("no config")]);
  expect(await refused("export default {}")).toEqual([400, expect.stringContaining("doesn't export the class Room")]);
  expect(await ask(one, "/who")).toMatchObject({ version: "v1" });
});

test("a new version and new secrets reach objects that are running, once they are done, and can be taken back", async () => {
  const [{ deployment: first }] = (await call(one, "")).deployments.map((deployment: Deployment) => ({ deployment }));
  const slow = ask(one, "/slow");
  await Bun.sleep(100);
  await deploy(one, {}, code("v2"));
  expect(await slow).toBe("done by v1");
  await until(async () => (await ask(one, "/who")).version === "v2");
  expect(await ask(one, "/all")).toEqual(["hi"]);
  await call(one, "/secrets", { SECRET: "newer" }, "PATCH");
  await until(async () => (await ask(one, "/who")).secret === "newer");
  await call(one, `/deployments/${first.id}/activate`, {});
  await until(async () => (await ask(one, "/who")).version === "v1");
  expect(await (await visit(one.id)).text()).toBe("Landing");
});

test("a name and a domain lead to one project only, and a domain to whoever its DNS names", async () => {
  expect((await call(one, "", { name: "clark" }, "PATCH")).url).toBe("http://clark.apps.localhost");
  expect(await (await visit("clark")).text()).toBe("Landing");
  expect((await call(two, "", { name: "clark" }, "PATCH")).status).toBe(409);
  expect((await call(two, "", { name: "www" }, "PATCH")).status).toBe(400);
  const { domain } = await call(two, "/domains", { host: "clark.example" });
  expect(domain).toMatchObject({ verified: false, records: [{ type: "TXT", name: "_syncbase.clark.example", value: `syncbase-project=${two.id}` }, { type: "CNAME", value: "cname.apps.localhost" }] });
  expect((await call(two, "/domains/clark.example/verify", {})).status).toBe(409);
  txt.set("_syncbase.clark.example", domain.records[0].value);
  expect((await call(two, "/domains/clark.example/verify", {})).domain.verified).toBe(true);
  expect(zone).toEqual(["GET custom_hostnames", "POST custom_hostnames"]);
  expect(await (await visit("clark.example")).text()).toBe("<h1>Home</h1>");
  // It was sold: its new owner points it at another project.
  await call(one, "/domains", { host: "clark.example" });
  expect((await call(one, "/domains/clark.example/verify", {})).status).toBe(409);
  txt.set("_syncbase.clark.example", `syncbase-project=${one.id}`);
  expect((await call(one, "/domains/clark.example/verify", {})).domain.verified).toBe(true);
  expect((await call(two, "") as Hosting).domains[0]!.verified).toBe(false);
  expect((await call(two, "/domains/clark.example", undefined, "DELETE")).status).toBe(200);
  expect((await call(one, "") as Hosting).domains[0]!.verified).toBe(true);
});

test("`syncbase deploy` puts up a folder and a server written in TypeScript", async () => {
  const dir = mkdtempSync(`${tmpdir()}/hosted-`), config = `${dir}/syncbase.json`;
  await Bun.write(`${dir}/site/index.html`, "From a folder");
  await Bun.write(`${dir}/site/.env`, "PRIVATE=1");
  await Bun.write(`${dir}/part.ts`, "export const part: string = 'two parts';");
  await Bun.write(`${dir}/server.ts`, `import { part } from "./part.ts"; export default { fetch: (request: Request, env: { WORD: string }) => new Response(part + " " + env.WORD) };`);
  writeFileSync(config, JSON.stringify({ url: origin, name: "from-cli", site: "site", server: { main: "server.ts", compatibilityDate: "2026-12-07" } }));
  writeFileSync(`${dir}/.env`, '# for the app\nWORD="and = a secret"\n');
  process.env.SYNCBASE_SECRET_KEY = two.key.authorization!.slice(7);
  expect(await runCli(["secrets", "import", `${dir}/.env`, "--config", config])).toBe(0);
  expect(await runCli(["deploy", "--config", config])).toBe(0);
  expect(await (await visit("from-cli")).text()).toBe("From a folder");
  expect(await (await visit("from-cli", "/api")).text()).toBe("two parts and = a secret");
  expect(await (await visit("from-cli", "/.env")).text()).not.toContain("PRIVATE");
  delete process.env.SYNCBASE_SECRET_KEY;
  expect(await runCli(["deploy", "--config", config])).toBe(1);
});

test("a paused project serves nothing, and a deleted one leaves nothing behind", async () => {
  const project = (method: string, body?: unknown) => fetch(`${origin}/api/projects/${one.id}`, { method, headers: { ...one.key, cookie }, body: JSON.stringify(body) });
  await project("PATCH", { paused: true });
  await until(async () => (await visit(one.id)).status === 503);
  await project("PATCH", { paused: false });
  expect((await project("DELETE")).status).toBe(200);
  await until(async () => (await visit(one.id)).status === 404);
  expect((await call(two, "", { name: "clark" }, "PATCH")).name).toBe("clark");
  const { objects } = await (await server.getR2Bucket("SEGMENTS")).list({ prefix: `p/${one.id}/app/` });
  expect(objects).toEqual([]);
});
