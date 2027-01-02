import { afterAll, beforeAll, beforeEach, expect, test } from "bun:test";
import type { ServerBatch } from "@syncbase/client";
import { Response as GatewayResponse } from "miniflare";
import type { WebhookBatchPayload, WebhookPayload } from "../src/server/webhooks.ts";
import { rid } from "../../client/test/rid.ts";
import { gateway } from "./gateway.ts";

let server: Awaited<ReturnType<typeof gateway>>;
let origin: string, project: string, hook: string;
let secret: Record<string, string>, user: Record<string, string>;
let taken: WebhookPayload[] = [], requests = 0, down = false;

async function call(path: string, body?: unknown, headers = secret, method = body ? "POST" : "GET") {
  const res = await fetch(origin + path, { method, headers: { ...headers, "content-type": "application/json" }, body: JSON.stringify(body) });
  expect(res.status, path).toBe(200);
  return await res.json() as any;
}
const put = (id: string, title = id) => ({ op: "put", model: "Note", id: rid(id), fields: { title }, syncGroups: ["user:jo"] });
const patch = (id: string, title: string) => ({ op: "patch", model: "Note", id: rid(id), fields: { title } });
const write = (ops: object[], headers = secret, extra = {}): Promise<ServerBatch> =>
  call("/sync/mutate", { mutations: ops.map((op, i) => ({ op, localSeq: i + 1, clientEventId: crypto.randomUUID(), ...extra })) }, headers);
async function until(done: () => boolean, ms = 8000) {
  const end = Date.now() + ms;
  while (!done()) {
    if (Date.now() > end) throw new Error(`Timed out with ${taken.length} changes taken`);
    await Bun.sleep(10);
  }
}

beforeAll(async () => {
  server = await gateway(async req => {
    requests++;
    if (down) return new GatewayResponse(null, { status: 503 });
    const payload = await req.json() as WebhookPayload | WebhookBatchPayload;
    taken.push(..."changes" in payload ? payload.changes : [payload]);
    return new GatewayResponse(null, { status: 204 });
  });
  origin = (await server.ready).origin;
  const res = await fetch(origin + "/api/auth/register", { method: "POST", body: JSON.stringify({ email: "owner@example.org", password: crypto.randomUUID() }) });
  const created = await call("/projects", { name: "Test" }, { cookie: res.headers.get("set-cookie")!.split(";")[0]! });
  project = `/api/projects/${created.project.id}`;
  secret = { authorization: `Bearer ${created.secretKey}` };
  await call(`/v1/projects/${created.project.id}/provision`, { schema: { models: { Note: { fields: [{ name: "title", fieldType: "string" }] } } } });
  const { token } = await call("/v1/tokens", { userId: "jo", workspaceId: "default", syncGroups: ["user:jo"], roles: [] });
  user = { authorization: `Bearer ${token}`, "x-syncbase-key": created.publishableKey };
  // The partition is at work before the webhook exists.
  await write([put("first")]);
  hook = (await call(`${project}/webhooks`, { name: "Notes", url: "https://example.org/notes", batch: true })).webhook.id;
}, 20_000);
afterAll(async () => { await server.dispose(); });
beforeEach(() => { taken = []; requests = 0; });

test("a webhook gets every change of a large commit, in order, in few requests", async () => {
  await write(Array.from({ length: 250 }, (_, i) => put(`n${i}`)));
  await until(() => taken.length === 250);
  expect(taken.map(c => c.record.id)).toEqual(Array.from({ length: 250 }, (_, i) => rid(`n${i}`)));
  expect(requests).toBe(3);
});

test("what a receiver refused arrives once it is back, before anything newer", async () => {
  down = true;
  await write([patch("first", "a")]);
  await until(() => requests > 0);
  await write([patch("first", "b"), patch("first", "c")]);
  down = false;
  await until(() => taken.length === 3);
  expect(taken.map(c => (c.record.fields as { title: string }).title)).toEqual(["a", "b", "c"]);
});

test("many writers at once arrive in the order they were committed", async () => {
  await Promise.all(Array.from({ length: 40 }, (_, i) => write([patch("first", String(i))])));
  await until(() => taken.length === 40);
  const seqs = taken.map(c => c.record.seq as number);
  expect(seqs).toEqual([...seqs].sort((a, b) => a - b));
});

test("a change names who made it, and a webhook can take only those of users", async () => {
  await call(`${project}/webhooks/${hook}`, { source: "client" }, secret, "PATCH");
  await write([patch("first", "by a server")]);
  await write([patch("first", "by jo")], user);
  await until(() => taken.length > 0);
  expect(taken.map(c => [(c.record.fields as { title: string }).title, c.actor])).toEqual([["by jo", { type: "client", userId: "jo" }]]);
});

test("a write with ifSeq is refused once the row has changed, and a new row only commits if there is none", async () => {
  const [created] = (await write([put("cond")], secret, { ifSeq: 0 })).events;
  expect((await write([put("cond")], secret, { ifSeq: 0 })).rejected[0]?.reason).toBe(`conflict: the row is at seq ${created!.seq}`);
  const [byUser] = (await write([patch("cond", "by jo")], user)).events;
  expect((await write([patch("cond", "stale")], secret, { ifSeq: created!.seq })).rejected[0]?.reason).toBe(`conflict: the row is at seq ${byUser!.seq}`);
  expect((await write([patch("cond", "fresh")], secret, { ifSeq: byUser!.seq })).rejected).toEqual([]);
});
