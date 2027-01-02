/** The server through its public interfaces: one workspace (commits, reads, jobs, reopen) and HTTP in JSON and `SBW1`. */
import { expect, setDefaultTimeout, test } from "bun:test";
import { appendFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { decodeWire, encodeWire } from "../../packages/client/src/wire";
import { Connection, type Json, jsonText, type Mutation, mutation, nameOf, parse, rid, Server, tempDir, Workspace } from "./client";

setDefaultTimeout(60_000);

const SCHEMA = { models: { Issue: { name: "Issue", fields: [
  { name: "title", fieldType: "string", fullText: true },
  { name: "teamId", fieldType: "string", indexed: true },
  { name: "status", fieldType: "string", indexed: true },
  { name: "priority", fieldType: "number", indexed: true },
  { name: "body", fieldType: "crdt", crdtCodec: "yrs" },
], indexes: [{ name: "team_status", fields: ["teamId", "status"] }] } } };

const put = (cid: string, id: string, team: string, status: string, priority: number, title: string): Mutation =>
  mutation(cid, { op: "put", model: "Issue", id, fields: { title, teamId: team, status, priority }, syncGroups: [team] });
const patch = (cid: string, id: string, fields: Json) => mutation(cid, { op: "patch", model: "Issue", id, fields });

/** Names of the hits of a query of `Issue`, and the result's `total`. */
async function ids(ws: Workspace, spec: Json, groups: string[]): Promise<[string[], number | undefined]> {
  const r = await ws.query({ model: "Issue", ...spec }, groups);
  return [r.hits.map((h: Json) => nameOf(h.id)), r.total];
}
async function field(ws: Workspace, id: string, name: string) {
  const r = await ws.query({ model: "Issue", filter: { type: "eq", field: "_id", value: rid(id) }, limit: 1 }, ["a", "b"]);
  return r.hits[0]?.fields[name];
}
const eq = (name: string, value: Json) => ({ type: "eq", field: name, value });
const words = (query: string) => ({ type: "text", field: "title", query });
const BY_ID = [{ field: "_id" }], BY_SCORE = [{ field: "_score", direction: "desc" }];

test("puts, patches and deletes apply once and only in the groups of the caller", async () => {
  await using dir = tempDir("crud");
  await using ws = await Workspace.open(dir.path, SCHEMA);

  const out = await ws.commit(["a", "b"], [put("c1", "i1", "a", "open", 1, "first"), put("c2", "i2", "b", "open", 2, "second")]);
  expect(out.events).toHaveLength(2);
  expect(out.rejected).toEqual([]);
  expect(out.headSeq).toBe(2);

  // A patch keeps the other fields; reads see it at once.
  await ws.commit(["a"], [patch("c3", "i1", { status: "done" })]);
  expect(await field(ws, "i1", "status")).toBe("done");
  expect(await field(ws, "i1", "title")).toBe("first");

  // A retry is acknowledged, not applied again (the patch to "open" would otherwise lose).
  await ws.commit(["a"], [patch("c4", "i1", { status: "open" })]);
  const retry = await ws.commit(["a"], [patch("c3", "i1", { status: "done" })]);
  expect(retry.ackedClientEventIds).toEqual(["c3"]);
  expect(retry.events).toEqual([]);
  expect(await field(ws, "i1", "status")).toBe("open");

  // Reads see only the caller's groups.
  expect((await ids(ws, { sort: BY_ID }, ["a"]))[0]).toEqual(["i1"]);
  expect((await ids(ws, { sort: BY_ID }, ["a", "b"]))[0]).toEqual(["i1", "i2"]);

  // Writes: a row of another group, a row moved into a group the caller lacks, a reserved model.
  const denied = await ws.commit(["a"], [
    patch("d1", "i2", { status: "x" }),
    put("d2", "i3", "b", "open", 1, "sneaky"),
    mutation("d3", { op: "put", model: "__sb_dedup", id: "x", fields: {} }),
    mutation("d4", { op: "put", model: "Nope", id: "x", fields: {} }),
    // CRDT bytes for a plain field, alone and in a batch.
    mutation("d5", { op: "crdtUpdate", model: "Issue", id: "i1", field: "teamId", update: [1] }),
    mutation("d6", { op: "batch", model: "Issue", id: "i1", ops: [{ op: "crdtUpdate", model: "Issue", id: "i1", field: "title", update: [1] }] }),
    // A plain value for a CRDT field, alone and in a batch.
    patch("d7", "i1", { body: null }),
    mutation("d8", { op: "batch", model: "Issue", id: "i1", ops: [{ op: "put", model: "Issue", id: "i1", fields: { body: "x" }, syncGroups: ["a"] }] }),
  ]);
  expect(denied.rejected.map((r) => r.reason)).toEqual([
    "forbidden: user lacks sync group access to target row",
    "forbidden: user lacks sync group access to target sync groups",
    "forbidden: reserved system model",
    "unknown model: Nope",
    "invalid CRDT field: 'Issue.teamId' is not one",
    "invalid CRDT field: 'Issue.title' is not one",
    "invalid write: 'Issue.body' is a CRDT field, which takes only CRDT updates",
    "invalid write: 'Issue.body' is a CRDT field, which takes only CRDT updates",
  ]);
  expect(denied.events).toEqual([]);

  // A delete hides the row; a patch cannot revive it; a put can.
  await ws.commit(["a"], [mutation("e1", { op: "delete", model: "Issue", id: "i1" })]);
  expect((await ids(ws, {}, ["a"]))[0]).toEqual([]);
  const revive = await ws.commit(["a"], [patch("e2", "i1", { status: "y" })]);
  expect(revive.rejected[0].reason).toBe("conflict: cannot patch or update a deleted row");
  await ws.commit(["a"], [put("e3", "i1", "a", "back", 1, "again")]);
  expect(await field(ws, "i1", "status")).toBe("back");

  // Two writes of one row at once, in groups that their caller has: both go in, and the later one wins.
  const [first, second] = await Promise.all([ws.commit(["a"], [put("g1", "i9", "a", "open", 3, "nine")]), ws.commit(["a"], [patch("g2", "i9", { status: "done" })])]);
  expect(first.rejected).toEqual([]);
  expect(second.rejected).toEqual([]);
  expect(await field(ws, "i9", "status")).toBe(first.events[0].seq < second.events[0].seq ? "done" : "open");
  await ws.close();
});

test("a row ID that is not a lowercase UUID is refused on every kind of write", async () => {
  await using dir = tempDir("row-ids");
  await using ws = await Workspace.open(dir.path, SCHEMA);
  const good = "0b9fcb29-5c0a-7c53-8d2e-000000000001";
  const writes = (name: string, id: string): Mutation[] => [
    { op: "put", model: "Issue", id, fields: {}, syncGroups: ["a"] },
    { op: "patch", model: "Issue", id, fields: { status: "x" } },
    { op: "crdtUpdate", model: "Issue", id, field: "body", update: [0, 0] },
    { op: "delete", model: "Issue", id },
    { op: "batch", model: "Issue", id: good, ops: [{ op: "delete", model: "Issue", id }] },
  ].map((op, i) => ({ clientEventId: `${name}-${i}`, op }));
  for (const id of ["i1", good.toUpperCase(), good.replaceAll("-", ""), `{${good}}`, `${good}\n`]) {
    const out = await ws.commit(["a"], writes(id, id));
    expect(out.events).toEqual([]);
    expect(out.rejected.map((r) => r.reason)).toEqual(Array(5).fill(`invalid row ID '${id}': it must be a UUID, lowercase and with dashes`));
  }
  const out = await ws.commit(["a"], writes("good", good));
  expect(out.rejected).toEqual([]);
  expect(out.events).toHaveLength(5);
  await ws.close();
});

test("a private row is not made public by an edit", async () => {
  await using dir = tempDir("cleared-groups");
  await using ws = await Workspace.open(dir.path, SCHEMA);
  const op = (id: string, op: string, more: Json = {}) => ({ op, model: "Issue", id, ...more });
  // A `body` of "a" by the client 5.
  const crdt = (id: string, more: Json = {}) => op(id, "crdtUpdate", { field: "body", update: Uint8Array.of(1, 1, 5, 0, 4, 1, 1, 116, 1, 97, 0), ...more });
  const none = { syncGroups: [] }, empty = { fields: {}, syncGroups: [] };
  const all = async (group: string) => (await ids(ws, { sort: BY_ID }, [group]))[0];
  await ws.commit(["a"], [
    put("1", "live", "a", "open", 1, "secret"),
    put("2", "gone", "a", "open", 1, "secret"),
    mutation("3", op("gone", "delete")),
    mutation("4", op("public", "put", { fields: { title: "x" } })),
  ]);

  const clears = [
    op("live", "patch", empty),
    crdt("live", none),
    op("live", "delete", none),
    op("live", "batch", { ...none, ops: [op("live", "patch", { fields: {} })] }),
    op("live", "batch", { ...none, ops: [op("live", "put", { fields: {} })] }),
    op("public", "batch", { ops: [op("live", "patch", empty)] }),
    op("gone", "patch", empty),
    op("gone", "delete", none),
  ];
  // Who is not in the groups of a deleted row does not get its old fields by putting it back.
  const foreign = [op("gone", "put", { fields: {}, syncGroups: ["b"] }), op("gone", "put", { fields: {} }), op("gone", "delete")];
  // In memory, and then from a segment.
  for (const round of ["m", "s"]) {
    for (const [group, ops, reason] of [
      ["b", foreign, "forbidden: user lacks sync group access to target row"],
      ["a", clears, "forbidden: cannot clear the sync groups of a row: that makes it public"],
    ] as const) {
      const out = await ws.commit([group], ops.map((op, i) => mutation(`${round}-${group}${i}`, op)));
      expect(out.rejected.map((r) => r.reason)).toEqual(ops.map(() => reason));
    }
    expect(await all("b")).toEqual(["public"]);
    await ws.flush();
  }

  // None of these takes the groups of a private row away.
  const allowed = [
    op("live", "put", { fields: { status: "done" }, syncGroups: [] }),
    op("live", "patch", { fields: { status: "done" } }),
    op("public", "patch", empty),
    crdt("public", none),
    op("public", "delete", none),
    op("new", "put", empty),
    op("newer", "batch", { ...none, ops: [op("newer", "put", { fields: {} })] }),
    // A member brings a row back in the groups that it had.
    op("gone", "put", empty),
    op("live", "delete"),
    op("live", "put", empty),
  ];
  const out = await ws.commit(["a"], allowed.map((op, i) => mutation(`ok${i}`, op)));
  expect(out.rejected).toEqual([]);
  expect(out.events).toHaveLength(allowed.length);
  expect(await all("a")).toEqual(["gone", "live", "new", "newer"]);
  expect(await all("b")).toEqual(["new", "newer"]);
  expect(jsonText((await ws.delta(0, ["b"])).events)).not.toContain("secret");
  await ws.close();
});

test("a user over the rate limit is refused, and its retries are acknowledged", async () => {
  await using dir = tempDir("rate");
  await using ws = await Workspace.open(dir.path, SCHEMA, { args: ["--rate-limit-per-sec", "2"] });
  const as = (user: string, ...cids: string[]) => ws.commit(["a"], cids.map((cid) => put(cid, cid, "a", "open", 1, "x")), user);
  // The mutations of a request are checked as of one moment.
  const first = await as("u", "1", "2", "1", "3");
  expect(first.events).toHaveLength(2);
  expect(first.ackedClientEventIds).toEqual(["1"]);
  expect(first.rejected).toEqual([{ clientEventId: "3", reason: "rate limit exceeded" }]);
  // A retry takes no token, and another user has tokens of its own.
  const retry = await as("u", "1", "2", "1", "2");
  expect(retry.ackedClientEventIds).toHaveLength(4);
  expect(retry.rejected).toEqual([]);
  const other = await as("v", "4", "5");
  expect(other.events).toHaveLength(2);
  expect(other.rejected).toEqual([]);
  await ws.close();
});

test("queries sort, page, count, search and aggregate", async () => {
  await using dir = tempDir("query");
  await using ws = await Workspace.open(dir.path, SCHEMA);
  const both = ["a", "b"];
  await ws.commit(both, [
    put("c-r1", "r1", "a", "open", 5, "cache segment flush"),
    put("c-r2", "r2", "a", "done", 3, "segment merge"),
    put("c-r3", "r3", "b", "open", 9, "cache warm"),
    put("c-r4", "r4", "a", "open", 1, "unrelated words"),
    put("c-r5", "r5", "b", "done", 7, "segment segment cache"),
  ]);

  // Sorted by a number, highest first, two at a time through the cursor.
  const seen: string[] = [];
  let after: Json;
  do {
    const r = await ws.query({ model: "Issue", sort: [{ field: "priority", direction: "desc" }], limit: 2, includeTotal: true, after }, both);
    expect(r.total).toBe(5);
    seen.push(...r.hits.map((h: Json) => nameOf(h.id)));
    after = r.nextCursor;
  } while (after);
  expect(seen).toEqual(["r3", "r5", "r1", "r2", "r4"]);

  // Compound filter; a count without hits.
  expect((await ids(ws, { filter: { type: "and", clauses: [eq("teamId", "a"), eq("status", "open")] }, sort: BY_ID }, both))[0]).toEqual(["r1", "r4"]);
  expect((await ids(ws, { filter: { type: "range", field: "priority", gte: 3, lt: 8 }, limit: 1, includeTotal: true }, both))[1]).toBe(3);

  // Full text: every word must match; more occurrences rank higher.
  const [hits] = await ids(ws, { filter: words("segment"), sort: BY_SCORE, limit: 10 }, both);
  expect(hits[0]).toBe("r5");
  expect(hits.toSorted()).toEqual(["r1", "r2", "r5"]);
  expect((await ids(ws, { filter: words("cache segment"), sort: BY_SCORE }, ["a"]))[0]).toEqual(["r1"]);

  // Count per status, over the caller's groups only.
  const counted = await ws.aggregate({ model: "Issue", aggregate: { groups: [{ name: "status", field: "status", form: "value" }], measures: [{ name: "n", kind: "countAll" }] } }, ["a"]);
  expect(counted.groups.map((g: Json) => [g.columns.status, g.columns.n])).toEqual([["done", 1], ["open", 2]]);
  await ws.close();
});

test("concurrent commits share groups and get distinct seqs", async () => {
  await using dir = tempDir("group");
  // Small groups: a retry often lands in a group applied while its first try's group still waits for its fsync.
  await using ws = await Workspace.open(dir.path, SCHEMA, { args: ["--max-group-mutations", "4"] });
  // Every mutation is sent twice (a client retry): it commits once.
  const outs = await Promise.all(Array.from({ length: 128 }, (_, n) => {
    const i = n % 64;
    return ws.commit(["a", "b"], [put(`c${i}`, `r${String(i).padStart(2, "0")}`, i % 2 === 0 ? "a" : "b", "open", i, "t")]);
  }));
  const all = Array.from({ length: 64 }, (_, i) => i + 1);
  expect(outs.flatMap((o) => o.rejected)).toEqual([]);
  expect(outs.flatMap((o) => o.events.map((e) => e.seq)).sort((x, y) => x - y)).toEqual(all);
  expect(outs.flatMap((o) => o.ackedClientEventIds ?? [])).toHaveLength(64);
  expect(await ws.headSeq()).toBe(64);
  expect((await ids(ws, { limit: 1, includeTotal: true }, ["a", "b"]))[1]).toBe(64);
  // The history holds every group, in order.
  expect((await ws.delta(0, ["a", "b"])).events.map((e: Json) => e.seq)).toEqual(all);
  await ws.close();
});

test("a reopen replays the log and cuts a torn tail", async () => {
  await using dir = tempDir("reopen");
  const done = patch("c3", "i1", { status: "done" });
  {
    await using ws = await Workspace.open(dir.path, SCHEMA);
    await ws.commit(["a"], [put("c1", "i1", "a", "open", 1, "one"), put("c2", "i2", "a", "open", 2, "two")]);
    await ws.commit(["a"], [done]);
    await ws.close();
  }
  // A crash mid-append leaves half a record at the end of the last file.
  const wal = path.join(dir.path, "ws-w/wal"), last = readdirSync(wal).sort().at(-1)!;
  appendFileSync(path.join(wal, last), Uint8Array.of(200, 0, 0, 0, 1, 2, 3));
  {
    await using ws = await Workspace.open(dir.path, SCHEMA);
    expect(await ws.headSeq()).toBe(3);
    expect(await field(ws, "i1", "status")).toBe("done");
    // Idempotency survives the restart, and new commits continue the sequence.
    expect((await ws.commit(["a"], [done])).ackedClientEventIds).toEqual(["c3"]);
    expect((await ws.commit(["a"], [put("c4", "i3", "a", "open", 3, "three")])).events[0].seq).toBe(4);
    await ws.close();
  }
  await using ws = await Workspace.open(dir.path, SCHEMA);
  expect((await ids(ws, { sort: BY_ID }, ["a"]))[0]).toEqual(["i1", "i2", "i3"]);
  await ws.close();
});

test("segments, compacted or not, and the unflushed tail are read together", async () => {
  await using dir = tempDir("jobs");
  const args = ["--flush-rows", "40", "--compact-l0", "3"], both = ["a", "b"];
  const name = (i: number) => `r${String(i).padStart(3, "0")}`;
  const check = async (ws: Workspace) => {
    expect((await ids(ws, { limit: 1, includeTotal: true }, both))[1]).toBe(250);
    expect((await ids(ws, { filter: eq("status", "done"), sort: BY_ID }, both))[0]).toEqual(["r010", "r999"]);
    expect((await ids(ws, { filter: words("fresh"), sort: BY_ID }, both))[0]).toEqual(["r010", "r999"]);
    // r010 lost its old word and r011 is gone: `word3` matches i % 7 == 3 except those two.
    const expected = Array.from({ length: 250 }, (_, i) => i).filter((i) => i % 7 === 3 && i !== 10 && i !== 11).map(name);
    expect((await ids(ws, { filter: words("word3"), sort: BY_ID }, both))[0]).toEqual(expected);
    const top = { filter: { type: "range", field: "priority", gte: 240 }, sort: [{ field: "priority", direction: "desc" }], limit: 3 };
    expect((await ids(ws, top, both))[0]).toEqual(["r999", "r249", "r248"]);
  };
  {
    await using ws = await Workspace.open(dir.path, SCHEMA, { args });
    for (let batch = 0; batch < 10; batch++) {
      await ws.commit(both, Array.from({ length: 25 }, (_, k) => batch * 25 + k).map((i) => put(`c${i}`, name(i), i % 2 === 0 ? "a" : "b", "open", i, `word${i % 7} common`)));
      // Let the jobs catch up after each batch: a flush every 50 rows, and a compaction once three
      // level-0 segments wait. Commits that outrun the jobs are flushed as two big segments, and then
      // no compaction is due.
      await ws.settle();
    }
    expect(await ws.describe()).toContain("L1");

    // Writes after the flushes stay in memory: an update, a delete, a new row.
    await ws.commit(both, [
      patch("u1", "r010", { status: "done", title: "fresh common" }),
      mutation("u2", { op: "delete", model: "Issue", id: "r011" }),
      put("u3", "r999", "a", "done", 999, "fresh"),
    ]);
    await check(ws);
    await ws.flush();
    expect(await ws.describe()).toStartWith("0 unflushed rows");
    await check(ws);
    await ws.close();
  }
  await using ws = await Workspace.open(dir.path, SCHEMA, { args });
  await check(ws);
  await ws.close();
});

test("HTTP answers in JSON and in SBW1", async () => {
  await using dir = tempDir("http");
  await using server = await Server.start(dir.path, SCHEMA);
  using conn = await Connection.open(server.addr);
  const text = async (...request: Parameters<Connection["request"]>): Promise<[number, string]> => {
    const { status, body } = await conn.request(...request);
    return [status, body.toString()];
  };
  const user = { "x-user": "u", "x-workspace": "w1", "x-groups": "a,b" }, json = { "content-type": "application/json", ...user };

  expect(await text("GET", "/health")).toEqual([200, '{"ok":true}']);
  expect((await text("POST", "/sync/query", { "content-type": "application/json" }, "{}"))[0]).toBe(401);

  const row = (n: number, title: string, team: string, status: string, priority: number) =>
    `{"localSeq":${n},"clientEventId":"c${n}","op":{"op":"put","model":"Issue","id":"${rid(`i${n}`)}","fields":{"title":"${title}","teamId":"${team}","status":"${status}","priority":${priority}},"syncGroups":["${team}"]}}`;
  const [status, written] = await text("POST", "/sync/mutate", json, `{"mutations":[
    ${row(1, "hello world", "a", "open", 2.5)},
    ${row(2, "hello", "b", "done", 7)},
    ${row(3, "x", "c", "done", 1)}]}`);
  expect(status).toBe(200);
  const res = parse(written);
  expect(res.headSeq).toBe(2);
  expect(res.events).toHaveLength(2);
  // As text, which also tells the order of the members.
  expect(jsonText(res.events[0])).toBe(
    `{"seq":1,"clientEventId":"c1","op":{"op":"put","model":"Issue","id":"${rid("i1")}","fields":{"priority":2.5,"status":"open","teamId":"a","title":"hello world"},"syncGroups":["a"]},"syncGroups":["a"]}`,
  );
  expect(jsonText(res.rejected)).toBe('[{"clientEventId":"c3","reason":"forbidden: user lacks sync group access to target sync groups"}]');

  // The same query as JSON and as SBW1 (request and response) answers the same value.
  const spec = { spec: { model: "Issue", filter: words("hello"), sort: BY_SCORE, limit: 1, includeTotal: true } };
  const [ok, inJson] = await text("POST", "/sync/query", json, JSON.stringify(spec));
  expect(ok).toBe(200);
  const bin = { "content-type": "application/x-syncbase-bin", accept: "application/x-syncbase-bin", ...user };
  const inWire = await conn.request("POST", "/sync/query", bin, encodeWire(spec));
  expect(inWire.status).toBe(200);
  const decoded = decodeWire(inWire.body);
  expect(jsonText(decoded)).toBe(inJson);
  // SBW1 is byte for byte what the client's codec writes for that value.
  expect(Buffer.from(encodeWire(decoded)).equals(inWire.body)).toBe(true);
  const found = parse(inJson), [hit] = found.hits;
  expect(found.total).toBe(2);
  expect(found.hasNext).toBe(true);
  expect(hit.id).toBe(rid("i2"));
  expect(hit.score).toBeGreaterThan(0);
  expect(hit.row.syncGroups).toEqual(["b"]);
  expect(found.nextCursor).toBeDefined();

  // `syncGroups` in the body narrows the caller's groups (never widens them).
  const narrowed = { spec: { model: "Issue", aggregate: { groups: [{ name: "status", field: "status", form: "value" }], measures: [{ name: "n", kind: "countAll" }] } }, syncGroups: ["a", "c"] };
  expect(await text("POST", "/sync/aggregate", json, JSON.stringify(narrowed))).toEqual([200, '{"groups":[{"columns":{"n":1,"status":"open"}}],"totalGroups":1,"hasNext":false,"headSeq":2,"syncGroups":["a"]}']);

  // Client mistakes are 400s with a message.
  const [refused, why] = await text("POST", "/sync/aggregate", json, '{"spec":{"model":"Issue"}}');
  expect(refused).toBe(400);
  expect(why).toContain("requires spec.aggregate");
  expect((await text("POST", "/sync/query", json, '{"model":"Nope"}'))[0]).toBe(400);

  // The driver's commands.
  expect(await text("POST", "/_admin/flush", { "x-workspace": "w1" })).toEqual([200, '{"result":"ok"}']);
  expect((await text("GET", "/_admin/describe", { "x-workspace": "w1" }))[1]).toContain("0 unflushed rows (head 2, flushed 2) and row segments L0: 1");
  await server.close();
});

test("a body is not awaited without a user or past the limit", async () => {
  await using dir = tempDir("bodies");
  await using server = await Server.start(dir.path, SCHEMA);
  /** The status that answers a request whose head says it has a body of `length` bytes, of which one comes. */
  const answerToHead = async (user: string, length: number) => {
    using conn = await Connection.open(server.addr);
    conn.write(`POST /sync/mutate HTTP/1.1\r\nhost: x\r\n${user}content-length: ${length}\r\n\r\n{`);
    return (await conn.take(() => 12, 5000)).toString().slice(9);
  };
  expect(await answerToHead("", 60 << 20)).toBe("401");
  expect(await answerToHead("x-user: u\r\n", (64 << 20) + 1)).toBe("413");
  await server.close();
});

test("a Yjs client ID over 32 bits is rejected, and the other writes go in", async () => {
  await using dir = tempDir("yjs");
  await using ws = await Workspace.open(dir.path, { models: { m: { name: "m", fields: [{ name: "doc", fieldType: "crdt", crdtCodec: "yrs" }] } } });
  // One insert of "a" by this client.
  const write = (cid: string, ...client: number[]) => mutation(cid, { op: "crdtUpdate", model: "m", id: "1", field: "doc", update: Uint8Array.of(1, 1, ...client, 0, 4, 1, 1, 116, 1, 97, 0) });
  const out = await ws.commit([], [write("a", 5), write("b", 128, 128, 128, 128, 16), write("c", 5)]);
  expect([out.events.length, out.rejected.length, out.headSeq]).toEqual([2, 1, 2]);
  expect(out.rejected[0].clientEventId).toBe("b");
  expect(out.rejected[0].reason).toBe("invalid mutation: a client id in the Yjs update has more than 32 bits");
  await ws.close();
});

test("bytes that are not of the codec are rejected, and the other writes go in", async () => {
  await using dir = tempDir("damaged");
  const crdt = (name: string, crdtCodec: string) => ({ name, fieldType: "crdt", crdtCodec });
  await using ws = await Workspace.open(dir.path, { models: { m: { name: "m", fields: [crdt("doc", "yrs"), crdt("n", "pn_counter"), crdt("own", "custom")] } } });
  const update = (field: string, ...bytes: number[]) => ({ op: "crdtUpdate", model: "m", id: "1", field, update: Uint8Array.from(bytes) });
  const out = await ws.commit([], [
    mutation("a", update("own", 1, 2, 3)),
    mutation("b", update("n", 1, 2, 3)),
    mutation("c", update("doc", 1, 2, 3)),
    // "a" in bold, with marks that are no JSON.
    mutation("d", update("doc", 1, 1, 5, 0, 6, 1, 1, 116, 1, 98, 1, 123, 0)),
    mutation("e", { op: "batch", model: "m", id: "1", ops: [update("own", 1), update("n", 1, 2, 3)] }),
    mutation("f", update("doc", 1, 1, 5, 0, 4, 1, 1, 116, 1, 97, 0)),
  ]);
  expect([out.events.length, out.headSeq]).toEqual([2, 2]);
  const n = "invalid CRDT update: the bytes for 'm.n' are not of codec 'pn_counter'", doc = "invalid CRDT update: the bytes for 'm.doc' are not of codec 'yrs'";
  expect(out.rejected.map((r) => [r.clientEventId, r.reason])).toEqual([["b", n], ["c", doc], ["d", doc], ["e", n]]);
  await ws.close();
});
