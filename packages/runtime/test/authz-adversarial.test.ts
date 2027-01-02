/**
 * Adversarial `syncGroups` authorization & tenant-isolation suite.
 *
 * Actively attempts to leak restricted rows across every Cloudflare boundary:
 * 1. Concurrent revocation during in-flight writes and delta broadcasts
 * 2. Hibernated WebSocket wake-ups after revocation
 * 3. Replaying User A's `QueryCursor` as restricted User B
 * 4. Shared Edge Worker footer & block caches between Admin and restricted User B
 * 5. Spoofing unauthorized `syncGroups` on `Put`/`Patch` and `allowedSyncGroupPrefixes`
 * 6. Row `syncGroups` shrinkage (an event's `routes`) removing access from previously authorized users
 */
import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import type { MutationOp, QueryCursor, SchemaDescriptor } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type HibernatableWebSocket,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  createPolicyBeforeWriteHook,
  createSyncbaseWorker,
  createWasmSegmentCodec,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

const SCHEMA: SchemaDescriptor = {
  models: {
    SecretDoc: {
      name: "SecretDoc",
      loadStrategy: "partial",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
        { name: "org", fieldType: "string", indexed: true, lazy: false, fullText: false },
        { name: "rank", fieldType: "number", indexed: true, lazy: false, fullText: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["org:"],
    },
  },
};

function makeSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
}

function makeSocket() {
  let att: unknown = null;
  const sent: string[] = [];
  const ws: HibernatableWebSocket = {
    send(msg) {
      sent.push(typeof msg === "string" ? msg : new TextDecoder().decode(msg as Uint8Array));
    },
    close() {},
    serializeAttachment(v) {
      att = JSON.parse(JSON.stringify(v));
    },
    deserializeAttachment: () => att,
  };
  return { ws, sent };
}

describe("Adversarial syncGroups isolation & revocation", () => {
  test("a member cannot make a private row public by clearing its groups, in any form of write", async () => {
    const cleared = "forbidden: cannot clear the sync groups of a row: that makes it public (use a server command)";
    const model = SCHEMA.models.SecretDoc!;
    const schema = { models: { SecretDoc: { ...model, fields: [...model.fields, { name: "notes", fieldType: "crdt" as const, indexed: false, lazy: false }] } } };
    const seq = new WorkspaceSequencer({ workspaceId: "ws-clear", schema, sql: makeSqlite(), r2: new MemoryR2Bucket() });
    const write = (op: MutationOp, allSyncGroups?: boolean) => seq.commitBatch({ userId: "member", syncGroups: ["org:alpha"], allSyncGroups,
      mutations: [{ localSeq: 1, clientEventId: crypto.randomUUID(), op }] }).then(r => r.rejected[0]?.reason);
    const row = { model: "SecretDoc", id: rid("secret") };
    const put = (fields: Record<string, unknown>, syncGroups: string[]) => ({ op: "put" as const, ...row, fields, syncGroups }) as MutationOp;
    const clear: MutationOp = { op: "patch", ...row, fields: {}, syncGroups: [] };
    expect(await write(put({ title: "salaries" }, ["org:alpha"]))).toBeUndefined();
    const attempts: MutationOp[] = [clear, { op: "crdtUpdate", ...row, field: "notes", update: new Uint8Array([0]), syncGroups: [] },
      { op: "delete", ...row, syncGroups: [] }, { op: "batch", ...row, ops: [clear] }, { op: "batch", ...row, ops: [{ op: "patch", ...row, fields: {} }], syncGroups: [] },
      { op: "batch", model: "SecretDoc", id: rid("other"), ops: [clear] }];
    for (const op of attempts) expect(await write(op)).toBe(cleared);
    // A put without groups keeps the row's, also over a deleted row, whose old fields it brings back.
    expect(await write(put({}, []))).toBeUndefined();
    expect(await write({ op: "delete", ...row })).toBeUndefined();
    expect(await write(clear)).toBe("conflict: cannot patch or update a deleted row");
    expect(await write(put({}, []))).toBeUndefined();
    expect((await seq.getAuthoritativeRow(row.model, row.id))?.syncGroups).toEqual(["org:alpha"]);
    expect(JSON.stringify(await seq.readDelta(0, ["org:beta"]))).not.toContain("salaries");
    // A new public row is fine, and so is a write to one.
    const note = { model: "SecretDoc", id: rid("note") };
    expect(await write({ op: "put", ...note, fields: { title: "hi" }, syncGroups: [] })).toBeUndefined();
    expect(await write({ op: "patch", ...note, fields: { title: "ho" }, syncGroups: [] })).toBeUndefined();
    // The exported policy hook has the same rule.
    const verdict = await createPolicyBeforeWriteHook({})({ workspaceId: "w", userId: "member", userSyncGroups: new Set(["org:alpha"]), op: clear,
      currentRow: await seq.getAuthoritativeRow(row.model, row.id) });
    expect(verdict).toEqual({ ok: false, reason: cleared });
    // Who holds every group may publish the row.
    expect(await write(clear, true)).toBeUndefined();
    expect(JSON.stringify(await seq.readDelta(0, ["org:beta"]))).toContain("salaries");
  });

  test("shared Edge caches and replayed QueryCursor never leak another tenant's rows or counts", async () => {
    const wasm = await loadSyncbaseWasm();
    const codec = createWasmSegmentCodec(wasm as any, { blockSize: 512 });
    const sql = makeSqlite();
    const r2 = new MemoryR2Bucket();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-tenant",
      schema: SCHEMA,
      sql,
      r2,
      wasm: wasm as any,
      segmentCodec: codec,
    });
    await seq.ensureInitialized();

    // Seed rows belonging to org:alpha and org:beta (same segment + index files!).
    await seq.commitBatch({
      userId: "admin",
      syncGroups: ["org:alpha", "org:beta"],
      mutations: [
        ...Array.from({ length: 6 }, (_, i) => ({
          localSeq: i + 1,
          clientEventId: `a-${i}`,
          op: {
            op: "put" as const,
            model: "SecretDoc",
            id: rid(`alpha-${i}`),
            fields: { title: `confidential roadmap ${i}`, org: "shared-label", rank: i * 2 },
            syncGroups: ["org:alpha"],
          },
        })),
        ...Array.from({ length: 6 }, (_, i) => ({
          localSeq: i + 7,
          clientEventId: `b-${i}`,
          op: {
            op: "put" as const,
            model: "SecretDoc",
            id: rid(`beta-${i}`),
            fields: { title: `confidential roadmap ${i}`, org: "shared-label", rank: i * 2 + 1 },
            syncGroups: ["org:beta"],
          },
        })),
      ],
    });
    await seq.flushL0ToR2();

    const worker = createSyncbaseWorker<undefined>({
      schema: SCHEMA,
      segmentCodec: codec,
      authenticate: async (req) => {
        const user = req.headers.get("x-user") ?? "beta-user";
        const groups = (req.headers.get("x-groups") ?? "org:beta").split(",").filter(Boolean);
        return { userId: user, workspaceId: "ws-tenant", syncGroups: groups };
      },
      getR2: () => r2,
      getSequencer: () => seq,
      upgradeToFanout: async () => new Response("no ws", { status: 400 }),
    });

    const runQuery = async (user: string, groups: string[], spec: Record<string, unknown>) => {
      const res = await worker.fetch(
        new Request("https://edge/sync/query", {
          method: "POST",
          headers: { "content-type": "application/json", "x-user": user, "x-groups": groups.join(",") },
          body: JSON.stringify({ spec }),
        }),
        undefined,
      );
      expect(res.status).toBe(200);
      return (await res.json()) as {
        hits: Array<{ id: string }>;
        total?: number;
        nextCursor?: QueryCursor;
      };
    };

    // 1. Admin warms the Worker's shared footer/block cache across BOTH orgs and obtains a cursor
    //    pointing at an `org:alpha` row!
    const adminPage = await runQuery("admin", ["org:alpha", "org:beta"], {
      model: "SecretDoc",
      filter: { type: "text", field: "title", query: "confidential" },
      sort: [{ field: "rank", direction: "asc" }],
      limit: 3,
      includeTotal: true,
    });
    expect(adminPage.total).toBe(12);
    expect(adminPage.nextCursor).toBeDefined();

    // 2. Beta user replays Admin's cursor AND queries the same full-text term + shared index key.
    const betaReplayed = await runQuery("beta-user", ["org:beta"], {
      model: "SecretDoc",
      filter: { type: "text", field: "title", query: "confidential" },
      sort: [{ field: "rank", direction: "asc" }],
      limit: 20,
      after: adminPage.nextCursor,
      includeTotal: true,
    });
    expect(betaReplayed.total).toBe(6);
    expect(betaReplayed.hits.every((h) => h.id.startsWith(rid("beta-").slice(0, 11)))).toBe(true);

    // 3. Direct `_id` lookup for an `org:alpha` row by `beta-user` returns 0 hits.
    const directProbe = await runQuery("beta-user", ["org:beta"], {
      model: "SecretDoc",
      filter: { type: "eq", field: "_id", value: rid("alpha-0") },
      includeTotal: true,
    });
    expect(directProbe.hits).toEqual([]);
    expect(directProbe.total).toBe(0);

    // 4. `/sync/partial` on shared indexed value `org = "shared-label"` never leaks `org:alpha`.
    const partialRes = await worker.fetch(
      new Request("https://edge/sync/partial?model=SecretDoc&index=org&value=shared-label", {
        method: "GET",
        headers: { "x-user": "beta-user", "x-groups": "org:beta" },
      }),
      undefined,
    );
    expect(partialRes.status).toBe(200);
    const partial = (await partialRes.json()) as { rows: Array<{ key: { id: string } }> };
    expect(partial.rows.length).toBe(6);
    expect(partial.rows.every((r) => r.key.id.startsWith(rid("beta-").slice(0, 11)))).toBe(true);
  });

  test("spoofed syncGroups prefixes, unauthorized writes, and row group-removal evictions are enforced", async () => {
    const wasm = await loadSyncbaseWasm();
    const codec = createWasmSegmentCodec(wasm as any, { blockSize: 512 });
    const sql = makeSqlite();
    const r2 = new MemoryR2Bucket();
    const fanoutSql = makeSqlite();
    let fanout!: WorkspaceFanout;

    const seq = new WorkspaceSequencer({
      workspaceId: "ws-evict",
      schema: SCHEMA,
      sql,
      r2,
      wasm: wasm as any,
      segmentCodec: codec,
      fanoutTargets: [
        {
          broadcastDelta: async (batch) => {
            await fanout.broadcastDelta(batch);
          },
        },
      ],
    });
    await seq.ensureInitialized();

    const sockAlpha = makeSocket();
    const sockBeta = makeSocket();
    fanout = new WorkspaceFanout({ storage: { sql: fanoutSql } }, seq);
    fanout.acceptClient(sockAlpha.ws, {
      clientId: "c-alpha",
      userId: "alice",
      syncGroups: ["org:alpha"],
      subscriptions: [],
    });
    fanout.acceptClient(sockBeta.ws, {
      clientId: "c-beta",
      userId: "bob",
      syncGroups: ["org:beta"],
      subscriptions: [],
    });

    // 1. Spoofing a disallowed syncGroup prefix ("evil:group" violates `allowedSyncGroupPrefixes: ["org:"]`)
    //    must be rejected!
    const badPrefix = await seq.commitBatch({
      userId: "bob",
      syncGroups: ["org:beta", "evil:group"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "spoof-prefix",
          op: {
            op: "put",
            model: "SecretDoc",
            id: rid("bad-1"),
            fields: { title: "spoof", org: "x", rank: 1 },
            syncGroups: ["evil:group"],
          },
        },
      ],
    });
    expect(badPrefix.rejected.length).toBe(1);
    expect(badPrefix.events.length).toBe(0);

    // 2. Spoofing another org's syncGroup that the user does not hold must be rejected!
    const badOrg = await seq.commitBatch({
      userId: "bob",
      syncGroups: ["org:beta"],
      mutations: [
        {
          localSeq: 2,
          clientEventId: "spoof-org",
          op: {
            op: "put",
            model: "SecretDoc",
            id: rid("bad-2"),
            fields: { title: "spoof", org: "alpha", rank: 1 },
            syncGroups: ["org:alpha"],
          },
        },
      ],
    });
    expect(badOrg.rejected.length).toBe(1);
    expect(badOrg.events.length).toBe(0);

    // 3. Create a shared doc visible to both org:alpha and org:beta, then remove org:beta from it.
    await seq.commitBatch({
      userId: "admin",
      syncGroups: ["org:alpha", "org:beta"],
      mutations: [
        {
          localSeq: 3,
          clientEventId: "shared-create",
          op: {
            op: "put",
            model: "SecretDoc",
            id: rid("doc-shared"),
            fields: { title: "joint memo", org: "both", rank: 1 },
            syncGroups: ["org:alpha", "org:beta"],
          },
        },
      ],
    });

    // Shrink syncGroups to only `org:alpha` and update title to secret text:
    // Bob MUST receive an eviction for `doc-shared` and MUST NOT see the new secret title!
    await seq.commitBatch({
      userId: "admin",
      syncGroups: ["org:alpha", "org:beta"],
      mutations: [
        {
          localSeq: 4,
          clientEventId: "shared-shrink",
          op: {
            op: "patch",
            model: "SecretDoc",
            id: rid("doc-shared"),
            fields: { title: "TOP SECRET ALPHA ONLY" },
            syncGroups: ["org:alpha"],
          },
        },
      ],
    });

    const betaFrames = sockBeta.sent.map((s) => JSON.parse(s));
    expect(JSON.stringify(betaFrames)).not.toContain("TOP SECRET ALPHA ONLY");
    const sawEvict = betaFrames.some(
      (f) =>
        (f.type === "delta" && f.batch?.evictedKeys?.some((k: any) => k.id === rid("doc-shared"))),
    );
    expect(sawEvict).toBe(true);

    // 4. Subsequent delta catch-up for org:beta must never leak the shrunk row's new title.
    const betaDelta = await seq.readDelta(0, ["org:beta"]);
    expect(JSON.stringify(betaDelta)).not.toContain("TOP SECRET ALPHA ONLY");

    // 5. Dynamic revocation of Alice's `org:alpha` stops all future deliveries even across
    //    Fan-out DO hibernation (simulated by reconstructing WorkspaceFanout over the same socket).
    const notified = await fanout.revokeSyncGroups("alice", ["org:alpha"]);
    expect(notified).toBe(1);
    const wokenFanout = new WorkspaceFanout(
      { storage: { sql: fanoutSql }, getWebSockets: () => [sockAlpha.ws, sockBeta.ws] },
      seq,
    );
    await wokenFanout.broadcastDelta(
      {
        events: [
          {
            seq: 99,
            clientEventId: "ev-post-revoke-99",
            op: {
              op: "put",
              model: "SecretDoc",
              id: "post-revoke-alpha",
              fields: { title: "EYES ONLY AFTER REVOKE", org: "alpha", rank: 9 },
              syncGroups: ["org:alpha"],
            },
            syncGroups: ["org:alpha"],
            routes: [{ model: "SecretDoc", id: "post-revoke-alpha", before: null, after: { groups: ["org:alpha"], hashes: [] } }],
          },
        ],
        rejected: [],
        headSeq: 99,
      },
    );
    expect(JSON.stringify(sockAlpha.sent)).not.toContain("EYES ONLY AFTER REVOKE");
  });
});
