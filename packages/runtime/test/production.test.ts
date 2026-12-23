import { describe, expect, test } from "bun:test";
import {
  type CrdtFieldController,
  Model,
  SimpleTextCrdtCodec,
  type SimpleTextDoc,
  buildSchemaDescriptor,
  crdtField,
  decodeWire,
  field,
  model,
} from "@syncbase/client";
import {
  FanoutShardRegistry,
  type HibernatableWebSocket,
  resolveDefaultSegmentCodec,
  MemoryR2Bucket,
  type SyncbaseMetricEvent,
  WorkspaceFanout,
  WorkspaceSequencer,
  createJwtAuthenticator,
  createPolicyBeforeWriteHook,
  pickFanoutShard,
  signSyncbaseToken,
  verifySyncbaseToken,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

@model({ name: "Doc", loadStrategy: "instant" })
class Doc extends Model {
  @field() accessor title = "";
  @field() accessor ownerId = "";
  @crdtField(SimpleTextCrdtCodec) accessor body!: CrdtFieldController<SimpleTextDoc>;
}

const schema = buildSchemaDescriptor([Doc]);

describe("@syncbase/cf production P0/P1 features (JWT, ACLs, revocation, rebootstrap, CRDT compaction, sharding, guardrails)", () => {
  test("WebCrypto HS256 JWT signing, verification, expiry, and authenticator", async () => {
    const secret = "super-secret-signing-key-2026";
    const token = await signSyncbaseToken(
      { sub: "alice", workspaceId: "ws-1", syncGroups: ["team:eng", "team:ops"] },
      secret,
      { expiresInSeconds: 300 },
    );
    const claims = await verifySyncbaseToken(token, secret);
    expect(claims?.sub).toBe("alice");
    expect(claims?.syncGroups).toEqual(["team:eng", "team:ops"]);
    expect(await verifySyncbaseToken(token, "wrong-secret")).toBeNull();
    for (const group of ["", "team:eng,team:ops"]) {
      const invalid = await signSyncbaseToken({ sub: "alice", workspaceId: "ws-1", syncGroups: [group] }, secret);
      expect(await verifySyncbaseToken(invalid, secret)).toBeNull();
    }

    const expired = await signSyncbaseToken(
      { sub: "alice", workspaceId: "ws-1", syncGroups: ["team:eng"], exp: 1000 },
      secret,
    );
    expect(await verifySyncbaseToken(expired, secret, 2000)).toBeNull();

    const auth = createJwtAuthenticator<{ JWT_SECRET: string }>({
      getSecret: (env) => env.JWT_SECRET,
    });
    const req = new Request("https://sync.example/sync/bootstrap", {
      headers: { authorization: `Bearer ${token}` },
    });
    const user = await auth(req, { JWT_SECRET: secret });
    expect(user).toEqual({
      workspaceId: "ws-1",
      userId: "alice",
      syncGroups: ["team:eng", "team:ops"],
    });
  });

  test("ACL write policies, payload/rate-limit guardrails, metrics, rebootstrapRequired, pagination & CRDT compaction", async () => {
    const r2 = new MemoryR2Bucket();
    const metrics: SyncbaseMetricEvent[] = [];
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-prod",
      schema,
      r2,
      maxMutationBytes: 512,
      rateLimitPerSec: 100,
      onMetric: (m) => metrics.push(m),
      crdtCompactors: {
        "*": (updates) => SimpleTextCrdtCodec.mergeUpdates(updates),
      },
      beforeWrite: createPolicyBeforeWriteHook({
        Doc: {
          allowDelete: ({ userId, currentRow }) =>
            currentRow?.fields.ownerId?.kind === "scalar" &&
            currentRow.fields.ownerId.value === userId,
        },
      }),
    });

    // Put 3 docs + 2 CRDT updates
    const d1 = SimpleTextCrdtCodec.createDoc();
    const u1 = d1.append("alice", "Hello ");
    const u2 = d1.append("alice", "CRDT!");
    const commitRes = await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "e1",
          op: { op: "put", model: "Doc", id: rid("d1"), fields: { title: "A", ownerId: "alice" }, syncGroups: ["team:eng"] },
        },
        {
          localSeq: 2,
          clientEventId: "e2",
          op: { op: "crdtUpdate", model: "Doc", id: rid("d1"), field: "body", update: u1, syncGroups: ["team:eng"] },
        },
        {
          localSeq: 3,
          clientEventId: "e3",
          op: { op: "crdtUpdate", model: "Doc", id: rid("d1"), field: "body", update: u2, syncGroups: ["team:eng"] },
        },
        // Oversized payload should be rejected without failing e1..e3!
        {
          localSeq: 4,
          clientEventId: "e-big",
          op: { op: "put", model: "Doc", id: "d-big", fields: { title: "x".repeat(800) }, syncGroups: ["team:eng"] },
        },
      ],
    });
    expect(commitRes.events.length).toBe(3);
    expect(commitRes.rejected.length).toBe(1);
    expect(commitRes.rejected[0]!.clientEventId).toBe("e-big");
    expect(metrics.some((m) => m.type === "commit")).toBe(true);
    expect(metrics.some((m) => m.type === "reject" && m.reason === "payload_too_large")).toBe(true);

    // Bob cannot delete Alice's doc (ACL policy denies)
    const bobDel = await seq.commitBatch({
      userId: "bob",
      syncGroups: ["team:eng"],
      mutations: [{ localSeq: 1, clientEventId: "bob-del", op: { op: "delete", model: "Doc", id: rid("d1") } }],
    });
    expect(bobDel.rejected.length).toBe(1);

    // Paginated delta catchup before flush
    const page1 = await seq.readDelta(0, ["team:eng"], { limit: 2 });
    expect(page1.events.length).toBe(2);
    expect(page1.hasMore).toBe(true);
    expect(page1.rebootstrapRequired).toBe(false);

    // Flush L0 to R2 -> collapses CRDT updates[] into single checkpoint AND trims WAL!
    const segMeta = await seq.flushL0ToR2();
    expect(segMeta).not.toBeNull();
    const segObj = await r2.get(seq.segmentR2Key(segMeta!.id));
    const codec = await resolveDefaultSegmentCodec();
    const parsedRows = codec.readRows(new Uint8Array(await segObj!.arrayBuffer()));
    const d1Row = parsedRows.find((r) => r.key.id === rid("d1"))!.row;
    const bodyField = d1Row.fields.body;
    expect(bodyField?.kind).toBe("crdt");
    if (bodyField?.kind === "crdt") {
      expect(bodyField.value.updates.length).toBe(0);
      expect(bodyField.value.checkpoint.length).toBeGreaterThan(0);
    }

    // A stale client with lastSeq=1 (behind flushedSeq=3) gets `rebootstrapRequired: true`!
    const staleDelta = await seq.readDelta(1, ["team:eng"]);
    expect(staleDelta.rebootstrapRequired).toBe(true);
  });

  test("FanoutShardRegistry fans out across shards, prunes dead shards, and pushes binary revoke frames", async () => {
    expect(pickFanoutShard("ws-1", "alice", 4)).toMatch(/^ws-1:shard-[0-3]$/);

    const received: Array<string | ArrayBuffer | Uint8Array> = [];
    let att: unknown = null;
    const mockWs: HibernatableWebSocket = {
      send: (m) => received.push(m),
      close: () => {},
      serializeAttachment: (a) => {
        att = JSON.parse(JSON.stringify(a));
      },
      deserializeAttachment: () => att,
    };

    const fanout = new WorkspaceFanout(
      { storage: { sql: { exec: () => ({ toArray: () => [] }) } } },
      { commitBatch: async () => ({ events: [], rejected: [], headSeq: 0 }) },
    );
    fanout.acceptClient(mockWs, {
      clientId: "c1",
      userId: "alice",
      syncGroups: ["team:eng", "team:secret"],
      subscriptions: [],
      binary: true,
    });

    const registry = new FanoutShardRegistry();
    registry.register({
      shardKey: "ws-1:shard-0",
      broadcastDelta: (b, h) => fanout.broadcastDelta(b, h),
      revokeSyncGroups: async (u, g) => {
        await fanout.revokeSyncGroups(u, g);
      },
    });
    registry.register({
      shardKey: "ws-1:dead",
      broadcastDelta: async () => {
        throw new Error("shard unreachable");
      },
    });

    await registry.broadcastDelta({ events: [], rejected: [], headSeq: 1 }, {});
    expect(registry.activeShardKeys()).toEqual(["ws-1:shard-0"]);
    // An empty cold broadcast cannot certify sequence 1. Repair before advancing.
    expect(decodeWire(received.shift() as Uint8Array)).toMatchObject({ type: "delta", batch: { prevSeq: 1, headSeq: 1 } });

    await registry.revokeSyncGroups("alice", ["team:secret"]);
    expect(received.length).toBe(1);
    const frame = decodeWire<{ type: string; removedGroups: string[] }>(received[0] as Uint8Array);
    expect(frame).toEqual({ type: "revoke", removedGroups: ["team:secret"] });
  });

  test("FanoutShardRegistry passes a batch's row evictions to every shard", async () => {
    const got: unknown[] = [];
    const registry = new FanoutShardRegistry();
    registry.register({ shardKey: "ws-1:shard-0", broadcastDelta: async (_b, _h, evictions) => void got.push(evictions) });
    const evictions = { 1: [{ key: { model: "Doc", id: rid("d1") }, removedFromGroups: ["team:eng"], keptGroups: ["team:ops"] }] };
    await registry.broadcastDelta({ events: [], rejected: [], headSeq: 1 }, {}, evictions);
    expect(got).toEqual([evictions]);
  });
});
